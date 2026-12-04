import asyncio
import json
import sqlite3
import threading
import time

import httpx
import pytest
from fastapi.testclient import TestClient

import exchange


def setup(tmp_path, monkeypatch):
    monkeypatch.setenv("COMM_DB", str(tmp_path / "comm.db"))
    monkeypatch.delenv("COMM_TOKEN", raising=False)
    monkeypatch.setenv("HANDS_TOKEN", "t")
    for k in ("_pause", "_spent"):
        monkeypatch.setattr(exchange, k, {})
    monkeypatch.setattr(exchange, "_busy", set())
    c = TestClient(exchange.app, client=("127.0.0.1", 50000))  # not entered: no pump; deliver() is driven by hand
    c.post("/apps", json={"name": "hands", "deliver_url": "http://bh/notifications", "token_env": "HANDS_TOKEN",
                          "kinds": ["task.ended", "app.state"]})
    c.post("/apps", json={"name": "assistant", "kinds": ["assistant.do"]})
    return c


def run(answer):
    got = []

    def handler(req):
        got.append((req.headers.get("authorization"), json.loads(req.content)))
        return answer(req)
    asyncio.run(_deliver(httpx.MockTransport(handler)))
    return got


async def _deliver(transport):
    async with httpx.AsyncClient(transport=transport) as client:
        await exchange.deliver(exchange.db(), client)


def test_routes_by_kind_once_and_delivers(tmp_path, monkeypatch):
    c = setup(tmp_path, monkeypatch)
    m = {"app": "assistant", "kind": "task.ended", "id": "t1:done", "title": "x", "data": {"v": 1}}
    p1 = c.post("/send", json={"app": "hands", "kind": "ask", "id": "q", "to": "assistant"}).json()["ids"]["assistant"]
    assert c.post("/send", json={**m, "parent": "nope"}).status_code == 400  # a parent the exchange never saw
    r = c.post("/send", json={**m, "parent": p1}).json()
    assert (r["to"], r["queued"], len(r["ids"]["hands"])) == (["hands"], 1, 32)
    row, ev = c.get("/messages").json()[0], exchange.EVENTS[-1]
    assert (row["uid"], row["parent"]) == (r["ids"]["hands"], p1) == (ev["uid"], ev["parent"]) and ev["status"] == "queued"
    assert c.post("/send", json=m).json()["queued"] == 0  # same id: once
    got = run(lambda r: httpx.Response(200, json={}))
    assert got == [("Bearer t", m)]
    assert c.get("/messages").json()[0]["status"] == "delivered"


def test_retry_dead_and_hold(tmp_path, monkeypatch):
    c = setup(tmp_path, monkeypatch)
    c.post("/send", json={"app": "assistant", "kind": "task.ended", "id": "a"})
    run(lambda r: httpx.Response(503))
    row = c.get("/messages").json()[0]
    assert (row["status"], row["tries"]) == ("queued", 1) and row["next_at"] > row["at"]
    c.post("/send", json={"app": "assistant", "kind": "task.ended", "id": "b"})
    assert run(lambda r: httpx.Response(400)) == []  # hands did not answer a moment ago: b waits with a
    exchange._pause.clear()  # the wait is over
    run(lambda r: httpx.Response(400))
    assert {r["ext_id"]: r["status"] for r in c.get("/messages").json()}["b"] == "dead"
    # hands says it is down: its queue is held, nothing is posted
    c.post("/send", json={"app": "hands", "kind": "app.state", "id": "s1", "data": {"down": True}})
    c.post("/send", json={"app": "assistant", "kind": "task.ended", "id": "c"})
    assert run(lambda r: httpx.Response(200)) == []
    assert {a["name"]: a["state"] for a in c.get("/apps").json()}["hands"] == {"down": True}
    assert not any(m["src"] == "exchange" for m in c.get("/messages").json())  # no due: nobody is told of a death


def test_named_receiver_and_pull_inbox(tmp_path, monkeypatch):
    c = setup(tmp_path, monkeypatch)
    assert c.post("/send", json={"app": "hands", "kind": "anything", "id": "q", "to": "assistant"}).json()["to"] == ["assistant"]
    assert c.post("/send", json={"app": "x", "kind": "k", "id": "1", "to": "nobody"}).status_code == 404
    box = c.get("/inbox/assistant").json()
    assert [m["id"] for m in box] == ["q"] and "to" not in box[0]
    assert c.post("/inbox/assistant/ack", json={"seqs": [box[0]["seq"]]}).json()["acked"] == 1
    assert c.get("/inbox/assistant").json() == []


def test_token(tmp_path, monkeypatch):
    c = setup(tmp_path, monkeypatch)
    monkeypatch.setenv("COMM_TOKEN", "s")
    assert c.get("/apps").status_code == 401
    assert c.get("/apps", headers={"Authorization": "Bearer s"}).status_code == 200


def test_after_waits_until_done_and_carries_the_result(tmp_path, monkeypatch):
    c = setup(tmp_path, monkeypatch)
    c.post("/apps", json={"name": "writer", "kinds": []})
    a = c.post("/send", json={"app": "hands", "kind": "research", "id": "a", "to": "assistant"}).json()["ids"]["assistant"]
    b = c.post("/send", json={"app": "hands", "kind": "draft", "id": "b", "to": "writer", "after": [a]}).json()["ids"]["writer"]
    assert c.get("/inbox/writer").json() == []  # it waits on a
    assert c.post("/send", json={"app": "writer", "kind": "done", "id": "w", "parent": a}).status_code == 400  # only assistant ends a
    assert c.post("/send", json={"app": "hands", "kind": "x", "id": "y", "after": ["nope"]}).status_code == 400
    c.post("/send", json={"app": "assistant", "kind": "done", "id": "a:done", "parent": a, "data": {"leads": 3}})
    box = c.get("/inbox/writer").json()
    assert [m["id"] for m in box] == ["b"] and box[0]["inputs"] == {a: {"leads": 3}} and "after" not in box[0]
    assert exchange.db().execute("select count(*) from waits").fetchone()[0] == 0  # let go: it waits on nothing now
    st = {m["uid"]: m["status"] for m in c.get("/messages").json()}
    assert (st[a], st[b]) == ("done", "queued")
    late = c.post("/send", json={"app": "hands", "kind": "draft", "id": "c", "to": "writer", "after": [a]}).json()["ids"]["writer"]
    assert {m["uid"]: m["status"] for m in c.get("/messages").json()}[late] == "queued"  # a had ended already: no wait


def test_a_failed_or_dead_step_ends_what_waits_on_it(tmp_path, monkeypatch):
    c = setup(tmp_path, monkeypatch)
    def send(**m):
        return c.post("/send", json={"app": "hands", "kind": "step", **m}).json()["ids"]["assistant"]
    a = send(id="a", to="assistant")
    b = send(id="b", to="assistant", after=[a])
    d = send(id="d", to="assistant", after=[b])  # d waits on b, which waits on a
    c.post("/send", json={"app": "assistant", "kind": "failed", "id": "a:x", "parent": a, "text": "no data"})
    rows = {m["uid"]: m for m in c.get("/messages").json()}
    assert rows[a]["status"] == "failed" and rows[b]["status"] == rows[d]["status"] == "dead" and "no data" in rows[d]["last_error"]
    e = c.post("/send", json={"app": "assistant", "kind": "task.ended", "id": "e"}).json()["ids"]["hands"]
    f = send(id="f", to="assistant", after=[e])
    run(lambda r: httpx.Response(400))  # e cannot be delivered: f will never have its input
    assert {m["uid"]: m["status"] for m in c.get("/messages").json()}[f] == "dead"


def test_done_while_being_delivered_stays_done(tmp_path, monkeypatch):
    c = setup(tmp_path, monkeypatch)
    u = c.post("/send", json={"app": "assistant", "kind": "task.ended", "id": "t"}).json()["ids"]["hands"]
    def answer(req):  # hands ends it before its 200 comes back
        c.post("/send", json={"app": "hands", "kind": "done", "id": "t:done", "parent": u})
        return httpx.Response(200)
    run(answer)
    assert {m["uid"]: m["status"] for m in c.get("/messages").json()}[u] == "done"


def test_answers_go_back_and_a_step_has_a_deadline(tmp_path, monkeypatch):
    c = setup(tmp_path, monkeypatch)
    def step(**m):
        return c.post("/send", json={"app": "hands", "kind": "research", "to": "assistant", **m})
    assert step(id="x", due=0).status_code == step(id="x", due="1h").status_code == step(id="x", due=True).status_code == 400
    a = step(id="a", due=60).json()["ids"]["assistant"]
    b = step(id="b", due=60, after=[a]).json()["ids"]["assistant"]
    assert [(m["id"], m["uid"], m["due"]) for m in c.get("/inbox/assistant").json()] == [("a", a, 60)]
    # assistant answers a: the answer goes back to hands, and b is released with its own clock
    c.post("/send", json={"app": "assistant", "kind": "done", "id": "a:done", "parent": a, "data": {"n": 1}})
    assert c.post("/send", json={"app": "assistant", "kind": "done", "id": "a:done2", "parent": a}).json()["queued"] == 0  # in already
    assert [(g[1]["kind"], g[1]["data"]) for g in run(lambda r: httpx.Response(200))] == [("done", {"n": 1})]
    assert exchange.db().execute("select due_at from messages where uid=?", (b,)).fetchone()[0] > exchange.now()
    # b is not answered in time: dead, hands is told, a late answer is refused
    exchange.db().execute("update messages set due_at='2000-01-01T00:00:00+00:00' where uid=?", (b,))
    exchange.expire(exchange.db())
    assert [(g[1]["app"], g[1]["kind"], g[1]["text"]) for g in run(lambda r: httpx.Response(200))] == [
        ("exchange", "failed", "not read within 60 s: assistant has not read its inbox")]  # which clock ran out
    late = c.post("/send", json={"app": "assistant", "kind": "done", "id": "b:done", "parent": b, "data": {"n": 2}}).json()
    assert late["late"] and late["to"] == ["hands"]  # kept and passed on, marked late
    assert [g[1].get("late") for g in run(lambda r: httpx.Response(200))] == [True]
    rows = c.get("/messages").json()
    assert {m["uid"]: m["status"] for m in rows}[b] == "dead"  # the step stays dead
    assert c.post("/send", json={"app": "assistant", "kind": "done", "id": "b:done2", "parent": b}).json()["queued"] == 0  # once
    assert {(m["src"], m["dst"], m["kind"], m["parent"]) for m in rows if m["kind"] in ("done", "failed")} == {
        ("assistant", "hands", "done", a), ("exchange", "hands", "failed", b), ("assistant", "hands", "done", b)}


def test_held_reads_any_end_and_never_stops_the_pump():
    assert exchange.held({"down": True, "until": "2999-01-01T00:00:00"})  # no zone: UTC, still ahead
    assert not exchange.held({"down": True, "until": "2000-01-01"})  # a date, gone by
    assert exchange.held({"down": True, "until": "soon"}) and exchange.held({"down": True})
    assert not exchange.held(["down"]) and not exchange.held({"down": False})


def test_a_down_app_holds_up_no_one_and_a_silent_one_is_tried_once(tmp_path, monkeypatch):
    c = setup(tmp_path, monkeypatch)
    c.post("/apps", json={"name": "slow", "deliver_url": "http://slow/in", "kinds": []})
    c.post("/send", json={"app": "slow", "kind": "app.state", "id": "s", "data": {"down": True, "until": "2999-01-01T00:00:00"}})
    for i in range(150):
        c.post("/send", json={"app": "assistant", "kind": "k", "id": f"x{i}", "to": "slow"})
    c.post("/send", json={"app": "assistant", "kind": "task.ended", "id": "late"})
    assert [g[1]["id"] for g in run(lambda r: httpx.Response(200))] == ["s", "late"]  # 150 held messages ahead change nothing
    for i in range(3):
        c.post("/send", json={"app": "assistant", "kind": "task.ended", "id": f"t{i}"})
    assert len(run(lambda r: httpx.Response(503))) == 1  # hands does not answer: one try, the rest wait with it
    mine = [m for m in c.get("/messages", params={"dst": "hands"}).json() if m["ext_id"].startswith("t")]
    assert sorted(m["tries"] for m in mine) == [0, 0, 1] and run(lambda r: httpx.Response(200)) == []  # it waits, all its queue with it
    exchange.db().execute("update messages set next_at=at where dst='hands' and status='queued'")
    exchange._pause.clear()  # the wait is over: the one that failed goes first, then the rest, in order
    assert [g[1]["id"] for g in run(lambda r: httpx.Response(200))] == ["t0", "t1", "t2"]


def test_a_claim_runs_out_when_its_exchange_dies(tmp_path, monkeypatch):
    c = setup(tmp_path, monkeypatch)
    u = c.post("/send", json={"app": "assistant", "kind": "task.ended", "id": "t"}).json()["ids"]["hands"]
    def claim(until):
        exchange.db().execute("update messages set status='delivering', next_at=? where uid=?", (until, u))
    claim("2999-01-01T00:00:00+00:00")  # another exchange is posting it now
    assert run(lambda r: httpx.Response(200)) == []
    claim("2000-01-01T00:00:00+00:00")  # its exchange died mid-post
    assert [g[1]["id"] for g in run(lambda r: httpx.Response(200))] == ["t"]


def test_a_deadline_says_which_clock_ran_out(tmp_path, monkeypatch):
    c = setup(tmp_path, monkeypatch)
    c.post("/apps", json={"name": "slow", "deliver_url": "http://slow/in", "kinds": []})
    c.post("/send", json={"app": "slow", "kind": "app.state", "id": "s", "data": {"down": True}})
    def step(src, to, i):
        return c.post("/send", json={"app": src, "kind": "k", "id": i, "to": to, "due": 5}).json()["ids"][to]
    a, b, d = step("hands", "slow", "a"), step("hands", "assistant", "b"), step("assistant", "hands", "d")
    run(lambda r: httpx.Response(200))  # d is delivered; a is held; b sits in an inbox
    exchange.db().execute("update messages set due_at='2000-01-01T00:00:00+00:00' where due_at!=''")
    exchange.expire(exchange.db())
    why = {m["uid"]: m["last_error"] for m in c.get("/messages").json()}
    assert (why[a], why[b], why[d]) == ("not delivered within 5 s: slow says it is down",
                                        "not read within 5 s: assistant has not read its inbox", "no answer within 5 s")


def test_a_message_waits_thirty_days_at_most(tmp_path, monkeypatch):
    c = setup(tmp_path, monkeypatch)
    a = c.post("/send", json={"app": "hands", "kind": "k", "id": "a", "to": "assistant"}).json()["ids"]["assistant"]
    b = c.post("/send", json={"app": "hands", "kind": "k", "id": "b", "to": "assistant", "after": [a]}).json()["ids"]["assistant"]
    exchange.db().execute("update messages set at='2000-01-01T00:00:00+00:00', next_at='2000-01-01T00:00:00+00:00' where uid=?", (b,))
    exchange.expire(exchange.db())
    assert {m["uid"]: m["last_error"] for m in c.get("/messages").json()}[b] == "waited 30 days on steps that never ended"


def test_a_long_chain_ends_whole(tmp_path, monkeypatch):
    c = setup(tmp_path, monkeypatch)
    first = prev = c.post("/send", json={"app": "hands", "kind": "step", "id": "s0", "to": "assistant"}).json()["ids"]["assistant"]
    for i in range(1, 600):
        prev = c.post("/send", json={"app": "hands", "kind": "step", "id": f"s{i}", "to": "assistant", "after": [prev]}).json()["ids"]["assistant"]
    c.post("/send", json={"app": "assistant", "kind": "failed", "id": "f", "parent": first, "text": "no"})
    rows = c.get("/messages", params={"limit": 1000}).json()
    assert sorted({m["status"] for m in rows if m["ext_id"].startswith("s")}) == ["dead", "failed"]
    assert exchange.db().execute("select count(*) from waits").fetchone()[0] == 0  # nothing waits now, and the table says so


def test_too_big_sent_twice_and_no_one_left_to_tell(tmp_path, monkeypatch):
    c = setup(tmp_path, monkeypatch)
    assert c.post("/send", json={"app": "assistant", "kind": "task.ended", "id": "big", "text": "x" * 1_000_001}).status_code == 413
    m = {"app": "assistant", "kind": "task.ended", "id": "t1"}
    c.post("/send", json=m)
    again = c.post("/send", json=m).json()
    assert again["deduped"] == ["hands"] and "note" not in again  # a retry
    other = c.post("/send", json={**m, "text": "something else"}).json()  # an id used again for another message
    assert other["deduped"] == ["hands"] and other["note"].startswith("id t1 was sent before with other content")
    assert c.post("/send", json={"app": "assistant", "kind": "nobody.takes", "id": "n"}).json()["note"].startswith("no other app takes nobody.takes")
    c.post("/apps", json={"name": "temp", "kinds": []})
    u = c.post("/send", json={"app": "temp", "kind": "ask", "id": "q", "to": "assistant"}).json()["ids"]["assistant"]
    c.delete("/apps/temp")
    out = c.post("/send", json={"app": "assistant", "kind": "done", "id": "q:done", "parent": u, "data": 1}).json()
    assert out["to"] == [] and out["note"].startswith("temp is not on the exchange")


def test_an_apps_own_token_acts_only_as_that_app(tmp_path, monkeypatch):
    c = setup(tmp_path, monkeypatch)
    monkeypatch.setenv("DAX_OWN", "dk")
    c.post("/apps", json={"name": "assistant", "kinds": ["assistant.do"], "caller_token_env": "DAX_OWN"})
    assistant = {"Authorization": "Bearer dk"}
    assert c.post("/send", json={"app": "hands", "kind": "app.state", "id": "x", "data": {"down": True}}, headers=assistant).status_code == 403
    assert c.post("/send", json={"kind": "task.ended", "id": "t"}, headers=assistant).json()["to"] == ["hands"]  # sent as assistant
    assert c.get("/inbox/hands", headers=assistant).status_code == 403 and c.get("/inbox/assistant", headers=assistant).status_code == 200
    assert c.post("/apps", json={"name": "x", "kinds": []}, headers=assistant).status_code == 403  # the registry is the operator's
    assert c.get("/messages", headers=assistant).status_code == 403
    assert c.post("/send", json={"app": "assistant", "kind": "app.state", "id": "z", "data": ["down"]}).status_code == 400
    monkeypatch.setenv("COMM_TOKEN", "s")
    assert c.post("/send", json={"kind": "task.ended", "id": "t2"}, headers=assistant).status_code == 200  # its own token still serves it
    assert c.post("/send", json={"app": "assistant", "kind": "task.ended", "id": "t3"}).status_code == 401
    monkeypatch.setenv("BH_OWN", "dk")  # a second app given the same token
    c.post("/apps", json={"name": "hands", "deliver_url": "http://bh/notifications", "token_env": "HANDS_TOKEN",
                          "kinds": ["task.ended", "app.state"], "caller_token_env": "BH_OWN"}, headers={"Authorization": "Bearer s"})
    assert c.post("/send", json={"kind": "task.ended", "id": "t4"}, headers=assistant).status_code == 401  # is no one's


def test_inbox_rules_and_no_key_no_post(tmp_path, monkeypatch):
    c = setup(tmp_path, monkeypatch)
    assert c.get("/inbox/hands").status_code == 409  # it takes its messages at its webhook
    assert c.post("/inbox/assistant/ack", json={"seqs": ["x"]}).status_code == 400
    assert c.get("/inbox/assistant", params={"limit": -1}).status_code == 200
    monkeypatch.delenv("HANDS_TOKEN")
    c.post("/send", json={"app": "assistant", "kind": "task.ended", "id": "t"})
    assert run(lambda r: httpx.Response(200)) == []  # never posted without its key
    assert c.get("/messages").json()[0]["last_error"] == "HANDS_TOKEN is not set: set it under Keys"


def test_names_and_the_database(tmp_path, monkeypatch):
    c = setup(tmp_path, monkeypatch)
    assert c.post("/apps", json={"name": "exchange", "kinds": []}).status_code == 400
    assert c.post("/apps", json={"name": "a.b", "kinds": []}).status_code == 400
    c.post("/apps", json={"name": "my-app", "kinds": []})
    assert c.post("/apps", json={"name": "my_app", "kinds": []}).status_code == 400  # reads as my-app does in a script
    assert exchange.db().execute("pragma journal_mode").fetchone()[0] == "wal"


def test_apps_are_posted_to_side_by_side_each_in_order(tmp_path, monkeypatch):
    c = setup(tmp_path, monkeypatch)
    c.post("/apps", json={"name": "fast", "deliver_url": "http://fast/in", "kinds": []})
    for i in range(3):
        c.post("/send", json={"app": "assistant", "kind": "k", "id": f"b{i}", "to": "hands"})
        c.post("/send", json={"app": "assistant", "kind": "k", "id": f"f{i}", "to": "fast"})
    got = []

    async def go():
        fast_done = asyncio.Event()

        async def handler(req):
            got.append((req.url.host, json.loads(req.content)["id"]))
            if req.url.host == "bh":
                await asyncio.wait_for(fast_done.wait(), 5)  # posted one at a time, b0 would wait here for ever
            elif sum(h == "fast" for h, _ in got) == 3:
                fast_done.set()
            return httpx.Response(200)
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            return await exchange.deliver(exchange.db(), client)
    assert asyncio.run(go()) == 6
    assert [i for h, i in got if h == "bh"] == ["b0", "b1", "b2"] and [i for h, i in got if h == "fast"] == ["f0", "f1", "f2"]


def test_one_busy_app_is_slowed_and_no_one_else(tmp_path, monkeypatch):
    c = setup(tmp_path, monkeypatch)
    monkeypatch.setattr(exchange, "BURST", 3)
    monkeypatch.setattr(exchange, "RATE", 0.001)
    monkeypatch.setenv("DAX_OWN", "dk")
    c.post("/apps", json={"name": "assistant", "kinds": ["assistant.do"], "caller_token_env": "DAX_OWN"})
    assistant = {"Authorization": "Bearer dk"}
    assert [c.get("/inbox/assistant", headers=assistant).status_code for _ in range(4)] == [200, 200, 200, 429]
    assert c.get("/inbox/assistant").status_code == 200  # the operator is not counted


def test_without_comm_token_only_this_machine_is_the_operator(tmp_path, monkeypatch):
    setup(tmp_path, monkeypatch)
    far = TestClient(exchange.app, client=("10.1.2.3", 50000))
    assert far.get("/messages").status_code == 401
    assert far.post("/send", json={"app": "assistant", "kind": "task.ended", "id": "x"}).status_code == 401
    monkeypatch.setenv("COMM_TOKEN", "s")
    assert far.get("/messages", headers={"Authorization": "Bearer s"}).status_code == 200
    assert far.get("/messages", headers={"Authorization": "Bearer sx"}).status_code == 401


def test_a_send_that_fails_halfway_leaves_nothing_behind(tmp_path, monkeypatch):
    c = setup(tmp_path, monkeypatch)
    u = c.post("/send", json={"app": "hands", "kind": "ask", "id": "q", "to": "assistant"}).json()["ids"]["assistant"]
    real = exchange.enqueue

    def broken(*a, **k):
        raise sqlite3.OperationalError("disk I/O error")
    monkeypatch.setattr(exchange, "enqueue", broken)
    answer = {"app": "assistant", "kind": "done", "id": "q:done", "parent": u, "data": 1}
    with pytest.raises(sqlite3.OperationalError):
        c.post("/send", json=answer)
    assert {m["uid"]: m["status"] for m in c.get("/messages").json()}[u] == "queued"  # the answer did not end it halfway
    monkeypatch.setattr(exchange, "enqueue", real)
    assert c.post("/send", json=answer).json()["to"] == ["hands"]  # and no transaction was left open
    assert {m["uid"]: m["status"] for m in c.get("/messages").json()}[u] == "done"


def test_an_inbox_waits_for_a_message(tmp_path, monkeypatch):
    c = setup(tmp_path, monkeypatch)
    t0 = time.monotonic()
    assert c.get("/inbox/assistant", params={"wait": 1}).json() == [] and time.monotonic() - t0 >= 1
    threading.Timer(0.5, lambda: c.post("/send", json={"app": "hands", "kind": "k", "id": "w", "to": "assistant"})).start()
    t0 = time.monotonic()
    assert [m["id"] for m in c.get("/inbox/assistant", params={"wait": 10}).json()] == ["w"] and time.monotonic() - t0 < 5


def test_a_body_too_big_is_refused_before_it_is_read(tmp_path, monkeypatch):
    c = setup(tmp_path, monkeypatch)
    monkeypatch.setattr(exchange, "MAX_REQUEST", 1000)
    js = {"content-type": "application/json"}
    assert c.post("/send", content=b"x" * 2000, headers=js).status_code == 413  # by its Content-Length

    def chunks():
        for _ in range(10):
            yield b"x" * 500
    assert c.post("/send", content=chunks(), headers=js).status_code == 413  # sent without one
    assert c.post("/send", json={"app": "assistant", "kind": "task.ended", "id": "ok"}).status_code == 200


def test_migrate_indexes_cleans_waits_and_keeps_reserved_names(tmp_path, monkeypatch):
    c = setup(tmp_path, monkeypatch)
    a = c.post("/send", json={"app": "hands", "kind": "k", "id": "a", "to": "assistant"}).json()["ids"]["assistant"]
    b = c.post("/send", json={"app": "hands", "kind": "k", "id": "b", "to": "assistant", "after": [a]}).json()["ids"]["assistant"]
    d = exchange.db()
    d.execute("insert into waits (on_uid, uid) values ('gone', 'long-ended')")  # left from before waits were cleared
    exchange.migrate(d)
    assert [tuple(r) for r in d.execute("select on_uid, uid from waits")] == [(a, b)]
    def plan(sql, *args):
        return " ".join(r[3] for r in d.execute("explain query plan " + sql, args))
    assert "idx_uid" in plan("select * from messages where uid=?", "x")
    assert "idx_dst" in plan("select seq from messages where dst=? and status='queued' order by seq limit 5", "x")
    assert "idx_due (status=? AND next_at<?)" in plan("select * from messages where status='waiting' and next_at<=? limit 200", "x")
    d.execute("insert into apps (name, joined_at) values ('exchange', '')")
    with pytest.raises(SystemExit):
        exchange.migrate(d)


def test_old_messages_and_calls_go_only_when_asked(tmp_path, monkeypatch):
    c = setup(tmp_path, monkeypatch)
    ids = [c.post("/send", json={"app": "hands", "kind": "k", "id": f"m{i}", "to": "assistant"}).json()["ids"]["assistant"] for i in range(3)]
    w = c.post("/send", json={"app": "hands", "kind": "k", "id": "w", "to": "assistant", "after": [ids[0]]}).json()["ids"]["assistant"]
    d = exchange.db()
    d.execute("update messages set status='delivered', at='2000-01-01T00:00:00+00:00' where uid in (?, ?)", ids[:2])
    d.execute("insert into calls (at, caller, app, tool, ms) values ('2000-01-01 00:00:00', 'x', 'y', 'z', 1), (datetime('now'), 'x', 'y', 'z', 1)")
    exchange.prune(d)  # COMM_KEEP_DAYS unset: all kept
    assert d.execute("select count(*) from messages").fetchone()[0] == 4 and d.execute("select count(*) from calls").fetchone()[0] == 2
    monkeypatch.setenv("COMM_KEEP_DAYS", "30")
    exchange.prune(d)
    left = {r["uid"] for r in d.execute("select uid from messages")}
    assert ids[1] not in left and {ids[0], ids[2], w} <= left  # ids[0] is old, but w still waits on it
    assert [r["at"] for r in d.execute("select at from calls")] != [] and d.execute("select count(*) from calls").fetchone()[0] == 1
