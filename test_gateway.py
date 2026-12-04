"""Code mode through the exchange's /mcp, end to end against mock MCP servers. The tool and argument names are the 56 that
Hands really called, 3 to 22 Nov (mock_catalog.json, read from its ledger); descriptions and answers are made up."""
import asyncio
import json
import pathlib
import platform
import shutil
import sqlite3
import subprocess
import sys
import time

import httpx
import pytest
from fastapi.testclient import TestClient

import exchange
import gateway

CATALOG = json.loads((pathlib.Path(__file__).parent / "mock_catalog.json").read_text())
APPS = sorted({n.split(".")[0] for n in CATALOG})
SEEN: list[tuple[str, str, str]] = []  # (app, method, session id) as the mock servers saw them


def tool_def(name, args):
    return {"name": name.split(".", 1)[1], "description": f"{name.replace('.', ' ').replace('_', ' ')}: does what its name says.",
            "inputSchema": {"type": "object", "properties": {a: {"type": "string"} for a in args}},
            "annotations": {"readOnlyHint": not name.split(".", 1)[1].startswith(("upsert", "start", "create", "suppress"))}}


def answer(tool, args):
    if tool == "start_run":
        return {"key": "sch_1"}
    if tool == "task_status":
        return {"state": "done"}
    if tool == "read_artifact":
        return {"leads": [{"company": "Acme", "email": "a@acme.test"}, {"company": "Beta", "email": "b@beta.test"}]}
    if tool == "find_company":
        return {"found": args["domain"] == "acme.test"}
    return {"ok": True}


def mock(request):
    app, body = request.url.host, json.loads(request.content)
    SEEN.append((app, body["method"], request.headers.get("mcp-session-id", "")))
    if app == "markets":
        return httpx.Response(503, text="down")
    if "id" not in body:
        return httpx.Response(202)
    if body["method"] == "initialize":
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": body["id"], "result": {"protocolVersion": "2025-06-18"}},
                              headers={"mcp-session-id": f"s-{app}"})
    if body["method"] == "tools/list":
        result = {"tools": [tool_def(n, a) for n, a in CATALOG.items() if n.startswith(app + ".")]}
    else:
        p = body["params"]
        result = {"content": [{"type": "text", "text": json.dumps(answer(p["name"], p["arguments"]))}]}
    sse = f"event: message\ndata: {json.dumps({'jsonrpc': '2.0', 'id': body['id'], 'result': result})}\n\n"
    return httpx.Response(200, text=sse, headers={"content-type": "text/event-stream"})


@pytest.fixture
def c(tmp_path, monkeypatch):
    monkeypatch.setenv("COMM_DB", str(tmp_path / "comm.db"))
    if platform.system() != "Darwin":  # no sandbox here: the tests run scripts without one
        monkeypatch.setenv("COMM_EXECUTE_UNSANDBOXED", "1")
    monkeypatch.delenv("COMM_TOKEN", raising=False)
    monkeypatch.setenv("BH_KEY", "bh")
    monkeypatch.setenv("DAX_KEY", "dx")
    monkeypatch.setattr(exchange, "TRANSPORT", httpx.MockTransport(mock))
    monkeypatch.setattr(exchange, "_gw", None)
    SEEN.clear()
    monkeypatch.setattr(exchange, "_spent", {})
    with TestClient(exchange.app, client=("127.0.0.1", 50000)) as client:
        for a in APPS:
            client.post("/apps", json={"name": a, "mcp_url": f"http://{a}/mcp", "kinds": []})
        client.post("/apps", json={"name": "hands", "caller_token_env": "BH_KEY", "grants": ["*"], "kinds": []})
        client.post("/apps", json={"name": "assistant", "mcp_url": "http://assistant/mcp", "caller_token_env": "DAX_KEY",
                                   "grants": ["sales.find_company", "sales.is_suppressed"], "kinds": []})
        yield client


def rpc(c, token, method, params=None):
    r = c.post("/mcp", json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params or {}}, headers={"Authorization": f"Bearer {token}"})
    return r.json().get("result", r.json())


def tool(c, token, name, **args):
    return rpc(c, token, "tools/call", {"name": name, "arguments": args})


def test_caller_sees_two_tools(c):
    assert c.post("/mcp", json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"}).status_code == 401
    assert rpc(c, "bh", "initialize")["serverInfo"]["name"] == "comm-chan"
    version = lambda asked: rpc(c, "bh", "initialize", {"protocolVersion": asked})["protocolVersion"]  # noqa: E731
    assert (version("2026-07-28"), version("2025-03-26"), version("")) == ("2025-06-18", "2025-03-26", "2025-06-18")
    assert [t["name"] for t in rpc(c, "bh", "tools/list")["tools"]] == ["search", "execute", "send_message", "read_messages"]


def test_search_by_grants_and_a_down_app(c):
    text = tool(c, "bh", "search", query="company")["content"][0]["text"]
    every = tool(c, "bh", "search", query="")["content"][0]["text"]
    print(f"\nsearch 'company': {len(text)} chars; all tools as signatures: {len(every)} chars; "
          f"as MCP definitions: {len(json.dumps([tool_def(n, a) for n, a in CATALOG.items()]))} chars")
    assert "api.sales.find_company(domain: str" in text and "# read" in text and "# markets: not reachable" in text
    assert "api.sales.upsert_company" in text and "# WRITE" in text
    assistant = tool(c, "dx", "search", query="company")["content"][0]["text"]
    assert assistant.splitlines()[0].startswith("api.sales.find_company(") and "upsert" not in assistant and "assistant." not in assistant and "markets" not in assistant
    assert ("assistant", "tools/list", "s-assistant") in SEEN  # the session id from initialize is sent back


SCRIPT = """
def main(api):
    run = api.assistant.start_run(task="find buyers", key="sch_1")
    while api.assistant.task_status(key=run["key"])["state"] != "done":
        pass
    leads = api.assistant.read_artifact(chat_id="c1", artifact_id="leads")["leads"]
    return [l["email"] for l in leads if not api.sales.find_company(domain=l["email"].split("@")[1])["found"]]
"""


def test_one_script_one_round_and_the_record(c):
    out = tool(c, "bh", "execute", code=SCRIPT, parent="m1")["structuredContent"]
    run = out.pop("run")
    assert out == {"result": ["b@beta.test"], "calls": ["assistant.start_run", "assistant.task_status", "assistant.read_artifact",
                                                         "sales.find_company", "sales.find_company"]}
    rec = c.get("/calls", params={"by": "hands"}).json()
    assert len(rec) == 6 and all(r["error"] == "" for r in rec)
    assert (rec[0]["app"], rec[0]["uid"], rec[0]["parent"]) == ("exchange", run, "m1")  # the run, then its calls as its children
    assert {r["parent"] for r in rec[1:]} == {run} and len({r["uid"] for r in rec}) == 6
    assert [e["status"] for e in exchange.EVENTS if e["parent"] == run] == ["ok"] * 5


def test_grants_hold_inside_a_script_and_are_recorded(c):
    code = "def main(api):\n    try:\n        return api.decider.decide(question='x')\n    except RuntimeError as e:\n        return str(e)\n"
    out = tool(c, "dx", "execute", code=code)["structuredContent"]
    assert out["result"].startswith("PermissionError: assistant may not call decider.decide")
    assert c.get("/calls", params={"errors": True}).json()[0]["caller"] == "assistant"


def test_refused_and_failed_scripts(c):
    assert tool(c, "bh", "execute", code="import os\ndef main(api):\n    return 1\n")["isError"]
    res = tool(c, "bh", "execute", code="def main(api):\n    return api.assistant.no_such()\n")
    assert res["isError"] and "no tool assistant.no_such" in res["structuredContent"]["error"]
    res = tool(c, "bh", "execute", code="def main(api):\n    return api.markets.find(q='x')\n")
    assert "no tool markets.find" in res["structuredContent"]["error"]  # down: its tools are not offered


def test_wrong_arguments_are_named_before_the_app_is_called(c):
    res = tool(c, "bh", "execute", code="def main(api):\n    return api.sales.find_company(name='Acme')\n")
    assert "sales.find_company takes ['domain', 'website']; unknown ['name']" in res["structuredContent"]["error"]
    assert not [s for s in SEEN if s[1] == "tools/call"]


def test_nulls_dropped_and_required_named(c):
    res = tool(c, "bh", "execute", code="def main(api):\n    return api.sales.find_company(domain='acme.test', website=None)\n")
    assert res["structuredContent"]["result"] == {"found": True}


def test_ui_routes_leave_status_secret(c, tmp_path, monkeypatch):
    monkeypatch.setenv("COMM_ENV", str(tmp_path / ".env"))
    st = c.get("/status").json()
    assert st["apps"]["markets"]["error"] and len(st["apps"]["sales"]["tools"]) == 11 and st["secrets"]["BH_KEY"]
    assert c.put("/secrets/SALES_MCP_TOKEN", json={"value": "v1"}).json()["ok"]
    assert c.put("/secrets/bad name", json={"value": "x"}).status_code in (400, 404)
    assert (tmp_path / ".env").read_text() == "SALES_MCP_TOKEN=v1\n" and oct((tmp_path / ".env").stat().st_mode)[-3:] == "600"
    c.put("/secrets/SALES_MCP_TOKEN", json={"value": "v2"})
    assert (tmp_path / ".env").read_text() == "SALES_MCP_TOKEN=v2\n"
    c.post("/send", json={"app": "x", "kind": "k", "id": "1", "to": "decider"})
    assert c.delete("/apps/decider").json() == {"ok": True, "dropped": 1}
    assert c.delete("/apps/decider").status_code == 404
    assert "decider" not in c.get("/status").json()["apps"]
    assert c.get("/").status_code == 200


def test_name_fields_refuse_tokens_and_sharing(c):
    r = c.post("/apps", json={"name": "x", "token_env": "0123456789abcdef0123456789abcdef", "kinds": []})
    assert r.status_code == 400 and "not a token" in r.json()["detail"]
    c.post("/apps", json={"name": "a1", "mcp_url": "http://a1/mcp", "mcp_token_env": "A1_MCP_TOKEN", "kinds": []})
    r = c.post("/apps", json={"name": "b1", "mcp_url": "http://b1/mcp", "mcp_token_env": "A1_MCP_TOKEN", "kinds": []})
    assert r.status_code == 400 and "already holds a1" in r.json()["detail"]
    assert c.post("/apps", json={"name": "a1", "mcp_url": "http://a1/mcp", "mcp_token_env": "A1_MCP_TOKEN", "kinds": []}).status_code == 200


def test_signature_reads_list_and_anyof_types():
    from gateway import signature
    t = {"description": "x", "inputSchema": {"properties": {"a": {"type": ["string", "null"]}, "b": {"anyOf": [{"type": "integer"}, {"type": "null"}]}, "c": {}}}}
    assert signature("app", "t", t) == "api.app.t(a: str = None, b: int = None, c: Any = None)  # WRITE: x"


def test_search_empty_lists_apps_and_an_app_name_lists_it_all(c):
    text = tool(c, "bh", "search", query="")["content"][0]["text"]
    assert "sales: 11 tools" in text and "# markets: not reachable" in text
    assert len(tool(c, "bh", "search", query="assistant")["content"][0]["text"].splitlines()) == 13


def test_allowed_modules_need_no_import(c):
    assert tool(c, "bh", "execute", code="def main(api):\n    return json.dumps(math.floor(2.5))\n")["structuredContent"]["result"] == "2"


def test_a_server_unlike_ours_still_works(c, monkeypatch):
    """Tools in pages, names Python cannot write, its key in its own header, an older protocol, and a tool added later."""
    import asyncio
    import gateway
    seen, extra = [], []

    def odd(request):
        body = json.loads(request.content)
        if request.url.host != "odd":  # the fixture's other apps are asked through this client too
            return httpx.Response(503)
        seen.append((body["method"], request.headers.get("x-api-key"), request.headers.get("authorization"), request.headers.get("mcp-protocol-version")))
        if "id" not in body:
            return httpx.Response(202)
        if body["method"] == "initialize":
            result = {"protocolVersion": "2025-03-26"}
        elif body["method"] == "tools/list":
            page2 = (body.get("params") or {}).get("cursor") == "p2"
            names = ["2fa-check", *extra] if page2 else ["get-page"]
            result = {"tools": [{"name": n, "description": "d", "inputSchema": {"type": "object", "properties": {"q": {"type": "object", "properties": {"deep": {"type": "string"}}}}}} for n in names],
                      **({} if page2 else {"nextCursor": "p2"})}
        else:
            result = {"content": [{"type": "text", "text": json.dumps({"tool": body["params"]["name"]})}]}
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": body["id"], "result": result}, headers={"mcp-session-id": "s"})

    monkeypatch.setenv("ODD_KEY", "k1")
    assert c.post("/apps", json={"name": "my-app", "mcp_url": "http://odd/mcp", "mcp_token_env": "ODD_KEY", "mcp_header": "X-API-Key", "kinds": []}).status_code == 200
    assert [a for a in c.get("/apps").json() if a["name"] == "my-app"][0]["mcp_token_env"] == "ODD_KEY"  # the Edit form gets the names back
    monkeypatch.setenv("ME_KEY", "me1")
    assert c.post("/apps", json={"name": "me", "caller_token_env": "ME_KEY", "grants": ["my-app.*"], "kinds": []}).status_code == 200
    assert c.post("/apps", json={"name": "me2", "caller_token_env": "ME_KEY", "kinds": []}).status_code == 400  # one app's own token

    async def go():
        async with httpx.AsyncClient(transport=httpx.MockTransport(odd)) as client:
            g = gateway.Gateway(exchange.db, client)
            assert "api.my_app.get_page(" in await g.search("me", "my-app") and "api.my_app._2fa_check(" in await g.search("me", "my-app")
            assert '"deep"' in await g.search("me", "my_app.get_page")
            assert await g.call("me", "my_app", "_2fa_check", {}) == {"tool": "2fa-check"}
            extra.append("new_tool")
            g.apps["my-app"].listed = 0  # the minute has passed
            assert "new_tool" in await g.search("me", "my-app")
    asyncio.run(go())
    assert seen[0][1:3] == ("k1", None) and seen[-1][3] == "2025-03-26"


def test_composio_signed_in_apps_go_live(c, monkeypatch):
    """With COMPOSIO_API_KEY set, composio is one app: sign-in gives Composio's link; the tools of signed-in apps are live."""
    import sys, types
    calls, linked = [], []
    tool = types.SimpleNamespace(slug="GMAIL_SEND_EMAIL", description="Send an email", tags=[],
                                 input_parameters={"type": "object", "properties": {"to": {"type": "string"}}})
    accts = []
    sdk = types.SimpleNamespace(
        tools=types.SimpleNamespace(get_raw_composio_tools=lambda toolkits, limit: [tool] if toolkits == ["GMAIL"] else [],
                                    execute=lambda slug, args, **kw: calls.append((slug, args, kw["user_id"])) or {"successful": True, "data": {"sent": 1}}),
        connected_accounts=types.SimpleNamespace(list=lambda user_ids: types.SimpleNamespace(items=accts),
                                                 link=lambda uid, cfg, callback_url: linked.append((uid, cfg, callback_url)) or types.SimpleNamespace(redirect_url="https://composio/x")),
        auth_configs=types.SimpleNamespace(create=lambda slug, o: types.SimpleNamespace(id="ac_1")))
    monkeypatch.setitem(sys.modules, "composio", types.SimpleNamespace(Composio=lambda api_key: sdk))
    monkeypatch.setenv("COMPOSIO_API_KEY", "k")
    assert c.get("/composio/apps").json() == {"apps": [], "tools": []}
    assert c.post("/composio/apps", json={"app": "gmail"}).json() == {"redirect": "https://composio/x"}
    assert linked[0][:2] == ("comm-chan", "ac_1") and linked[0][2].endswith("/composio/callback")
    accts.append(types.SimpleNamespace(id="ca_1", status="ACTIVE", toolkit=types.SimpleNamespace(slug="gmail")))  # the user signed in
    assert c.get("/composio/callback", follow_redirects=False).status_code == 303
    assert c.get("/composio/apps").json()["tools"] == ["GMAIL_SEND_EMAIL"]
    assert "composio.GMAIL_SEND_EMAIL" in rpc(c, "bh", "tools/call", {"name": "search", "arguments": {"query": "send email"}})["content"][0]["text"]
    assert "gmail: 1 tool. Gmail" in rpc(c, "bh", "tools/call", {"name": "search", "arguments": {"query": ""}})["content"][0]["text"].splitlines()  # Composio, app by app
    assert rpc(c, "bh", "tools/call", {"name": "search", "arguments": {"query": "gmail"}})["content"][0]["text"].startswith("api.composio.GMAIL_SEND_EMAIL(to: str")
    out = tool_out(c, "def main(api):\n    return api.composio.GMAIL_SEND_EMAIL(to='a@b.test')\n")
    assert out == {"sent": 1} and calls == [("GMAIL_SEND_EMAIL", {"to": "a@b.test"}, "comm-chan")]

    monkeypatch.delenv("COMPOSIO_API_KEY")
    assert c.get("/composio/apps").status_code == 409  # its key is gone: so is Composio

def tool_out(c, code):
    return tool(c, "bh", "execute", code=code)["structuredContent"]["result"]


def test_messages_through_mcp_and_no_calls_to_itself(c):
    sent = tool(c, "bh", "send_message", to="assistant", kind="question", text="which markets?")["structuredContent"]
    box = tool(c, "dx", "read_messages")["structuredContent"]["messages"]
    assert [(m["app"], m["kind"], m["text"], m["uid"]) for m in box] == [("hands", "question", "which markets?", sent["ids"]["assistant"])]
    assert tool(c, "dx", "read_messages")["structuredContent"]["messages"] == []  # read once
    answer = tool(c, "dx", "send_message", kind="done", parent=box[0]["uid"], data={"markets": 3})["structuredContent"]
    assert answer["to"] == ["hands"]  # an answer goes back to whoever asked
    assert tool(c, "bh", "send_message", kind="x", to="nobody")["isError"]
    c.post("/apps", json={"name": "assistant", "mcp_url": "http://assistant/mcp", "caller_token_env": "DAX_KEY", "grants": ["*"], "kinds": []})
    assert "api.assistant." not in tool(c, "dx", "search", query="assistant")["content"][0]["text"]  # never its own tools
    assert "api.sales." in tool(c, "dx", "search", query="sales")["content"][0]["text"]


def test_discovery_goes_a_step_at_a_time(c):
    c.post("/apps", json={"name": "sales", "mcp_url": "http://sales/mcp", "kinds": [], "about": "The CRM: companies,\n people, deals"})
    c.post("/apps", json={"name": "writer", "kinds": ["draft"], "about": "Writes emails"})
    top = tool(c, "bh", "search", query="")["content"][0]["text"].splitlines()
    assert top[0].startswith("Search an app's name") and "sales: 11 tools. The CRM: companies, people, deals" in top
    assert "writer: messages only, it takes draft. Writes emails (send_message)" in top
    deals = tool(c, "bh", "search", query="deals")["content"][0]["text"]
    assert deals.startswith("# sales: The CRM") and "api.sales.list_deals(" in deals  # the app by what it is for, then its tools
    many = tool(c, "bh", "search", query="does")["content"][0]["text"].splitlines()  # every mock tool "does what its name says"
    assert all(l.endswith("(…)") or "(…)  #" in l for l in many if l.startswith("api.")) and "# short form: search app.tool for one tool's arguments" in many
    assert "arguments:" in tool(c, "bh", "search", query="sales.find_company")["content"][0]["text"]


def test_scripts_cannot_reach_frames_private_names_or_dunders(c):
    for line in ("b = (x for x in ()).gi_frame", "s = collections._sys", "m = re.enum.sys.modules", 'f = "{0.__class__}".format(1)'):
        with pytest.raises(ValueError):
            gateway.check(f"def main(api):\n    {line}\n")
    out = tool(c, "bh", "execute", code="def main(api)\n    return 1\n")
    assert out["isError"] and "does not parse" in out["content"][0]["text"]  # an error to read, not a 500


@pytest.mark.skipif(platform.system() != "Darwin" and not shutil.which("bwrap"), reason="no sandbox here")
def test_the_sandbox_lets_a_script_read_only_its_own_folder(tmp_path):
    run_dir = tmp_path / "run"
    run_dir.mkdir()
    (run_dir / "mine.txt").write_text("ok")
    outside = pathlib.Path(__file__).parent / "pyproject.toml"
    (run_dir / "probe.py").write_text("import json\nout = []\nfor p in ('mine.txt', %r):\n    try:\n        out.append(open(p).read()[:2])\n"
                                      "    except OSError as e:\n        out.append(type(e).__name__)\nprint(json.dumps(out))\n" % str(outside))
    r = subprocess.run([*gateway.sandbox(str(run_dir)), sys.executable, "-I", "-S", "-B", "probe.py"], cwd=run_dir,
                       capture_output=True, text=True, env={"PATH": "/usr/bin:/bin"}, timeout=60)
    out = json.loads(r.stdout)
    assert out[0] == "ok" and out[1] in ("PermissionError", "FileNotFoundError")  # its own folder, and nothing else


def test_no_sandbox_no_scripts(c, monkeypatch):
    monkeypatch.delenv("COMM_EXECUTE_UNSANDBOXED", raising=False)
    monkeypatch.setattr(gateway, "sandbox", lambda folder: None)
    out = tool(c, "bh", "execute", code="def main(api):\n    return 1\n")
    assert out["isError"] and "sandbox" in out["content"][0]["text"]
    monkeypatch.setenv("COMM_EXECUTE_UNSANDBOXED", "1")  # said out loud
    assert tool(c, "bh", "execute", code="def main(api):\n    return 1\n")["structuredContent"]["result"] == 1


def test_a_run_says_which_calls_failed_and_stops_at_its_limit(c, monkeypatch):
    monkeypatch.setattr(gateway, "MAX_CALLS", 3)
    code = ("def main(api):\n    n = 0\n    for i in range(5):\n        try:\n            api.sales.find_company(domain='acme.test')\n"
            "            n += 1\n        except RuntimeError:\n            pass\n    return n\n")
    out = tool(c, "bh", "execute", code=code)["structuredContent"]
    assert out["result"] == 3 and len(out["calls"]) == 3 and [f["call"] for f in out["failed"]] == ["sales.find_company"] * 2


def test_a_null_reaches_a_tool_that_takes_it(c):
    tool(c, "bh", "search", query="")  # joins the apps
    exchange.gateway().apps["sales"].tools["find_company"]["inputSchema"]["properties"]["domain"]["type"] = ["string", "null"]
    out = tool(c, "bh", "execute", code="def main(api):\n    return api.sales.find_company(domain=None)\n")["structuredContent"]
    assert out["result"] == {"found": False}


def test_a_message_sent_again_with_its_id_goes_once(c):
    once = {"to": "assistant", "kind": "note", "text": "hi", "id": "n1"}
    assert tool(c, "bh", "send_message", **once)["structuredContent"]["queued"] == 1
    assert tool(c, "bh", "send_message", **once)["structuredContent"]["deduped"] == ["assistant"]


def test_a_large_result_comes_back_whole(c):
    assert len(tool(c, "bh", "execute", code="def main(api):\n    return 'x' * 300000\n")["structuredContent"]["result"]) == 300000


def test_searches_during_the_first_connect_see_every_app(c):
    async def slow(request):
        await asyncio.sleep(0.02)
        return mock(request)

    async def go():
        async with httpx.AsyncClient(transport=httpx.MockTransport(slow)) as client:
            g = gateway.Gateway(exchange.db, client)
            return await asyncio.gather(g.search("hands", "sales"), g.search("hands", "sales"))
    a, b = asyncio.run(go())
    assert "api.sales.find_company(" in a and "api.sales.find_company(" in b


def test_a_failure_inside_comes_back_as_an_error_not_a_500(c, monkeypatch):
    async def boom(*a, **k):
        raise RuntimeError("upstream fell over")
    monkeypatch.setattr(exchange.gateway(), "search", boom)
    out = tool(c, "bh", "search", query="x")
    assert out["isError"] and "upstream fell over" in out["content"][0]["text"]


def test_a_search_never_waits_on_an_app_being_read_again(c):
    async def go():
        hold, lists = asyncio.Event(), []

        async def handler(request):
            if request.url.host == "decider" and json.loads(request.content).get("method") == "tools/list":
                lists.append(1)
                if len(lists) > 1:
                    await hold.wait()  # the second read hangs until let go
            return mock(request)
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            g = gateway.Gateway(exchange.db, client)
            assert "api.decider.decide(" in await g.search("hands", "decider")  # the first read is waited for
            g.apps["decider"].listed -= gateway.RELIST_S  # a minute has passed
            assert "api.decider.decide(" in await asyncio.wait_for(g.search("hands", "decider"), 1)  # its last tools, at once
            await asyncio.sleep(0.05)
            assert len(lists) == 2 and g.jobs  # read again behind the answer
            hold.set()
            await asyncio.gather(*list(g.jobs.values()))
    asyncio.run(go())


def test_an_app_that_joins_or_leaves_shows_at_once(c):
    def decider():
        return tool(c, "bh", "search", query="decider")["content"][0]["text"]
    assert "api.decider.decide(" in decider()
    c.delete("/apps/decider")
    assert "api.decider" not in decider()
    c.post("/apps", json={"name": "decider", "mcp_url": "http://decider/mcp", "kinds": []})
    assert "api.decider.decide(" in decider()


def test_search_ranks_the_best_match_first_and_pages_the_rest(c):
    def doc(app, n, d):
        text = f"{app}.{n} {n} {d}".lower()
        return (text, len(text.split()), (app, n, {"description": d}))
    docs = [doc("crm", "list_deals", "Lists deals, and says once that an invoice may follow, among many other things"),
            doc("billing", "void_invoice", "Voids an invoice"), doc("billing", "send_invoice", "Sends an invoice")]
    assert [h[1] for h in gateway.rank(["invoice"], docs)[0]] == ["send_invoice", "void_invoice", "list_deals"]
    assert [h[1] for h in gateway.rank(["send", "invoice"], docs)[0]] == ["send_invoice"]  # every word, when one has them all
    hits, near = gateway.rank(["invoice", "refund"], docs)
    assert near and len(hits) == 3  # none holds both: those that hold the most

    async def go():
        async with httpx.AsyncClient(transport=httpx.MockTransport(mock)) as client:
            g = gateway.Gateway(exchange.db, client)
            return await g.search("hands", "does", limit=20), await g.search("hands", "does", page=2, limit=20)
    one, two = asyncio.run(go())
    tools = [l for l in one.splitlines() + two.splitlines() if l.startswith("api.")]
    assert len(tools) == 40 and len(set(tools)) == 40  # every tool of the four apps up, once, over two pages
    assert "# 20 more: search again with page 2" in one and "more:" not in two
    text = tool(c, "bh", "search", query="list suppressed refund")["content"][0]["text"].splitlines()
    assert text[0] == "# no tool holds every word; these hold the most" and "list_suppressed(" in text[1]


def test_a_caller_runs_a_few_scripts_at_once_at_most(c, monkeypatch):
    monkeypatch.setattr(gateway, "RUNS_EACH", 0)
    out = tool(c, "bh", "execute", code="def main(api):\n    return 1\n")
    assert out["isError"] and "scripts running" in out["content"][0]["text"]
    assert exchange.gateway().running["hands"] == 0  # counted out again


def test_a_record_that_cannot_be_written_loses_the_line_not_the_answer(c, monkeypatch):
    class Locked:
        def __init__(self, real):
            self.real = real

        def execute(self, sql, *a):
            if sql.startswith("insert into calls"):
                raise sqlite3.OperationalError("database is locked")
            return self.real.execute(sql, *a)
    tool(c, "bh", "search", query="")  # joins the apps
    g = exchange.gateway()
    monkeypatch.setattr(g, "db", lambda real=g.db: Locked(real()))
    out = tool(c, "bh", "execute", code="def main(api):\n    return api.sales.find_company(domain='acme.test')\n")
    assert out["structuredContent"]["result"] == {"found": True}  # the call went through, and says so


def test_the_linux_sandbox_binds_python_read_only_and_not_this_folder(tmp_path, monkeypatch):
    monkeypatch.setattr(gateway.platform, "system", lambda: "Linux")
    monkeypatch.setattr(gateway.shutil, "which", lambda name: "/usr/bin/bwrap" if name == "bwrap" else None)
    argv = gateway.sandbox(str(tmp_path))
    assert argv[0] == "/usr/bin/bwrap" and "--unshare-all" in argv and "--die-with-parent" in argv
    flags = [(i, a) for i, a in enumerate(argv) if a.startswith("--") and "bind" in a]
    assert {a for _, a in flags} <= {"--ro-bind", "--ro-bind-try"}  # nothing it may write
    bound = [argv[i + 1] for i, _ in flags]
    here = str(pathlib.Path(__file__).parent.resolve())
    assert str(tmp_path.resolve()) in bound and not [b for b in bound if here == b or here.startswith(b.rstrip("/") + "/")]  # not the .env
