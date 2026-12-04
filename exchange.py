"""The exchange: one queue and one router between the apps (contract [29], the user, 22 Nov 2026).

An app joins once (POST /apps) with the kinds it takes and where to deliver them. Any app sends (POST /send); the exchange
stores the message first, then delivers it: to the app named in `to`, or else to every app that takes its kind. An app that is
down, or whose last app.state says so, keeps its messages queued until it is back. A new app, tool or MCP server needs no
change anywhere else: it joins, and what it takes starts reaching it. An app with no address reads its own queue (GET /inbox).

    COMM_DB=comm.db COMM_TOKEN=... uvicorn exchange:app --port 8030
"""
from __future__ import annotations

import asyncio
import collections
import hashlib
import hmac
import html
import ipaddress
import itertools
import json
import os
import pathlib
import re
import sqlite3
import threading
import time
import uuid
from contextlib import asynccontextmanager, contextmanager
from datetime import datetime, timedelta, timezone
from typing import Any

import httpx
from fastapi import Depends, FastAPI, HTTPException, Request, Response
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, RedirectResponse, StreamingResponse

from gateway import PROTOCOL, TOOLS, Gateway, ident

RETRY_S = (5, 30, 120, 600, 3600)  # then every hour
MAX_TRIES = 30  # about a day of hourly tries; past it the message is dead and says why
MAX_DUE_S = 30 * 86400  # a step's longest deadline, and the longest a message waits on steps that never end
MAX_BODY = 1_000_000  # characters of one message, as JSON
MAX_REQUEST = 2 * MAX_BODY  # bytes of one request: past it, 413 before the rest is read
LEASE_S = 60  # a message being posted stays claimed this long; past it (its exchange died mid-post) it is queued again
TICK_S = 1.0
SLOTS = 50  # apps posted to at once by one exchange, one message at a time each
RATE, BURST = 20.0, 100  # requests a second one app may make with its own token, on average and at once
REG_S = 1.0  # the apps table, as the router and the token check see it, is read again at most this often
ENV_NAME = re.compile(r"[A-Z][A-Z0-9_]{1,63}")
APP_NAME = re.compile(r"[A-Za-z0-9_-]{1,64}")
RESERVED = {"exchange", "composio"}  # the name on what the exchange sends itself, and its built-in Composio app

SCHEMA = """
create table if not exists apps (
  name text primary key, deliver_url text not null default '', token_env text not null default '',
  kinds text not null default '[]', state text not null default '{}', joined_at text not null,
  mcp_url text not null default '', mcp_token_env text not null default '', caller_token_env text not null default '',
  grants text not null default '[]', mcp_header text not null default '', about text not null default '');
create table if not exists calls (
  seq integer primary key, at text not null, caller text not null, app text not null, tool text not null,
  ms integer not null, error text not null default '', uid text not null default '', parent text not null default '');
create table if not exists messages (
  seq integer primary key, src text not null, ext_id text not null, dst text not null, kind text not null,
  body text not null, status text not null default 'queued', tries integer not null default 0,
  next_at text not null, last_error text not null default '', at text not null,
  uid text not null default '', parent text not null default '', after_ids text not null default '', result text not null default '',
  due_at text not null default '', unique (src, ext_id, dst));
create index if not exists idx_due on messages (status, next_at);
create table if not exists waits (on_uid text not null, uid text not null, primary key (on_uid, uid)) without rowid;
"""


def now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


_ready: set[str] = set()
_setup = threading.Lock()
_local = threading.local()


def db() -> sqlite3.Connection:
    """This thread's connection, kept: not opened and closed on every request. The first one to a database in this process
    sets it up: its tables, and write-ahead logging, so reads never wait on writes. A busy database is waited on for 10 s."""
    path = os.environ.get("COMM_DB", "comm.db")
    conns = _local.__dict__.setdefault("conns", {})
    if (c := conns.get(path)) is None:
        c = conns[path] = sqlite3.connect(path, isolation_level=None, timeout=10)
        c.row_factory = sqlite3.Row
        with _setup:
            if path not in _ready:
                c.execute("pragma journal_mode=wal")
                c.executescript(SCHEMA)
                _ready.add(path)
    return c


@contextmanager
def atomic(c: sqlite3.Connection):
    """All of it or, on any error, none of it. Inside another, a part of that one. Never await inside: one thread's connection
    is shared by everything that runs on that thread."""
    top = not c.in_transaction
    c.execute("begin immediate" if top else "savepoint part")  # immediate: wait for the write lock now, not fail on it later
    try:
        yield c
    except BaseException:
        if top:
            c.execute("rollback")
        else:
            c.execute("rollback to part")
            c.execute("release part")
        raise
    c.execute("commit" if top else "release part")


def migrate(c: sqlite3.Connection) -> None:
    """A database made before these columns gets them, every old message and call its own uid, and the indexes the hot paths
    read by. An app holding a name the exchange keeps for itself stops it here: it would get the exchange's own messages."""
    if bad := [r["name"] for r in c.execute("select name from apps where name in ('exchange', 'composio')")]:
        raise SystemExit(f"[exchange] an app is named {bad[0]}, a name the exchange keeps for itself: rename it (or remove it) first")
    for table, cols in (("messages", {"uid", "parent", "after_ids", "result", "due_at"}), ("calls", {"uid", "parent"}), ("apps", {"mcp_header", "about"})):
        for col in cols - {r["name"] for r in c.execute(f"pragma table_info({table})")}:
            c.execute(f"alter table {table} add column {col} text not null default ''")
    for table in ("messages", "calls"):
        c.execute(f"update {table} set uid=lower(hex(randomblob(16))) where uid=''")
    c.executescript("""
        create index if not exists idx_due_at on messages (due_at) where due_at!='';      -- expire(), every tick
        create index if not exists idx_uid on messages (uid);                             -- parent, after, wake()
        create index if not exists idx_dst on messages (dst, status);                     -- an inbox, /messages?dst, /apps
        create index if not exists idx_calls_uid on calls (uid);
        create index if not exists idx_calls_by on calls (caller);
        create index if not exists idx_calls_to on calls (app);""")
    c.execute("insert or ignore into waits (on_uid, uid) select j.value, m.uid from messages m, "
              "json_each(case when m.after_ids='' then '[]' else m.after_ids end) j where m.status='waiting'")  # waiting before the waits table
    c.execute("delete from waits where uid not in (select uid from messages where status='waiting')")  # kept before they were cleared


_reg: dict[str, Any] = {}


def registry() -> dict[str, Any]:
    """The apps table as the router and the token check read it, read again at most every REG_S (at once after a change made
    here): {"apps": name -> {kinds, ...}, "tokens": sha256 of an app's own token -> the apps showing it}."""
    global _reg
    path, r = os.environ.get("COMM_DB", "comm.db"), _reg
    if r.get("path") == path and time.monotonic() - r["at"] < REG_S:
        return r
    apps, tokens = {}, {}
    for a in db().execute("select name, kinds, caller_token_env from apps"):
        apps[a["name"]] = {"kinds": json.loads(a["kinds"])}
        if a["caller_token_env"] and (v := os.environ.get(a["caller_token_env"])):
            tokens.setdefault(digest(v), []).append(a["name"])
    _reg = {"path": path, "at": time.monotonic(), "apps": apps, "tokens": tokens}
    return _reg


def changed() -> None:
    """An app joined, left, or a key changed, here: the router, the token check and the gateway read the table again."""
    global _reg
    _reg = {}
    if _gw is not None:
        _gw.dirty = True


def digest(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


_spent: dict[str, tuple[float, float]] = {}  # app -> (requests it may still make at once, when that was counted)
_spent_lock = threading.Lock()


def spend(app_: str) -> None:
    """One request from an app's allowance (RATE a second, BURST at once); past it, 429: one busy app cannot crowd out the rest."""
    with _spent_lock:
        t = time.monotonic()
        left, at = _spent.get(app_, (BURST, t))
        left = min(BURST, left + (t - at) * RATE)
        if left < 1:
            raise HTTPException(429, f"{app_} asks too fast: at most {RATE:g} requests a second", headers={"Retry-After": "1"})
        _spent[app_] = (left - 1, t)


# shortcut: the live feed is kept in this process's memory, for one process; move it to the database when the exchange runs as several.
EVENTS: collections.deque[dict[str, Any]] = collections.deque(maxlen=50_000)  # minutes of history at hundreds of messages a second
_n = itertools.count(int(time.time() * 1000))  # larger after a restart, so a page that reconnects misses nothing new


def emit(type_: str, uid: str, parent: str, src: str, dst: str, kind: str, status: str, error: str = "") -> None:
    """One line of the live feed: a message or a tool call, as it changes."""
    EVENTS.append({"n": next(_n), "type": type_, "uid": uid, "parent": parent, "src": src, "dst": dst, "kind": kind,
                   "status": status, "error": error, "at": now()})


def bearer(request: Request) -> str:
    return request.headers.get("authorization", "").removeprefix("Bearer ").strip() or request.query_params.get("token", "")  # a page's event stream cannot set a header


def app_of(token: str) -> str | None:
    """The app whose own token this is: the value of the env var it named as caller_token_env. A token two apps share is no
    app's: refused."""
    if not token:
        return None
    names = registry()["tokens"].get(digest(token), [])  # by its hash: no table read, no compare that times the token
    if len(names) > 1:
        raise HTTPException(401, f"apps {', '.join(names)} share one token: give each its own")
    return names[0] if names else None


def local(request: Request) -> bool:
    try:
        ip = ipaddress.ip_address(request.client.host if request.client else "")
    except ValueError:
        return False
    return ip.is_loopback or bool(getattr(ip, "ipv4_mapped", None) and ip.ipv4_mapped.is_loopback)


def caller(request: Request) -> str | None:
    """Who asks. An app showing its own token is that app, acts only as itself, and spends its allowance (see spend). COMM_TOKEN
    is the operator (None), who may act for any app; while it is unset (this laptop), anyone on this machine is, and no one
    else. Anything else: 401."""
    got = bearer(request)
    if me := app_of(got):
        spend(me)
        return me
    token = os.environ.get("COMM_TOKEN", "")
    if token and not hmac.compare_digest(got.encode(), token.encode()):
        raise HTTPException(401, "exchange token missing or wrong")
    if not token and not local(request):
        raise HTTPException(401, "this exchange has no COMM_TOKEN, so it answers this machine only: set COMM_TOKEN to reach it from another")
    return None


def operator(me: str | None = Depends(caller)) -> None:
    """The operator only: an app's own token does not change the registry or the keys, nor read the whole record."""
    if me:
        raise HTTPException(403, f"this is {me}'s token: only the exchange's operator may do this")


def mine(name: str, me: str | None) -> sqlite3.Connection:
    """The database, for one app's inbox: an app's token reads only its own; the operator reads any."""
    if me and name != me:
        raise HTTPException(403, f"this is {me}'s token: it reads only {me}'s inbox")
    return db()


def route(c: sqlite3.Connection, src: str, kind: str, to: str) -> list[str]:
    """Named app first; else every app that takes the kind (or "*"), never back to the sender."""
    if to:
        if not c.execute("select 1 from apps where name=?", (to,)).fetchone():
            raise HTTPException(404, f"no app {to} has joined")
        return [to]
    return [n for n, a in registry()["apps"].items() if n != src and (kind in a["kinds"] or "*" in a["kinds"])]


def held(state: Any) -> bool:
    """An app's own last word: down until a time, or down with no end, holds its queue. An end with no zone is UTC; an end that
    cannot be read holds it until the app's next app.state."""
    if not isinstance(state, dict) or not state.get("down"):
        return False
    try:
        until = datetime.fromisoformat(str(state["until"]).replace("Z", "+00:00")) if state.get("until") else None
    except ValueError:
        return True
    if until is not None and until.tzinfo is None:
        until = until.replace(tzinfo=timezone.utc)
    return until is None or until > datetime.now(timezone.utc)


_busy: set[str] = set()  # apps this exchange is posting to now
_pause: dict[str, float] = {}  # app -> when (time.monotonic) it is tried again: it did not answer, so all its queue waits


async def deliver(c: sqlite3.Connection, client: httpx.AsyncClient) -> int:
    """One pass over what is due. Each app's messages go in order, one at a time; up to SLOTS apps are posted to side by side,
    so a slow app holds up only itself. Left out: an app being posted to already (an earlier pass still at it), one that says
    it is down, and one that did not answer a moment ago (paused, all its queue with it, as long as its message waits).
    Delivered: the number posted."""
    c.execute("update messages set status='queued' where status='delivering' and next_at<=?", (now(),))
    t = time.monotonic()
    skip = ({r["name"] for r in c.execute("select name, state from apps") if held(json.loads(r["state"]))}
            | _busy | {d for d, until in _pause.items() if until > t})
    rows = c.execute("select m.*, a.deliver_url, a.token_env from messages m join apps a on a.name=m.dst where m.status='queued' "
                     "and m.next_at<=? and a.deliver_url!=''" + (f" and m.dst not in ({','.join('?' * len(skip))})" if skip else "")
                     + " order by m.seq limit 1000", (now(), *skip)).fetchall()
    queues: dict[str, list[sqlite3.Row]] = {}
    for m in rows:
        if m["dst"] in queues or len(queues) < SLOTS - len(_busy):
            queues.setdefault(m["dst"], []).append(m)
    _busy.update(queues)

    async def drain(ms: list[sqlite3.Row]) -> int:
        sent = 0
        try:
            for m in ms:
                if (got := await post(c, client, m)) is None:
                    break  # its app did not answer: the rest wait with this one
                sent += got
        finally:
            _busy.discard(ms[0]["dst"])
        return sent
    return sum(await asyncio.gather(*(drain(ms) for ms in queues.values())))


async def post(c: sqlite3.Connection, client: httpx.AsyncClient, m: sqlite3.Row) -> int | None:
    """One message to its app, claimed first so two exchanges never post it twice (a claim whose exchange died runs out after
    LEASE_S). 1: delivered (2xx). 0: not, and the app's next may go: it ended meanwhile, or it is dead (4xx other than 408/429,
    which resending cannot fix, or MAX_TRIES). None: the app did not answer; this one is tried again later, and the app is
    paused until then."""
    lease = (datetime.now(timezone.utc) + timedelta(seconds=LEASE_S)).isoformat(timespec="seconds")
    if not c.execute("update messages set status='delivering', next_at=? where seq=? and status='queued'", (lease, m["seq"])).rowcount:
        return 0  # another exchange has it, or it ended meanwhile
    key = os.environ.get(m["token_env"], "") if m["token_env"] else ""
    if m["token_env"] and not key:  # never post without the key the app expects
        code, err = 0, f"{m['token_env']} is not set: set it under Keys"
    else:
        headers = {"X-Comm-Id": m["uid"], "X-Comm-Parent": m["parent"], **({"Authorization": f"Bearer {key}"} if key else {})}
        try:
            r = await client.post(m["deliver_url"], json=json.loads(m["body"]), headers=headers)
            code, err = r.status_code, "" if r.is_success else f"HTTP {r.status_code}: {r.text[:300]}"
        except httpx.HTTPError as e:
            code, err = 0, f"{type(e).__name__}: {e}"[:300]
    tries = m["tries"] + 1
    # each update keeps status='delivering': an app that answered done while it was being posted stays done
    if not err:
        if c.execute("update messages set status='delivered', tries=?, last_error='' where seq=? and status='delivering'",
                     (tries, m["seq"])).rowcount:
            told(m, "delivered")
            return 1
        return 0
    if 400 <= code < 500 and code not in (408, 429) or tries >= MAX_TRIES:
        c.execute("update messages set tries=? where seq=?", (tries, m["seq"]))
        end(c, m, "dead", err)
        return 0
    wait = RETRY_S[min(tries, len(RETRY_S)) - 1]
    if c.execute("update messages set status='queued', tries=?, last_error=?, next_at=? where seq=? and status='delivering'",
                 (tries, err, (datetime.now(timezone.utc) + timedelta(seconds=wait)).isoformat(timespec="seconds"), m["seq"])).rowcount:
        told(m, "retry", err)
    _pause[m["dst"]] = time.monotonic() + wait
    return None


def told(m: sqlite3.Row, status: str, error: str = "") -> None:
    emit("msg", m["uid"], m["parent"], m["src"], m["dst"], m["kind"], status, error)


def deadline(body: dict[str, Any]) -> str:
    """When a step's receiver must have answered: `due` seconds from the moment it is queued; '' when it has no `due`."""
    return (datetime.now(timezone.utc) + timedelta(seconds=body["due"])).isoformat(timespec="seconds") if body.get("due") else ""


def enqueue(c: sqlite3.Connection, src: str, dst: str, kind: str, ext: str, body: dict[str, Any], parent: str = "",
            after: list[str] | None = None) -> str:
    """One message for one receiver: its uid, or '' when this sender sent this id to this receiver already."""
    uid, status = uuid.uuid4().hex, "waiting" if after else "queued"
    if not c.execute("insert or ignore into messages (src, ext_id, dst, kind, body, next_at, at, uid, parent, status, after_ids, due_at) "
                     "values (?,?,?,?,?,?,?,?,?,?,?,?)", (src, ext, dst, kind, json.dumps(body), now(), now(), uid, parent, status,
                                                          json.dumps(after) if after else "", "" if after else deadline(body))).rowcount:
        return ""
    c.executemany("insert or ignore into waits (on_uid, uid) values (?, ?)", [(a, uid) for a in after or []])
    emit("msg", uid, parent, src, dst, kind, status)
    return uid


def finish(c: sqlite3.Connection, m: sqlite3.Row, status: str, why: str = "", result: Any = None) -> bool:
    """A message's last word, kept: done or failed (its receiver said so), or dead (the exchange gave up on it). A step sent
    with `due` that dies is told to its sender, as a failed answer from the exchange. False when it had ended already."""
    if not c.execute("update messages set status=?, last_error=?, result=? where seq=? and status in ('waiting', 'queued', 'delivering', 'delivered')",
                     (status, why, json.dumps(result), m["seq"])).rowcount:
        return False
    unwait(c, m)
    told(m, status, why)
    if status == "dead" and json.loads(m["body"]).get("due") and c.execute("select 1 from apps where name=?", (m["src"],)).fetchone():
        ext = f"{m['uid']}:dead"
        enqueue(c, "exchange", m["src"], "failed", ext, {"app": "exchange", "kind": "failed", "id": ext, "text": why}, m["uid"])
    return True


def unwait(c: sqlite3.Connection, m: sqlite3.Row) -> None:
    """A message no longer waiting (let go, or ended) leaves the waits table, so it holds only what waits now."""
    if m["after_ids"]:
        c.executemany("delete from waits where on_uid=? and uid=?", [(a, m["uid"]) for a in json.loads(m["after_ids"])])


def end(c: sqlite3.Connection, m: sqlite3.Row, status: str, why: str = "", result: Any = None) -> bool:
    """finish, then wake what waits on it, all of it or none. False when it had ended already."""
    with atomic(c):
        if not finish(c, m, status, why, result):
            return False
        wake(c, m["uid"])
        return True


def expire(c: sqlite3.Connection) -> None:
    """Steps not answered done or failed within `due` seconds of being queued, dead, saying which clock ran out (not delivered,
    not read, or no answer); and messages that waited MAX_DUE_S on steps that never ended, dead too. Each tells a step's
    sender and ends what waits on it. Up to 200 of each a tick."""
    down = {r["name"] for r in c.execute("select name, state from apps") if held(json.loads(r["state"]))}
    inbox_only = {r["name"] for r in c.execute("select name from apps where deliver_url=''")}
    for m in c.execute("select * from messages where due_at!='' and due_at<=? and status in ('queued', 'delivering', 'delivered') "
                       "order by due_at limit 200", (now(),)).fetchall():
        s, to = json.loads(m["body"])["due"], m["dst"]
        end(c, m, "dead", f"no answer within {s} s" if m["status"] == "delivered"
            else f"not delivered within {s} s: {to} says it is down" if to in down
            else f"not read within {s} s: {to} has not read its inbox" if to in inbox_only
            else f"not delivered within {s} s" + (f": {m['last_error']}" if m["last_error"] else ""))
    stale = (datetime.now(timezone.utc) - timedelta(seconds=MAX_DUE_S)).isoformat(timespec="seconds")
    # a waiting message's next_at is when it was queued (its at), until it is let go: read by idx_due, status and time
    for m in c.execute("select * from messages where status='waiting' and next_at<=? limit 200", (stale,)).fetchall():
        end(c, m, "dead", f"waited {MAX_DUE_S // 86400} days on steps that never ended")


def wake(c: sqlite3.Connection, uid: str) -> None:
    """The messages waiting on `uid` (their `after`): queued, each step's result in `inputs`, once every step is done; dead,
    with the reason, once one failed or died, and that passes on to whatever waits on them, one step at a time (a list, not
    recursion, so a long chain ends whole)."""
    todo = [uid]
    while todo:
        for m in c.execute("select m.* from waits w join messages m on m.uid=w.uid where w.on_uid=? and m.status='waiting'",
                           (todo.pop(),)).fetchall():
            ids = json.loads(m["after_ids"])
            steps = c.execute(f"select uid, status, result, last_error from messages where uid in ({','.join('?' * len(ids))})", ids).fetchall()
            if bad := next((s for s in steps if s["status"] in ("failed", "dead")), None):
                why = f"waited on {bad['uid']}, which {'failed' if bad['status'] == 'failed' else 'died'}: {bad['last_error']}"[:500]
                if finish(c, m, "dead", why):
                    todo.append(m["uid"])
            elif len(steps) == len(set(ids)) and all(s["status"] == "done" for s in steps):
                body = {**json.loads(m["body"]), "inputs": {s["uid"]: json.loads(s["result"] or "null") for s in steps}}
                if c.execute("update messages set status='queued', body=?, next_at=?, due_at=? where seq=? and status='waiting'",
                             (json.dumps(body), now(), deadline(body), m["seq"])).rowcount:
                    unwait(c, m)
                    told(m, "queued")


def prune(c: sqlite3.Connection) -> None:
    """With COMM_KEEP_DAYS set: messages past waiting and delivery, and calls, older than that many days are deleted, up to 1000
    of each a tick, oldest first. Unset (as on this laptop), everything is kept. Seq order is time order, so each look stops
    at the first row young enough to keep."""
    days = float(os.environ.get("COMM_KEEP_DAYS") or 0)
    if days <= 0:
        return
    before = (datetime.now(timezone.utc) - timedelta(days=days)).isoformat(timespec="seconds")
    c.execute("delete from messages where seq in (select seq from messages where seq < coalesce((select seq from messages "
              "where at>=? order by seq limit 1), 9e18) and status in ('delivered', 'done', 'failed', 'dead') "
              "and uid not in (select on_uid from waits) order by seq limit 1000)", (before,))  # a step something still waits on stays
    c.execute("delete from calls where seq in (select seq from calls where seq < coalesce((select seq from calls "
              "where at>=datetime('now', ?) order by seq limit 1), 9e18) order by seq limit 1000)", (f"-{days} days",))


async def _pump() -> None:
    c = db()
    async with httpx.AsyncClient(timeout=15) as client:
        passes: set[asyncio.Task] = set()

        async def one() -> None:
            try:
                await deliver(c, client)
            except Exception as e:  # the queue is on disk: the next tick tries again
                print(f"[exchange] deliver: {e}")
        while True:
            try:
                expire(c)
                prune(c)
            except Exception as e:  # noqa: BLE001
                print(f"[exchange] expire: {e}")
            p = asyncio.create_task(one())  # not waited on: an app slow to answer holds up only itself (see deliver)
            passes.add(p)
            p.add_done_callback(passes.discard)
            await asyncio.sleep(TICK_S)


TRANSPORT: httpx.AsyncBaseTransport | None = None  # tests put a mock here
_gw: Gateway | None = None


def gateway() -> Gateway:
    global _gw
    if _gw is None:
        _gw = Gateway(db, httpx.AsyncClient(timeout=120, transport=TRANSPORT), emit)
    return _gw


def who(request: Request) -> str:
    """The app calling /mcp, known by its own token, which spends its allowance (see spend)."""
    if me := app_of(bearer(request)):
        spend(me)
        return me
    raise HTTPException(401, "no app joined with this token")


@asynccontextmanager
async def lifespan(_: FastAPI):
    migrate(db())
    pump = asyncio.create_task(_pump())
    yield
    pump.cancel()
    global _gw
    if _gw is not None:
        await _gw.client.aclose()
        _gw = None


app = FastAPI(title="Comm_Chan exchange", lifespan=lifespan)


class Capped:
    """A request body past MAX_REQUEST bytes is refused (413) as soon as it is seen to be: by its Content-Length before a byte
    is read, or, sent without one, once that many have come. Never parsed, never held whole."""

    def __init__(self, app_: Any) -> None:
        self.app = app_

    async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        too_big = JSONResponse({"detail": f"a request is at most {MAX_REQUEST} bytes"}, 413)
        length = dict(scope["headers"]).get(b"content-length", b"")
        if length.isdigit() and int(length) > MAX_REQUEST:
            return await too_big(scope, receive, send)
        seen = 0

        async def counted() -> dict[str, Any]:
            nonlocal seen
            m = await receive()
            seen += len(m.get("body") or b"")
            if seen > MAX_REQUEST:
                raise HTTPException(413, f"a request is at most {MAX_REQUEST} bytes")
            return m
        await self.app(scope, counted, send)


app.add_middleware(Capped)


@app.post("/apps")
def join(body: dict[str, Any], _=Depends(operator)) -> dict[str, Any]:
    """{"name", "deliver_url"?, "token_env"?, "kinds": [...], "mcp_url"?, "mcp_token_env"?, "mcp_header"?, "caller_token_env"?, "grants"?: [...]}.
    mcp_header: the header the app's MCP server reads its key from, when it is not Authorization (the key then goes bare).
    Every *_env names an env var of the exchange; no token comes here. token_env: sent on deliveries; mcp_token_env: sent to the
    app's MCP server; caller_token_env: the token this app shows when it calls the exchange. Each is one app's own. grants: the
    tools it may call, as patterns ("sales.find_*", "*"); none by default. about: what the app is for, one line, shown to
    agents when they look for what they can use. A name is letters, digits, _ and -, and reads as no other app's in a script;
    "exchange" and "composio" are the exchange's own. Joining again updates the entry and keeps its queue."""
    name = str(body.get("name") or "").strip()
    if not APP_NAME.fullmatch(name) or name in RESERVED:
        raise HTTPException(400, "an app's name is letters, digits, _ and - (and not exchange or composio)")
    if not all(isinstance(body.get(k, []), list) for k in ("kinds", "grants")):
        raise HTTPException(400, "kinds and grants are lists")
    f = {k: str(body.get(k) or "").strip() for k in ("deliver_url", "token_env", "mcp_url", "mcp_token_env", "caller_token_env", "mcp_header")}
    about = " ".join(str(body.get("about") or "").split())[:300]  # one line
    if f["mcp_header"] and not re.fullmatch(r"[A-Za-z0-9-]{1,64}", f["mcp_header"]):
        raise HTTPException(400, "mcp_header takes a header name, like X-API-Key")
    for k in ("token_env", "mcp_token_env", "caller_token_env"):  # a name, never the token itself: it would show on the page
        if f[k] and not ENV_NAME.fullmatch(f[k]):
            raise HTTPException(400, f"{k} takes an env name in CAPITALS_AND_DIGITS, not a token")
    c = db()
    with atomic(c):  # the checks and the write as one: two joins at once cannot both pass them
        if other := next((r["name"] for r in c.execute("select name from apps where name!=?", (name,)) if ident(r["name"]) == ident(name)), None):
            raise HTTPException(400, f"{name} reads as {ident(name)} in a script, as {other} does: give it another name")
        for k, what in (("mcp_token_env", "MCP token"), ("caller_token_env", "own token")):
            if f[k] and (other := c.execute(f"select name from apps where {k}=? and name!=?", (f[k], name)).fetchone()):
                raise HTTPException(400, f"{f[k]} already holds {other['name']}'s {what}; give {name} its own name")
        c.execute("insert into apps (name, deliver_url, token_env, kinds, joined_at, mcp_url, mcp_token_env, caller_token_env, grants, mcp_header, about) "
                  "values (?,?,?,?,?,?,?,?,?,?,?) on conflict(name) do update set deliver_url=excluded.deliver_url, token_env=excluded.token_env, "
                  "kinds=excluded.kinds, mcp_url=excluded.mcp_url, mcp_token_env=excluded.mcp_token_env, "
                  "caller_token_env=excluded.caller_token_env, grants=excluded.grants, mcp_header=excluded.mcp_header, about=excluded.about",
                  (name, f["deliver_url"], f["token_env"], json.dumps(body.get("kinds", [])), now(), f["mcp_url"], f["mcp_token_env"],
                   f["caller_token_env"], json.dumps(body.get("grants", [])), f["mcp_header"], about))
    changed()
    return {"ok": True, "name": name}


@app.get("/apps")
def directory(_=Depends(operator)) -> list[dict[str, Any]]:
    """Who has joined, what each takes, its last state and its queue."""
    c = db()
    q = {(r["dst"], r["status"]): r["n"] for r in c.execute("select dst, status, count(*) n from messages group by 1, 2")}
    return [{"name": r["name"], "deliver_url": r["deliver_url"], "kinds": json.loads(r["kinds"]), "state": json.loads(r["state"]),
             "mcp_url": r["mcp_url"], "grants": json.loads(r["grants"]), "about": r["about"],
             **{k: r[k] for k in ("token_env", "mcp_token_env", "caller_token_env", "mcp_header")},  # names, never values: the page's Edit form sends them back
             "queue": {s: q.get((r["name"], s), 0) for s in ("waiting", "queued", "delivered", "done", "failed", "dead")}}
            for r in c.execute("select * from apps order by name")]


@app.delete("/apps/{name}")
def leave(name: str, _=Depends(operator)) -> dict[str, Any]:
    """An app leaves: its entry goes, and what was still queued for it is dead, with that reason."""
    c = db()
    with atomic(c):
        if not c.execute("delete from apps where name=?", (name,)).rowcount:
            raise HTTPException(404, f"no app {name} has joined")
        left = c.execute("select * from messages where dst=? and status in ('queued', 'waiting')", (name,)).fetchall()
        for m in left:
            end(c, m, "dead", "the app left the exchange")
    changed()
    return {"ok": True, "dropped": len(left)}


@app.get("/status")
async def status(_=Depends(operator)) -> dict[str, Any]:
    """Each MCP app as the gateway sees it now (joined again if its address or token changed), and which named env vars are set."""
    g = gateway()
    await g.refresh()
    names = {r[k] for r in db().execute("select * from apps") for k in ("token_env", "mcp_token_env", "caller_token_env") if r[k]}
    return {"apps": {n: {"tools": sorted(u.tools), "error": u.error}
                     for n, u in g.apps.items()},
            "secrets": {n: bool(os.environ.get(n)) for n in sorted(names | {"COMM_TOKEN", "COMPOSIO_API_KEY"})}}



async def _composio() -> Any:
    g = gateway()
    await g.refresh()
    if not g.composio:
        raise HTTPException(409, "Composio is off: set COMPOSIO_API_KEY under Tokens")
    return g.composio


@app.get("/composio/apps")
async def composio_apps(_=Depends(operator)) -> dict[str, Any]:
    """The apps signed in through Composio, and how many tools are live from them."""
    s = await _composio()
    try:
        return {"apps": await s.apps(), "tools": sorted(s.tools)}
    except Exception as e:  # noqa: BLE001
        raise HTTPException(502, f"Composio: {e}"[:300]) from None


@app.get("/composio/catalog")
async def composio_catalog(_=Depends(operator)) -> dict[str, Any]:
    s = await _composio()
    try:
        return {"apps": await s.catalog()}
    except Exception as e:  # noqa: BLE001
        raise HTTPException(502, f"Composio: {e}"[:300]) from None


@app.post("/composio/apps")
async def composio_sign_in(body: dict[str, Any], request: Request, _=Depends(operator)) -> dict[str, str]:
    """{"app": "gmail"}: where to sign in; Composio comes back to /composio/callback."""
    app_ = str(body.get("app") or "")
    if not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,40}", app_):
        raise HTTPException(400, "an app slug, like gmail")
    try:
        return {"redirect": await (await _composio()).sign_in(app_, str(request.url_for("composio_callback")))}
    except ValueError as e:
        raise HTTPException(400, str(e)) from None
    except Exception as e:  # noqa: BLE001
        raise HTTPException(502, f"Composio: {e}"[:300]) from None


@app.post("/composio/apps/key")
async def composio_key(body: dict[str, Any], _=Depends(operator)) -> dict[str, int]:
    """{"app", "key"}: an app that signs in with its own API key; the key goes to Composio and is not kept here."""
    app_, key = str(body.get("app") or ""), str(body.get("key") or "").strip()
    if not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,40}", app_) or not 8 <= len(key) <= 500:
        raise HTTPException(400, "an app slug and its key")
    s = await _composio()
    try:
        await s.sign_in_with_key(app_, key)
    except Exception as e:  # noqa: BLE001 - Composio's reason, never the key
        raise HTTPException(400, f"Composio refused it: {e}"[:300].replace(key, "…")) from None
    return {"tools": len(s.tools)}


@app.delete("/composio/apps/{app_name}")
async def composio_sign_out(app_name: str, _=Depends(operator)) -> dict[str, int]:
    return {"removed": await (await _composio()).sign_out(app_name)}


@app.get("/composio/callback", name="composio_callback", include_in_schema=False)
async def composio_callback() -> Response:
    """Back from a sign-in (the browser, no token): the tools read again, then the page."""
    s = await _composio()
    try:
        await s.connect()
    except Exception as e:  # noqa: BLE001
        return HTMLResponse(f"<p style='font:16px system-ui;margin:40px'>Composio could not be read: {html.escape(str(e))} <a href='/'>Back</a></p>")
    return RedirectResponse("/#composio", 303)


_env_lock = threading.Lock()


@app.put("/secrets/{name}")
def secret(name: str, body: dict[str, Any], _=Depends(operator)) -> dict[str, Any]:
    """Set one token: kept in this process and in the exchange's .env (git-ignored, mode 600). Never read back."""
    value = str(body.get("value") or "").strip()
    if not ENV_NAME.fullmatch(name) or not value or "\n" in value:
        raise HTTPException(400, "a name in CAPITALS_AND_DIGITS and a one-line value")
    path = pathlib.Path(os.environ.get("COMM_ENV", ".env"))
    with _env_lock:  # two keys set at once: both kept
        lines = [l for l in (path.read_text().splitlines() if path.exists() else []) if not l.startswith(f"{name}=")]
        path.write_text("\n".join([*lines, f"{name}={value}"]) + "\n")
        path.chmod(0o600)
    os.environ[name] = value
    changed()  # an app's own token, or its MCP server's key, may be this one
    return {"ok": True, "name": name}


@app.get("/", include_in_schema=False)
def page() -> FileResponse:
    return FileResponse(pathlib.Path(__file__).parent / "ui.html")


@app.post("/send")
def send(body: dict[str, Any], me: str | None = Depends(caller)) -> dict[str, Any]:
    """{"app", "kind", "id", "to"?, "title"?, "text"?, "data"?, "agenda_id"?}: the shape Hands' /notifications takes.
    An app showing its own token sends only as itself (`app` may be left out); the operator may send as any app.
    `id` is the sender's own key: the same id sent twice is queued once per receiver (`deduped` names those). Each queued
    message gets its own uid, returned in `ids` by receiver and sent to the receiver as X-Comm-Id; `parent` is the uid of the
    message or run this one answers, kept beside it and sent as X-Comm-Parent. `after`: the uids it waits on (see wake);
    `due`: the seconds its receiver has to answer once it is queued (see expire). An answer, kind done or failed, ends its
    parent with its data as the result: only the app the parent went to may send it, and it goes back to the parent's sender
    unless it names a `to`. An answer to a step the exchange gave up on is kept and passed on, marked late; the step stays
    dead. An app.state's data, an object, also sets the sender's state. Past MAX_BODY characters a message is refused."""
    src, kind, ext = (str(body.get(k) or "").strip() for k in ("app", "kind", "id"))
    src = src or me or ""
    if me and src != me:
        raise HTTPException(403, f"this is {me}'s token: it sends only as {me}")
    if not (src and kind and ext):
        raise HTTPException(400, "a message needs app, kind and id")
    parent, after, due, c = str(body.get("parent") or "").strip(), body.get("after") or [], body.get("due"), db()
    if not isinstance(after, list) or not all(isinstance(u, str) for u in after):
        raise HTTPException(400, "after is a list of message uids")
    if after and (missing := set(after) - {r["uid"] for r in c.execute(f"select uid from messages where uid in ({','.join('?' * len(after))})", after)}):
        raise HTTPException(400, f"after names no message: {sorted(missing)[:3]}")
    if due is not None and (isinstance(due, bool) or not isinstance(due, (int, float)) or not 0 < due <= MAX_DUE_S):
        raise HTTPException(400, f"due is the seconds its receiver has to answer, more than 0 and up to {MAX_DUE_S}")
    if parent and not c.execute("select 1 from messages where uid=? union all select 1 from calls where uid=?", (parent, parent)).fetchone():
        raise HTTPException(400, f"parent names no message or run: {parent}")
    if kind == "app.state" and not isinstance(body.get("data") or {}, dict):
        raise HTTPException(400, 'an app.state\'s data is an object, like {"down": true, "until": "2026-12-02T09:00:00Z"}')
    msg = {k: v for k, v in body.items() if k not in ("to", "parent", "after")}
    if len(json.dumps(msg, default=str)) > MAX_BODY:
        raise HTTPException(413, f"a message is at most {MAX_BODY} characters as JSON")
    with atomic(c):  # all of it or none: an answer never ends its step without going on, a fan-out never stops halfway
        ends = c.execute("select * from messages where uid=?", (parent,)).fetchone() if kind in ("done", "failed") else None
        if kind in ("done", "failed") and (not ends or ends["dst"] != src):
            raise HTTPException(400, f"a {kind} reply names as parent a message that went to {src}")
        late = bool(ends) and ends["status"] == "dead"  # the exchange gave up on it, not its receiver
        if ends and (ends["status"] == kind or late and "answered late" in ends["last_error"]):
            return {"ok": True, "to": [], "queued": 0, "ids": {}}  # this answer is in already
        if ends and not late and ends["status"] not in ("queued", "delivering", "delivered"):
            raise HTTPException(409, f"{parent} is {ends['status']}" + (f": {ends['last_error']}" if ends["last_error"] else ""))
        if kind == "app.state":  # the router reads it too: an app that says it is down is not delivered to
            c.execute("update apps set state=? where name=?", (json.dumps(body.get("data") or {}), src))
        named = str(body.get("to") or "").strip()
        if ends and not named:  # an answer goes back to whoever sent what it answers
            to = [ends["src"]] if c.execute("select 1 from apps where name=?", (ends["src"],)).fetchone() else []
        else:
            to = route(c, src, kind, named)
        if late:  # kept on the step, and passed on marked late; the step and what waited on it stay dead
            c.execute("update messages set result=?, last_error=? where seq=?",
                      (json.dumps(body.get("data")), f"{ends['last_error']}; answered late: {kind}"[:500], ends["seq"]))
            msg["late"] = True
        elif ends and not end(c, ends, kind, "" if kind == "done" else str(body.get("text") or "failed")[:500], body.get("data")):
            raise HTTPException(409, f"{parent} ended another way just now")
        ids = {d: uid for d in to if (uid := enqueue(c, src, d, kind, ext, msg, parent, after))}
        for u in after:  # a step that has already ended settles this one now
            wake(c, u)
        out: dict[str, Any] = {"ok": True, "to": to, "queued": len(ids), "ids": ids}
        if deduped := [d for d in to if d not in ids]:
            out["deduped"] = deduped
            was = c.execute("select body from messages where src=? and ext_id=? and dst=?", (src, ext, deduped[0])).fetchone()
            if was and {k: v for k, v in json.loads(was["body"]).items() if k != "inputs"} != msg:
                out["note"] = f"id {ext} was sent before with other content, so this was not sent: give a new message a new id"
    if late:
        out["late"] = True
    if ends and not to:
        out["note"] = f"{ends['src']} is not on the exchange: the answer is kept on {parent}, and no one is told"
    elif not to:
        out["note"] = f"no other app takes {kind}, so no one was sent it: name an app in `to`, or use a kind one takes"
    return out


def box(name: str, limit: int, me: str | None) -> list[dict[str, Any]]:
    """An app's queued messages, oldest first. An app with a webhook takes its messages there, and not here too: that would
    deliver each twice."""
    c = mine(name, me)
    if (r := c.execute("select deliver_url from apps where name=?", (name,)).fetchone()) and r["deliver_url"]:
        raise HTTPException(409, f"{name} takes its messages at its webhook, not from an inbox")
    return [{"seq": r["seq"], **json.loads(r["body"]), "uid": r["uid"], "parent": r["parent"]} for r in c.execute(
        "select seq, body, uid, parent from messages where dst=? and status='queued' order by seq limit ?", (name, max(1, min(limit, 500))))]


async def waited(name: str, limit: int, me: str | None, wait: Any) -> list[dict[str, Any]]:
    """box, and when it is empty, looked at again each second for up to `wait` seconds (30 at most) until a message comes."""
    until = time.monotonic() + min(max(float(wait or 0), 0.0), 30.0)
    while not (got := box(name, limit, me)) and time.monotonic() < until:
        await asyncio.sleep(1)
    return got


@app.get("/inbox/{name}")
async def inbox(name: str, limit: int = 50, wait: float = 0, me: str | None = Depends(caller)) -> list[dict[str, Any]]:
    """For an app with no address (one that only speaks MCP, or sits behind a firewall): its queued messages, oldest first.
    wait: when there are none, up to that many seconds (30 at most) for one to come, rather than asking again and again."""
    return await waited(name, limit, me, wait)


@app.post("/inbox/{name}/ack")
def ack(name: str, body: dict[str, Any], me: str | None = Depends(caller)) -> dict[str, Any]:
    """{"seqs": [...]}: those messages are delivered."""
    c = mine(name, me)
    try:
        seqs = [int(s) for s in body.get("seqs") or []]
    except (TypeError, ValueError):
        raise HTTPException(400, "seqs is a list of numbers") from None
    rows = c.execute(f"select * from messages where dst=? and status='queued' and seq in ({','.join('?' * len(seqs))})", (name, *seqs)).fetchall() if seqs else []
    acked = 0
    for m in rows:
        if c.execute("update messages set status='delivered' where seq=? and status='queued'", (m["seq"],)).rowcount:
            acked += 1
            told(m, "delivered")
    return {"ok": True, "acked": acked}


@app.get("/messages")
def messages(status: str = "", dst: str = "", limit: int = 100, _=Depends(operator)) -> list[dict[str, Any]]:
    """The record: newest first, filtered by status and receiver."""
    return newest("select seq, src, ext_id, dst, kind, status, tries, last_error, at, next_at, uid, parent from messages",
                  {"status=?": status, "dst=?": dst}, limit)


@app.get("/calls")
def calls(by: str = "", to: str = "", errors: bool = False, limit: int = 100, _=Depends(operator)) -> list[dict[str, Any]]:
    """Every tool call made through /mcp, newest first: who called (by) which app (to), how long it took, what failed."""
    return newest("select * from calls", {"caller=?": by, "app=?": to, "error!=''": errors}, limit)


def newest(select: str, filters: dict[str, Any], limit: int) -> list[dict[str, Any]]:
    """The newest rows, with only the filters given in the query, so the database reads them by an index."""
    on = {k: v for k, v in filters.items() if v}
    return [dict(r) for r in db().execute(select + (" where " + " and ".join(on) if on else "") + " order by seq desc limit ?",
                                          (*[v for k, v in on.items() if "?" in k], max(1, min(limit, 1000))))]


@app.get("/events")
async def events(request: Request, _=Depends(operator)) -> StreamingResponse:
    """The live feed (server-sent events): every message and tool call as it is queued, delivered, retried or fails."""
    try:
        last = int(request.headers.get("last-event-id") or (EVENTS[-1]["n"] if EVENTS else 0))
    except ValueError:  # a header it cannot read: from now on
        last = EVENTS[-1]["n"] if EVENTS else 0

    async def stream():
        nonlocal last
        quiet = 0
        yield ": connected\n\n"
        while not await request.is_disconnected():
            new = [e for e in list(EVENTS) if e["n"] > last]
            for e in new:
                last = e["n"]
                yield f"id: {last}\ndata: {json.dumps(e)}\n\n"
            quiet = 0 if new else quiet + 1
            if quiet % 60 == 59:
                yield ": ping\n\n"  # keeps a proxy from closing a quiet stream
            await asyncio.sleep(0.25)
    return StreamingResponse(stream(), media_type="text/event-stream", headers={"Cache-Control": "no-cache"})


def _rpc(id_: Any, result: Any = None, error: str = "", code: int = -32603) -> dict[str, Any]:
    return {"jsonrpc": "2.0", "id": id_, **({"error": {"code": code, "message": error}} if error else {"result": result})}


def message_tools(names: list[str], me: str) -> list[dict[str, Any]]:
    """The exchange's own two tools beside search and execute: messages to and from the other apps, the first 40 named in the
    description (every agent reads it on each turn: 500 names would be most of it)."""
    names = sorted(n for n in names if n != me)
    others = ", ".join(names[:40]) + (f" and {len(names) - 40} more" if len(names) > 40 else "") or "none yet"
    return [
        {"name": "send_message", "description": f"Send a message to another app through the exchange (apps: {others}). It is kept and "
         "delivered, retried while the app is down. `to` names the app; without `to` it reaches every app that listens to `kind`. "
         "Returns its id per receiver: an answer comes back to you (read_messages) with that id as its parent. To answer a message "
         "you read, send kind done (data: the result) or failed (text: why) with its id as parent.",
         "inputSchema": {"type": "object", "required": ["kind"], "properties": {
             "to": {"type": "string", "description": "the app it is for"},
             "id": {"type": "string", "description": "your own key for it: sent again with the same id (a retry), it is not sent twice"},
             "kind": {"type": "string", "description": "what it is, in a word or two: note, question, task, done, failed"},
             "text": {"type": "string"}, "title": {"type": "string"},
             "data": {"type": "object", "description": "anything structured"},
             "parent": {"type": "string", "description": "the id of the message this answers"},
             "after": {"type": "array", "items": {"type": "string"}, "description": "ids of messages that must be done before this one goes"},
             "due": {"type": "number", "description": "seconds the receiver has to answer once it is sent"}}}},
        {"name": "read_messages", "description": "The messages other apps sent you, oldest first, each with its id and the id it answers "
         "(parent). Reading them marks them delivered.",
         "inputSchema": {"type": "object", "properties": {"limit": {"type": "integer", "description": "at most this many (default 20)"},
                                                          "wait": {"type": "number", "description": "when there are none, seconds to wait for one (up to 30), rather than asking again"}}}},
    ]


@app.post("/mcp")
async def mcp(body: dict[str, Any], request: Request) -> Any:
    """The exchange as one MCP server (Streamable HTTP, JSON answers, no session): search and execute for every connected
    app's tools; send_message and read_messages for messages to and from the other apps, sent as the calling app."""
    name = who(request)
    method, id_ = body.get("method", ""), body.get("id")
    if id_ is None:  # a notification
        return Response(status_code=202)
    if method == "initialize":  # a newer version than ours is answered with ours: the client falls back, or says it cannot
        asked = str((body.get("params") or {}).get("protocolVersion") or "")
        return _rpc(id_, {"protocolVersion": asked if asked and asked <= PROTOCOL else PROTOCOL,
                          "capabilities": {"tools": {}}, "serverInfo": {"name": "comm-chan", "version": "0.1"},
                          "instructions": "The exchange between your company's apps. search finds any connected app's tool and "
                                          "execute runs it (search first); send_message and read_messages carry messages to and "
                                          "from the other apps."})
    if method == "ping":
        return _rpc(id_, {})
    if method == "tools/list":
        return _rpc(id_, {"tools": TOOLS + message_tools(list(registry()["apps"]), name)})
    if method != "tools/call":
        return _rpc(id_, error=f"no method {method}", code=-32601)
    p = body.get("params") or {}
    args = p.get("arguments") or {}
    try:
        if p.get("name") == "search":
            text = await gateway().search(name, str(args.get("query") or ""), page=int(args.get("page") or 1))
            emit("call", uuid.uuid4().hex, "", name, "exchange", f"search: {args.get('query') or ''}"[:80], "ok")  # shown live, not kept
            return _rpc(id_, {"content": [{"type": "text", "text": text}]})
        if p.get("name") == "execute":
            out = await gateway().execute(name, str(args.get("code") or ""), parent=str(args.get("parent") or ""))
            return _rpc(id_, {"content": [{"type": "text", "text": json.dumps(out, default=str)}], "structuredContent": out,
                              "isError": "error" in out})
        if p.get("name") == "send_message":
            msg = {k: args[k] for k in ("to", "kind", "text", "title", "data", "parent", "after", "due") if args.get(k) not in (None, "")}
            # a thread: its transaction may wait for the write lock, and the pump must not wait with it
            out = await asyncio.to_thread(send, {**msg, "app": name, "id": str(args.get("id") or uuid.uuid4().hex)}, name)
            return _rpc(id_, {"content": [{"type": "text", "text": json.dumps(out)}], "structuredContent": out})
        if p.get("name") == "read_messages":
            got = await waited(name, max(1, min(int(args.get("limit") or 20), 100)), name, args.get("wait"))
            await asyncio.to_thread(ack, name, {"seqs": [m["seq"] for m in got]}, name)
            return _rpc(id_, {"content": [{"type": "text", "text": json.dumps(got, default=str)}], "structuredContent": {"messages": got}})
        return _rpc(id_, error=f"no tool {p.get('name')}", code=-32602)
    except ValueError as e:  # a script refused before it ran
        return _rpc(id_, {"content": [{"type": "text", "text": f"refused: {e}"}], "isError": True})
    except HTTPException as e:  # a message the exchange would not take: no such app, a bad answer
        return _rpc(id_, {"content": [{"type": "text", "text": f"refused: {e.detail}"}], "isError": True})
    except Exception as e:  # noqa: BLE001 - any other failure is the caller's to read, not a 500
        return _rpc(id_, {"content": [{"type": "text", "text": f"failed: {type(e).__name__}: {e}"[:500]}], "isError": True})
