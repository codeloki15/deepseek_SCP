"""Code mode at the exchange (Cloudflare's "search and execute", 2026): every app's MCP tools behind two tools.

The gateway joins each app's MCP server (an app that joined the exchange with an mcp_url). A caller sees two tools:
search(query), the signatures of the tools it may use that match, and execute(code), a Python script whose
`api.<app>.<tool>(**args)` calls come back here, pass the caller's grants, and go to the app. One script can make many calls
in one model round. Every call is written to the exchange's record with its caller.

The script runs in a child process with no environment, no network (macOS sandbox) and a short import list, the way
Hands' runner does (hands/runner.py); every call leaves it only through the pipe.
"""
from __future__ import annotations

import ast
import asyncio
import collections
import fnmatch
import functools
import json
import math
import os
import platform
import re
import shutil
import sqlite3
import sys
import tempfile
import time
import uuid
from typing import Any, Callable

import httpx

PROTOCOL = "2025-06-18"
CONNECT_S = 15
RELIST_S = 60  # an app's tool list is read again this often: tools it adds, drops or changes show without a restart
SYNC_S = 1.0  # the apps table is read again at most this often, and at once after a join, a leave or a key set here
PAGES = 50  # of one tools/list
SHORT = 15  # more tools than this in one answer come back without their arguments: names first, details when asked
RUNS, RUNS_EACH = 32, 4  # scripts running at once, in all (the rest wait their turn) and for one caller (past it, refused)
ALLOWED_IMPORTS = {"json", "re", "datetime", "math", "collections", "itertools", "statistics", "api"}
FORBIDDEN = {"open", "exec", "eval", "compile", "__import__", "globals", "locals", "vars", "getattr", "setattr", "delattr",
             "breakpoint", "input", "memoryview", "__builtins__"}
# attributes that reach frames, code or loaded modules, past which lie open() and import (a generator's gi_frame.f_builtins
# was one way out), and texts naming a __dunder__, which format() and [] read through: refused before a script runs. A
# speed bump only: the wall is the sandbox (see sandbox).
HIDDEN = {"gi_frame", "gi_code", "cr_frame", "cr_code", "ag_frame", "ag_code", "f_globals", "f_builtins", "f_locals", "f_back",
          "f_code", "tb_frame", "tb_next", "modules", "builtins", "sys", "os", "subprocess"}
DUNDER = re.compile(r"__\w+__")
MAX_CALLS = 100  # tool calls one run may make
PIPE_LIMIT = 16 * 1024 * 1024  # bytes in one line between a script and the exchange: a call with its arguments, or a result

STUB = '''import json, sys
_out = None
def _call(app, tool, args):
    _out.write(json.dumps({"call": [app, tool, args]}) + "\\n"); _out.flush()
    msg = json.loads(sys.stdin.readline() or '{"error": "the gateway closed the pipe"}')
    if "error" in msg:
        raise RuntimeError(msg["error"])
    return msg["result"]
class _App:
    def __init__(self, name): self._name = name
    def __getattr__(self, tool): return lambda **args: _call(self._name, tool, args)
def __getattr__(name): return _App(name)
'''
WRAPPER = '''
if __name__ == "__main__":
    import json as _j, os as _o, sys as _s, traceback as _t
    _s.path.insert(0, _o.getcwd())
    import api as _api
    _api._out, _s.stdout = _s.stdout, _s.stderr
    try:
        _api._out.write(_j.dumps({"done": main(_api)}, default=str) + "\\n")
    except Exception:
        _api._out.write(_j.dumps({"fail": _t.format_exc()[-1500:]}) + "\\n")
    _api._out.flush()
'''

TOOLS = [
    {"name": "search", "description": "Find what you can use, a step at a time. An empty query lists the apps you can reach, a "
     "line each: what it is for and how many tools it has. An app's name lists its tools. Words find the apps and tools whose "
     "name or description holds every word, best match first. `app.tool` alone gives that one tool whole, with its arguments. "
     "A tool comes as api.<app>.<tool>(args)  # read or WRITE: what it does; long lists come without arguments. Search before execute.",
     "inputSchema": {"type": "object", "properties": {"query": {"type": "string"}, "page": {"type": "integer", "description":
                     "the next page of a long answer, which says when there is one"}}, "required": ["query"]},
     "annotations": {"readOnlyHint": True}},
    {"name": "execute", "description": "Run a Python script that defines main(api) and returns a JSON-able value. Call tools "
     "found by search as api.<app>.<tool>(**args); each returns the app's answer, or raises RuntimeError you may catch. "
     "Imports allowed: json, re, datetime, math, collections, itertools, statistics. No files, no network. Do several calls in "
     "one script rather than one call per execute.",
     "inputSchema": {"type": "object", "properties": {"code": {"type": "string"}, "parent": {"type": "string", "description":
                     "optional: the X-Comm-Id of the message this run answers"}}, "required": ["code"]}},
]


class ToolError(Exception):
    pass


class Upstream:
    """One app's MCP server, over Streamable HTTP (JSON or SSE answers, session id kept, renewed once when it expires)."""

    def __init__(self, name: str, url: str, token: str, client: httpx.AsyncClient, header: str = ""):
        self.name, self.url, self.client, self.token, self.header = name, url, client, token, header
        # Authorization carries "Bearer <token>"; a server that wants its key in another header (X-API-Key) gets it bare
        self.headers = {} if not token else {header: token} if header and header.lower() != "authorization" else {"Authorization": f"Bearer {token}"}
        self.version, self.listed = PROTOCOL, 0.0
        self.session_id: str | None = None
        self.tools: dict[str, dict[str, Any]] = {}
        self.error, self.about = "", ""  # about: what the server says it is for, when it joins
        self._id = 0

    async def _post(self, body: dict[str, Any], timeout: float | None = None) -> dict[str, Any] | None:
        headers = {"Content-Type": "application/json", "Accept": "application/json, text/event-stream",
                   "MCP-Protocol-Version": self.version, **self.headers}
        if self.session_id:
            headers["Mcp-Session-Id"] = self.session_id
        r = await self.client.post(self.url, json=body, headers=headers, **({"timeout": timeout} if timeout else {}))
        if sid := r.headers.get("mcp-session-id"):
            self.session_id = sid
        if r.status_code == 202 or not r.content:
            return None
        if r.status_code >= 400:
            raise ToolError(f"{self.name}: HTTP {r.status_code}: {r.text[:300]}")
        if "text/event-stream" in r.headers.get("content-type", ""):
            msgs = [json.loads(line[5:]) for line in r.text.splitlines() if line.startswith("data:") and line[5:].strip()]
            return next((m for m in msgs if m.get("id") == body.get("id")),  # the answer to this request, else the last answer of any
                        next((m for m in reversed(msgs) if "result" in m or "error" in m), None))
        return r.json()

    async def rpc(self, method: str, params: dict[str, Any] | None = None, timeout: float | None = None) -> Any:
        self._id += 1
        msg = await self._post({"jsonrpc": "2.0", "id": self._id, "method": method, "params": params or {}}, timeout)
        if msg is None:
            raise ToolError(f"{self.name}: empty answer to {method}")
        if "error" in msg:
            raise ToolError(f"{self.name}: {msg['error'].get('message', msg['error'])}")
        return {} if msg.get("result") is None else msg["result"]  # a false, 0 or [] result stays what it is

    async def connect(self) -> None:
        self.session_id, self.version = None, PROTOCOL
        res = await self.rpc("initialize", {"protocolVersion": PROTOCOL, "capabilities": {},
                                            "clientInfo": {"name": "comm-chan", "version": "0.1"}}, CONNECT_S)
        self.version = res.get("protocolVersion") or PROTOCOL  # an older server answers with its own version: speak that from here on
        self.about = " ".join(str(res.get("instructions") or (res.get("serverInfo") or {}).get("title") or "").split()).split(". ")[0][:200]
        await self._post({"jsonrpc": "2.0", "method": "notifications/initialized"}, CONNECT_S)
        await self.list()

    async def list(self) -> None:
        """Every page of tools/list (a long list comes in pages, each naming the next with nextCursor)."""
        tools, cursor = {}, None
        for _ in range(PAGES):
            res = await self.rpc("tools/list", {"cursor": cursor} if cursor else None, CONNECT_S)
            tools.update({t["name"]: t for t in res.get("tools", [])})
            if not (cursor := res.get("nextCursor")):
                break
        else:
            print(f"[exchange] {self.name}: more than {PAGES} pages of tools; the rest are not read")
        self.tools, self.error = tools, ""

    async def call(self, tool: str, args: dict[str, Any]) -> Any:
        params = {"name": tool, "arguments": args}
        try:
            res = await self.rpc("tools/call", params)
        except ToolError as e:
            if "session" not in str(e).lower() and "HTTP 404" not in str(e):
                raise
            await self.connect()  # the session expired: once more on a new one
            res = await self.rpc("tools/call", params)
        text = "".join(c.get("text", "") for c in res.get("content", []) if c.get("type") == "text")
        if res.get("isError"):
            raise ToolError(text or f"{self.name}.{tool} failed")
        v = res.get("structuredContent")
        if isinstance(v, dict) and list(v) == ["result"]:  # FastMCP wraps a return that is not an object
            v = v["result"]
        if v is None:
            v = text
        if isinstance(v, str):
            try:
                return json.loads(v)
            except ValueError:
                return v
        return v


class Composio:
    """Composio's SDK as one app, ported from Hands (hands/composio_app.py): one key, one user, and under it each of the
    user's apps (Gmail, HubSpot ...) signed in through Composio. The tools of every signed-in app are live as composio.<SLUG>."""
    name, url, token, header, PER_APP = "composio", "composio://", "", "", 60

    def __init__(self, sdk: Any, user_id: str) -> None:
        self.sdk, self.user_id = sdk, user_id
        self.tools: dict[str, dict[str, Any]] = {}
        self.error, self.session_id, self.listed = "", "sdk", 0.0
        self._catalog: list[dict[str, Any]] = []
        self.kits: dict[str, str] = {}  # each signed-in app (GMAIL) and what it is, from Composio's catalog
        self.key = ""  # the API key it was made with
        self.reads = 0  # how many times its tools were read: a sign-in or sign-out reads them outside the gateway's refresh

    async def _run(self, f: Any, *a: Any, **k: Any) -> Any:  # the SDK is synchronous
        return await asyncio.to_thread(f, *a, **k)

    async def apps(self) -> list[dict[str, str]]:
        got = await self._run(self.sdk.connected_accounts.list, user_ids=[self.user_id])
        return [{"app": c.toolkit.slug.upper() if c.toolkit else "UNKNOWN", "status": c.status, "id": c.id} for c in got.items]

    async def connect(self) -> None:
        """The tools of every app signed in now, named by Composio (GMAIL_SEND_EMAIL) and marked with their app, and what each app is."""
        on, tools = sorted({a["app"] for a in await self.apps() if a["status"] == "ACTIVE"}), {}
        for app in on:
            for t in await self._run(self.sdk.tools.get_raw_composio_tools, toolkits=[app], limit=self.PER_APP):
                tools[t.slug] = {"name": t.slug, "description": t.description or "", "inputSchema": t.input_parameters or {"type": "object"},
                                 "annotations": {"readOnlyHint": "readOnlyHint" in (getattr(t, "tags", None) or [])}, "toolkit": app}
        try:
            cat = {c["slug"].upper(): c for c in await self.catalog()}
        except Exception:  # noqa: BLE001 - the catalog only says what each app is: without it they go by name
            cat = {}
        self.kits = {app: ((cat.get(app) or {}).get("about") or (cat.get(app) or {}).get("name") or app.title()).split(". ")[0] for app in on}
        self.tools, self.error, self.reads = tools, "", self.reads + 1

    list = connect

    async def call(self, tool: str, args: dict[str, Any]) -> Any:
        r = await self._run(self.sdk.tools.execute, tool, args, user_id=self.user_id, dangerously_skip_version_check=True)
        r = r if isinstance(r, dict) else dict(r)
        if not r.get("successful", True) or r.get("error"):
            raise ToolError(f"composio.{tool}: {r.get('error') or 'failed'}"[:600])
        return r.get("data", r)

    async def sign_in(self, app: str, back: str) -> str:
        """Where the user signs in to one app (Composio's managed auth config, made once, found again after); back to `back`."""
        slug = app.strip().lower()
        try:
            cfg = (await self._run(self.sdk.auth_configs.create, slug, {"type": "use_composio_managed_auth"})).id
        except Exception:  # noqa: BLE001 - it exists already: find it
            cfgs = (await self._run(self.sdk.auth_configs.list)).items
            cfg = next((c.id for c in cfgs if (getattr(c, "toolkit_slug", "") or "").lower() == slug or slug in (getattr(c, "name", "") or "").lower()), None)
            if not cfg:
                raise ValueError(f"Composio has no sign-in for {app}: check the app's name in Composio") from None
        # link, not initiate: Composio's managed OAuth stopped taking initiate() on 3 Jul 2026 (Hands found this)
        req = await self._run(self.sdk.connected_accounts.link, self.user_id, cfg, callback_url=back)
        if not getattr(req, "redirect_url", None):
            raise ValueError(f"Composio gave no sign-in address for {app}")
        return req.redirect_url

    async def sign_in_with_key(self, app: str, key: str) -> None:
        slug = app.strip().lower()
        cfgs = (await self._run(self.sdk.auth_configs.list)).items
        cfg = next((c.id for c in cfgs if (getattr(c, "toolkit_slug", "") or "").lower() == slug), None)
        if not cfg:
            cfg = (await self._run(self.sdk.auth_configs.create, slug, {"type": "use_custom_auth", "auth_scheme": "API_KEY"})).id
        await self._run(self.sdk.connected_accounts.initiate, self.user_id, cfg, config={"auth_scheme": "API_KEY", "val": {"generic_api_key": key.strip()}})
        await self.connect()

    async def sign_out(self, app: str) -> int:
        gone = [a for a in await self.apps() if a["app"] == app.strip().upper()]
        for a in gone:
            await self._run(self.sdk.connected_accounts.delete, a["id"])
        await self.connect()
        return len(gone)

    async def catalog(self) -> list[dict[str, Any]]:
        """Every app Composio offers, read once a process: what to sign in to."""
        if not self._catalog:
            got = await self._run(self.sdk.toolkits.get)
            self._catalog = [{"slug": t.slug, "name": t.name, "logo": t.meta.logo if t.meta else "", "about": (t.meta.description or "")[:200] if t.meta else "",
                              "category": (t.meta.categories[0].name if t.meta and t.meta.categories else ""),
                              "tools": int(t.meta.tools_count or 0) if t.meta else 0,
                              "ready": bool(t.composio_managed_auth_schemes) or bool(t.no_auth),
                              "key": not t.composio_managed_auth_schemes and "API_KEY" in (t.auth_schemes or [])} for t in got]
        return self._catalog


def composio() -> Composio | None:
    """The Composio app when COMPOSIO_API_KEY is set; None: off."""
    key = os.environ.get("COMPOSIO_API_KEY", "").strip()
    if not key:
        return None
    from composio import Composio as SDK  # loaded only when used
    c = Composio(SDK(api_key=key), os.environ.get("COMPOSIO_USER_ID", "").strip() or "comm-chan")
    c.key = key
    return c


class Gateway:
    def __init__(self, db: Callable[[], sqlite3.Connection], client: httpx.AsyncClient, emit: Callable[..., None] = lambda *a: None):
        self.db, self.client, self.emit = db, client, emit
        self.apps: dict[str, Upstream | Composio] = {}  # changed in place, never rebuilt
        self.rows: dict[str, dict[str, Any]] = {}  # the apps table, as last read
        self.synced, self.dirty, self.version = 0.0, False, 0  # version: grows when what a caller may use can have changed
        self.jobs: dict[Upstream | Composio, asyncio.Task] = {}  # an app's tools being read now
        self.composio: Composio | None = None
        self._seen: dict[str, tuple[Any, Any]] = {}  # caller -> (the version it was worked out at, what it may use)
        self.running: collections.Counter[str] = collections.Counter()
        self.slots = asyncio.Semaphore(RUNS)

    def sync(self) -> dict[str, dict[str, Any]]:
        """self.rows and self.apps brought up to the apps table, in place and with no await, so a reader never sees half of it:
        an app with a new address, token or header is joined anew, one that left goes. The table is read at most every SYNC_S,
        at once when marked dirty (a join, a leave or a key, here). Composio follows its key on every call."""
        if self.dirty or time.monotonic() - self.synced >= SYNC_S:
            self.dirty, self.synced = False, time.monotonic()
            rows = {r["name"]: dict(r) for r in self.db().execute("select * from apps")}
            changed = rows != self.rows
            for name, r in rows.items():
                token = os.environ.get(r["mcp_token_env"], "") if r["mcp_token_env"] else ""
                if r["mcp_url"] and (not (u := self.apps.get(name)) or (u.url, u.token, u.header) != (r["mcp_url"], token, r["mcp_header"])):
                    self.apps[name], changed = Upstream(name, r["mcp_url"], token, self.client, r["mcp_header"]), True
            for name in [n for n in self.apps if n != Composio.name and not (rows.get(n) or {}).get("mcp_url")]:
                del self.apps[name]
                changed = True
            self.rows, self.version = rows, self.version + changed
        if (self.composio.key if self.composio else "") != os.environ.get("COMPOSIO_API_KEY", "").strip():
            self.composio = composio()  # a key set, changed or removed (from the page too): Composio on, anew, or off, no restart
            self.apps.pop(Composio.name, None)
            if self.composio:
                self.apps[Composio.name] = self.composio
            self.version += 1
        return self.rows

    async def refresh(self) -> None:
        """Ready for a reader, who never waits on another app's relisting: the table synced; each app's tools read again in the
        background once RELIST_S has passed since the last try; only an app never read yet is waited for, so the first search
        after a start or a join sees it."""
        self.sync()
        t = time.monotonic()
        for u in list(self.apps.values()):
            if u not in self.jobs and (not u.listed or t - u.listed >= RELIST_S):  # never read: due, however young the clock
                self.jobs[u] = asyncio.create_task(self._read(u))
        if first := [j for u, j in self.jobs.items() if not u.listed]:
            await asyncio.wait(first)

    async def _read(self, u: Upstream | Composio) -> None:
        """One app's tools, read again (joined anew when its session is gone). One that does not answer keeps its last tools and
        its error, and is tried again after RELIST_S."""
        was = (u.tools, u.about if isinstance(u, Upstream) else u.kits)
        try:
            try:
                await (u.list() if u.session_id else u.connect())
            except Exception:  # noqa: BLE001 - the session may be gone: once more from the start
                await u.connect()
        except Exception as e:  # noqa: BLE001 - an app that is down must not stop the others; its last tools are kept
            u.error = f"{type(e).__name__}: {e}"[:300]
        finally:
            u.listed = time.monotonic()
            self.jobs.pop(u, None)
            self.version += was != (u.tools, u.about if isinstance(u, Upstream) else u.kits)

    def grants(self, caller: str) -> list[str]:
        return json.loads((self.rows.get(caller) or {}).get("grants") or "[]")

    def find(self, app: str, tool: str) -> tuple[str, str]:
        """The real names behind what a script can write: `my-app` and `get-page` are api.my_app.get_page there."""
        app = app if app in self.apps else next((a for a in self.apps if ident(a) == app), app)
        tools = self.apps[app].tools if app in self.apps else {}
        return app, tool if tool in tools else next((t for t in tools if ident(t) == tool), tool)

    def may(self, caller: str, name: str) -> bool:
        """What the caller's grants match, never its own tools: it has them already, and through here they could loop."""
        return name.split(".", 1)[0] != caller and bool(allowed(tuple(self.grants(caller))).match(name))

    def seen(self, caller: str) -> tuple[list[tuple[str, str, list[tuple[str, dict[str, Any]]], str]], list[tuple[str, int, tuple]]]:
        """What the caller may use, worked out once and kept until an app, its tools or the caller's grants change:
        (groups, docs). groups: (name, app, its tools, what it is for); Composio comes as the apps signed in to it (gmail,
        youtube), each with its own tools; an app the caller may use nothing of is left out. docs: each of those tools as
        search reads it, (its text, the text's length in words, (app, tool, definition))."""
        stamp = (self.version, self.composio.reads if self.composio else 0)
        if (kept := self._seen.get(caller)) and kept[0] == stamp:
            return kept[1]
        ok, groups = allowed(tuple(self.grants(caller))), []
        for app, u in sorted(self.apps.items()):
            mine = [(n, t) for n, t in u.tools.items() if app != caller and ok.match(f"{app}.{n}")]
            if isinstance(u, Composio):
                groups += [(kit.lower(), app, [(n, t) for n, t in mine if t.get("toolkit") == kit], u.kits.get(kit, ""))
                           for kit in sorted({t.get("toolkit") or "" for _, t in mine})]
            elif mine:
                groups.append((app, app, mine, (self.rows.get(app) or {}).get("about") or u.about))
        docs = [(text, len(text.split()), (app, n, t)) for _, app, ts, _ in groups for n, t in ts
                for text in [f"{app}.{n} {n} {t.get('description') or ''}".lower()]]  # the name twice: a word in it counts more
        self._seen[caller] = (stamp, (groups, docs))
        return groups, docs

    def groups(self, caller: str) -> list[tuple[str, str, list[tuple[str, dict[str, Any]]], str]]:
        return self.seen(caller)[0]

    async def search(self, caller: str, query: str, page: int = 1, limit: int = 60) -> str:
        """Discovery a step at a time, each step asked for. No query: the apps the caller can reach, a line each (what it is
        for, how many of its tools it may use, or the messages it takes). An app's name: its tools. Words: the apps and tools
        whose name or description holds every word, best first (see rank), `limit` a page. `app.tool`: that tool whole. Past
        SHORT tools, no arguments."""
        await self.refresh()
        if "." in query and len(query.split()) == 1:  # one tool by name: all of it, for arguments a signature cannot show
            app, tool = self.find(*query.strip().split(".", 1))
            if app in self.apps and (t := self.apps[app].tools.get(tool)) and self.may(caller, f"{app}.{tool}"):
                return f"{signature(app, tool, t)}\n{t.get('description') or ''}\narguments: {json.dumps(t.get('inputSchema') or {})}"
        words, (groups, docs) = query.lower().split(), self.seen(caller)
        down = [f"# {app}: not reachable now ({u.error[:120]})" for app, u in sorted(self.apps.items())  # told only to a caller joined to it
                if u.error and not u.tools and any(fnmatch.fnmatchcase(app, g.split(".")[0]) for g in self.grants(caller))]
        if not words:
            agents = [f"{r['name']}: messages only" + (f", it takes {', '.join(json.loads(r['kinds']))}" if json.loads(r["kinds"]) else "")
                      + (f". {r['about']}" if r["about"] else "") + " (send_message)"
                      for _, r in sorted(self.rows.items()) if not r["mcp_url"] and r["name"] != caller]
            cards = [f"{name}: {len(ts)} tool{'s' * (len(ts) != 1)}" + (f". {about}" if about else "") for name, _, ts, about in groups]
            return "\n".join(["Search an app's name for its tools, words for what you need, or app.tool for one tool whole."]
                             + cards + agents + down)
        named = [g for g in groups if words == [g[0]]]  # an app's name asks for that app's tools, not for others that mention it
        hits, near = ([(app, n, t) for _, app, ts, _ in named for n, t in ts], False) if named else rank(words, docs)
        apps_ = [] if named else [f"# {name}: {about} (search '{name}' for its tools)" for name, _, _, about in groups
                                  if about and all(w in f"{name} {about}".lower() for w in words)]
        page = max(1, page)
        lines = [signature(app, n, t, args=len(hits) <= SHORT) for app, n, t in hits[(page - 1) * limit:page * limit]]
        more = [f"# {len(hits) - page * limit} more: search again with page {page + 1}, or add a word to narrow"] if len(hits) > page * limit else []
        short = ["# short form: search app.tool for one tool's arguments"] if len(hits) > SHORT else []
        near_ = ["# no tool holds every word; these hold the most"] if near and lines else []
        return "\n".join(apps_ + near_ + lines + more + short + down) or "no tool you may call matches"

    def record(self, caller: str, app: str, tool: str, t0: float, err: str, uid: str, parent: str) -> None:
        """One line of the record and of the live feed. Best effort: a database too busy to take it loses the line, never the
        answer it is about (raised here, a call that went through would look failed, and be made again)."""
        try:
            self.db().execute("insert into calls (at, caller, app, tool, ms, error, uid, parent) values (datetime('now'),?,?,?,?,?,?,?)",
                              (caller, app, tool, int((time.monotonic() - t0) * 1000), err, uid, parent))
        except sqlite3.Error as e:
            print(f"[exchange] the record lost {caller} -> {app}.{tool}: {e}")
        self.emit("call", uid, parent, caller, app, tool, "error" if err else "ok", err)

    async def call(self, caller: str, app: str, tool: str, args: dict[str, Any], parent: str = "") -> Any:
        app, tool = self.find(app, tool)
        name, t0, err = f"{app}.{tool}", time.monotonic(), ""
        try:
            if not self.may(caller, name):
                raise PermissionError(f"{caller} may not call {name}")
            u = self.apps.get(app)
            if not u or tool not in u.tools:
                raise LookupError(f"no tool {name}; search for it first")
            schema = u.tools[tool].get("inputSchema") or {}
            props = schema.get("properties") or {}
            # a null for an optional argument was 10 of 43 refusals, 3 to 22 Nov: dropped, unless the argument takes null
            args = {k: v for k, v in args.items() if v is not None or nullable(props.get(k) or {})}
            known, need = set(props), set(schema.get("required") or [])
            if (bad := sorted(set(args) - known)) and schema.get("additionalProperties") is not True or (miss := sorted(need - set(args))):
                raise TypeError(f"{name} takes {sorted(known)}; " + (f"unknown {bad}" if bad and schema.get("additionalProperties") is not True else f"missing {miss}"))
            return await u.call(tool, args)
        except Exception as e:
            err = f"{type(e).__name__}: {e}"[:500]
            raise
        finally:
            self.record(caller, app, tool, t0, err, uuid.uuid4().hex, parent)

    async def execute(self, caller: str, code: str, timeout: float = 120, parent: str = "") -> dict[str, Any]:
        """Run `def main(api)`: {"result", "calls"} or {"error", "calls"}, and "failed" with each call that raised, caught or not.
        Refused before it runs (ValueError): bad syntax, other imports, dangerous names and attributes, no main. It runs only
        inside the sandbox (see sandbox), unless COMM_EXECUTE_UNSANDBOXED=1 says otherwise, and makes at most MAX_CALLS calls.
        RUNS scripts run at once, the rest waiting their turn (each is a process of 20-40 MB); a caller with RUNS_EACH running
        is refused another. The run is one record (exchange.execute), kept whatever happens, with its own uid; each call it
        makes names that uid as its parent, and the run names `parent`, the message it answers, if given."""
        check(code)
        run, t0, calls, failed = uuid.uuid4().hex, time.monotonic(), [], []
        out: dict[str, Any] = {"error": "the run did not start"}
        tmp = tempfile.mkdtemp(prefix="comm-")
        self.running[caller] += 1
        try:
            box = sandbox(tmp)
            if box is None and os.environ.get("COMM_EXECUTE_UNSANDBOXED") != "1":  # no wall, no script
                out = {"error": "this exchange runs scripts only inside a sandbox, and this system has none (macOS sandbox-exec, "
                                "or bubblewrap on Linux). Set COMM_EXECUTE_UNSANDBOXED=1 to run them without one, only where a "
                                "script can reach no secret."}
                return {**out, "calls": [], "run": run}
            if self.running[caller] > RUNS_EACH:
                out = {"error": f"{caller} has {RUNS_EACH} scripts running: send this one when one of them has ended"}
                return {**out, "calls": [], "run": run}
            await self.refresh()
            prelude = "import " + ", ".join(sorted(ALLOWED_IMPORTS - {"api"})) + "\n"  # imported for it: a model often forgets one
            for f, text in (("api.py", STUB), ("script.py", prelude + code + WRAPPER)):
                with open(os.path.join(tmp, f), "w") as fh:
                    fh.write(text)
            async with self.slots:
                out = await self._run(caller, box, tmp, timeout, run, calls, failed)
            return {**out, "calls": calls, **({"failed": failed} if failed else {}), "run": run}
        finally:
            self.running[caller] -= 1
            shutil.rmtree(tmp, ignore_errors=True)
            self.record(caller, "exchange", "execute", t0, str(out.get("error") or "")[:500], run, parent)

    async def _run(self, caller: str, box: list[str] | None, tmp: str, timeout: float, run: str, calls: list[str],
                   failed: list[dict[str, str]]) -> dict[str, Any]:
        """The script's process, driven: each call it makes goes through call(); its answer, or why there is none."""
        proc = await asyncio.create_subprocess_exec(*(box or []), sys.executable, "-I", "-S", "-B", "script.py", cwd=tmp,
                                                    env={"PATH": "/usr/bin:/bin"}, stdin=asyncio.subprocess.PIPE,
                                                    stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE, limit=PIPE_LIMIT)

        async def drive() -> dict[str, Any]:
            while line := await proc.stdout.readline():
                try:
                    msg = json.loads(line)
                except ValueError:
                    continue
                if "call" not in msg:
                    return {"result": msg["done"]} if "done" in msg else {"error": str(msg.get("fail") or "an answer the exchange does not read")}
                app, tool, args = msg["call"]
                try:
                    if len(calls) >= MAX_CALLS:
                        raise RuntimeError(f"one run may make {MAX_CALLS} tool calls: do the rest in another run")
                    calls.append(f"{app}.{tool}")
                    reply = {"result": await self.call(caller, app, tool, args, parent=run)}
                except Exception as e:  # noqa: BLE001 - the script gets it as an exception it may catch
                    reply = {"error": f"{type(e).__name__}: {e}"[:1000]}
                    failed.append({"call": f"{app}.{tool}", "error": reply["error"][:300]})
                proc.stdin.write((json.dumps(reply, default=str) + "\n").encode())
                await proc.stdin.drain()
            return {"error": (await proc.stderr.read()).decode(errors="replace")[-1500:] or "the script ended without a result"}
        out: dict[str, Any] = {"error": "the run did not start"}
        try:
            out = await asyncio.wait_for(drive(), timeout)
        except asyncio.TimeoutError:
            out = {"error": f"the script ran past {timeout} s"}
        except ValueError as e:  # one line past PIPE_LIMIT
            out = {"error": f"the script sent more than {PIPE_LIMIT} bytes in one line ({e})"[:300]}
        finally:
            if proc.returncode is None and "result" in out:
                try:
                    await asyncio.wait_for(proc.wait(), 2)  # main returned: it ends on its own
                except asyncio.TimeoutError:
                    pass
            if proc.returncode is None:
                proc.kill()
            await proc.wait()
        return out


@functools.lru_cache(maxsize=4096)
def allowed(grants: tuple[str, ...]) -> re.Pattern[str]:
    """A caller's grants as one pattern, made once: a tool's name matches it when it matches any grant (fnmatch's * and ?)."""
    return re.compile("|".join(fnmatch.translate(g) for g in grants) or r"(?!)")


def rank(words: list[str], docs: list[tuple[str, int, tuple]]) -> tuple[list[tuple], bool]:
    """The tools whose text holds every word (as part of a word: "invoice" finds invoices), best first by BM25: a word few
    tools hold counts for more, and so does a word held often in a short text. When none holds every word, those that hold
    the most of them, and True."""
    words = list(dict.fromkeys(words))
    has = [[w for w in words if w in text] for text, _, _ in docs]
    if not (best := max(map(len, has), default=0)):
        return [], False
    df = {w: sum(w in h for h in has) for w in words}
    idf = {w: math.log(1 + (len(docs) - df[w] + 0.5) / (df[w] + 0.5)) for w in words}
    avg = sum(n for _, n, _ in docs) / len(docs)
    scored = sorted((-sum(idf[w] * (tf := text.count(w)) * 2.2 / (tf + 1.2 * (0.25 + 0.75 * n / avg)) for w in h), tool[0], tool[1], tool)
                    for (text, n, tool), h in zip(docs, has) if len(h) == best)
    return [s[3] for s in scored], best < len(words)


def nullable(s: dict[str, Any]) -> bool:
    """Whether an argument's schema takes null: "type": [..., "null"], or anyOf one of type null."""
    t = s.get("type")
    return "null" in (t if isinstance(t, list) else [t]) or any(isinstance(x, dict) and x.get("type") == "null" for x in s.get("anyOf") or [])


def sandbox(folder: str) -> list[str] | None:
    """The command that shuts a script in, or None where there is none. On macOS a profile that denies everything, then lets
    the script read only Python itself, the few system files it needs to start, and its own folder: no other file (not the
    exchange's .env or database), no writing, no other program, no network. On Linux, bubblewrap: a new, empty root holding
    the same, read-only, with no network and no other process in sight. Where bubblewrap cannot make one (no user
    namespaces), it says so and the script does not run."""
    if platform.system() == "Linux" and (bwrap := shutil.which("bwrap")):
        # Python's own files, not the folder they sit in: an exchange installed under /usr/local must not show its .env
        python = [sys.prefix] if sys.prefix != sys.base_prefix else []  # a virtualenv: only Python and its packages
        ro = [*python, os.path.join(sys.base_prefix, "lib"), sys.executable, os.path.realpath(sys.executable), "/lib", "/lib64", "/usr/lib",
              "/usr/lib64", "/etc/ld.so.cache", "/etc/localtime", "/usr/share/zoneinfo"]
        here = os.path.realpath(folder)
        return [bwrap, "--unshare-all", "--die-with-parent", "--new-session", "--proc", "/proc", "--dev", "/dev",
                *[a for p in dict.fromkeys(ro) for a in ("--ro-bind-try", p, p)], "--ro-bind", here, here, "--chdir", here]
    if platform.system() != "Darwin" or not shutil.which("sandbox-exec"):
        return None
    q = json.dumps  # the profile quotes its strings as JSON does
    under = [sys.prefix, sys.base_prefix, os.path.realpath(folder), "/usr/lib", "/System", "/private/var/db/dyld",
             "/private/var/db/timezone", "/usr/share/zoneinfo"]
    exact = ["/", "/dev/urandom", "/dev/null", "/private/etc/localtime"]  # "/": Python lists it as it starts
    return ["sandbox-exec", "-p", "(version 1)(deny default)(allow file-read-metadata)(allow sysctl-read)"
            f"(allow process-exec (literal {q(sys.executable)}) (literal {q(os.path.realpath(sys.executable))}))"
            "(allow file-read* " + " ".join([f"(subpath {q(p)})" for p in under] + [f"(literal {q(p)})" for p in exact]) + ")"]


def ident(name: str) -> str:
    """A name as Python can write it after `api.`: other characters become `_`."""
    s = re.sub(r"\W", "_", name)
    return "_" + s if s[:1].isdigit() else s


def signature(app: str, name: str, t: dict[str, Any], args: bool = True) -> str:
    schema = t.get("inputSchema") or {}
    req = set(schema.get("required") or [])
    kinds = {"string": "str", "integer": "int", "number": "float", "boolean": "bool", "array": "list", "object": "dict"}
    def kind(s: dict[str, Any]) -> str:  # "type" may be a list (["string", "null"]) or absent behind anyOf
        ts = s.get("type") if isinstance(s.get("type"), list) else [s.get("type")] if s.get("type") else [x.get("type") for x in s.get("anyOf") or []]
        named = [kinds[x] for x in ts if isinstance(x, str) and x in kinds]
        return " | ".join(dict.fromkeys(named)) or "Any"
    params = ", ".join(f"{p}: {kind(s)}" + ("" if p in req else " = None")
                       for p, s in (schema.get("properties") or {}).items()) if args else "…"
    ro = ((t.get("annotations") or {}).get("readOnlyHint"))
    return f"api.{ident(app)}.{ident(name)}({params})  # {'read' if ro else 'WRITE'}: {(t.get('description') or '').split('. ')[0][:200]}"


def check(code: str) -> None:
    try:
        tree, main = ast.parse(code), False
    except SyntaxError as e:
        raise ValueError(f"the script does not parse: {e.msg} (line {e.lineno})") from None
    for n in ast.walk(tree):
        if isinstance(n, (ast.Import, ast.ImportFrom)):
            mods = [a.name for a in n.names] if isinstance(n, ast.Import) else [n.module or ""]
            if bad := [m for m in mods if m.split(".")[0] not in ALLOWED_IMPORTS]:
                raise ValueError(f"import of {bad[0]} is not allowed")
        elif isinstance(n, ast.Name) and n.id in FORBIDDEN:
            raise ValueError(f"{n.id} is not allowed")
        elif isinstance(n, ast.Attribute) and (n.attr in HIDDEN or n.attr.startswith("_") and not n.attr[1:2].isdigit()):  # _1x: ident()'s
            raise ValueError(f"attribute {n.attr} is not allowed")
        elif isinstance(n, ast.Constant) and isinstance(n.value, str) and DUNDER.search(n.value):
            raise ValueError("a text naming a __dunder__ is not allowed")
        main |= isinstance(n, ast.FunctionDef) and n.name == "main"
    if not main:
        raise ValueError("the script must define main(api)")
