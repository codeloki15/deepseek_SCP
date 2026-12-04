# deepseek_SCP: SCP (Systems Communication Protocol) inside DeepSeek Harness

SCP is the exchange. Its files and settings keep its first name (`comm-chan`, `COMM_*`). Why it exists: [WHY.md](WHY.md).

One queue, one router and one MCP server between your apps, with [DeepSeek Harness](https://github.com/deepseek-ai/deepseek-harness)
as an agent on it. It works like a cell tower: an app hands a message to the exchange; the exchange keeps it on disk and
puts it through to whoever takes it. Every app's MCP tools sit behind one MCP server, so any agent (DeepSeek, Claude,
Cursor, ...) sees all of them through two tools, `search` and `execute`.

No apps or connectors come with it: add your own on the page (**Apps & keys** → **Add an app**: its MCP address and key).

Quick start with DeepSeek. You need macOS or Linux, Python 3.11+, [uv](https://docs.astral.sh/uv/), Node 20+, and a DeepSeek
or OpenRouter key. The first run downloads the harness, about 400 MB.

    git clone https://github.com/codeloki15/deepseek_SCP && cd deepseek_SCP
    uv sync
    cp .env.example .env                           # then put your DeepSeek or OpenRouter key in it
    dsh/run.sh                                     # DeepSeek's page on http://127.0.0.1:3080, the exchange on :8030

Then send DeepSeek a task: `POST /send {"app":"you","id":"t1","kind":"agent.task","to":"dsh","text":"...","due":300}`.

## Run

    uv sync
    uv run uvicorn exchange:app --host 127.0.0.1 --port 8030 --env-file .env   # .env: the keys set on the page, COMM_TOKEN among them
    uv run pytest -q

## Who may do what

- The operator holds `COMM_TOKEN`. While it is unset, anyone on this machine is the operator, and no one else (a request
  from another machine gets 401). The operator may do anything, and send for any app.
- An app holds its own token, the value of the env var it named as `caller_token_env`. With it, it calls `/mcp`, sends only
  as itself (`app` may be left out), and reads only its own inbox. It cannot change the registry or the keys, or read the
  whole record. No two apps may share a token name, and a token value two apps share counts as no one's.
- An app's own token makes at most 20 requests a second on average, 100 at once; past that, 429 with `Retry-After`. One busy
  app cannot crowd out the rest. The operator is not counted.
- A request body is at most 2 MB: past it, 413 before it is read.

## The five calls

| Call | What it does |
|---|---|
| `POST /apps` | An app joins: `{"name", "deliver_url"?, "token_env"?, "kinds": [...]}`. `token_env` names the env var whose value goes as Bearer on deliveries; no token is stored here. |
| `POST /send` | `{"app", "kind", "id", "to"?, "title"?, "text"?, "data"?, "agenda_id"?}`: the shape Hands' `/notifications` already takes. Queued once per receiver; the same `id` twice is queued once. |
| `GET /apps` | Who has joined, what each takes, its last state, its queue counts. |
| `GET /inbox/{app}?wait=30`, `POST /inbox/{app}/ack` | For an app with no address: read its queue, then ack. `wait`: when it is empty, up to that many seconds (30 at most) for a message to come, rather than asking again and again. |
| `GET /messages` | The record, by status and receiver. |

## Routing

- `to` given: that app only.
- No `to`: every app whose `kinds` holds the kind, or `"*"`, never the sender. Kinds match exactly. When no other app takes
  the kind, the answer says so in `note`.
- `kind: "app.state"` also sets the sender's state (its data, an object). While it says `down` (until `until`, read as UTC
  when it names no zone, or until the next app.state), its queue is held. It also reaches the apps that listen for
  `app.state`: that is how Hands hears the assistant is down.
- `to` reaches a named app whatever kinds it listens for. A name is letters, digits, `_` and `-`; `exchange` and `composio`
  are the exchange's own; two names that read the same in a script (`my-app`, `my_app`) cannot both join.

## Delivery

- Each message is claimed (`delivering`) before it is posted, so two exchanges never post it twice; a claim whose exchange
  died runs out after 60 s and the message is queued again.
- Each app's messages go in order, one at a time; up to 50 apps are posted to side by side, so a slow app holds up only itself.
- 2xx is delivered. 4xx other than 408 and 429 is dead with its reason: resending cannot fix it. Anything else waits 5 s,
  30 s, 2 min, 10 min, then every hour, and the app is paused as long, all its queue with it (new messages too): an app
  that does not answer is tried one message at a time, not once a second. After 30 tries a message is dead.
- An app that says it is down is left out of the pass, so its queue never holds up anyone else's.
- An app whose delivery key (`token_env`) is not set is not posted to: the message waits, saying so.
- An app with a webhook takes its messages there only; its inbox is closed, so nothing is delivered twice.
- A message is at most 1,000,000 characters as JSON (413 past it). The same `id` from the same sender to the same app is
  queued once; the answer names the apps in `deduped`, and says in `note` when that id came before with other content.
- A send is one transaction: an answer never ends its step without going on, and a message for many apps never stops halfway.

## Steps: `after`, `due` and answers

- `after: [uid, ...]` makes a message wait (status `waiting`: not delivered, not in an inbox) until each of those is done; it
  is then queued with their results in `inputs`: `{uid: data}`.
- `due: seconds` is the sender's deadline, counted from when the step is queued (not while it waits). Past it the step is
  `dead`, saying which clock ran out: "not delivered within N s: <app> says it is down", "not read within N s: <app> has not
  read its inbox", "not delivered within N s: <why>", or "no answer within N s". A message that waits 30 days on steps that
  never end is dead too: give the steps a `due` to hear sooner.
- The receiver answers `{"app": <itself>, "kind": "done", "id", "parent": <uid>, "data": <result>}`, or `"kind": "failed"` with
  the reason in `text`. Only that app may. Delivered is not done: delivered is the app's 2xx. An answer to a step the
  exchange gave up on (dead) is kept on the step and passed on marked `late: true`; the step, and what waited on it, stay
  dead. An answer to a step its receiver already ended the other way is refused (409); the same answer twice is taken once.
  A `parent` must name a message or a run the exchange has seen.
- The answer goes back to the step's sender, unless it names another `to`. A step with `due` that dies without an answer
  (undeliverable, a step before it failed, no answer in time, its app left) is told to its sender too, as `kind: "failed"`
  from `exchange` with the step as `parent`. So each step with `due` ends with one message to its sender, if the sender has
  joined.
- A step that failed or died ends what waits on it, as `dead` with the reason, down the chain.
- The order is the sender's: whoever sends the steps decides it once; the exchange holds and releases, agents never decide it.
- An inbox read gives each message's `uid` and `parent`; a delivery carries them as `X-Comm-Id` and `X-Comm-Parent`.

## A new app, tool or MCP server

It joins with one `POST /apps` and the kinds it takes. Nothing else changes: messages of those kinds start reaching it. An app
that only speaks MCP, or cannot be reached, reads its inbox instead.

## Code mode: every app's MCP tools behind two tools (`gateway.py`, served at `POST /mcp`)

Taken from Cloudflare's Code Mode (2026). A caller connects to the exchange's `/mcp` and sees two tools:

- `search(query)`: discovery a step at a time, so an agent never holds every tool. An empty query lists the apps it can
  reach, a line each: what the app is for (its `about`, or what its MCP server says when it joins; Composio's apps from
  Composio's catalog), how many tools it has, or the messages a message-only app takes. An app's name (`gmail` for a
  Composio app) lists its tools; words find the apps and tools that hold every word, best first (BM25: a word few tools
  hold counts for more, a word in the tool's name counts twice), or, when none holds them all, those holding the most.
  `app.tool` gives one tool whole. More than 15 tools come back without their arguments; 60 make a page, and `page: 2`
  gives the next.
- `execute(code)`: runs `def main(api)` in a child process with no environment and a short import list. The wall is the
  sandbox: on macOS a profile that denies everything, then lets the script read only Python, the few system files it needs
  to start, and its own folder. No other file (not `.env`, not `comm.db`), no writing, no other program, no network. On
  Linux, bubblewrap (`bwrap`): a new, empty root holding the same, read-only, with no network. Written, but not yet run on a
  Linux machine. Where there is no sandbox, `execute` refuses, unless `COMM_EXECUTE_UNSANDBOXED=1` says to run without
  one. 32 scripts run at once (the rest wait their turn); a caller with 4 running is refused a fifth. Before
  a script runs it is refused for bad syntax, imports outside the list, dangerous names, private attributes (`_x`),
  attributes that reach frames or modules, and texts naming a `__dunder__`: a speed bump, not the wall.
- Each `api.<app>.<tool>(**args)` comes back through a pipe and is checked before the app is called: the caller's grants,
  the tool's existence, unknown or missing arguments; a null is dropped unless the argument takes null. A run makes at most
  100 calls; its answer lists the calls that raised in `failed`, caught or not. A line between script and exchange may be
  16 MB, so large results come back whole. Every run is recorded, whatever happens to it.
- Every call is written to `calls` with its caller, time and error: `GET /calls?by=&to=&errors=true`.
- Beside them, `send_message` and `read_messages`: the caller sends a message as itself (to an app, or by kind; with its
  own `id`, a retry is not sent twice) and reads its inbox, so an agent connected to `/mcp` can talk to the other apps as
  well as use their tools. An app with a webhook gets its messages there, not from `read_messages`.
- An app never sees or calls its own tools through the exchange, whatever its grants: it has them already, and they could loop.

An app joins as before (`POST /apps`) and adds, as it needs:

| Field | Means |
|---|---|
| `mcp_url`, `mcp_token_env` | its MCP server, and the env var whose value the exchange sends it |
| `caller_token_env` | the env var holding the token this app shows when it calls `/mcp`: that is how the exchange knows who calls |
| `grants` | the tools it may call, as patterns: `["*"]`, `["sales.find_*"]`. None by default |

Composio (the SDK, as the assistant uses it) is built in: with `COMPOSIO_API_KEY` set, the apps signed in on the page's Composio tab
are live as the app `composio`, its tools named by slug (`api.composio.GMAIL_SEND_EMAIL(...)`), and `search` shows each
signed-in app (`gmail`) on its own line.

A new app's tools reach every caller whose grants match, with no change in any other app.

What a server may be, and what it may not yet (checked in `test_a_server_unlike_ours_still_works`):

- Works: Streamable HTTP with JSON or SSE answers; a tool list in pages; an older protocol version (the one the server
  answers with is spoken back); a key in `Authorization: Bearer` or bare in the header named by `mcp_header`; app and tool
  names Python cannot write (`my-app`, `get-page` are `api.my_app.get_page`); tools added, dropped or changed later (the list
  is read again every 60 s). `search("app.tool")` gives that tool's whole description and argument schema.
- Does not work yet: a stdio server (one started as a command) or the old two-endpoint SSE transport, without an HTTP bridge
  in front; OAuth sign-in; tool answers that are images or files (only text and structured content come back); a tool call
  longer than 120 s; resources and prompts (tools only).
- Before it leaves this laptop: set `COMM_TOKEN`, since without it any local process is the operator. On Linux, install
  bubblewrap and run the sandbox test there (`test_the_sandbox_lets_a_script_read_only_its_own_folder`) before trusting it.
  Set `COMM_KEEP_DAYS` (below) so the database does not grow for ever.

Tests: `test_gateway.py`, end to end through `/mcp` against mock servers built from 56 sample tools and argument names
(`mock_catalog.json`); descriptions and answers are made up. Sizes there: all 56 as
MCP definitions 13,910 characters, as signatures 2,455, a search for "company" 654.

## Ids and the live feed

- Every queued message and every tool call has its own `uid`. `/send` returns them in `ids`, by receiver; a delivery carries
  it as `X-Comm-Id`.
- `parent` is the uid of what this one answers: a sender gives it in `/send`, a caller in `execute`; a delivery carries it as
  `X-Comm-Parent`. One `execute` run is one record (`exchange.execute`) and each call it makes names the run as its parent.
  Children are not stored: they are the records whose parent is this uid.
- `GET /events` is the feed (server-sent events): one line each time a message is queued, delivered, retried or dead, and for
  each call. It is kept in the process's memory, the last 50,000 lines, for one process.
- Not done: no app sends `parent` yet, so messages show as single lines until the apps pass it.

## At scale

- One exchange. A second one on the same database is safe (each message is claimed before it is posted, and every ending
  is a guarded write, so nothing is sent or ended twice), but each has its own live feed, rate counts and pauses: run a
  second one as a standby, not as a pair.
- The apps table is read at most once a second for routing, tokens and discovery, and at once after a join, a leave or a
  key set here; another exchange's join shows within the second.
- `COMM_KEEP_DAYS=30` deletes delivered and ended messages, and calls, older than that, a thousand a second, oldest first.
  A step something still waits on stays. Unset, everything is kept (as on this laptop). An answer to a message deleted
  this way is refused: its parent is gone.
- A search never waits for an app's tools being read again: it gets the last list, and the new one shows when it is in.
  Only an app never read yet (just started, just joined) is waited for.

## Load test

    uv run python loadtest.py                                    # 10 -> 400 -> 10 messages a second, 15 s a step, 50 mock apps
    uv run python loadtest.py --profile 50:30,800:30,50:30 --apps 50 --delay-ms 5 --fail 0.01

The way JMeter runs one: mock apps take the deliveries, and the rate steps up and back down. It starts its own exchange on a
free port with a throwaway database (never `comm.db` or `.env`). Each mock app sends as itself, with its own token, to the
others. What went in is matched to what came out, message by message: lost, delivered twice, to the wrong app, out of
order. Per stage: rate asked and reached, `/send` latency, sent-to-delivered latency, backlog, the exchange's CPU. A line a
second goes to `loadtest_out/<time>/timeline.csv`. Watch it live on the test exchange's own page, http://127.0.0.1:8031/
(`--port` for another); the page on 8030 is your real exchange and shows none of it.

## DeepSeek Harness (`dsh/`)

DeepSeek's agent harness joins as the app `dsh`. Its agent reaches every app through `/mcp` (its tools show as
`mcp__comm__search`, `execute`, `send_message`, `read_messages`), and each message the exchange delivers to `dsh` starts a
Session on dsh's page.

    export DEEPSEEK_API_KEY=...   # or sign in on dsh's page
    # or, DeepSeek through OpenRouter (dsh/openrouter.yml): export OPENROUTER_API_KEY=sk-or-...
    #   and optionally DSH_MODEL=deepseek/deepseek-v4-pro (default deepseek/deepseek-v4-flash)
    dsh/run.sh                    # dsh's page on http://127.0.0.1:3080; it runs the exchange too; deliveries come in on 3081

- SCP runs inside dsh: dsh starts the exchange (`dsh/comm-chan-exchange.mjs`, log in `comm.out`) and stops it on
  exit. An exchange already running at `COMM_URL` is used as it is and left running.
- To add an app or an MCP server (Hands, Memory, ...) from inside dsh: open **Browser** in the right sidebar,
  go to http://127.0.0.1:8030, then **Apps & keys** → **Add an app** (its MCP address, key and key header). Add the app to
  `dsh`'s grants and the agent finds its tools with `search` on the next task.

- The first run makes `DSH_CALLER_TOKEN` and `DSH_DELIVERY_TOKEN` (in `.env`, as any key set on the page), joins `dsh`
  taking `agent.task` with grants `["*"]`, and adds dsh's webhook runtime to dsh's web profile. Narrow the grants on the page:
  a later run keeps what the page changed. The first `npx` fetches dsh (about 400 MB).
- A task: `{"kind": "agent.task", "to": "dsh", "id", "title", "text", "data", "due": 600}`. The Session's agent answers it
  with `done` (its result in `data`) or `failed`, parent the task's uid. Give it a `due`: an agent that never answers then
  comes back as `failed` too.
- The agent works in `~/dsh-comm` (`DSH_COMM_WORKSPACE`) and may write only there; anything else waits for approval on dsh's
  page. It can read `.env` like any program of yours: give it its own machine before it takes tasks from outside.
- Not done: an answer (`done`, `failed`) to a step a dsh Session sent reaches no Session, only the record. The uids seen are
  kept in memory, so a message posted again across a dsh restart starts a second Session. dsh is a developer preview and its
  webhook runtime experimental: `run.sh` pins 0.2.2-rc.5.
- Checked: `node --test dsh/comm-chan.test.mjs`, and end to end once against a stand-in for DeepSeek's API: a task in, a
  Session, `mcp__comm__send_message` with no approval asked, `done` back in the sender's inbox; a repeat, an answer and a
  wrong key started nothing.

## The page

Open http://127.0.0.1:8030/ to add, edit and remove apps and MCP servers, set their tokens (written to the git-ignored `.env`,
mode 600, never shown back), see each app's tools or its connection error, and read the recent calls and messages. The Live card draws each
message and call as a dot moving through the exchange as it happens, and shows a picked line's id, parent and children.
A changed address or token reconnects that app on the next look; no restart.

## Security

- Set `COMM_TOKEN` before the exchange is reachable from another machine. While it is unset, any request from this machine
  is the operator.
- DeepSeek Harness's agent can read any file on the machine it runs on, `.env` included; its sandbox fences writes only.
  Run it on a machine or container of its own before it takes tasks from systems you do not control.
- `dsh` joins with grants `["*"]`: every app's tools. Narrow them on the page (**Apps & keys** → `dsh` → **Edit**).
- Found a security problem? Please report it privately: the repo's **Security** tab → **Report a vulnerability**.

## Status and contributing

Early and experimental: it pins `@deepseek-ai/dsh@0.2.2-rc.5`, a developer preview. Not done yet: replaying a dead task
with the tasks that waited on it; OAuth sign-in to MCP servers; stdio MCP servers. Issues and pull requests are welcome;
run `uv run pytest -q` and `node --test dsh/comm-chan.test.mjs` before sending one.

## License

[MIT](LICENSE)
