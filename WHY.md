# Why SCP

SCP (Systems Communication Protocol) is the exchange in this repo, called Comm_Chan in the code. It lets your other
systems hand DeepSeek Harness a task and get the result back.

I use DeepSeek Harness every day, and it is a very good agent. But my work does not live in one chat window. It lives in
a CRM, an inbox, a scheduler, a research tool, and two or three other agents of my own. I wanted DeepSeek working inside
all of that: taking jobs from my systems and returning results to them, not only answering when I type.

Today, when another system needs DeepSeek, I am the courier. I copy from the CRM, paste into the chat, wait, copy the
answer and paste it somewhere else. If I step away, nothing moves. If a session dies halfway, nobody notices. DeepSeek is
smart enough to do the work, but my systems have no way to ask it.

The harness gets most of the way there, and the last stretch is what hurts:

- **Webhooks start a session and forget it.** There is no queue, nothing stops the same delivery from starting two
  sessions, and no result goes back to whoever asked. If the job fails or never finishes, the caller never hears.
- **Every MCP server is wired in separately, and every tool's definition goes to the model.** At 50 tools that is
  crowded. At 250 it stops working.
- **The sandbox fences file writes, not tool calls.** I cannot say "DeepSeek may read my CRM but may not send email."

If this stays unsolved, DeepSeek remains a tool I drive by hand, never something my systems can rely on. Every automation
around it is fragile: one missed webhook is a lost task, with no error and no retry. And the more tools I connect, the
worse the agent gets, because its context fills with tool definitions instead of my problem.

So this repo puts one small exchange next to the harness. One command, `dsh/run.sh`, starts both. After that:

- **Any system can give DeepSeek a task** with one HTTP call: `kind: agent.task` and a deadline. A session starts, and the
  result comes back as `done` with data, or `failed` with a reason. If DeepSeek does not answer in time, the sender is
  told. Tasks are kept on disk and retried, so none is lost.
- **You add any MCP server from a page**, without a restart. DeepSeek sees every tool behind two: `search` and `execute`.
  In my setup 254 tools are reachable this way. For 56 of them, the full definitions come to 13,910 characters; a search
  answer is about 650.
- **You choose which tools DeepSeek may call, app by app**, and a live page shows every call it made.
- **Agents can chain.** A task can wait on another task's result, so DeepSeek, Claude and your own agents pass work to
  each other.

Where this goes: DeepSeek as a teammate on a shared bus. The CRM flags a hot lead, DeepSeek researches it with the right
tools, a writing agent drafts the email, the scheduler books the call. Each step is tracked, each failure is reported,
and no person carries messages between them. The exchange speaks plain HTTP and MCP, so it works with whatever agents and
tools come next.

With this, DeepSeek stops being a chat window you visit and becomes something your systems call: dependable, with
permissions, and connected to everything you use. You stop being the go-between and become the person who decides how
the work flows.

## What it is today

- Tested end to end with DeepSeek through OpenRouter: a task went in, a session ran, and `done` came back with data.
- It pins `@deepseek-ai/dsh@0.2.2-rc.5`; the harness is a developer preview and its webhook package is experimental.
- The agent can read any file on the machine it runs on. Run it on a machine of its own before taking tasks from
  systems you do not control.
- Not done yet: replaying a dead task and the tasks that waited on it.
