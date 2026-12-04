"""A load test of the exchange, the way JMeter runs one: mock apps that take deliveries, and a load that steps the message
rate up and back down. What goes in (POST /send) and what comes out (deliveries at the mock apps) are matched message by
message: lost, delivered twice, to the wrong app, out of order. Per stage: the rate asked and the rate reached, /send's
latency, the end-to-end latency (sent to delivered), the backlog, the exchange's CPU.

    uv run python loadtest.py                                    # 10 -> 400 -> 10 messages a second, 15 s a step
    uv run python loadtest.py --profile 50:30,500:30,50:30 --apps 50 --delay-ms 5 --fail 0.01

It starts its own exchange on a free port with a throwaway database (not comm.db, not .env: no real app, key or record is
touched), and the mock apps in a second process. Each mock app sends as itself, with its own token, to the others.
Results: a table here, and loadtest_out/<time>/timeline.csv, a line a second.
"""
from __future__ import annotations

import argparse
import asyncio
import csv
import json
import os
import pathlib
import random
import re
import secrets
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time

import httpx

HERE = pathlib.Path(__file__).resolve().parent
PROFILE = "10:15,50:15,100:15,200:15,300:15,400:15,300:15,200:15,100:15,50:15,10:15"
INFLIGHT = 256  # sends waiting for their answer at once, JMeter's threads: when all wait, the load falls behind its target


def mock(port: int, delay_ms: float, fail: float) -> None:
    """The mock apps, all in one server: POST /in/{app} takes a delivery (in delay_ms; a `fail` share is answered 503, which
    the exchange retries); GET /got: every delivery taken, [app, uid, id, when]; GET /count: how many."""
    import uvicorn
    from starlette.applications import Starlette
    from starlette.responses import JSONResponse, Response
    from starlette.routing import Route
    got: list[list] = []

    async def take(request):
        t, body = time.time(), await request.json()
        if delay_ms:
            await asyncio.sleep(delay_ms / 1000)
        if fail and random.random() < fail:
            return Response(status_code=503)
        got.append([request.path_params["app"], request.headers.get("x-comm-id", ""), body.get("id", ""), t])
        return Response(status_code=200)

    async def everything(request):
        return JSONResponse(got)

    async def count(request):
        return JSONResponse(len(got))
    uvicorn.run(Starlette(routes=[Route("/in/{app}", take, methods=["POST"]), Route("/got", everything), Route("/count", count)]),
                host="127.0.0.1", port=port, log_level="warning", access_log=False)


def check(sends: list[tuple], got: list[list], seq: dict[str, int]) -> dict:
    """What came out against what went in, message by message. sends: (k, src, dst, sent at, ms, HTTP code, uid); got: the
    deliveries, [app, uid, id, when]; seq: each uid's place in the exchange's queue. Out of order: a delivery to an app that
    came after one queued later than it."""
    went = {uid: (dst, t0) for _, _, dst, t0, _, code, uid in sends if code == 200 and uid}
    first: dict[str, tuple[str, float]] = {}
    twice = wrong = late = 0
    top: dict[str, int] = {}
    for app, uid, _, t in sorted(got, key=lambda g: g[3]):
        if uid in first:
            twice += 1
            continue
        first[uid] = (app, t)
        wrong += uid in went and went[uid][0] != app
        if (s := seq.get(uid)) is not None:
            late += s < top.get(app, -1)
            top[app] = max(top.get(app, -1), s)
    return {"accepted": len(went), "delivered": sum(u in first for u in went), "lost": sum(u not in first for u in went),
            "twice": twice, "wrong app": wrong, "out of order": late,
            "e2e": {u: (first[u][1] - t0) * 1000 for u, (_, t0) in went.items() if u in first}, "first": first}


def pct(xs: list[float], p: float) -> float:
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(p / 100 * len(xs)))] if xs else float("nan")


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def usage(pid: int) -> tuple[float, float]:
    """A process's CPU time so far, in seconds, and the memory it holds now, in MB (ps: [[dd-]hh:]mm:ss[.ss], and KB)."""
    out = subprocess.run(["ps", "-o", "time=,rss=", "-p", str(pid)], capture_output=True, text=True).stdout.split()
    try:
        days, _, rest = out[0].rpartition("-")
        return float(days or 0) * 86400 + sum(float(x) * 60 ** i for i, x in enumerate(reversed(rest.split(":")))), int(out[1]) / 1024
    except (IndexError, ValueError):
        return 0.0, 0.0


def gpu() -> float | None:
    """How busy the machine's GPU is now, in %, whatever is using it: Apple's (ioreg) or NVIDIA's (nvidia-smi); None elsewhere."""
    try:
        if sys.platform == "darwin":
            out = subprocess.run(["ioreg", "-r", "-d", "1", "-w", "0", "-c", "IOAccelerator"], capture_output=True, text=True).stdout
            return float(m.group(1)) if (m := re.search(r'"Device Utilization %"=(\d+)', out)) else None
        if shutil.which("nvidia-smi"):
            out = subprocess.run(["nvidia-smi", "--query-gpu=utilization.gpu", "--format=csv,noheader,nounits"], capture_output=True, text=True).stdout
            return max(map(float, out.split())) if out.split() else None
    except (OSError, ValueError):
        pass
    return None


async def up(client: httpx.AsyncClient, url: str, proc: subprocess.Popen, what: str) -> None:
    for _ in range(150):
        if proc.poll() is not None:
            raise SystemExit(f"{what} did not start")
        try:
            if (await client.get(url)).status_code < 500:
                return
        except httpx.HTTPError:
            pass
        await asyncio.sleep(0.1)
    raise SystemExit(f"{what} did not answer")


async def run(args: argparse.Namespace) -> None:
    stages = [(float(r), float(s)) for r, s in (p.split(":") for p in args.profile.split(","))]
    names = [f"load{i:03d}" for i in range(args.apps)]
    tokens = {n: secrets.token_hex(16) for n in names}
    tmp = pathlib.Path(tempfile.mkdtemp(prefix="comm-load-"))
    ex_port, mock_port = args.port, free_port()
    with socket.socket() as probe:
        if probe.connect_ex(("127.0.0.1", ex_port)) == 0:
            raise SystemExit(f"port {ex_port} is taken: give the test exchange another with --port")
    env = {"PATH": os.environ.get("PATH", ""), "COMM_DB": str(tmp / "load.db"), "COMM_ENV": str(tmp / ".env"),
           **{f"{n.upper()}_TOKEN": t for n, t in tokens.items()}}
    ex = subprocess.Popen([sys.executable, "-m", "uvicorn", "exchange:app", "--host", "127.0.0.1", "--port", str(ex_port),
                           "--log-level", "warning", "--no-access-log"], cwd=HERE, env=env)
    mk = subprocess.Popen([sys.executable, str(HERE / "loadtest.py"), "mock", str(mock_port), str(args.delay_ms), str(args.fail)],
                          env={"PATH": env["PATH"]})
    base, mbase = f"http://127.0.0.1:{ex_port}", f"http://127.0.0.1:{mock_port}"
    sends: list[tuple] = []  # (k, src, dst, sent at, ms, HTTP code, uid)
    samples: list[tuple] = []  # a second each: (when, delivered so far, the exchange's CPU %, its memory in MB, the GPU %)
    windows: list[tuple[float, float, float, float, int]] = []  # a stage each: (rate, seconds, start, end, sends it could not start)
    rnd, inflight, now_stage = random.Random(7), 0, [0]
    try:
        async with httpx.AsyncClient(timeout=30, limits=httpx.Limits(max_connections=INFLIGHT + 8, max_keepalive_connections=INFLIGHT + 8)) as client:
            await up(client, base + "/apps", ex, "the exchange")
            await up(client, mbase + "/count", mk, "the mock apps")
            for n in names:
                (await client.post(base + "/apps", json={"name": n, "deliver_url": f"{mbase}/in/{n}", "kinds": [],
                                                         "caller_token_env": f"{n.upper()}_TOKEN"})).raise_for_status()
            print(f"watch it: http://127.0.0.1:{ex_port}/\nexchange :{ex_port}  mock apps :{mock_port}  {len(names)} apps  {args.delay_ms:g} ms each  "
                  f"{args.fail:.1%} answered 503  profile {args.profile}\n")

            async def send(k: int) -> None:
                nonlocal inflight
                src = names[k % len(names)]
                dst = names[(k % len(names) + 1 + rnd.randrange(len(names) - 1)) % len(names)]  # any app but itself
                t0 = time.time()
                try:
                    r = await client.post(base + "/send", json={"kind": "load", "id": f"m{k}", "to": dst, "data": {"n": k}},
                                          headers={"Authorization": f"Bearer {tokens[src]}"})
                    code, uid = r.status_code, (r.json().get("ids") or {}).get(dst, "") if r.status_code == 200 else ""
                except httpx.HTTPError:
                    code, uid = 0, ""
                sends.append((k, src, dst, t0, (time.time() - t0) * 1000, code, uid))
                inflight -= 1

            async def watch(stop: asyncio.Event) -> None:
                last_t, (last_cpu, _) = time.time(), await asyncio.to_thread(usage, ex.pid)
                while not stop.is_set():
                    await asyncio.sleep(1)
                    t, (c, ram), g = time.time(), await asyncio.to_thread(usage, ex.pid), await asyncio.to_thread(gpu)
                    try:
                        n = (await client.get(mbase + "/count")).json()
                    except httpx.HTTPError:
                        n = samples[-1][1] if samples else 0
                    samples.append((t, n, (c - last_cpu) / (t - last_t) * 100, ram, g))
                    last_t, last_cpu = t, c
                    if len(samples) % 5 == 0:  # JMeter's summariser: the last 5 s
                        recent = [s for s in sends if s[3] >= t - 5]
                        ok = sum(s[5] == 200 for s in sends)
                        print(f"{t - t_start:5.0f}s  stage {now_stage[0] + 1}/{len(stages)}  target {stages[now_stage[0]][0]:4.0f}/s | "
                              f"sent {len(recent) / 5:5.0f}/s  refused {sum(s[5] != 200 for s in recent):4d} | "
                              f"delivered {(n - samples[-6][1]) / 5 if len(samples) > 5 else n / 5:5.0f}/s | backlog {ok - n:6d} | "
                              f"send p95 {pct([s[4] for s in recent], 95):6.0f} ms | exchange CPU {samples[-1][2]:4.0f}% "
                              f"RAM {ram:4.0f} MB | GPU {'n/a' if g is None else f'{g:.0f}%'}", flush=True)

            stop, tasks, k = asyncio.Event(), set(), 0
            t_start = time.time()
            watcher = asyncio.create_task(watch(stop))
            for i, (rate, secs) in enumerate(stages):
                now_stage[0], s0, w0, started, behind = i, time.monotonic(), time.time(), 0, 0
                while (el := time.monotonic() - s0) < secs:
                    for _ in range(int(rate * el) - started):
                        started += 1
                        if inflight >= INFLIGHT:  # every thread is waiting on the exchange
                            behind += 1
                            continue
                        inflight, k = inflight + 1, k + 1
                        task = asyncio.create_task(send(k))
                        tasks.add(task)
                        task.add_done_callback(tasks.discard)
                    await asyncio.sleep(0.005)
                windows.append((rate, secs, w0, time.time(), behind))
            await asyncio.gather(*list(tasks))
            accepted, quiet, last = sum(s[5] == 200 for s in sends), 0, -1
            while quiet < 15 and (samples[-1][1] if samples else 0) < accepted:  # drain: until all is in, or 15 s with nothing new
                await asyncio.sleep(1)
                quiet = quiet + 1 if samples[-1][1] == last else 0
                last = samples[-1][1]
            drained = time.time() - windows[-1][3]
            stop.set()
            await watcher
            got = (await client.get(mbase + "/got")).json()
        with sqlite3.connect(tmp / "load.db") as d:
            seq = dict(d.execute("select uid, seq from messages"))
            states = dict(d.execute("select status, count(*) from messages group by 1"))
    finally:
        for p in (ex, mk):
            p.terminate()
            try:
                p.wait(5)  # a page left open on the live feed would hold the exchange up for ever
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait()
        shutil.rmtree(tmp, ignore_errors=True)
    report(args, windows, sends, got, seq, states, samples, t_start, drained)


def report(args, windows, sends, got, seq, states, samples, t_start, drained) -> None:
    r = check(sends, got, seq)
    first, e2e = r["first"], r["e2e"]
    arrivals = sorted(t for _, t in first.values())
    accepted_at = sorted(t0 for _, _, _, t0, _, code, uid in sends if code == 200 and uid)

    def by(ts: list[float], t: float) -> int:  # how many of these happened before t
        lo, hi = 0, len(ts)
        while lo < hi:
            mid = (lo + hi) // 2
            lo, hi = (mid + 1, hi) if ts[mid] < t else (lo, mid)
        return lo
    print(f"\n{'stage':>5} {'target/s':>8} {'sent/s':>7} {'refused':>7} {'behind':>6} {'send p50/p95 ms':>16} {'delivered/s':>11} "
          f"{'sent->delivered p50/p95/p99 ms':>31} {'backlog':>7} {'CPU%':>5} {'RAM MB':>6} {'GPU%':>5}  kept up")
    kept = []
    for i, (rate, secs, w0, w1, behind) in enumerate(windows):
        mine = [s for s in sends if w0 <= s[3] < w1]
        lat = [e2e[s[6]] for s in mine if s[6] in e2e]
        mine_s = [x for x in samples if w0 < x[0] <= w1]
        cpu, ram, gp = [x[2] for x in mine_s], [x[3] for x in mine_s], [x[4] for x in mine_s if x[4] is not None]
        backlog = by(accepted_at, w1) - by(arrivals, w1)
        refused = sum(s[5] != 200 for s in mine)
        ok = len(mine) >= 0.95 * rate * secs and refused <= 0.01 * max(1, len(mine)) and backlog <= 2 * rate + 10
        kept.append(ok)
        print(f"{i + 1:>5} {rate:>8.0f} {len(mine) / secs:>7.1f} {refused:>7} {behind:>6} "
              f"{pct([s[4] for s in mine], 50):>7.0f} / {pct([s[4] for s in mine], 95):<6.0f} {(by(arrivals, w1) - by(arrivals, w0)) / secs:>11.1f} "
              f"{pct(lat, 50):>11.0f} / {pct(lat, 95):<5.0f} / {pct(lat, 99):<9.0f} {backlog:>7} {sum(cpu) / max(1, len(cpu)):>5.0f} "
              f"{max(ram, default=0):>6.0f} {f'{sum(gp) / len(gp):.0f}' if gp else 'n/a':>5}  "
              f"{'yes' if ok else 'NO'}")
    codes: dict[int, int] = {}
    for s in sends:
        codes[s[5]] = codes.get(s[5], 0) + 1
    best = max((w[0] for w, ok in zip(windows, kept) if ok), default=0)
    print(f"\nin:  {len(sends)} sent, answers {dict(sorted(codes.items()))} (0: no answer)")
    print(f"out: {r['delivered']} of {r['accepted']} accepted delivered ({r['delivered'] / max(1, r['accepted']):.2%}), lost {r['lost']}, "
          f"delivered twice {r['twice']}, to the wrong app {r['wrong app']}, out of order {r['out of order']}; "
          f"all in {drained:.1f} s after the last send")
    print(f"the exchange's queue at the end: {states}")
    print(f"sent->delivered over the whole run: p50 {pct(list(e2e.values()), 50):.0f} ms, p95 {pct(list(e2e.values()), 95):.0f} ms, "
          f"max {max(e2e.values(), default=float('nan')):.0f} ms")
    print(f"highest rate it kept up with: {best:.0f} messages a second (sent at 95% of target, under 1% refused, backlog under 2 s)")
    out = HERE / "loadtest_out" / time.strftime("%Y%m%d-%H%M%S")
    out.mkdir(parents=True, exist_ok=True)
    with open(out / "timeline.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["second", "target_per_s", "sent", "refused", "delivered", "backlog", "send_p95_ms", "e2e_p95_ms",
                    "exchange_cpu_pct", "exchange_ram_mb", "gpu_pct"])
        for t, _, c, ram, g in samples:
            sec = [s for s in sends if t - 1 <= s[3] < t]
            arr = [e2e[u] for u, (_, at) in first.items() if t - 1 <= at < t and u in e2e]
            target = next((w_[0] for w_ in windows if w_[2] <= t - 1 < w_[3]), 0)
            w.writerow([round(t - t_start), target, len(sec), sum(s[5] != 200 for s in sec), len(arr),
                        by(accepted_at, t) - by(arrivals, t), round(pct([s[4] for s in sec], 95)) if sec else "",
                        round(pct(arr, 95)) if arr else "", round(c), round(ram), "" if g is None else round(g)])
    (out / "summary.json").write_text(json.dumps({"args": vars(args), "codes": codes, "best_rate": best, "states": states,
                                                  **{k: v for k, v in r.items() if k not in ("e2e", "first")}}, indent=1))
    print(f"timeline: {out / 'timeline.csv'}")


if __name__ == "__main__":
    if sys.argv[1:2] == ["mock"]:
        mock(int(sys.argv[2]), float(sys.argv[3]), float(sys.argv[4]))
    else:
        ap = argparse.ArgumentParser(description="Load test the exchange: mock apps, a rate stepped up and down.")
        ap.add_argument("--profile", default=PROFILE, help="steps of rate:seconds, comma-separated (messages a second : for how long)")
        ap.add_argument("--apps", type=int, default=50, help="mock apps (at least 2), each sending as itself to the others")
        ap.add_argument("--delay-ms", type=float, default=5, help="how long a mock app takes to take one delivery")
        ap.add_argument("--port", type=int, default=8031, help="the test exchange's port: open http://127.0.0.1:<port>/ to watch the run")
        ap.add_argument("--fail", type=float, default=0, help="the share of deliveries a mock app answers 503 (the exchange retries them)")
        a = ap.parse_args()
        if a.apps < 2:
            ap.error("--apps takes 2 or more: each sends to the others")
        signal.signal(signal.SIGTERM, signal.default_int_handler)  # `kill <pid>` stops it as Ctrl+C does, shutting down what it started
        try:
            asyncio.run(run(a))
        except KeyboardInterrupt:
            print("\nstopped: the test exchange and the mock apps are shut down")
