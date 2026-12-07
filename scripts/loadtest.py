"""Closed-loop load generator for the gateway.

    python scripts/loadtest.py --mode http --concurrency 64 --duration 20
    python scripts/loadtest.py --mode ws --concurrency 200 --duration 20   # concurrent WebSocket streams

``--procs N`` splits the connections across N client processes: one Python client process tops out
around 800 req/s, which would otherwise be the thing being measured.

Reports throughput, client-side latency percentiles and status counts. Uses the internal-tier key so
the rate limiter is not what gets measured.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import multiprocessing as mp
import os
import random
import statistics
import time
from collections import Counter
from pathlib import Path

import httpx
import websockets

BASE = os.environ.get("GATEWAY_URL", "http://127.0.0.1:8080")


def pct(values: list[float], p: float) -> float:
    if not values:
        return float("nan")
    values = sorted(values)
    return values[min(len(values) - 1, int(round(p / 100 * (len(values) - 1))))]


async def http_worker(client, key, stop_at, lat, codes, model, max_tokens):
    body = {"model": model, "input": "the quick brown fox jumps over the lazy dog", "max_tokens": max_tokens}
    while time.perf_counter() < stop_at:
        t0 = time.perf_counter()
        try:
            k = random.choice(key) if isinstance(key, list) else key
            r = await client.post("/v1/infer", json=body, headers={"Authorization": f"Bearer {k}"})
            codes[r.status_code] += 1
            if r.status_code == 200:
                lat.append((time.perf_counter() - t0) * 1000)
        except httpx.HTTPError as exc:
            codes[type(exc).__name__] += 1


async def ws_worker(key, stop_at, lat, ttft, codes, max_tokens):
    url = BASE.replace("http", "ws", 1) + "/v1/stream"
    try:
        async with websockets.connect(url, additional_headers={"Authorization": f"Bearer {key}"}) as ws:
            await ws.recv()
            msg = json.dumps(
                {
                    "model": "text-gen",
                    "input": "the quick brown fox jumps over the lazy dog",
                    "max_tokens": max_tokens,
                }
            )
            while time.perf_counter() < stop_at:
                t0 = time.perf_counter()
                first = None
                await ws.send(msg)
                while True:
                    ev = json.loads(await ws.recv())
                    if ev["type"] == "token" and first is None:
                        first = time.perf_counter()
                    if ev["type"] in ("done", "error"):
                        break
                codes[200 if ev["type"] == "done" else ev.get("status", "error")] += 1
                if ev["type"] == "done":
                    lat.append((time.perf_counter() - t0) * 1000)
                    ttft.append(((first or time.perf_counter()) - t0) * 1000)
    except (OSError, websockets.WebSocketException) as exc:
        codes[type(exc).__name__] += 1


async def run_one(mode, concurrency, duration, model, max_tokens, key) -> dict:
    lat: list[float] = []
    ttft: list[float] = []
    codes: Counter = Counter()
    stop_at = time.perf_counter() + duration
    if mode == "http":
        limits = httpx.Limits(max_connections=concurrency, max_keepalive_connections=concurrency)
        async with httpx.AsyncClient(base_url=BASE, timeout=30, limits=limits) as client:
            await asyncio.gather(
                *(
                    http_worker(client, key, stop_at, lat, codes, model, max_tokens)
                    for _ in range(concurrency)
                )
            )
    else:
        await asyncio.gather(
            *(ws_worker(key, stop_at, lat, ttft, codes, max_tokens) for _ in range(concurrency))
        )
    return {"lat": lat, "ttft": ttft, "codes": dict(codes)}


def _proc(args_tuple, q) -> None:
    q.put(asyncio.run(run_one(*args_tuple)))


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["http", "ws"], default="http")
    ap.add_argument("--concurrency", type=int, default=64, help="total connections across all processes")
    ap.add_argument("--procs", type=int, default=1)
    ap.add_argument("--duration", type=float, default=20)
    ap.add_argument("--model", default="text-gen")
    ap.add_argument("--max-tokens", type=int, default=16)
    ap.add_argument("--key", default="loadtest")
    ap.add_argument("--key-pool", default="", help="name of a list of keys in the keys file")
    args = ap.parse_args()
    keys_file = json.loads(Path(os.environ.get("KEYS_FILE", ".keys.json")).read_text())
    # One key per process when available, so the per-key rate limit is not what gets measured.
    pool = keys_file.get("loadtest_keys") or [keys_file[args.key]]
    if args.key_pool:  # many keys per process, e.g. to spread traffic across sticky canary buckets
        pool = [keys_file[args.key_pool]] * args.procs
    per = max(1, args.concurrency // args.procs)
    q: mp.Queue = mp.Queue()
    t0 = time.perf_counter()
    procs = [
        mp.Process(
            target=_proc,
            args=((args.mode, per, args.duration, args.model, args.max_tokens, pool[i % len(pool)]), q),
        )
        for i in range(args.procs)
    ]
    for p in procs:
        p.start()
    parts = [q.get() for _ in procs]
    for p in procs:
        p.join()
    elapsed = time.perf_counter() - t0
    lat = [x for part in parts for x in part["lat"]]
    ttft = [x for part in parts for x in part["ttft"]]
    codes: Counter = Counter()
    for part in parts:
        codes.update(part["codes"])
    total = sum(codes.values())
    ok = codes.get(200, 0)
    print(
        json.dumps(
            {
                "mode": args.mode,
                "concurrency": per * args.procs,
                "procs": args.procs,
                "duration_s": round(elapsed, 1),
                "requests": total,
                "ok": ok,
                "error_rate": round(1 - ok / total, 4) if total else None,
                "throughput_rps": round(ok / args.duration, 1),
                "latency_ms": {
                    "p50": round(pct(lat, 50), 2),
                    "p95": round(pct(lat, 95), 2),
                    "p99": round(pct(lat, 99), 2),
                    "mean": round(statistics.fmean(lat), 2) if lat else None,
                },
                **(
                    {"ttft_ms": {"p50": round(pct(ttft, 50), 2), "p95": round(pct(ttft, 95), 2)}}
                    if ttft
                    else {}
                ),
                "status_counts": {str(k): v for k, v in codes.items()},
            },
            indent=1,
        )
    )


if __name__ == "__main__":
    main()
