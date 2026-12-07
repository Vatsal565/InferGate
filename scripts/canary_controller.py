"""Progressive canary rollout driven by Prometheus.

Steps the canary flag through 5% -> 25% -> 50% -> 100%. At each step it holds for ``--hold``
seconds, comparing canary against stable on error rate and p95 upstream latency every few seconds.
Any breach rolls the flag back to 0% at once and exits 1; surviving every step exits 0 (promote the
canary build to stable).

    python scripts/canary_controller.py --model text-gen --hold 30
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path

import httpx

PROM = os.environ.get("PROMETHEUS_URL", "http://127.0.0.1:19090")
GATEWAY = os.environ.get("GATEWAY_URL", "http://127.0.0.1:8080")
STEPS = (5, 25, 50, 100)


def q(expr: str) -> float | None:
    r = httpx.get(f"{PROM}/api/v1/query", params={"query": expr}, timeout=5).json()
    res = r["data"]["result"]
    if not res:
        return None
    v = float(res[0]["value"][1])
    return None if v != v else v  # NaN -> None


def stats(model: str, version: str, window: str) -> dict:
    sel = f'model="{model}",version="{version}"'
    total = q(f"sum(increase(gateway_upstream_total{{{sel}}}[{window}]))") or 0.0
    bad = q(f'sum(increase(gateway_upstream_total{{{sel},outcome!~"ok|bad_request"}}[{window}]))') or 0.0
    p95 = q(
        f"histogram_quantile(0.95, sum by (le) (rate(gateway_upstream_seconds_bucket{{{sel}}}[{window}])))"
    )
    return {"requests": total, "error_rate": bad / total if total else 0.0, "p95_s": p95}


def set_flag(admin_key: str, model: str, pct: int) -> None:
    r = httpx.put(
        f"{GATEWAY}/admin/flags/{model}",
        json={"canary_percent": pct},
        headers={"Authorization": f"Bearer {admin_key}"},
        timeout=5,
    )
    r.raise_for_status()


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--model", default="text-gen")
    ap.add_argument("--hold", type=float, default=30, help="seconds per step")
    ap.add_argument("--interval", type=float, default=5)
    ap.add_argument("--window", default="30s")
    ap.add_argument("--max-error-delta", type=float, default=0.02, help="canary minus stable error rate")
    ap.add_argument("--max-latency-ratio", type=float, default=1.5, help="canary p95 / stable p95")
    ap.add_argument("--min-requests", type=float, default=20, help="canary samples needed to judge")
    args = ap.parse_args()
    admin = json.loads(Path(os.environ.get("KEYS_FILE", ".keys.json")).read_text())["admin"]

    for pct in STEPS:
        set_flag(admin, args.model, pct)
        print(f"[{time.strftime('%H:%M:%S')}] canary -> {pct}%", flush=True)
        step_end = time.time() + args.hold
        time.sleep(min(args.interval, args.hold))
        while True:
            c, s = stats(args.model, "canary", args.window), stats(args.model, "stable", args.window)
            line = (
                f"    canary {c['requests']:.0f} req err={c['error_rate']:.1%} p95={c['p95_s']} | "
                f"stable {s['requests']:.0f} req err={s['error_rate']:.1%} p95={s['p95_s']}"
            )
            print(line, flush=True)
            if c["requests"] >= args.min_requests:
                reason = None
                if c["error_rate"] > s["error_rate"] + args.max_error_delta:
                    reason = f"error rate {c['error_rate']:.1%} vs stable {s['error_rate']:.1%}"
                elif (
                    c["p95_s"]
                    and s["p95_s"]
                    and c["p95_s"] > max(args.max_latency_ratio * s["p95_s"], s["p95_s"] + 0.01)
                ):
                    reason = f"p95 {c['p95_s'] * 1000:.0f} ms vs stable {s['p95_s'] * 1000:.0f} ms"
                if reason:
                    set_flag(admin, args.model, 0)
                    print(f"[{time.strftime('%H:%M:%S')}] ROLLBACK at {pct}%: {reason}. canary -> 0%")
                    return 1
            if time.time() >= step_end:
                break
            time.sleep(args.interval)
    print(f"[{time.strftime('%H:%M:%S')}] PROMOTED: canary healthy at every step")
    return 0


if __name__ == "__main__":
    sys.exit(main())
