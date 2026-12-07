"""End-to-end check against a running stack (``make up && make seed`` first).

Exercises every path through the real gateway, workers, Redis, Postgres, Kafka and ClickHouse and
prints PASS/FAIL per check. Exits non-zero on any failure.
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
import time
from pathlib import Path

import httpx
import websockets

BASE = os.environ.get("GATEWAY_URL", "http://127.0.0.1:8080")
WS = BASE.replace("http", "ws", 1) + "/v1/stream"
KEYS = json.loads(Path(os.environ.get("KEYS_FILE", ".keys.json")).read_text())
results: list[tuple[str, bool, str]] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    results.append((name, ok, detail))
    print(f"{'PASS' if ok else 'FAIL'}  {name}" + (f"  ({detail})" if detail else ""))


def h(key: str) -> dict:
    return {"Authorization": f"Bearer {KEYS[key]}"}


async def main() -> int:
    async with httpx.AsyncClient(base_url=BASE, timeout=10) as c:
        r = await c.get("/readyz")
        check("readyz: redis, postgres and stable workers up", r.status_code == 200, r.text[:120])

        r = await c.post("/v1/infer", json={"model": "text-gen", "input": "hi"})
        check("no key -> 401", r.status_code == 401)
        r = await c.post(
            "/v1/infer",
            json={"model": "text-gen", "input": "hi"},
            headers={"Authorization": "Bearer ig_aaaaaaaaaaaa_wrong"},
        )
        check("unknown key -> 401", r.status_code == 401)
        r = await c.put("/admin/flags/text-gen", json={"canary_percent": 10}, headers=h("pro"))
        check("non-admin on admin route -> 403", r.status_code == 403)

        await c.put("/admin/flags/text-gen", json={"canary_percent": 0}, headers=h("admin"))
        await asyncio.sleep(2.1)  # flag cache TTL
        r = await c.post(
            "/v1/infer",
            json={"model": "text-gen", "input": "hello big world", "max_tokens": 16},
            headers=h("pro"),
        )
        body = r.json()
        check(
            "HTTP text-gen via gRPC worker",
            r.status_code == 200 and body["output"] == "Echo: world big hello",
            f"{body.get('output')!r} served_by={body.get('served_by')} {body.get('latency_ms')} ms",
        )
        check("rate-limit headers present", "x-ratelimit-remaining" in r.headers)
        r = await c.post(
            "/v1/infer", json={"model": "classify", "input": "this API is great and fast"}, headers=h("pro")
        )
        check(
            "HTTP classify",
            r.status_code == 200 and r.json()["output"].startswith("positive"),
            r.json()["output"],
        )
        r = await c.post("/v1/infer", json={"model": "nope", "input": "x"}, headers=h("pro"))
        check("unknown model -> 404", r.status_code == 404)
        r = await c.post("/v1/infer", json={"model": "text-gen", "input": ""}, headers=h("pro"))
        check("invalid body -> 422", r.status_code == 422)

        # WebSocket streaming, header auth and first-message auth
        async with websockets.connect(WS, additional_headers=h("pro")) as ws:
            ready = json.loads(await ws.recv())
            await ws.send(json.dumps({"model": "text-gen", "input": "one two three", "max_tokens": 8}))
            tokens, done = [], None
            while done is None:
                ev = json.loads(await ws.recv())
                if ev["type"] == "token":
                    tokens.append(ev["token"])
                else:
                    done = ev
            check(
                "WebSocket token streaming",
                ready["type"] == "ready"
                and done["type"] == "done"
                and "".join(tokens).strip() == "Echo: three two one",
                f"{len(tokens)} tokens",
            )
            await ws.send(json.dumps({"model": "classify", "input": "x"}))
            ev = json.loads(await ws.recv())
            check("WebSocket rejects streaming a unary model", ev["type"] == "error" and ev["status"] == 400)
        async with websockets.connect(WS) as ws:
            await ws.send(json.dumps({"api_key": KEYS["free"]}))
            check("WebSocket first-message auth", json.loads(await ws.recv())["type"] == "ready")
        async with websockets.connect(WS) as ws:
            await ws.send(json.dumps({"api_key": "ig_aaaaaaaaaaaa_bad"}))
            ev = json.loads(await ws.recv())
            check("WebSocket bad key -> error + close", ev.get("status") == 401)

        # Rate limiting: free tier is 5 rps, burst 10
        codes = []
        for _ in range(15):
            r = await c.post("/v1/infer", json={"model": "classify", "input": "x"}, headers=h("free"))
            codes.append(r.status_code)
        n429 = codes.count(429)
        check(
            "free tier rate limited (burst 10)",
            codes[:9].count(200) == 9 and n429 >= 4,
            f"{codes.count(200)} ok, {n429} x 429, Retry-After={r.headers.get('retry-after')}",
        )

        # Async jobs on Redis Streams
        r = await c.post("/v1/jobs", json={"model": "text-gen", "input": "queued job"}, headers=h("pro"))
        job = r.json()
        check("job enqueued on high lane (pro)", r.status_code == 202 and job["lane"] == "jobs:high")
        status = None
        for _ in range(50):
            status = (await c.get(f"/v1/jobs/{job['id']}", headers=h("pro"))).json()
            if status["status"] in ("succeeded", "failed"):
                break
            await asyncio.sleep(0.1)
        check(
            "job completed by runner",
            status["status"] == "succeeded" and status["result"]["output"] == "Echo: job queued",
        )
        r = await c.get(f"/v1/jobs/{job['id']}", headers=h("pro_other_tenant"))
        check("other tenant cannot see the job", r.status_code == 404)

        # Canary: 100% to canary, then a failing canary falls back to stable
        await c.put("/admin/flags/text-gen", json={"canary_percent": 100}, headers=h("admin"))
        await asyncio.sleep(2.1)
        r = await c.post("/v1/infer", json={"model": "text-gen", "input": "x"}, headers=h("pro"))
        check(
            "canary flag at 100% routes to canary",
            r.json().get("worker_version") == "v2-canary",
            r.json().get("worker_version"),
        )
        await c.put("/admin/flags/text-gen", json={"canary_percent": 0}, headers=h("admin"))

        # Key lifecycle through the admin API
        r = await c.post("/admin/keys", json={"tenant": "smoke", "tier": "free"}, headers=h("admin"))
        new = r.json()
        ok1 = (await c.get("/v1/models", headers={"X-API-Key": new["api_key"]})).status_code == 200
        await c.delete(f"/admin/keys/{new['key_id']}", headers=h("admin"))
        r2 = await c.get("/v1/models", headers={"X-API-Key": new["api_key"]})
        check("create key -> works; revoke -> 401 immediately", ok1 and r2.status_code == 401)

        # Usage analytics: Kafka -> ClickHouse -> /v1/usage (SKIP_USAGE where there is no Kafka)
        if not os.environ.get("SKIP_USAGE"):
            usage = None
            deadline = time.time() + 20
            while time.time() < deadline:
                r = await c.get("/v1/usage?hours=1", headers=h("pro"))
                if r.status_code == 200 and r.json()["models"]:
                    usage = r.json()
                    if sum(m["requests"] for m in usage["models"]) >= 4:
                        break
                await asyncio.sleep(1)
            check(
                "usage events reach ClickHouse via Kafka",
                bool(usage and usage["models"]),
                json.dumps(usage["models"][0]) if usage and usage["models"] else "none",
            )
            r = await c.get("/v1/usage?hours=1", headers=h("pro_other_tenant"))
            other = r.json()["models"] if r.status_code == 200 else None
            check("usage is per tenant", other == [], f"{other}")

        r = await c.get("/metrics")
        check("Prometheus metrics exposed", "gateway_requests_total" in r.text)

    failed = [n for n, ok, _ in results if not ok]
    print(f"\n{len(results) - len(failed)}/{len(results)} passed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
