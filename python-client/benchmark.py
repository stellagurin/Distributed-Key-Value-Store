#!/usr/bin/env python3
"""Async benchmark: 10k PUT + 10k GET, concurrency up to 1000."""
import argparse, asyncio, csv, json, math, os, statistics, subprocess, time, uuid
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote
import aiohttp

NODES = ["http://localhost:8084", "http://localhost:8085", "http://localhost:8086"]

def pct(xs, p):
    return sorted(xs)[max(0, math.ceil(p * len(xs) / 100) - 1)] if xs else None

async def request(session, sem, method, url, payload=None):
    async with sem:
        start = time.perf_counter()
        try:
            async with session.request(method, url, json=payload) as r:
                raw = await r.text()
                try: body = json.loads(raw) if raw else {}
                except json.JSONDecodeError: body = {"raw": raw[:200]}
                return {"ok": 200 <= r.status < 300, "status": r.status,
                        "ms": (time.perf_counter()-start)*1000, "body": body}
        except (aiohttp.ClientError, asyncio.TimeoutError) as e:
            return {"ok": False, "status": "network_error", "ms": (time.perf_counter()-start)*1000,
                    "body": {"error": str(e)}}

async def wait_cluster(session):
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        try:
            async with session.get(NODES[0] + "/health") as r:
                if r.status == 200: return
        except aiohttp.ClientError: pass
        await asyncio.sleep(2)
    raise RuntimeError("Node 1 did not become healthy")

async def phase(session, sem, label, method, keys, values=None):
    async def one(i, key):
        url = NODES[0] + "/kv/" + quote(key, safe="")
        return await request(session, sem, method, url,
                             {"value": values[i]} if values is not None else None)
    start = time.perf_counter()
    results = await asyncio.gather(*(one(i, k) for i, k in enumerate(keys)))
    wall = time.perf_counter() - start
    lat = [r["ms"] for r in results]
    codes = {}
    for r in results: codes[str(r["status"])] = codes.get(str(r["status"]), 0) + 1
    return {"phase": label, "requests": len(results),
            "successes": sum(r["ok"] for r in results),
            "failures": sum(not r["ok"] for r in results),
            "wall_seconds": round(wall, 3),
            "throughput_req_s": round(sum(r["ok"] for r in results)/wall, 2) if wall else None,
            "avg_latency_ms": round(statistics.fmean(lat), 2) if lat else None,
            "p50_latency_ms": round(pct(lat, 50), 2) if lat else None,
            "p95_latency_ms": round(pct(lat, 95), 2) if lat else None,
            "p99_latency_ms": round(pct(lat, 99), 2) if lat else None,
            "status_codes": codes}, results

async def failure_test(session, sem):
    keys = [f"failure-{uuid.uuid4().hex[:8]}-{i}" for i in range(200)]
    vals = [f"recovery-{i}" for i in range(len(keys))]
    print("Stopping node-3...")
    subprocess.run(["docker", "compose", "stop", "node-3"], check=True)
    try:
        put, _ = await phase(session, sem, "failure_put_node3_down", "PUT", keys, vals)
        get, got = await phase(session, sem, "failure_get_node3_down", "GET", keys)
        get["value_mismatches"] = sum(
            1 for i, r in enumerate(got) if r["ok"] and r["body"].get("value") != vals[i])
    finally:
        print("Restarting node-3...")
        subprocess.run(["docker", "compose", "start", "node-3"], check=False)
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        try:
            async with session.get(NODES[2] + "/health") as r:
                if r.status == 200: break
        except aiohttp.ClientError: pass
        await asyncio.sleep(2)
    repair, _ = await phase(session, sem, "recovery_read_repair", "GET", keys)
    return [put, get, repair]

async def main(a):
    timeout = aiohttp.ClientTimeout(total=a.timeout)
    conn = aiohttp.TCPConnector(limit=a.concurrency, limit_per_host=a.concurrency)
    async with aiohttp.ClientSession(timeout=timeout, connector=conn) as session:
        await wait_cluster(session)
        sem = asyncio.Semaphore(a.concurrency)
        run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")+"-"+uuid.uuid4().hex[:6]
        prefix = "bench-"+run_id
        keys = [f"{prefix}-{i}" for i in range(a.operations)]
        values = [f"value-{i}" for i in range(a.operations)]
        print(f"Running {a.operations:,} PUT + {a.operations:,} GET; concurrency={a.concurrency:,}")
        put, _ = await phase(session, sem, "PUT", "PUT", keys, values)
        get, got = await phase(session, sem, "GET", "GET", keys)
        get["value_mismatches"] = sum(
            1 for i, r in enumerate(got) if r["ok"] and r["body"].get("value") != values[i])
        rows = [put, get]
        if a.failure_test:
            if a.rf != 3: raise SystemExit("--failure-test requires --rf 3")
            rows += await failure_test(session, sem)
        out = Path(a.output_dir); out.mkdir(parents=True, exist_ok=True)
        report = {"run_id": run_id, "timestamp_utc": datetime.now(timezone.utc).isoformat(),
                  "replication_factor": a.rf, "consistency": a.consistency,
                  "concurrency": a.concurrency, "operations_per_phase": a.operations,
                  "results": rows}
        jp, cp = out/f"benchmark-{run_id}.json", out/f"benchmark-{run_id}.csv"
        jp.write_text(json.dumps(report, indent=2)+"\n")
        fields = ["phase","requests","successes","failures","wall_seconds","throughput_req_s",
                  "avg_latency_ms","p50_latency_ms","p95_latency_ms","p99_latency_ms",
                  "value_mismatches","status_codes"]
        with cp.open("w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=fields); w.writeheader()
            for row in rows: w.writerow({**row, "status_codes": json.dumps(row.get("status_codes", {}))})
        for r in rows:
            print(f"{r['phase']}: {r['successes']}/{r['requests']} success; "
                  f"{r['throughput_req_s']} req/s; p95={r['p95_latency_ms']}ms; "
                  f"p99={r['p99_latency_ms']}ms")
        print(f"Saved {jp} and {cp}")

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--concurrency", type=int, default=1000)
    ap.add_argument("--operations", type=int, default=10000, help="PUT count and GET count")
    ap.add_argument("--rf", "--replication-factor", dest="rf", type=int,
                    default=int(os.getenv("REPLICATION_FACTOR", "3")))
    ap.add_argument("--consistency", default=os.getenv("CONSISTENCY", "QUORUM"))
    ap.add_argument("--timeout", type=int, default=30)
    ap.add_argument("--failure-test", action="store_true")
    ap.add_argument("--output-dir", default="benchmark-results")
    args = ap.parse_args()
    if args.concurrency < 1 or args.operations < 1 or args.rf not in (1,2,3):
        ap.error("concurrency/operations must be positive and rf must be 1, 2, or 3")
    asyncio.run(main(args))
