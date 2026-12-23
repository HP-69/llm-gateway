"""Overload experiment on a SIMULATED backend. Usage: python -m bench.run"""
import asyncio, json, random, statistics, time
from collections import Counter
from pathlib import Path

import httpx

from fake_backend.app import create_backend
from gateway.app import create_app
from gateway.testing import serve

RATE, SECONDS, DEADLINE, SEEDS = 50, 6, 1.5, 3


def workload(seed):
    rng, t, jobs = random.Random(seed), 0.0, []
    while (t := t + rng.expovariate(RATE)) < SECONDS:
        long = rng.random() < 0.2
        jobs.append((t, rng.randint(40, 120) if long else rng.randint(4, 16), 150 if long else 32))
    return jobs


async def drive(url, jobs):
    async with httpx.AsyncClient(timeout=60, limits=httpx.Limits(max_connections=None)) as client:
        async def one(at, length, max_tokens):
            await asyncio.sleep(at)
            start = time.monotonic()
            r = await client.post(f"{url}/v1/completions", json={
                "prompt": f"len={length}", "max_tokens": max_tokens, "deadline": DEADLINE})
            latency = time.monotonic() - start
            if r.status_code == 200 and "[DONE]" in r.text:
                return at, "good" if latency <= DEADLINE else "late", latency
            return at, "rejected" if r.status_code == 429 else "failed", latency
        return await asyncio.gather(*(one(*j) for j in jobs))


rows, replay = [], {}
for policy in ["fifo", "concurrency", "tokens", "deadline"]:
    for seed in range(SEEDS):
        with serve(create_backend(0.01, slots=4)) as a, serve(create_backend(0.01, slots=4)) as b, \
                serve(create_app([a, b], policy=policy, slots=8)) as g:
            out = asyncio.run(drive(g, workload(seed)))
        kinds = Counter(k for _, k, _ in out)
        done = sorted(l for _, k, l in out if k in ("good", "late"))
        rows.append({"policy": policy, "seed": seed, "requests": len(out), **kinds,
                     "goodput": kinds["good"] / SECONDS, "p99": done[int(.99 * (len(done) - 1))]})
        if seed == 0:
            replay[policy] = [Counter(k for at, k, _ in out if int(at) == s) for s in range(SECONDS)]

table = ["Simulated backend, one machine. Mean of 3 seeds (goodput range in brackets).", "",
         "| Policy | On-time req/s | p99 s (completed) | Rejected |", "|---|---|---|---|"]
for policy in replay:
    r = [x for x in rows if x["policy"] == policy]
    g = [x["goodput"] for x in r]
    rejected = sum(x.get("rejected", 0) for x in r) / sum(x["requests"] for x in r)
    table.append(f"| {policy} | {statistics.mean(g):.1f} ({min(g):.1f}-{max(g):.1f}) | "
                 f"{statistics.mean(x['p99'] for x in r):.2f} | {rejected:.0%} |")
Path("results/results.json").write_text(json.dumps(rows, indent=1))
Path("results/RESULTS.md").write_text("\n".join(table) + "\n")
Path("demo/data.js").write_text("const RUNS = " + json.dumps(replay) + ";\n")
print("\n".join(table))
