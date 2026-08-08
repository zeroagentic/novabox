"""Proxy concurrency ceiling benchmark.

Ramps concurrent connections through the gateway and finds the highest
level with >=85% success and sane latency. Result = safe WORKERS value.

Uses the real farm target (app.blackbox.ai) so the test matches reality.
"""
import asyncio
import statistics
import time

import httpx

PROXY_FILE = "proxies.txt"
TARGET = "https://app.blackbox.ai/signup"
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/136.0.0.0 Safari/537.36")
LEVELS = [8, 12, 16, 24, 32, 48, 64]
REQ_TIMEOUT = 20


def load_proxy() -> str:
    line = open(PROXY_FILE).read().strip().splitlines()[0]
    p = line.split(":")
    return f"http://{p[2]}:{p[3]}@{p[0]}:{p[1]}" if len(p) == 4 else f"http://{p[0]}:{p[1]}"


async def one_request(client) -> tuple[bool, float]:
    t0 = time.monotonic()
    try:
        r = await client.get(TARGET, timeout=REQ_TIMEOUT)
        ok = r.status_code in (200, 302, 307)
    except Exception:
        ok = False
    return ok, time.monotonic() - t0


async def bench_level(proxy: str, n: int) -> dict:
    async with httpx.AsyncClient(proxy=proxy, headers={"User-Agent": UA}) as client:
        results = await asyncio.gather(*(one_request(client) for _ in range(n)))
    oks = [r[1] for r in results if r[0]]
    return {
        "n": n,
        "ok": len(oks),
        "fail": n - len(oks),
        "rate": len(oks) / n,
        "p50": statistics.median(oks) if oks else None,
        "p95": sorted(oks)[int(len(oks) * 0.95)] if len(oks) > 1 else (oks[0] if oks else None),
    }


async def main():
    proxy = load_proxy()
    print(f"proxy gateway: {proxy.split('@')[1]}")
    print(f"target: {TARGET} | timeout {REQ_TIMEOUT}s\n")
    print(f"{'workers':>8} {'ok':>4} {'fail':>5} {'rate':>7} {'p50':>7} {'p95':>7}")
    best = None
    for n in LEVELS:
        r = await bench_level(proxy, n)
        p50 = f"{r['p50']:.1f}s" if r['p50'] else "-"
        p95 = f"{r['p95']:.1f}s" if r['p95'] else "-"
        print(f"{r['n']:>8} {r['ok']:>4} {r['fail']:>5} {r['rate']*100:>6.0f}% {p50:>7} {p95:>7}", flush=True)
        if r["rate"] >= 0.85 and (r["p95"] is None or r["p95"] < REQ_TIMEOUT * 0.7):
            best = n
        else:
            break  # ceiling passed — stop ramping
        await asyncio.sleep(3)  # let the gateway recover between levels
    print(f"\nRESULT: max safe concurrency = {best}")


asyncio.run(main())
