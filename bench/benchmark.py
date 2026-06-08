"""
GridSync vs Redis baseline benchmark.

Measures p50/p99/p999 latency and throughput under:
  - Uniform random key workload
  - Skewed (Zipfian) workload that stresses hot-key handling

Usage:
    python bench/benchmark.py [--mode gridsync|redis] [--skew] [--requests 100000]
"""

from __future__ import annotations

import argparse
import asyncio
import random
import statistics
import time
from typing import List


# ---------------------------------------------------------------------------
# Zipfian key generator (approximates real-world skew)
# ---------------------------------------------------------------------------

class ZipfianGenerator:
    def __init__(self, n_keys: int, skew: float = 1.1):
        self._n = n_keys
        self._skew = skew
        self._zeta = sum(1.0 / (i ** skew) for i in range(1, n_keys + 1))

    def next_key(self) -> str:
        u = random.random()
        cumulative = 0.0
        for i in range(1, self._n + 1):
            cumulative += (1.0 / (i ** self._skew)) / self._zeta
            if u <= cumulative:
                return f"key:{i:06d}"
        return f"key:{self._n:06d}"


# ---------------------------------------------------------------------------
# Benchmark runners
# ---------------------------------------------------------------------------

async def run_gridsync(nodes: List[dict], requests: int, skewed: bool, warmup: int = 0) -> List[float]:
    from gridsync.network.cluster_client import ClusterClient

    client = ClusterClient(nodes)
    await client.connect()
    for i in range(warmup):
        key = gen.next_key() if gen else f"key:{random.randint(0, 9999):06d}"
        await client.get(key)


    value = b"x" * 128
    gen = ZipfianGenerator(1000) if skewed else None
    latencies = []

    for i in range(requests):
        key = gen.next_key() if gen else f"key:{random.randint(0, 9999):06d}"
        t0 = time.perf_counter()
        result = await client.get(key)
        if result is None:
            await client.set(key, value, ttl=300)
        latencies.append((time.perf_counter() - t0) * 1000)  # ms

    await client.close()
    return latencies


async def run_redis(host: str, port: int, requests: int, skewed: bool, warmup: int = 0) -> List[float]:
    import redis.asyncio as aioredis

    r = aioredis.Redis(host=host, port=port, decode_responses=False)
    for i in range(warmup):
        key = gen.next_key() if gen else f"key:{random.randint(0, 9999):06d}"
        await r.get(key)

    value = b"x" * 128
    gen = ZipfianGenerator(1000) if skewed else None
    latencies = []

    for i in range(requests):
        key = gen.next_key() if gen else f"key:{random.randint(0, 9999):06d}"
        t0 = time.perf_counter()
        result = await r.get(key)
        if result is None:
            await r.set(key, value, ex=300)
        latencies.append((time.perf_counter() - t0) * 1000)

    await r.aclose()
    return latencies


# ---------------------------------------------------------------------------
# Stats
# ---------------------------------------------------------------------------

def print_stats(label: str, latencies: List[float]) -> None:
    latencies_sorted = sorted(latencies)
    n = len(latencies_sorted)
    p = lambda pct: latencies_sorted[int(pct / 100 * n)]
    print(f"\n{'='*50}")
    print(f"  {label}")
    print(f"{'='*50}")
    print(f"  Requests : {n:,}")
    print(f"  p50      : {p(50):.3f} ms")
    print(f"  p95      : {p(95):.3f} ms")
    print(f"  p99      : {p(99):.3f} ms")
    print(f"  p99.9    : {p(99.9):.3f} ms")
    print(f"  mean     : {statistics.mean(latencies_sorted):.3f} ms")
    print(f"  stdev    : {statistics.stdev(latencies_sorted):.3f} ms")
    total_s = sum(latencies) / 1000
    print(f"  throughput: {n / total_s:,.0f} ops/sec")


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

async def main() -> None:
    parser = argparse.ArgumentParser(description="GridSync vs Redis benchmark")
    parser.add_argument("--mode", choices=["gridsync", "redis", "both"], default="both")
    parser.add_argument("--skew", action="store_true", help="Use Zipfian workload")
    parser.add_argument("--requests", type=int, default=50_000)
    parser.add_argument("--redis-host", default="localhost")
    parser.add_argument("--redis-port", type=int, default=6379)
    parser.add_argument(
        "--gridsync-nodes",
        default="localhost:7000,localhost:7001,localhost:7002",
        help="Comma-separated host:port list",
        
    )
    parser.add_argument("--warmup", type=int, default=1000, help="Requests to run before recording latencies")

    args = parser.parse_args()
    lats = await run_gridsync(nodes, args.requests, args.skew, args.warmup)


    workload = "Zipfian (skewed)" if args.skew else "Uniform random"
    print(f"Workload: {workload}  |  Requests: {args.requests:,}")

    lats = await run_redis(args.redis_host, args.redis_port, args.requests, args.skew, args.warmup)

    if args.mode in ("gridsync", "both"):
        nodes = []
        for i, addr in enumerate(args.gridsync_nodes.split(",")):
            host, port = addr.strip().split(":")
            nodes.append({"node_id": f"node{i}", "host": host, "client_port": int(port)})
        try:
            lats = await run_gridsync(nodes, args.requests, args.skew)
            print_stats("GridSync", lats)
        except Exception as exc:
            print(f"GridSync benchmark failed: {exc}")

    if args.mode in ("redis", "both"):
        try:
            lats = await run_redis(args.redis_host, args.redis_port, args.requests, args.skew)
            print_stats("Redis", lats)
        except Exception as exc:
            print(f"Redis benchmark failed: {exc}")


if __name__ == "__main__":
    asyncio.run(main())
