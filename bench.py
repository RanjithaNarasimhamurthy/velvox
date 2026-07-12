"""Benchmark script for Velox.

Runs 10,000 SET operations followed by 10,000 GET operations against a
running Velox server, spread across 10 concurrent client threads (each
thread holds its own TCP connection and issues its share of the
operations). For each phase it reports total wall-clock time, throughput
in operations per second, and P50/P95/P99 per-operation latency.

Usage::

    python3 bench.py [--host 127.0.0.1] [--port 6379]
                     [--ops 10000] [--clients 10]

The server must already be running. Note that AOF persistence fsyncs every
write, so SET throughput measures durable writes; point ``--aof-path`` at
a fast disk (or run the server with defaults) for representative numbers.
"""

from __future__ import annotations

import argparse
import sys
import threading
import time
from typing import Callable, List

from client import VeloxClient


class PhaseResult:
    """Aggregated timing results for one benchmark phase (SET or GET).

    Args:
        name: Human-readable phase name, e.g. ``"SET"``.
        total_seconds: Wall-clock duration of the whole phase.
        latencies: Per-operation latencies in seconds, from all threads.
    """

    def __init__(self, name: str, total_seconds: float, latencies: List[float]) -> None:
        """Store raw measurements; derived stats are computed on report()."""
        self.name = name
        self.total_seconds = total_seconds
        self.latencies = latencies

    def percentile(self, pct: float) -> float:
        """Return the ``pct`` percentile latency in seconds (nearest-rank method)."""
        if not self.latencies:
            return 0.0
        ordered = sorted(self.latencies)
        rank = max(0, min(len(ordered) - 1, int(round(pct / 100.0 * len(ordered))) - 1))
        return ordered[rank]

    def report(self) -> str:
        """Format this phase's results as a human-readable block."""
        count = len(self.latencies)
        ops_per_sec = count / self.total_seconds if self.total_seconds > 0 else 0.0
        return (
            f"{self.name}: {count} ops in {self.total_seconds:.3f}s\n"
            f"  throughput: {ops_per_sec:,.0f} ops/sec\n"
            f"  latency p50: {self.percentile(50) * 1000:.3f} ms\n"
            f"  latency p95: {self.percentile(95) * 1000:.3f} ms\n"
            f"  latency p99: {self.percentile(99) * 1000:.3f} ms"
        )


def _worker(
    host: str,
    port: int,
    commands: List[str],
    latencies_out: List[float],
    errors_out: List[str],
) -> None:
    """Run one thread's share of the benchmark over a dedicated connection.

    Appends each operation's latency (seconds) to ``latencies_out`` and any
    error strings to ``errors_out``. Lists are only appended to (never
    resized/reassigned), which is thread-safe under the GIL, and each
    worker gets its own lists anyway.
    """
    try:
        with VeloxClient(host=host, port=port) as client:
            for command in commands:
                start = time.perf_counter()
                response = client.execute(command)
                latencies_out.append(time.perf_counter() - start)
                if response.startswith("ERROR"):
                    errors_out.append(f"{command!r} -> {response}")
    except OSError as exc:
        errors_out.append(f"connection failed: {exc}")


def run_phase(
    name: str,
    host: str,
    port: int,
    num_clients: int,
    command_for: Callable[[int], str],
    total_ops: int,
) -> PhaseResult:
    """Run one benchmark phase with ``total_ops`` split across ``num_clients`` threads.

    Args:
        name: Phase label for the report.
        host: Server host.
        port: Server port.
        num_clients: Number of concurrent client threads.
        command_for: Maps an operation index (0..total_ops-1) to a command line.
        total_ops: Total operations across all threads.

    Returns:
        A :class:`PhaseResult` with wall time and every operation's latency.
    """
    per_thread_latencies: List[List[float]] = [[] for _ in range(num_clients)]
    per_thread_errors: List[List[str]] = [[] for _ in range(num_clients)]

    # Partition operation indices contiguously: thread t gets ops [lo, hi).
    threads: List[threading.Thread] = []
    base, extra = divmod(total_ops, num_clients)
    lo = 0
    for t in range(num_clients):
        hi = lo + base + (1 if t < extra else 0)
        commands = [command_for(i) for i in range(lo, hi)]
        thread = threading.Thread(
            target=_worker,
            args=(host, port, commands, per_thread_latencies[t], per_thread_errors[t]),
        )
        threads.append(thread)
        lo = hi

    start = time.perf_counter()
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    total_seconds = time.perf_counter() - start

    errors = [e for errs in per_thread_errors for e in errs]
    if errors:
        print(f"{name}: {len(errors)} errors, e.g. {errors[0]}", file=sys.stderr)

    latencies = [lat for lats in per_thread_latencies for lat in lats]
    return PhaseResult(name, total_seconds, latencies)


def main() -> None:
    """CLI entry point: run the SET phase then the GET phase and print results."""
    parser = argparse.ArgumentParser(description="Velox benchmark")
    parser.add_argument("--host", default="127.0.0.1", help="Server host (default: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=6379, help="Server port (default: 6379)")
    parser.add_argument("--ops", type=int, default=10_000, help="Operations per phase (default: 10000)")
    parser.add_argument("--clients", type=int, default=10, help="Concurrent client threads (default: 10)")
    args = parser.parse_args()

    print(f"Benchmarking Velox at {args.host}:{args.port} "
          f"({args.ops} SETs + {args.ops} GETs, {args.clients} concurrent clients)\n")

    set_result = run_phase(
        "SET", args.host, args.port, args.clients,
        lambda i: f"SET bench:key:{i} value{i}", args.ops,
    )
    print(set_result.report())
    print()

    get_result = run_phase(
        "GET", args.host, args.port, args.clients,
        lambda i: f"GET bench:key:{i}", args.ops,
    )
    print(get_result.report())
    print()

    combined_ops = len(set_result.latencies) + len(get_result.latencies)
    combined_time = set_result.total_seconds + get_result.total_seconds
    print(f"TOTAL: {combined_ops} ops in {combined_time:.3f}s "
          f"({combined_ops / combined_time:,.0f} ops/sec overall)")


if __name__ == "__main__":
    main()
