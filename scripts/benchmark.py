#!/usr/bin/env python3
"""Benchmark script comparing WAL fsync ON vs OFF on kv_node + concurrent shared_mutex reads."""

import argparse
import os
import socket
import statistics
import subprocess
import sys
import tempfile
import threading
import time


class LineClient:
    def __init__(self, host: str, port: int, timeout: float = 30.0) -> None:
        self.sock = socket.create_connection((host, port), timeout=timeout)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.reader = self.sock.makefile("r", encoding="utf-8", newline="\n")

    def cmd(self, line: str) -> str:
        self.sock.sendall((line + "\n").encode("utf-8"))
        resp = self.reader.readline()
        if not resp:
            raise RuntimeError(f"Connection closed awaiting {line!r}")
        return resp.rstrip("\r\n")

    def close(self) -> None:
        try:
            self.reader.close()
        finally:
            self.sock.close()


def start_node(bin_path: str, port: int, wal_dir: str, no_fsync: bool) -> subprocess.Popen[str]:
    cmd = [
        bin_path,
        "--host",
        "127.0.0.1",
        "--port",
        str(port),
        "--threads",
        "8",
        "--queue-size",
        "1024",
        "--wal-dir",
        wal_dir,
    ]
    if no_fsync:
        cmd.append("--no-fsync")
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    deadline = time.monotonic() + 10.0
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            out = proc.stdout.read() if proc.stdout else ""
            raise RuntimeError(f"kv_node exited prematurely ({proc.returncode}):\n{out}")
        try:
            c = LineClient("127.0.0.1", port, timeout=1.0)
            try:
                if c.cmd("PING") == "PONG":
                    return proc
            finally:
                c.close()
        except OSError:
            time.sleep(0.05)
    proc.kill()
    proc.wait()
    raise TimeoutError("Timed out starting kv_node")


def stop_node(proc: subprocess.Popen[str]) -> None:
    proc.terminate()
    try:
        proc.wait(timeout=5.0)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=5.0)
    if proc.stdout:
        proc.stdout.close()


def percentile(sorted_vals: list[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = min(len(sorted_vals) - 1, max(0, int(round((pct / 100.0) * (len(sorted_vals) - 1)))))
    return sorted_vals[idx]


def bench_seq_writes(bin_path: str, port: int, wal_root: str, ops: int, no_fsync: bool) -> dict[str, float]:
    with tempfile.TemporaryDirectory(prefix="kv_bench_", dir=wal_root) as wal_dir:
        proc = start_node(bin_path, port, wal_dir, no_fsync=no_fsync)
        lat_ms: list[float] = []
        try:
            c = LineClient("127.0.0.1", port)
            try:
                # Warmup
                for i in range(20):
                    assert c.cmd(f"SET warm_{i} payload_0123456789abcdef") == "OK"

                t_start = time.perf_counter()
                for i in range(ops):
                    t0 = time.perf_counter()
                    assert c.cmd(f"SET bench_seq_{i} value_payload_0123456789abcdef_{i}") == "OK"
                    lat_ms.append((time.perf_counter() - t0) * 1000.0)
                elapsed = time.perf_counter() - t_start
                assert c.cmd("QUIT") == "BYE"
            finally:
                c.close()
        finally:
            stop_node(proc)

        wal_bytes = os.path.getsize(os.path.join(wal_dir, "wal.log"))
        lat_ms.sort()
        return {
            "ops": float(ops),
            "elapsed_s": elapsed,
            "ops_per_s": ops / elapsed,
            "avg_ms": statistics.fmean(lat_ms),
            "p50_ms": percentile(lat_ms, 50.0),
            "p95_ms": percentile(lat_ms, 95.0),
            "p99_ms": percentile(lat_ms, 99.0),
            "wal_bytes": float(wal_bytes),
        }


def bench_concurrent_writes(
    bin_path: str, port: int, wal_root: str, threads: int, ops_per_thread: int, no_fsync: bool
) -> dict[str, float]:
    with tempfile.TemporaryDirectory(prefix="kv_bench_conc_", dir=wal_root) as wal_dir:
        proc = start_node(bin_path, port, wal_dir, no_fsync=no_fsync)
        all_lats: list[list[float]] = [[] for _ in range(threads)]
        barrier = threading.Barrier(threads)
        try:
            def worker(tid: int) -> None:
                c = LineClient("127.0.0.1", port)
                try:
                    assert c.cmd("PING") == "PONG"
                    barrier.wait(timeout=15.0)
                    lats: list[float] = []
                    for i in range(ops_per_thread):
                        t0 = time.perf_counter()
                        assert c.cmd(f"SET conc_{tid}_{i} payload_0123456789_{i}") == "OK"
                        lats.append((time.perf_counter() - t0) * 1000.0)
                    all_lats[tid] = lats
                    assert c.cmd("QUIT") == "BYE"
                finally:
                    c.close()

            workers = [threading.Thread(target=worker, args=(tid,)) for tid in range(threads)]
            t_start = time.perf_counter()
            for w in workers:
                w.start()
            for w in workers:
                w.join()
            elapsed = time.perf_counter() - t_start
        finally:
            stop_node(proc)

        merged = sorted(x for sub in all_lats for x in sub)
        total_ops = len(merged)
        return {
            "ops": float(total_ops),
            "elapsed_s": elapsed,
            "ops_per_s": total_ops / elapsed,
            "avg_ms": statistics.fmean(merged),
            "p50_ms": percentile(merged, 50.0),
            "p95_ms": percentile(merged, 95.0),
            "p99_ms": percentile(merged, 99.0),
        }


def bench_concurrent_reads(
    bin_path: str, port: int, wal_root: str, threads: int, ops_per_thread: int
) -> dict[str, float]:
    with tempfile.TemporaryDirectory(prefix="kv_bench_read_", dir=wal_root) as wal_dir:
        proc = start_node(bin_path, port, wal_dir, no_fsync=True)
        try:
            seed = LineClient("127.0.0.1", port)
            try:
                for i in range(1000):
                    assert seed.cmd(f"SET read_k_{i} value_{i}") == "OK"
                assert seed.cmd("QUIT") == "BYE"
            finally:
                seed.close()

            all_lats: list[list[float]] = [[] for _ in range(threads)]
            barrier = threading.Barrier(threads)

            def worker(tid: int) -> None:
                c = LineClient("127.0.0.1", port)
                try:
                    assert c.cmd("PING") == "PONG"
                    barrier.wait(timeout=15.0)
                    lats: list[float] = []
                    for i in range(ops_per_thread):
                        k = f"read_k_{(tid * 31 + i) % 1000}"
                        t0 = time.perf_counter()
                        resp = c.cmd(f"GET {k}")
                        assert resp.startswith("VALUE ")
                        lats.append((time.perf_counter() - t0) * 1000.0)
                    all_lats[tid] = lats
                    assert c.cmd("QUIT") == "BYE"
                finally:
                    c.close()

            workers = [threading.Thread(target=worker, args=(tid,)) for tid in range(threads)]
            t_start = time.perf_counter()
            for w in workers:
                w.start()
            for w in workers:
                w.join()
            elapsed = time.perf_counter() - t_start
        finally:
            stop_node(proc)

        merged = sorted(x for sub in all_lats for x in sub)
        total_ops = len(merged)
        return {
            "ops": float(total_ops),
            "elapsed_s": elapsed,
            "ops_per_s": total_ops / elapsed,
            "avg_ms": statistics.fmean(merged),
            "p50_ms": percentile(merged, 50.0),
            "p95_ms": percentile(merged, 95.0),
            "p99_ms": percentile(merged, 99.0),
        }


def fmt(name: str, r: dict[str, float]) -> str:
    return (
        f"| {name} | {int(r['ops'])} | {r['elapsed_s']:.3f}s | {r['ops_per_s']:.1f} | "
        f"{r['avg_ms']:.3f} | {r['p50_ms']:.3f} | {r['p95_ms']:.3f} | {r['p99_ms']:.3f} |"
    )


def main() -> int:
    parser = argparse.ArgumentParser(description="Benchmark fsync ON vs OFF on kv_node")
    parser.add_argument("--bin", default="./build/release/kv_node")
    parser.add_argument("--wal-root", default="/var/tmp")
    parser.add_argument("--seq-ops", type=int, default=500)
    parser.add_argument("--conc-threads", type=int, default=16)
    parser.add_argument("--conc-ops", type=int, default=50)
    parser.add_argument("--read-threads", type=int, default=32)
    parser.add_argument("--read-ops", type=int, default=1000)
    parser.add_argument("--base-port", type=int, default=19300)
    args = parser.parse_args()

    seq_on = bench_seq_writes(args.bin, args.base_port, args.wal_root, args.seq_ops, no_fsync=False)
    seq_off = bench_seq_writes(args.bin, args.base_port + 1, args.wal_root, args.seq_ops, no_fsync=True)

    conc_on = bench_concurrent_writes(
        args.bin, args.base_port + 2, args.wal_root, args.conc_threads, args.conc_ops, no_fsync=False
    )
    conc_off = bench_concurrent_writes(
        args.bin, args.base_port + 3, args.wal_root, args.conc_threads, args.conc_ops, no_fsync=True
    )

    read_32 = bench_concurrent_reads(
        args.bin, args.base_port + 4, args.wal_root, args.read_threads, args.read_ops
    )

    print(f"Benchmark binary: {args.bin} | WAL filesystem root: {args.wal_root}")
    print("| Workload | Ops | Elapsed | Throughput (ops/s) | Avg (ms) | p50 (ms) | p95 (ms) | p99 (ms) |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|")
    print(fmt("Seq SET (fsync ON)", seq_on))
    print(fmt("Seq SET (fsync OFF / --no-fsync)", seq_off))
    print(fmt(f"{args.conc_threads}T Concurrent SET (fsync ON)", conc_on))
    print(fmt(f"{args.conc_threads}T Concurrent SET (fsync OFF)", conc_off))
    print(fmt(f"{args.read_threads}T Concurrent GET (shared_mutex)", read_32))
    print(
        f"Speedup (fsync OFF vs ON): sequential={seq_off['ops_per_s'] / seq_on['ops_per_s']:.2f}x, "
        f"concurrent={conc_off['ops_per_s'] / conc_on['ops_per_s']:.2f}x"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
