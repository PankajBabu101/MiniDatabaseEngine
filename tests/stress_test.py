#!/usr/bin/env python3
"""32-thread concurrent stress and correctness test for kv_node (Milestone A)."""

import argparse
import socket
import sys
import threading
import time


class LineClient:
    def __init__(self, host: str, port: int, timeout: float = 10.0) -> None:
        self.sock = socket.create_connection((host, port), timeout=timeout)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.reader = self.sock.makefile("r", encoding="utf-8", newline="\n")

    def cmd(self, line: str) -> str:
        self.sock.sendall((line + "\n").encode("utf-8"))
        resp = self.reader.readline()
        if not resp:
            raise RuntimeError(f"Connection closed while awaiting response for: {line}")
        return resp.rstrip("\r\n")

    def pipeline(self, lines: list[str]) -> list[str]:
        payload = "".join(line + "\n" for line in lines).encode("utf-8")
        self.sock.sendall(payload)
        out = []
        for line in lines:
            resp = self.reader.readline()
            if not resp:
                raise RuntimeError(f"Connection closed during pipeline at: {line}")
            out.append(resp.rstrip("\r\n"))
        return out

    def close(self) -> None:
        try:
            self.reader.close()
        finally:
            self.sock.close()


def parse_stats(line: str) -> dict[str, int]:
    if not line.startswith("STATS "):
        raise AssertionError(f"Expected STATS line, got: {line!r}")
    out: dict[str, int] = {}
    for token in line[len("STATS "):].split():
        k, v = token.split("=", 1)
        out[k] = int(v)
    return out


def worker(
    tid: int,
    host: str,
    port: int,
    ops: int,
    barrier: threading.Barrier,
    errors: list[str],
    op_counts: list[int],
) -> None:
    client = None
    local_ops = 0
    try:
        client = LineClient(host, port)
        pong = client.cmd("PING")
        if pong != "PONG":
            raise AssertionError(f"Thread {tid}: PING expected PONG, got {pong!r}")
        local_ops += 1

        barrier.wait(timeout=15.0)

        # Phase 1: Disjoint per-thread keys (strict value verification)
        for i in range(ops):
            key = f"t{tid}_k{i % 32}"
            val1 = f"val_{tid}_{i}"
            val2 = f"upd_{tid}_{i} with spaces"

            assert client.cmd(f"SET {key} {val1}") == "OK"
            assert client.cmd(f"GET {key}") == f"VALUE {val1}"
            assert client.cmd(f"SET {key} {val2}") == "OK"
            assert client.cmd(f"EXISTS {key}") == "1"
            assert client.cmd(f"GET {key}") == f"VALUE {val2}"
            assert client.cmd(f"DEL {key}") == "DELETED"
            assert client.cmd(f"GET {key}") == "NOT_FOUND"
            assert client.cmd(f"EXISTS {key}") == "0"
            local_ops += 8

        # Phase 2: Pipelined ordering check
        for j in range(20):
            pkey = f"pipe_{tid}_{j}"
            resps = client.pipeline([
                f"SET {pkey} first_{j}",
                f"SET {pkey} second_{j}",
                f"GET {pkey}",
                f"DEL {pkey}",
            ])
            expected = ["OK", "OK", f"VALUE second_{j}", "DELETED"]
            if resps != expected:
                raise AssertionError(f"Thread {tid} pipeline mismatch: {resps} != {expected}")
            local_ops += 4

        # Phase 3: Contended hot-key hammer
        for i in range(ops):
            hkey = f"hot_{(tid + i) % 8}"
            r_set = client.cmd(f"SET {hkey} t{tid}_i{i}")
            if r_set != "OK":
                raise AssertionError(f"SET {hkey} unexpected: {r_set!r}")

            r_get = client.cmd(f"GET {hkey}")
            if r_get != "NOT_FOUND" and not r_get.startswith("VALUE t"):
                raise AssertionError(f"GET {hkey} unexpected: {r_get!r}")

            if i % 3 == 0:
                r_del = client.cmd(f"DEL {hkey}")
                if r_del not in ("DELETED", "NOT_FOUND"):
                    raise AssertionError(f"DEL {hkey} unexpected: {r_del!r}")
                local_ops += 1
            local_ops += 2

        assert client.cmd("QUIT") == "BYE"
        local_ops += 1
        op_counts[tid] = local_ops
    except Exception as exc:
        errors.append(f"Thread {tid} failed: {exc!r}")
    finally:
        if client is not None:
            client.close()


def main() -> int:
    parser = argparse.ArgumentParser(description="32-thread concurrent stress test for kv_node")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=9001)
    parser.add_argument("--threads", type=int, default=32)
    parser.add_argument("--ops", type=int, default=200)
    args = parser.parse_args()

    barrier = threading.Barrier(args.threads)
    errors: list[str] = []
    op_counts = [0] * args.threads

    t0 = time.perf_counter()
    threads = [
        threading.Thread(
            target=worker,
            args=(tid, args.host, args.port, args.ops, barrier, errors, op_counts),
        )
        for tid in range(args.threads)
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    elapsed = time.perf_counter() - t0

    if errors:
        for err in errors:
            print(err, file=sys.stderr)
        return 1

    verifier = LineClient(args.host, args.port)
    try:
        stats = parse_stats(verifier.cmd("STATS"))
        assert verifier.cmd("QUIT") == "BYE"
    finally:
        verifier.close()

    total_ops = sum(op_counts)
    assert stats["gets"] == stats["hits"] + stats["misses"], f"Invalid stats: {stats}"
    assert stats["keys"] <= 8, f"Expected only hot keys remaining, got keys={stats['keys']}"
    min_expected_sets = args.threads * (args.ops * 3 + 40)
    assert stats["sets"] >= min_expected_sets, f"Expected >= {min_expected_sets} sets, got {stats}"

    print(
        f"stress_test PASSED: threads={args.threads} total_ops={total_ops} "
        f"elapsed={elapsed:.3f}s throughput={total_ops / elapsed:.1f} ops/s "
        f"stats={stats}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
