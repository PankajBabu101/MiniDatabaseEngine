#!/usr/bin/env python3
"""End-to-end cluster integration test for coordinator + 4 kv_node processes (Milestone C)."""

import argparse
import os
import socket
import subprocess
import sys
import tempfile
import time


class LineClient:
    def __init__(self, host: str, port: int, timeout: float = 5.0) -> None:
        self.sock = socket.create_connection((host, port), timeout=timeout)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.reader = self.sock.makefile("r", encoding="utf-8", newline="\n")

    def cmd(self, line: str) -> str:
        self.sock.sendall((line + "\n").encode("utf-8"))
        resp = self.reader.readline()
        if not resp:
            raise RuntimeError(f"Connection closed awaiting response for {line!r}")
        return resp.rstrip("\r\n")

    def dump(self) -> dict[str, str]:
        self.sock.sendall(b"DUMP\n")
        header = self.reader.readline().rstrip("\r\n")
        if not header.startswith("BEGIN_DUMP "):
            raise AssertionError(f"Expected BEGIN_DUMP, got {header!r}")
        count = int(header.split(" ", 1)[1])
        out: dict[str, str] = {}
        for _ in range(count):
            line = self.reader.readline().rstrip("\r\n")
            assert line.startswith("ENTRY "), f"Unexpected dump line: {line!r}"
            rest = line[len("ENTRY "):]
            k, v = rest.split(" ", 1)
            out[k] = v
        footer = self.reader.readline().rstrip("\r\n")
        assert footer == "END_DUMP", f"Expected END_DUMP, got {footer!r}"
        return out

    def close(self) -> None:
        try:
            self.reader.close()
        finally:
            self.sock.close()


def fnv1a_64(data: bytes) -> int:
    h = 14695981039346656037
    for b in data:
        h ^= b
        h = (h * 1099511628211) & 0xFFFFFFFFFFFFFFFF
    return h


def wait_ping(port: int, proc: subprocess.Popen[str]) -> None:
    deadline = time.monotonic() + 10.0
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            out = proc.stdout.read() if proc.stdout else ""
            raise RuntimeError(f"Process exited prematurely ({proc.returncode}):\n{out}")
        try:
            c = LineClient("127.0.0.1", port, timeout=1.0)
            try:
                if c.cmd("PING") == "PONG":
                    return
            finally:
                c.close()
        except OSError:
            time.sleep(0.05)
    raise TimeoutError(f"Timed out waiting for port {port}")


def start_kv_node(bin_path: str, port: int, wal_dir: str) -> subprocess.Popen[str]:
    env = os.environ.copy()
    env.setdefault("TSAN_OPTIONS", "halt_on_error=1 second_deadlock_stack=1")
    proc = subprocess.Popen(
        [
            bin_path,
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--threads",
            "4",
            "--queue-size",
            "256",
            "--wal-dir",
            wal_dir,
            "--no-fsync",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        env=env,
    )
    wait_ping(port, proc)
    return proc


def stop_proc_graceful(proc: subprocess.Popen[str] | None) -> None:
    if proc is None or proc.poll() is not None:
        return
    proc.terminate()
    try:
        rc = proc.wait(timeout=5.0)
    except subprocess.TimeoutExpired:
        proc.kill()
        rc = proc.wait(timeout=5.0)
    out = proc.stdout.read() if proc.stdout else ""
    if "ThreadSanitizer" in out or "data race" in out:
        raise AssertionError(f"TSan error detected:\n{out}")
    if rc != 0:
        raise AssertionError(f"Process exited with non-zero code {rc}:\n{out}")


def parse_kv_tokens(line: str) -> dict[str, int]:
    out: dict[str, int] = {}
    for tok in line.split():
        if "=" in tok:
            k, v = tok.split("=", 1)
            if v.isdigit():
                out[k] = int(v)
    return out


def dump_node(port: int) -> dict[str, str]:
    c = LineClient("127.0.0.1", port)
    try:
        return c.dump()
    finally:
        c.close()


def main() -> int:
    parser = argparse.ArgumentParser(description="End-to-end cluster integration test")
    parser.add_argument("--node-bin", default="./build/debug/kv_node")
    parser.add_argument("--coord-bin", default="./build/debug/coordinator")
    parser.add_argument("--base-port", type=int, default=19200)
    args = parser.parse_args()

    cport = args.base_port
    nports = {f"node{i}": args.base_port + i for i in range(1, 5)}

    with tempfile.TemporaryDirectory(prefix="kv_cluster_") as tmpdir:
        wal_dirs = {f"node{i}": os.path.join(tmpdir, f"node{i}") for i in range(1, 5)}
        procs: dict[str, subprocess.Popen[str] | None] = {}
        coord_proc: subprocess.Popen[str] | None = None

        try:
            for nid in ("node1", "node2", "node3"):
                procs[nid] = start_kv_node(args.node_bin, nports[nid], wal_dirs[nid])

            env = os.environ.copy()
            env.setdefault("TSAN_OPTIONS", "halt_on_error=1 second_deadlock_stack=1")
            coord_proc = subprocess.Popen(
                [
                    args.coord_bin,
                    "--host",
                    "127.0.0.1",
                    "--port",
                    str(cport),
                    "--threads",
                    "8",
                    "--rf",
                    "2",
                    "--vnodes",
                    "100",
                    "--node",
                    f"node1=127.0.0.1:{nports['node1']}",
                    "--node",
                    f"node2=127.0.0.1:{nports['node2']}",
                    "--node",
                    f"node3=127.0.0.1:{nports['node3']}",
                ],
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                env=env,
            )
            wait_ping(cport, coord_proc)

            client = LineClient("127.0.0.1", cport)
            try:
                num_keys = 400
                expected: dict[str, str] = {}
                for i in range(num_keys):
                    k = f"k_{i}"
                    v = f"val_{i}"
                    assert client.cmd(f"SET {k} {v}") == "OK"
                    expected[k] = v

                # Verify R=2 distribution across node1..node3
                dumps_before = {nid: dump_node(nports[nid]) for nid in ("node1", "node2", "node3")}
                total_copies = sum(len(d) for d in dumps_before.values())
                assert total_copies == num_keys * 2, f"Expected {num_keys * 2} copies, got {total_copies}"
                for k, v in expected.items():
                    holders = [nid for nid, d in dumps_before.items() if d.get(k) == v]
                    assert len(holders) == 2, f"Key {k} held by {holders}"
                dist_str = ", ".join(f"{nid}={len(d)}" for nid, d in dumps_before.items())
                print(f"R=2 cluster distribution (400 keys, 800 copies): {dist_str}")

                # Failover test: SIGKILL node1, verify reads & writes continue
                procs["node1"].kill()
                procs["node1"].wait()
                procs["node1"] = None

                for k, v in expected.items():
                    assert client.cmd(f"GET {k}") == f"VALUE {v}"
                cstats = parse_kv_tokens(client.cmd("STATS"))
                assert cstats["failovers"] > 0, f"Expected failovers > 0, got {cstats}"

                for i in range(25):
                    k = f"k_{i}"
                    v = f"updated_{i}"
                    assert client.cmd(f"SET {k} {v}") == "OK"
                    expected[k] = v
                for i in range(30):
                    k = f"during_outage_{i}"
                    v = f"new_{i}"
                    assert client.cmd(f"SET {k} {v}") == "OK"
                    expected[k] = v
                for i in range(380, 400):
                    k = f"k_{i}"
                    assert client.cmd(f"DEL {k}") == "DELETED"
                    del expected[k]

                # Restart node1 (WAL replay) + ADMIN_RECOVER node1
                procs["node1"] = start_kv_node(args.node_bin, nports["node1"], wal_dirs["node1"])
                rec_reply = client.cmd("ADMIN_RECOVER node1")
                assert rec_reply.startswith("OK recovered node1 "), f"Unexpected recover reply: {rec_reply}"
                print(f"Recovery output: {rec_reply}")

                # Verify R=2 consistency after recovery across all 3 nodes
                dumps_rec = {nid: dump_node(nports[nid]) for nid in ("node1", "node2", "node3")}
                for k, v in expected.items():
                    holders = [nid for nid, d in dumps_rec.items() if d.get(k) == v]
                    assert len(holders) == 2, f"After recovery, key {k} held by {holders}"
                for i in range(380, 400):
                    k = f"k_{i}"
                    assert all(k not in d for d in dumps_rec.values()), f"Zombie deleted key {k} remained"

                # Scale up: start node4 and run ADMIN_JOIN with real migration
                procs["node4"] = start_kv_node(args.node_bin, nports["node4"], wal_dirs["node4"])
                join_reply = client.cmd(f"ADMIN_JOIN node4 127.0.0.1:{nports['node4']}")
                assert join_reply.startswith("OK joined node4 "), f"Unexpected join: {join_reply}"
                join_metrics = parse_kv_tokens(join_reply)
                assert join_metrics["migrated"] > 0

                dumps_4 = {nid: dump_node(nports[nid]) for nid in ("node1", "node2", "node3", "node4")}
                total_4 = sum(len(d) for d in dumps_4.values())
                assert total_4 == len(expected) * 2, f"Expected {len(expected)*2} copies after join, got {total_4}"
                for k, v in expected.items():
                    holders = [nid for nid, d in dumps_4.items() if d.get(k) == v]
                    assert len(holders) == 2, f"After join, key {k} held by {holders}"

                # Compare actual migrated replica-slot fraction vs naive hash(key) % N primary remapping
                mod_moved = sum(
                    1 for k in expected if (fnv1a_64(k.encode()) % 3) != (fnv1a_64(k.encode()) % 4)
                )
                mod_pct = 100.0 * mod_moved / len(expected)
                node4_share_pct = 100.0 * len(dumps_4["node4"]) / total_4
                print(
                    f"ADMIN_JOIN output: {join_reply} | node4_replica_share={node4_share_pct:.2f}% "
                    f"(vs naive hash(key)%N primary remap={mod_pct:.2f}%)"
                )

                # Scale down: ADMIN_LEAVE node4 and verify keys remain replicated R=2 on node1..node3
                leave_reply = client.cmd("ADMIN_LEAVE node4")
                assert leave_reply.startswith("OK left node4 "), f"Unexpected leave: {leave_reply}"
                stop_proc_graceful(procs["node4"])
                procs["node4"] = None

                dumps_after_leave = {nid: dump_node(nports[nid]) for nid in ("node1", "node2", "node3")}
                assert sum(len(d) for d in dumps_after_leave.values()) == len(expected) * 2
                for k, v in expected.items():
                    assert client.cmd(f"GET {k}") == f"VALUE {v}"

                assert client.cmd("QUIT") == "BYE"
            finally:
                client.close()
        finally:
            stop_proc_graceful(coord_proc)
            for nid in list(procs.keys()):
                stop_proc_graceful(procs[nid])

    print(f"test_cluster PASSED ({args.coord_bin} + {args.node_bin})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
