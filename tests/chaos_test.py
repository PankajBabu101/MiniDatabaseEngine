#!/usr/bin/env python3
"""Docker Compose chaos test:
stop node1 -> failover -> start node1 -> WAL replay + ADMIN_RECOVER -> join node4.
"""

import argparse
import os
import shlex
import shutil
import socket
import subprocess
import sys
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
        assert header.startswith("BEGIN_DUMP "), f"Expected BEGIN_DUMP, got {header!r}"
        count = int(header.split(" ", 1)[1])
        out: dict[str, str] = {}
        for _ in range(count):
            line = self.reader.readline().rstrip("\r\n")
            assert line.startswith("ENTRY "), f"Unexpected DUMP line: {line!r}"
            k, v = line[len("ENTRY "):].split(" ", 1)
            out[k] = v
        footer = self.reader.readline().rstrip("\r\n")
        assert footer == "END_DUMP", f"Expected END_DUMP, got {footer!r}"
        return out

    def close(self) -> None:
        try:
            self.reader.close()
        finally:
            self.sock.close()


def parse_tokens(line: str) -> dict[str, int]:
    out: dict[str, int] = {}
    for tok in line.split():
        if "=" in tok:
            k, v = tok.split("=", 1)
            if v.isdigit():
                out[k] = int(v)
    return out


def wait_ping(host: str, port: int, timeout: float = 30.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            c = LineClient(host, port, timeout=1.0)
            try:
                if c.cmd("PING") == "PONG":
                    return
            finally:
                c.close()
        except OSError:
            time.sleep(0.25)
    raise TimeoutError(f"Timed out waiting for {host}:{port} PING")


def run_compose(compose_base: list[str], cwd: str, args: list[str]) -> str:
    cmd = compose_base + args
    proc = subprocess.run(cmd, cwd=cwd, stdin=subprocess.DEVNULL, text=True, capture_output=True)
    if proc.returncode != 0:
        raise RuntimeError(
            f"Command failed ({proc.returncode}): {' '.join(cmd)}\n"
            f"stdout:\n{proc.stdout}\nstderr:\n{proc.stderr}"
        )
    return proc.stdout.strip()


def dump_node(host: str, port: int) -> dict[str, str]:
    c = LineClient(host, port, timeout=5.0)
    try:
        return c.dump()
    finally:
        c.close()


def can_connect(host: str, port: int, timeout: float = 0.5) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def detect_compose_cmd(requested: str) -> list[str]:
    if requested != "auto":
        return shlex.split(requested)
    for candidate in ("docker", "docker.exe", "/mnt/c/Program Files/Docker/Docker/resources/bin/docker.exe"):
        exe = shutil.which(candidate) if "/" not in candidate else (candidate if os.path.exists(candidate) else None)
        if not exe:
            continue
        info = subprocess.run(
            [exe, "info", "--format", "{{.ServerVersion}}"],
            stdin=subprocess.DEVNULL,
            text=True,
            capture_output=True,
        )
        comp = subprocess.run(
            [exe, "compose", "version"],
            stdin=subprocess.DEVNULL,
            text=True,
            capture_output=True,
        )
        if (
            info.returncode == 0
            and comp.returncode == 0
            and info.stdout.strip()
            and "could not be found" not in (info.stdout + info.stderr)
        ):
            return [exe, "compose"]
    return ["docker", "compose"]


def detect_host(requested: str, port: int) -> str:
    if requested != "auto":
        return requested
    if can_connect("127.0.0.1", port):
        return "127.0.0.1"
    # WSL2 NAT fallback: check default gateway / nameserver
    route = subprocess.run(["ip", "route", "show", "default"], text=True, capture_output=True)
    if route.returncode == 0:
        parts = route.stdout.split()
        if "via" in parts:
            gw = parts[parts.index("via") + 1]
            if can_connect(gw, port):
                return gw
    return "127.0.0.1"


def main() -> int:
    parser = argparse.ArgumentParser(description="Docker Compose chaos test for mini-distributed-kv")
    parser.add_argument("--project-dir", default=".")
    parser.add_argument("--compose-cmd", default="auto")
    parser.add_argument("--host", default="auto")
    parser.add_argument("--coord-port", type=int, default=9000)
    parser.add_argument("--node1-port", type=int, default=9001)
    parser.add_argument("--node2-port", type=int, default=9002)
    parser.add_argument("--node3-port", type=int, default=9003)
    parser.add_argument("--node4-port", type=int, default=9004)
    parser.add_argument("--keys", type=int, default=300)
    args = parser.parse_args()

    compose_base = detect_compose_cmd(args.compose_cmd)
    args.host = detect_host(args.host, args.coord_port)
    wait_ping(args.host, args.coord_port)

    coord = LineClient(args.host, args.coord_port, timeout=10.0)
    try:
        initial_stats = parse_tokens(coord.cmd("STATS"))
        assert initial_stats["nodes"] == 3 and initial_stats["live_nodes"] == 3, (
            f"Expected 3 live nodes before chaos test, got {initial_stats}"
        )

        # 1. Populate baseline keys (R=2)
        expected: dict[str, str] = {}
        for i in range(args.keys):
            k = f"chaos_{i}"
            v = f"v0_{i}"
            assert coord.cmd(f"SET {k} {v}") == "OK"
            expected[k] = v

        baseline_dumps = {
            "node1": dump_node(args.host, args.node1_port),
            "node2": dump_node(args.host, args.node2_port),
            "node3": dump_node(args.host, args.node3_port),
        }
        assert sum(len(d) for d in baseline_dumps.values()) == args.keys * 2
        node1_pre_crash_count = len(baseline_dumps["node1"])
        print(
            f"[1/5] Seeded {args.keys} keys (R=2 copies: "
            f"node1={len(baseline_dumps['node1'])}, "
            f"node2={len(baseline_dumps['node2'])}, "
            f"node3={len(baseline_dumps['node3'])})",
            flush=True,
        )

        # 2. Stop node1 -> verify read failover + degraded writes
        run_compose(compose_base, args.project_dir, ["stop", "node1"])
        degraded_stats = parse_tokens(coord.cmd("STATS"))
        assert degraded_stats["live_nodes"] == 2, f"Expected live_nodes=2, got {degraded_stats}"

        for k, v in expected.items():
            got = coord.cmd(f"GET {k}")
            assert got == f"VALUE {v}", f"Failover GET {k} failed: {got!r}"

        failover_stats = parse_tokens(coord.cmd("STATS"))
        assert failover_stats["failovers"] > initial_stats["failovers"], (
            f"Expected failovers to increase: {failover_stats}"
        )

        for i in range(20):
            k = f"chaos_{i}"
            v = f"updated_outage_{i}"
            assert coord.cmd(f"SET {k} {v}") == "OK"
            expected[k] = v
        for i in range(30):
            k = f"outage_new_{i}"
            v = f"added_{i}"
            assert coord.cmd(f"SET {k} {v}") == "OK"
            expected[k] = v
        for i in range(args.keys - 10, args.keys):
            k = f"chaos_{i}"
            assert coord.cmd(f"DEL {k}") == "DELETED"
            del expected[k]

        print(
            f"[2/5] Stopped node1 -> read failover succeeded (failovers={failover_stats['failovers']}), "
            f"completed 20 updates, 30 inserts, 10 deletes during outage",
            flush=True,
        )

        # 3. Start node1 -> verify WAL replay + ADMIN_RECOVER
        run_compose(compose_base, args.project_dir, ["start", "node1"])
        wait_ping(args.host, args.node1_port)

        wal_replayed_dump = dump_node(args.host, args.node1_port)
        assert len(wal_replayed_dump) == node1_pre_crash_count, (
            f"Expected WAL replay to restore {node1_pre_crash_count} keys on node1, "
            f"got {len(wal_replayed_dump)}"
        )

        rec_reply = coord.cmd("ADMIN_RECOVER node1")
        assert rec_reply.startswith("OK recovered node1 "), f"Recover failed: {rec_reply!r}"
        rec_tokens = parse_tokens(rec_reply)
        assert rec_tokens["synced"] > 0 and rec_tokens["deleted"] > 0, (
            f"Expected synced>0 and deleted>0, got {rec_reply!r}"
        )

        dumps_after_recover = {
            "node1": dump_node(args.host, args.node1_port),
            "node2": dump_node(args.host, args.node2_port),
            "node3": dump_node(args.host, args.node3_port),
        }
        for k, v in expected.items():
            holders = [nid for nid, d in dumps_after_recover.items() if d.get(k) == v]
            assert len(holders) == 2, f"After recover, key {k} held by {holders}"
        for i in range(args.keys - 10, args.keys):
            k = f"chaos_{i}"
            assert all(k not in d for d in dumps_after_recover.values()), (
                f"Zombie deleted key {k} persisted after recovery"
            )
        print(
            f"[3/5] Restarted node1 -> WAL replayed {len(wal_replayed_dump)} keys -> "
            f"{rec_reply}",
            flush=True,
        )

        # 4. Start node4 under profile "scale" -> ADMIN_JOIN node4
        run_compose(compose_base, args.project_dir, ["--profile", "scale", "up", "-d", "--wait", "node4"])
        wait_ping(args.host, args.node4_port)

        join_reply = coord.cmd("ADMIN_JOIN node4 node4:9004")
        assert join_reply.startswith("OK joined node4 "), f"Join failed: {join_reply!r}"
        join_tokens = parse_tokens(join_reply)
        assert join_tokens["migrated"] > 0

        dumps_after_join = {
            "node1": dump_node(args.host, args.node1_port),
            "node2": dump_node(args.host, args.node2_port),
            "node3": dump_node(args.host, args.node3_port),
            "node4": dump_node(args.host, args.node4_port),
        }
        total_copies = sum(len(d) for d in dumps_after_join.values())
        assert total_copies == len(expected) * 2, (
            f"Expected {len(expected) * 2} copies after join, got {total_copies}"
        )
        print(
            f"[4/5] Joined node4 -> {join_reply} | distribution: "
            f"node1={len(dumps_after_join['node1'])}, "
            f"node2={len(dumps_after_join['node2'])}, "
            f"node3={len(dumps_after_join['node3'])}, "
            f"node4={len(dumps_after_join['node4'])}",
            flush=True,
        )

        # 5. End-to-end client read verification across 4-node cluster
        for k, v in expected.items():
            assert coord.cmd(f"GET {k}") == f"VALUE {v}"
        for i in range(args.keys - 10, args.keys):
            assert coord.cmd(f"GET chaos_{i}") == "NOT_FOUND"
        final_stats = coord.cmd("STATS")
        assert "nodes=4 " in final_stats and "live_nodes=4 " in final_stats, final_stats
        print(f"[5/5] Final cluster state verified: {final_stats}", flush=True)
        assert coord.cmd("QUIT") == "BYE"
    finally:
        coord.close()

    print("chaos_test PASSED", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
