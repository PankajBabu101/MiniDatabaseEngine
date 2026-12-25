#!/usr/bin/env python3
"""Subprocess SIGKILL + truncated-tail WAL recovery test for kv_node (Milestone B)."""

import argparse
import os
import socket
import struct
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
            raise RuntimeError(f"Connection closed while waiting for {line!r}")
        return resp.rstrip("\r\n")

    def close(self) -> None:
        try:
            self.reader.close()
        finally:
            self.sock.close()


def start_node(bin_path: str, port: int, wal_dir: str, no_fsync: bool = False) -> subprocess.Popen[str]:
    cmd = [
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
    ]
    if no_fsync:
        cmd.append("--no-fsync")

    env = os.environ.copy()
    env.setdefault("TSAN_OPTIONS", "halt_on_error=1 second_deadlock_stack=1")
    proc = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        env=env,
    )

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
    raise TimeoutError("Timed out waiting for kv_node readiness")


def kill_sigkill(proc: subprocess.Popen[str]) -> None:
    proc.kill()  # Sends SIGKILL on POSIX
    proc.wait(timeout=5.0)
    if proc.stdout:
        proc.stdout.close()


def verify_state(port: int, expected: dict[str, str], deleted: set[str]) -> None:
    c = LineClient("127.0.0.1", port)
    try:
        for k, v in expected.items():
            got = c.cmd(f"GET {k}")
            assert got == f"VALUE {v}", f"Key {k}: expected VALUE {v!r}, got {got!r}"
        for k in deleted:
            got = c.cmd(f"GET {k}")
            assert got == "NOT_FOUND", f"Deleted key {k}: expected NOT_FOUND, got {got!r}"
        stats = c.cmd("STATS")
        assert f"keys={len(expected)} " in stats, f"Expected keys={len(expected)} in {stats!r}"
        assert c.cmd("QUIT") == "BYE"
    finally:
        c.close()


def main() -> int:
    parser = argparse.ArgumentParser(description="SIGKILL + truncated-tail WAL recovery test")
    parser.add_argument("--bin", default="./build/debug/kv_node")
    parser.add_argument("--port", type=int, default=19101)
    args = parser.parse_args()

    # Phase 1 & 2: fsync ON, SIGKILL, truncated-tail corruption, post-recovery writes, second SIGKILL
    with tempfile.TemporaryDirectory(prefix="kv_wal_sigkill_") as wal_dir:
        expected: dict[str, str] = {}
        deleted: set[str] = set()

        proc = start_node(args.bin, args.port, wal_dir, no_fsync=False)
        try:
            c = LineClient("127.0.0.1", args.port)
            try:
                for i in range(150):
                    k = f"key_{i}"
                    v = f"value_{i} initial"
                    assert c.cmd(f"SET {k} {v}") == "OK"
                    expected[k] = v
                for i in range(50):
                    k = f"key_{i}"
                    v = f"value_{i} updated"
                    assert c.cmd(f"SET {k} {v}") == "OK"
                    expected[k] = v
                for i in range(120, 150):
                    k = f"key_{i}"
                    assert c.cmd(f"DEL {k}") == "DELETED"
                    del expected[k]
                    deleted.add(k)
            finally:
                c.close()
        finally:
            kill_sigkill(proc)

        # Restart after SIGKILL #1 and verify full state
        proc = start_node(args.bin, args.port, wal_dir, no_fsync=False)
        try:
            verify_state(args.port, expected, deleted)
        finally:
            kill_sigkill(proc)

        wal_file = os.path.join(wal_dir, "wal.log")
        valid_size = os.path.getsize(wal_file)
        assert valid_size > 0

        # Append a torn partial record (declared payload_len=128, only 11 payload bytes present)
        torn_tail = struct.pack("<II", 128, 0xDEADBEEF) + b"\x01\x04\x00\x00\x00torn_bytes"
        with open(wal_file, "ab") as f:
            f.write(torn_tail)
            f.flush()
            os.fsync(f.fileno())
        assert os.path.getsize(wal_file) == valid_size + len(torn_tail)

        # Restart after truncated-tail injection: must recover cleanly AND ftruncate tail back to valid_size
        proc = start_node(args.bin, args.port, wal_dir, no_fsync=False)
        try:
            verify_state(args.port, expected, deleted)
            assert os.path.getsize(wal_file) == valid_size, (
                f"Expected truncated WAL size {valid_size}, got {os.path.getsize(wal_file)}"
            )

            # Write new mutations AFTER truncated-tail recovery, then hit with SIGKILL #2
            c = LineClient("127.0.0.1", args.port)
            try:
                for i in range(40):
                    k = f"post_crash_{i}"
                    v = f"survived_{i}"
                    assert c.cmd(f"SET {k} {v}") == "OK"
                    expected[k] = v
                for i in range(10):
                    k = f"key_{i}"
                    assert c.cmd(f"DEL {k}") == "DELETED"
                    del expected[k]
                    deleted.add(k)
            finally:
                c.close()
        finally:
            kill_sigkill(proc)

        # Restart #3: verify both pre-corruption keys AND post-recovery mutations survived
        proc = start_node(args.bin, args.port, wal_dir, no_fsync=False)
        try:
            verify_state(args.port, expected, deleted)
        finally:
            kill_sigkill(proc)

    # Phase 3: Verify --no-fsync flag works end-to-end
    with tempfile.TemporaryDirectory(prefix="kv_wal_nofsync_") as wal_dir2:
        proc = start_node(args.bin, args.port + 1, wal_dir2, no_fsync=True)
        try:
            c = LineClient("127.0.0.1", args.port + 1)
            try:
                for i in range(50):
                    assert c.cmd(f"SET nf_{i} val_{i}") == "OK"
            finally:
                c.close()
        finally:
            kill_sigkill(proc)

        proc = start_node(args.bin, args.port + 1, wal_dir2, no_fsync=True)
        try:
            verify_state(args.port + 1, {f"nf_{i}": f"val_{i}" for i in range(50)}, set())
        finally:
            kill_sigkill(proc)

    print(f"wal_recovery_test PASSED ({args.bin}): SIGKILL + truncated-tail + --no-fsync verified")
    return 0


if __name__ == "__main__":
    sys.exit(main())
