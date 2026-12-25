# mini-distributed-kv

A C++20 distributed, persistent, replicated key-value engine built from scratch using POSIX sockets, a `poll()` + bounded `ThreadPool` reactor, `std::shared_mutex` concurrency, a CRC32 POSIX Write-Ahead Log (WAL), 64-bit FNV-1a consistent hashing (`100` vnodes, `R=2` replication), and Docker Compose orchestration.

## Architecture

```
                     Clients / Tests / Benchmarks
                                  │
                     TCP :9000    ▼
+-------------------------------------------------------------------+
|  Coordinator (src/coordinator.cpp)                                |
|  poll() + wakeup-pipe reactor -> Bounded ThreadPool               |
|  ClusterCoordinator (include/coordinator.hpp):                    |
|    - HashRing (FNV-1a 64-bit, 100 vnodes/node, R=2 replicas)      |
|    - Read failover (GET / EXISTS) & half-open circuit breaker     |
|    - ADMIN_JOIN / ADMIN_LEAVE real key migration                  |
|    - ADMIN_RECOVER peer catch-up (syncs updates + deletes)        |
+-----------+---------------------+---------------------+-----------+
            |                     |                     |
      REPL_*/GET/DUMP       REPL_*/GET/DUMP       REPL_*/GET/DUMP
            v                     v                     v
+-------------------+   +-------------------+   +-------------------+
| node1 (:9001)     |   | node2 (:9002)     |   | node3 (:9003)     |
| poll() + Pool     |   | poll() + Pool     |   | poll() + Pool     |
| KVStore           |   | KVStore           |   | KVStore           |
|  (shared_mutex)   |   |  (shared_mutex)   |   |  (shared_mutex)   |
| WAL (CRC32+fsync) |   | WAL (CRC32+fsync) |   | WAL (CRC32+fsync) |
| vol: node1_wal    |   | vol: node2_wal    |   | vol: node3_wal    |
+-------------------+   +-------------------+   +-------------------+
                                                        ^
                        +-------------------+           |
                        | node4 (:9004)     |-----------+
                        | profile: "scale"  |  (ADMIN_JOIN)
                        | vol: node4_wal    |
                        +-------------------+
```

## Quick Start

### Build & Run Tests (Linux / WSL2)
```bash
make test-debug      # Debug (-O0 -g) unit & concurrency tests
make test-tsan       # ThreadSanitizer (-fsanitize=thread -g) tests
make release         # Release (-O3 -DNDEBUG) binaries in build/release/

bash scripts/verify_milestone_a.sh   # 32-thread stress test (Debug & TSan)
bash scripts/verify_milestone_b.sh   # SIGKILL + truncated-tail WAL recovery
bash scripts/verify_milestone_c.sh   # Multi-process cluster & failover suite
python3 scripts/benchmark.py         # WAL fsync ON vs OFF benchmarks
```

### Run Docker Compose Cluster & Chaos Test
```bash
docker compose up -d --build --wait
python3 tests/chaos_test.py
docker compose --profile scale down -v
```

---

## Measured Results (Real Observed Outputs)

> Environment: Ubuntu 24.04 on WSL2 (`g++ 15.2.0`), Release binaries on `/dev/sdd` (`ext4`) for disk `fsync` measurements, and Docker Engine `29.10.1` (`debian:bookworm-slim` multi-stage build).

### 1. ThreadSanitizer & Concurrency (`scripts/verify_milestone_a.sh`)
- **`ctest` Debug (`make test-debug`)**: 3/3 passed (`milestone_a_unit` `0.07s`, `milestone_b_unit` `0.03s`, `milestone_c_unit` `0.20s`).
- **`ctest` ThreadSanitizer (`-fsanitize=thread -g`)**: 3/3 passed (`milestone_a_unit` `0.18s`, `milestone_b_unit` `0.08s`, `milestone_c_unit` `0.29s`), **0 data races**.
- **32-thread `tests/stress_test.py` vs Debug `kv_node`** (`--threads 8 --queue-size 1024 --ops 250`):
  ```text
  stress_test PASSED: threads=32 total_ops=85312 elapsed=9.181s throughput=9292.7 ops/s stats={'keys': 4, 'gets': 32640, 'sets': 25280, 'dels': 11328, 'hits': 23064, 'misses': 9576}
  ```
- **32-thread `tests/stress_test.py` vs TSan `kv_node`** (`-fsanitize=thread -g`):
  ```text
  stress_test PASSED: threads=32 total_ops=85312 elapsed=9.214s throughput=9259.4 ops/s stats={'keys': 5, 'gets': 32640, 'sets': 25280, 'dels': 11328, 'hits': 23074, 'misses': 9566}
  [tsan] server_exit=0 stress_exit=0 (0 ThreadSanitizer warnings)
  ```

### 2. POSIX WAL Recovery (`scripts/verify_milestone_b.sh`)
```text
wal_recovery_test PASSED (./build/debug/kv_node): SIGKILL + truncated-tail + --no-fsync verified
wal_recovery_test PASSED (./build/tsan/kv_node): SIGKILL + truncated-tail + --no-fsync verified
```

### 3. Consistent Hashing Distribution & Remapping (`./build/release/test_milestone_c`)
Measured across `10,000` keys with `100` virtual nodes per physical node:
```text
HashRing(100 vnodes, N=3, 10k keys) primary distribution: node1=33.04% node2=31.21% node3=35.75%
Scale N=3->4 primary remapping: HashRing=20.84% vs hash(key)%N=74.77%
Scale N=4->3 primary remapping: HashRing=24.45% vs hash(key)%N=74.77%
```

Multi-process cluster test (`tests/test_cluster.py`, `R=2`, `400` keys / `800` replica entries):
```text
R=2 cluster distribution (400 keys, 800 copies): node1=271, node2=249, node3=280
Recovery output: OK recovered node1 synced=34 deleted=12
ADMIN_JOIN output: OK joined node4 migrated=198 removed=198 | node4_replica_share=24.15% (vs naive hash(key)%N primary remap=73.66%)
```

### 4. Benchmark: WAL `fsync` ON vs OFF (`python3 scripts/benchmark.py`)
Measured against `./build/release/kv_node` (`-O3`) with WAL stored on `ext4` (`/var/tmp` on `/dev/sdd`):

| Workload | Ops | Elapsed | Throughput (ops/s) | Avg (ms) | p50 (ms) | p95 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| Seq `SET` (`fsync` ON) | 500 | 0.973s | 513.9 | 1.945 | 1.711 | 3.490 | 5.344 |
| Seq `SET` (`fsync` OFF / `--no-fsync`) | 500 | 0.060s | 8366.2 | 0.119 | 0.115 | 0.165 | 0.219 |
| 16T Concurrent `SET` (`fsync` ON) | 800 | 1.622s | 493.1 | 31.984 | 31.727 | 37.629 | 51.488 |
| 16T Concurrent `SET` (`fsync` OFF) | 800 | 0.095s | 8410.6 | 1.626 | 1.565 | 3.015 | 3.872 |
| 32T Concurrent `GET` (`shared_mutex`) | 32000 | 3.492s | 9164.4 | 3.442 | 3.193 | 7.120 | 9.482 |

Measured speedups (`fsync` OFF vs ON): **16.28x** sequential, **17.06x** 16-thread concurrent.

### 5. Docker Compose Chaos Test (`scripts/verify_docker_chaos.sh` -> `tests/chaos_test.py`)
```text
[1/5] Seeded 300 keys (R=2 copies: node1=189, node2=210, node3=201)
[2/5] Stopped node1 -> read failover succeeded (failovers=88), completed 20 updates, 30 inserts, 10 deletes during outage
[3/5] Restarted node1 -> WAL replayed 189 keys -> OK recovered node1 synced=29 deleted=6
[4/5] Joined node4 -> OK joined node4 migrated=136 removed=136 | distribution: node1=155, node2=177, node3=172, node4=136
[5/5] Final cluster state verified: STATS nodes=4 live_nodes=4 vnodes=400 rf=2 reads=630 writes=350 dels=10 failovers=88 keys_total=640
chaos_test PASSED
```
