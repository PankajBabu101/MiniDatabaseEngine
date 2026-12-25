# PROJECT_SPEC.md — mini-distributed-kv

Specification for a multi-node, persistent, replicated in-memory key-value store in C++20.

## Milestone Roadmap

### Milestone A — Concurrent Single-Node Engine (Completed)
- **Bounded ThreadPool** (`include/thread_pool.hpp`): fixed worker pool with bounded task queue, backpressure (`try_enqueue` -> `ERR BUSY`), blocking `enqueue`, and graceful `shutdown()`.
- **Concurrent KVStore** (`include/kv_store.hpp`): `std::unordered_map` guarded by `std::shared_mutex` (`shared_lock` reads, `unique_lock` writes) and atomic operation stats.
- **POSIX Reactor Server** (`include/protocol.hpp`, `include/net.hpp`, `include/server.hpp`, `src/node.cpp`): `poll()` + wakeup-pipe reactor dispatching per-request tasks to `ThreadPool` while preserving per-connection sequential ordering.
- **Verification**: C++ unit/concurrency tests (`tests/test_milestone_a.cpp`) and 32-thread Python stress test (`tests/stress_test.py`) under both **Debug** and **ThreadSanitizer (`-fsanitize=thread -g`)** with **0 data races**.

### Milestone B — POSIX Write-Ahead Log (Completed)
- **POSIX WAL** (`include/wal.hpp`): binary length-prefixed records with IEEE 802.3 CRC32 checksum, `open`/`pread`/`write`/`fsync`/`ftruncate` POSIX syscalls, `--no-fsync` flag for benchmark comparison, and `--wal-dir <dir>` storage path (`<dir>/wal.log`).
- **Strict Write Ordering**: WAL append + optional `fsync` executed inside `KVStore`'s `unique_lock` before applying the in-memory mutation, guaranteeing WAL order matches memory state under concurrency.
- **Recovery & Truncation**: `replay()` validates length bounds, CRC32, and payload framing from offset `0`, replays committed records, and `ftruncate()`s any partial or corrupted tail bytes before accepting new writes.
- **Verification**: C++ WAL/concurrency tests (`tests/test_milestone_b.cpp`) under Debug + TSan and subprocess `SIGKILL` + truncated-tail recovery test (`tests/wal_recovery_test.py`).

### Milestone C — Consistent Hashing & Coordinator Replication (Completed)
- **HashRing** (`include/hash_ring.hpp`): 64-bit FNV-1a consistent hash ring with `100` virtual nodes per physical node, selecting `R=2` distinct physical replicas clockwise around the ring.
- **Storage Node Extensions** (`include/protocol.hpp`): `REPL_SET <key> <value>`, `REPL_DEL <key>`, `DUMP` (`BEGIN_DUMP` / `ENTRY` / `END_DUMP`), and `STATS`.
- **Cluster Coordinator** (`include/coordinator.hpp`, `src/coordinator.cpp`): pooled TCP RPCs with half-open circuit breaker cooldown, `R=2` write replication, automatic read failover (`GET` / `EXISTS`), `ADMIN_JOIN` / `ADMIN_LEAVE` live key migration, and `ADMIN_RECOVER` peer catch-up (syncing missing/updated keys and deleting stale keys).
- **Verification**: C++ distribution & remapping % tests vs `hash(key) % N` (`tests/test_milestone_c.cpp`) and multi-node cluster integration test (`tests/test_cluster.py`) under Debug + TSan.

### Milestone D — Docker Cluster, Chaos Testing & Benchmarks (Completed)
- Multi-stage `Dockerfile` (`debian:bookworm-slim` Release build + minimal runtime image) and `docker-compose.yml` (`node1`–`node3` with named WAL volumes, `node4` under profile `scale`, `coordinator` on port `9000`).
- `tests/chaos_test.py` (`stop node1 -> failover -> start node1 -> WAL replay + ADMIN_RECOVER -> join node4`) and `scripts/verify_docker_chaos.sh`.
- `scripts/benchmark.py` (`fsync` ON vs OFF sequential & concurrent write benchmarks + 32-thread `shared_mutex` reads) and `README.md` with ASCII architecture diagram and real measured outputs.

---

## Wire Protocol (TCP, `\n`-terminated; `\r\n` tolerated)

### Client & Node Commands (Milestone A)
| Request | Success Response | Error / Negative Response | Notes |
|---|---|---|---|
| `PING` | `PONG\n` | `ERR ...\n` | Health check |
| `SET <key> <value>` | `OK\n` | `ERR ...\n` | `<key>`: non-empty, no whitespace; `<value>`: single-line (spaces allowed, no `\r`/`\n`) |
| `GET <key>` | `VALUE <value>\n` | `NOT_FOUND\n` | Read under `shared_lock` |
| `DEL <key>` | `DELETED\n` | `NOT_FOUND\n` | Write under `unique_lock` |
| `EXISTS <key>` | `1\n` | `0\n` | Read under `shared_lock` |
| `STATS` | `STATS keys=<n> gets=<n> sets=<n> dels=<n> hits=<n> misses=<n>\n` | — | Point-in-time stats |
| `REPL_SET <key> <value>` | `OK\n` | `ERR ...\n` | Internal coordinator replication write |
| `REPL_DEL <key>` | `DELETED\n` | `NOT_FOUND\n` | Internal coordinator replication delete |
| `DUMP` | `BEGIN_DUMP <n>\nENTRY <k> <v>\n...END_DUMP\n` | — | Sorted full key-value snapshot |
| `QUIT` | `BYE\n` | — | Closes client socket after reply |

Any request rejected due to a full bounded `ThreadPool` queue returns `ERR BUSY\n`.

### Coordinator Commands (Port `9000`)
- Client commands: `PING`, `SET`, `GET` (with read failover), `DEL`, `EXISTS` (with read failover), `STATS`, `NODES`, `QUIT`
- Admin commands:
  - `ADMIN_JOIN <node_id> <host:port>` → `OK joined <node_id> migrated=<M> removed=<D>\n`
  - `ADMIN_LEAVE <node_id>` → `OK left <node_id> migrated=<M>\n`
  - `ADMIN_RECOVER <node_id>` → `OK recovered <node_id> synced=<S> deleted=<D>\n`

### Storage Node (`kv_node`) & Coordinator (`coordinator`) CLI Flags
- `kv_node`: `--host <ip>`, `--port <port>`, `--threads <n>`, `--queue-size <n>`, `--wal-dir <dir>`, `--no-fsync`
- `coordinator`: `--host <ip>` (`0.0.0.0`), `--port <port>` (`9000`), `--threads <n>` (`16`), `--queue-size <n>` (`1024`), `--rf <R>` (`2`), `--vnodes <n>` (`100`), `--node <id>=<host>:<port>` (repeatable) or `--nodes <comma-list>`

### WAL Binary Record Layout (`<wal_dir>/wal.log`, little-endian)
```
[payload_len: uint32][crc32: uint32][op: uint8 (1=SET,2=DEL)][key_len: uint32][key][val_len: uint32][val]
```
- `crc32` covers the `payload_len` bytes from `op` through `val`.
- On startup, `WAL::replay()` verifies header bounds, CRC32, and framing; any incomplete or corrupted tail is removed with `ftruncate()`.
