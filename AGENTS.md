# AGENTS.md — mini-distributed-kv

Engineering guidelines and invariants for `mini-distributed-kv`.

## Build & Language Standards
- Language: **C++20** (`-std=c++20 -Wall -Wextra -Wpedantic -pthread`).
- Keep C++ dependencies limited to the C++20 standard library and POSIX APIs (`poll`, `fcntl`, `unistd`, `sys/socket`, `netinet/in`, `arpa/inet`, `signal`). Do not introduce third-party C++ libraries.
- Support both standard `Debug` (`-O0 -g`) and `TSan` (`-O1 -g -fsanitize=thread -fno-omit-frame-pointer`) builds cleanly.

## Concurrency & Correctness Invariants
1. **Bounded ThreadPool (`include/thread_pool.hpp`)**:
   - Fixed worker thread count and fixed `max_queue_size` capacity.
   - `try_enqueue()` must never block or grow the queue past `max_queue_size`.
   - `shutdown()` must be idempotent, drain queued tasks, and join all worker threads before returning.
2. **KVStore Locking (`include/kv_store.hpp`)**:
   - Use `std::shared_mutex`: `std::shared_lock` for reads (`get`, `exists`, `size`, `stats`, `dump`), `std::unique_lock` for mutations (`set`, `del`).
   - Any read-path statistics updated under `shared_lock` must use `std::atomic` (never non-atomic counters under `shared_lock`).
   - *(Milestone B invariant)* WAL append (`fsync` when enabled) must execute **inside** `KVStore`'s `unique_lock` strictly ordered with the in-memory map mutation.
3. **Socket Ownership (`include/server.hpp`)**:
   - Only the `poll()` reactor reads from a socket when `in_flight == false`.
   - Only the worker thread writes to a socket while `in_flight == true`.
   - Handoff between reactor and workers occurs strictly through synchronized queues and wakeup pipes so ThreadSanitizer sees unambiguous happens-before synchronization.
   - Signal handlers must only perform async-signal-safe `write()` on a dedicated signal pipe.

## Verification Rules
- Every milestone change affecting concurrency must pass both `Debug` and `ThreadSanitizer` (`-fsanitize=thread -g`) builds with **0 data races** and clean exit codes.
- `README.md` and benchmark reports must contain **only real measured outputs** obtained by running commands in this repository—never estimated or synthetic numbers.
