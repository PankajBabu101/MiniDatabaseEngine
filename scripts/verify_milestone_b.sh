#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

echo "=== 1. Debug build & C++ unit tests (Milestones A + B) ==="
make test-debug

echo "=== 2. ThreadSanitizer build & C++ unit tests (Milestones A + B) ==="
make test-tsan

echo "=== 3. Subprocess SIGKILL + truncated-tail recovery test (Debug kv_node) ==="
python3 tests/wal_recovery_test.py --bin ./build/debug/kv_node --port 19101

echo "=== 4. Subprocess SIGKILL + truncated-tail recovery test (TSan kv_node) ==="
TSAN_OPTIONS="halt_on_error=1 second_deadlock_stack=1" \
    python3 tests/wal_recovery_test.py --bin ./build/tsan/kv_node --port 19103

echo "=== Milestone B verification PASSED ==="
