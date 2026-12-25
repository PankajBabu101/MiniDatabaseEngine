#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

echo "=== 1. Debug build & C++ unit tests (Milestones A + B + C) ==="
make test-debug

echo "=== 2. ThreadSanitizer build & C++ unit tests (Milestones A + B + C) ==="
make test-tsan

echo "=== 3. Multi-process cluster test (Debug binaries) ==="
python3 tests/test_cluster.py --node-bin ./build/debug/kv_node --coord-bin ./build/debug/coordinator --base-port 19200

echo "=== 4. Multi-process cluster test (TSan binaries) ==="
TSAN_OPTIONS="halt_on_error=1 second_deadlock_stack=1" \
    python3 tests/test_cluster.py --node-bin ./build/tsan/kv_node --coord-bin ./build/tsan/coordinator --base-port 19220

echo "=== Milestone C verification PASSED ==="
