#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

echo "=== 1. Debug build & C++ unit tests ==="
make test-debug

echo "=== 2. ThreadSanitizer build & C++ unit tests ==="
make test-tsan

run_stress_against() {
    local label="$1"
    local bin="$2"
    local port="$3"
    local log_file="/tmp/kv_${label}_stress.log"

    echo "=== Running 32-thread stress_test.py against $label ($bin) on port $port ==="
    TSAN_OPTIONS="halt_on_error=1 second_deadlock_stack=1" \
        "$bin" --host 127.0.0.1 --port "$port" --threads 8 --queue-size 1024 \
        >"$log_file" 2>&1 &
    local srv_pid=$!

    cleanup_srv() {
        if kill -0 "$srv_pid" 2>/dev/null; then
            kill -TERM "$srv_pid" 2>/dev/null || true
            wait "$srv_pid" || true
        fi
    }
    trap cleanup_srv RETURN

    local ready=0
    for _ in $(seq 1 50); do
        if python3 -c "import socket; s=socket.create_connection(('127.0.0.1', $port), 1.0); s.sendall(b'PING\n'); r=s.recv(16); s.close(); assert r==b'PONG\n'" 2>/dev/null; then
            ready=1
            break
        fi
        sleep 0.1
    done

    if [[ "$ready" -ne 1 ]]; then
        echo "Server $label failed to become ready" >&2
        cat "$log_file" >&2 || true
        return 1
    fi

    python3 tests/stress_test.py --host 127.0.0.1 --port "$port" --threads 32 --ops 250
    local test_rc=$?

    kill -TERM "$srv_pid"
    set +e
    wait "$srv_pid"
    local srv_rc=$?
    set -e
    trap - RETURN

    echo "[$label] server_exit=$srv_rc stress_exit=$test_rc"
    cat "$log_file"

    if grep -qiE "ThreadSanitizer|data race" "$log_file"; then
        echo "ERROR: ThreadSanitizer reported issues for $label!" >&2
        return 1
    fi

    [[ "$test_rc" -eq 0 && "$srv_rc" -eq 0 ]]
}

echo "=== 3. Stress test against Debug server ==="
run_stress_against debug ./build/debug/kv_node 19001

echo "=== 4. Stress test against ThreadSanitizer server ==="
run_stress_against tsan ./build/tsan/kv_node 19002

echo "=== Milestone A verification PASSED (0 data races) ==="
