#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

DOCKER_BIN="docker"
if ! docker info >/dev/null 2>&1; then
    if command -v docker.exe >/dev/null 2>&1 && docker.exe info >/dev/null 2>&1; then
        DOCKER_BIN="docker.exe"
    elif [[ -x "/mnt/c/Program Files/Docker/Docker/resources/bin/docker.exe" ]]; then
        DOCKER_BIN="/mnt/c/Program Files/Docker/Docker/resources/bin/docker.exe"
    fi
fi

cleanup() {
    echo "=== Cleaning up Docker Compose stack ==="
    "$DOCKER_BIN" compose --profile scale down -v --remove-orphans || true
}
trap cleanup EXIT

echo "=== 1. Starting fresh Docker Compose cluster (node1-3 + coordinator on 9000) ==="
"$DOCKER_BIN" compose --profile scale down -v --remove-orphans >/dev/null 2>&1 || true
"$DOCKER_BIN" compose up -d --build --wait

echo "=== 2. Running tests/chaos_test.py ==="
python3 tests/chaos_test.py --project-dir "$ROOT_DIR"

echo "=== Docker Compose chaos verification PASSED ==="
