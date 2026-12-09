#!/usr/bin/env bash
# Builds the service and runs the end-to-end working-set convergence SLO demo.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

export TMPDIR="$ROOT/.tmp" GOCACHE="$ROOT/.gocache"
mkdir -p "$TMPDIR" "$GOCACHE" artifacts

ADDR="${ADDR:-127.0.0.1:18080}"

go build -o .tmp/wsserver ./cmd/wsserver
go build -o .tmp/loadtest ./cmd/loadtest

pkill -f "^./.tmp/wsserver" 2>/dev/null || true
sleep 0.5

setsid nohup ./.tmp/wsserver \
  -addr "$ADDR" -memlimit-bytes=$((1 << 30)) \
  -retain 3s -per-shard-cap 200000 \
  > .tmp/server.log 2>&1 < /dev/null &
SERVER_PID=$!
trap 'kill "$SERVER_PID" 2>/dev/null || true' EXIT

for _ in $(seq 1 50); do
  curl -sf "http://$ADDR/healthz" >/dev/null && break
  sleep 0.1
done

./.tmp/loadtest -url "http://$ADDR" \
  -workers 12 -warm-keys 150000 -active-keys 15000 \
  -value-bytes 256 -retain 3s \
  -fill 20s -baseline 15s -shrink 20s -stable 30s
