#!/usr/bin/env bash
# End-to-end real-TCP validation on loopback:
#   phase 1: 3k mixed churn (half-close / reconnect / silent idle) against a
#            server with a 2s idle timeout;
#   phase 2: 100k concurrent wave with periodic PINGs against a server with a
#            30s idle timeout, using the 127.0.0.0/8 destination pool to
#            bypass the single-destination ephemeral port range.
#
# Usage: scripts/tcp-stress.sh [churn_clients] [wave_clients]
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
export TMPDIR="${TMPDIR:-$ROOT/.tmp}"
export GOCACHE="${GOCACHE:-$HOME/.cache/go-build}"
mkdir -p "$TMPDIR" "$ROOT/.bin"
ulimit -n 1048576 2>/dev/null || ulimit -n 65535 2>/dev/null || true

CHURN_CLIENTS="${1:-3000}"
WAVE_CLIENTS="${2:-100000}"

echo "== building binaries =="
go build -o "$ROOT/.bin/gw-server" ./cmd/gateway-server
go build -o "$ROOT/.bin/gw-load" ./cmd/gateway-load

PIDS=()
cleanup() {
  for pid in "${PIDS[@]:-}"; do
    kill -TERM "$pid" 2>/dev/null || true
  done
  sleep 1
  for pid in "${PIDS[@]:-}"; do
    kill -KILL "$pid" 2>/dev/null || true
  done
}
trap cleanup EXIT INT TERM

start_server() {
  local port="$1" idle="$2" log="$3"
  "$ROOT/.bin/gw-server" -addr ":$port" -max-leases 100000 \
    -idle-timeout "$idle" -sweep-interval 100ms -stats-interval 2s \
    >"$log" 2>&1 &
  PIDS+=("$!")
  sleep 2
}

echo "== phase 1: TCP churn ($CHURN_CLIENTS clients, idle=2s) =="
start_server 19101 2s "$ROOT/.tmp/gw-churn.log"
"$ROOT/.bin/gw-load" -mode churn -addr 127.0.0.1:19101 \
  -clients "$CHURN_CLIENTS" -concurrency 512 \
  -warmup 1s -settle 7s -ping-interval 500ms -timeout 120s
echo "-- churn server counters --"
grep -E '^\[stats\]|shutdown complete' "$ROOT/.tmp/gw-churn.log" | tail -n 4

echo "== phase 2: TCP wave ($WAVE_CLIENTS clients, loopback pool x8) =="
start_server 19102 30s "$ROOT/.tmp/gw-wave.log"
"$ROOT/.bin/gw-load" -mode wave -addr 127.0.0.1:19102 \
  -loopback-pool 8 -clients "$WAVE_CLIENTS" -concurrency 1024 \
  -hold 10s -ping-interval 2s -timeout 180s
echo "-- wave server counters --"
grep -E '^\[stats\]|shutdown complete|tcp connect' "$ROOT/.tmp/gw-wave.log" | tail -n 6

echo "TCP STRESS PASSED"
