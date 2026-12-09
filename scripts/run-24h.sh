#!/usr/bin/env bash
# Long-running steady-state validation of the 24h RSS-growth SLO.
# Runs a continuous low-churn hot set and samples RSS for the full duration.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

export TMPDIR="$ROOT/.tmp" GOCACHE="$ROOT/.gocache"
mkdir -p "$TMPDIR" "$GOCACHE" artifacts

ADDR="${ADDR:-127.0.0.1:18081}"
DURATION="${DURATION:-24h}"

go build -o .tmp/wsserver ./cmd/wsserver
go build -o .tmp/loadtest ./cmd/loadtest

pkill -f "^./.tmp/wsserver" 2>/dev/null || true
sleep 0.5

setsid nohup ./.tmp/wsserver \
  -addr "$ADDR" -memlimit-bytes=$((1 << 30)) \
  -retain 60s -per-shard-cap 200000 \
  > .tmp/server-24h.log 2>&1 < /dev/null &
SERVER_PID=$!
trap 'kill "$SERVER_PID" 2>/dev/null || true' EXIT

for _ in $(seq 1 50); do
  curl -sf "http://$ADDR/healthz" >/dev/null && break
  sleep 0.1
done

# After a short fill, the active set stays fixed; the stable window is the
# entire remaining duration, so rss_stable_growth_pct covers the long run.
./.tmp/loadtest -url "http://$ADDR" \
  -workers 8 -warm-keys 50000 -active-keys 50000 \
  -value-bytes 256 -retain 60s \
  -fill 5m -baseline 5m -shrink 5m -stable "$DURATION" \
  -report artifacts/loadtest-24h-report.json
