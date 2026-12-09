#!/usr/bin/env bash
# One-command verification for the connection-lease online reclamation feature.
# Runs formatting/vet, the full Go test suite (which includes the 100k
# in-process SLO simulation), race checks on the concurrency core, and the
# standalone 100k simulation report.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

# Some containers ship a tiny/full /tmp tmpfs; keep Go temporary build files
# on the workspace disk. GOCACHE keeps the default user cache when unset.
export TMPDIR="${TMPDIR:-$ROOT/.tmp}"
export GOCACHE="${GOCACHE:-$HOME/.cache/go-build}"
mkdir -p "$TMPDIR"

echo "== [1/5] gofmt =="
UNFORMATTED="$(gofmt -l cmd internal || true)"
if [ -n "$UNFORMATTED" ]; then
  echo "unformatted files:"
  echo "$UNFORMATTED"
  exit 1
fi
echo "gofmt clean"

echo "== [2/5] go vet =="
go vet ./...

echo "== [3/5] go test ./... (includes TestFullScaleSLO at 100k) =="
go test ./... -count=1 -timeout 300s

echo "== [4/5] race detector on lease + gateway =="
go test -race ./internal/lease/... ./internal/gateway/... -count=1 -timeout 300s

echo "== [5/5] gateway-sim full 100k SLO report =="
go run ./cmd/gateway-sim -scale full -timeout 90s

echo
echo "ALL VERIFICATION CHECKS PASSED"
