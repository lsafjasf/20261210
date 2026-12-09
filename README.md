# Working-Set Convergent KV Service

An in-memory key/value service whose memory tracks the *active* working set.
When traffic shifts to a smaller key set, a live-toggleable background
convergence engine reclaims cold entries, compacts shard maps, and returns
memory to the OS — without rejecting or interrupting requests.

## Requirements -> Design mapping

| Requirement | Implementation |
| --- | --- |
| 工作集收敛可在流量中切换 | `POST /admin/convergence` swaps config atomically; modes `off` / `on` / `auto` take effect on the next tick, no restart, no request pause |
| 内存随活跃对象规模回落 | per-shard LRU sweep drops entries older than `retain_for`; shard maps are rebuilt when cold fraction crosses `compact_fraction`; `debug.FreeOSMemory` (rate limited) returns pages to the OS |
| 保持请求连续 | 64 independently locked shards; sweeps run in small batches (`shards_per_tick`) on a 25 ms cadence; no stop-the-world phase, no rejection path |
| 拒绝请求换收敛不合格 | the service has no overload/rejection branch — `rejections` in `/admin/stats` is asserted to stay zero |
| RSS 24h 增长 ≤ 10% | hard per-shard entry cap bounds memory even with convergence off; `scripts/run-24h.sh` measures growth over the full steady-state window |
| 成功率 ≥ 99.99%, p99 < 150 ms | geometric latency histogram in-process; harness treats only transport/5xx as failures (404 is a valid miss) |
| 后台整理吞吐 ≥ 基线 70% | batched, budgeted sweeps hold each shard lock briefly; harness compares RPS of baseline vs. compaction windows |

## Layout

| Path | Role |
| --- | --- |
| `internal/cache` | Sharded map + intrusive LRU list, hard entry cap, cold sweep and map compaction |
| `internal/convergence` | Background loop, atomic live config swap, rate-limited OS memory release |
| `internal/metrics` | `/proc` RSS reader and geometric-bucket latency histogram |
| `internal/server` | HTTP API, stats, live convergence admin endpoints |
| `cmd/wsserver` | Service entrypoint (flags, `GOMEMLIMIT`, graceful shutdown) |
| `cmd/loadtest` | Multi-phase traffic driver and SLO verdict/report generator |
| `scripts/run-demo.sh` | Short end-to-end SLO demo (~85 s) |
| `scripts/run-24h.sh` | 24 h steady-state RSS-growth validation |

## HTTP API

- `GET  /healthz` — liveness probe
- `GET  /get?k=...` — fetch value (200 hit / 404 miss; both count as handled)
- `POST /put?k=...` — store raw body (defensive copies)
- `POST /delete?k=...` — remove a key
- `GET  /admin/stats` — RSS, cache size, request counters, p50/p95/p99/p999, convergence counters, rejections
- `GET  /admin/convergence` — current convergence config
- `POST /admin/convergence` — live patch: `mode`, `retain_for_ms`, `tick_interval_ms`, `shards_per_tick`, `compact_fraction`

### Live toggle example

```bash
curl -s -XPOST localhost:8080/admin/convergence \
  -H 'content-type: application/json' \
  -d '{"mode":"on","retain_for_ms":3000}'
curl -s -XPOST localhost:8080/admin/convergence -d '{"mode":"off"}'
```

## Running

```bash
# /tmp may be a small tmpfs; redirect Go caches if needed
export TMPDIR=$PWD/.tmp GOCACHE=$PWD/.gocache

go test ./...                 # unit + handler tests
./scripts/run-demo.sh         # full SLO scenario, report in artifacts/
DURATION=24h ./scripts/run-24h.sh
```

The load test exits non-zero if any SLO fails and writes a machine-readable
report to `artifacts/loadtest-report.json`, including the sampled RSS curve
and per-check verdicts.

## Load-test phases

1. `fill` — convergence off, traffic covers the large warm key set
2. `baseline` — steady throughput reference with no background work
3. `shrink` — convergence toggled **on under live traffic** while requests
   switch to a 10x smaller active set; cold entries become reclaimable
4. `stable` — post-convergence steady state; RSS must stay within +10%

## Observed demo result (reference machine)

3.6M requests, success 99.9997%+, p99 ~1 ms, compaction/baseline throughput
ratio ~1.0, RSS reclaimed ~53% after the 10:1 working-set shrink, zero
rejections. Exact numbers vary by host; thresholds live in `cmd/loadtest`.
