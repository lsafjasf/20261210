# 20261210

Persistent-write failure visibility engine (`failvis`).

## Guarantee

A write whose underlying flush/fsync fails is never acknowledged as
successful:

- the storage layer raises `FlushError` carrying the exact write id and a
  durable fault-event id;
- the store converts it into the client-visible `CommitFailed`, so success is
  impossible on a failed flush (no false success, no lost attribution);
- while the journal is degraded (fault detected, repair pending) new writes
  fail fast with `WriteRejected` instead of taking ambiguous commits;
- a background monitor repairs the torn journal tail, marks the fault event
  `recovered` and reopens the write path; recovery is bounded well under five
  seconds;
- writes confirmed before the fault stay readable in-process and after a full
  process restart; the failed write never becomes visible.

## Layout

- `failvis/journal.py` — CRC32-framed append-only WAL with `fsync`, torn-tail
  detection and repair on replay.
- `failvis/events.py` — append-only, fsynced fault-event log with
  `fault-00001-xxxxxxxx` event ids and open/recovered lifecycle.
- `failvis/monitor.py` — fault injection (directed / count / timed),
  degraded-state machine and recovery thread.
- `failvis/store.py` — `PersistentStore` commit/read API and idempotency.
- `failvis/baseline.py` — same WAL/fsync work without the failure-visibility
  machinery, used for the throughput comparison.
- `tests/` — `unittest` acceptance campaigns (100 sequential directed
  failures, auto-recovery, 100 concurrent rounds × 12 workers, crash repair).
- `bench/benchmark.py` — baseline vs failure-visibility throughput benchmark.
- `accept/run_acceptance.py` — end-to-end runner emitting
  `artifacts/acceptance-report.json` with the 13 acceptance checks.

## Run

```sh
python3 -m unittest discover -t . -s tests
FAILVIS_TMPDIR=$PWD/.tmp PYTHONPATH=. python3 accept/run_acceptance.py
PYTHONPATH=. python3 bench/benchmark.py
```

`FAILVIS_TMPDIR` redirects working data away from a small tmpfs. The
acceptance thresholds are 100 directed failures with zero false successes and
zero attribution errors, recovery within 5 s, and a failvis/baseline
throughput ratio of at least 0.90.
