# 20261210

Repository initialized for 20261210.

## Task Executor

`task_executor.py` implements a slot-capped task executor with online
bypass of slow dependencies, slot reallocation, and priority aging:

- **Fixed resource cap** — one `<prefix>-loop` asyncio thread plus a
  `ThreadPoolExecutor` with exactly `max_slots` workers named
  `<prefix>-slot_N`.  Thread count never grows with load.
- **Slow-dependency online bypass** — `run_dependency_with_bypass()` waits
  at most `bypass_timeout_s` for the primary dependency, then completes the
  task from a fallback (e.g. cached value).  A stalled dependency never
  fails or wedges a task.
- **Slot reallocation** — slots model *blocking* execution capacity.  A
  slot is acquired to issue a dependency call and released while the
  response is awaited (counted as a slot reallocation), so long waits keep
  capacity productive instead of pinning it.
- **LOW-value deferral with aging** — LOW tasks yield to NORMAL/HIGH work
  but are promoted after `low_priority_defer_s` (policy default 30 s) via a
  deadline timer, bounding their queueing delay.
- **Backpressure** — submission is rejected once `max_queue` outstanding
  tasks is reached.

## Benchmark

`benchmark.py` runs a mixed workload (fast async/sync CPU, timers,
dependency chains, HIGH tasks on slow dependencies, LOW-value tasks) and
verifies the service gates: 100% queued-task completion, p99 latency
< 250 ms, RSS < 256 MiB, fixed slot thread cap, bypass + reallocation
counters, and LOW aging within the 30 s policy.

```sh
python3 benchmark.py --profile quick --mode local   # quick local run
python3 benchmark.py --profile full  --mode local   # full local run
python3 benchmark.py --all                          # both, benchmark mode
python3 -m unittest test_task_executor              # unit tests
```

Artifacts are written to `artifacts/` (`task-executor-{quick,full}-local.json`,
`task-executor-benchmark.json`, `task-executor-full-benchmark.json`).
