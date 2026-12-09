# 20261210

Repository initialized for 20261210.

## Cross-cluster generation migration

Reference kernel and acceptance harness for migrating primary keys to a new
naming generation (`g1` -> `g2`) while old and new ids stay queryable in
parallel.

- `src/generation_migration/kernel.py` — generation-scoped KV clusters,
  bijective mapper (collisions allocate fresh keys, never silently
  overwrite), and an atomic generation router that fails closed on
  ambiguous raw ids.
- `src/generation_migration/scenario.py` — backfill + delta catch-up
  scenario, invariant verification, storage accounting, and the 30-minute
  capacity plan with the optional 10-minute extension drill.
- `run_acceptance.py` — runs the scenario and writes
  `artifacts/acceptance-report.json`; exits non-zero if any gate fails.

Run:

```sh
python3 run_acceptance.py
```
