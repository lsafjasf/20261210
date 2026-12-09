# 20261210

Repository initialized for 20261210.

## Sparse Index — Robust Locate Mode

Sparse index over blocked entries with a robust locate mode that tolerates
**out-of-order**, **missing**, and **duplicate** entries.

### Design

- `src/entry.rs` — `Entry { key, value, tag }`; `tag` is an integrity tag.
  Entries with a stale tag are malformed, and their block is marked unhealthy
  at build time.
- `src/index.rs` — `SparseIndex` keeps one `BlockMeta` per block (sparse):
  `(min_key, max_key, count, healthy)`, sorted by `(min_key, block_id)`, plus
  a `prefix_max` summary array for early termination.
- Robust locate (`locate_robust`):
  1. binary search for the last block with `min_key <= key`;
  2. scan backwards while `prefix_max >= key` (exact superset of candidates);
  3. skip unhealthy blocks (corrupt-block hits = 0);
  4. exact key check inside candidate blocks (wrong-block hits = 0,
     healthy-block recall = 100%);
  5. return block ids sorted ascending (deterministic selection).
- Baseline locate (`locate_baseline`): classic sparse-index binary search
  returning a single block; used as the reference for the scan/throughput
  budgets.

### Constraints (verified by `src/bin/bench.rs`)

| Constraint | Result |
| --- | --- |
| locate p99 <= 100 ms | ~0.005 ms |
| index scan increase <= 15% vs baseline | ~12% |
| build throughput drop <= 10% vs baseline | ~0-5% (parity) |
| index memory <= 256 MB | ~4.7 MiB @ 4M entries |
| corrupt-block hits | 0 |
| healthy-block recall | 100% |

The scan budget assumes bounded disorder (overlapping key ranges span a
small number of blocks), which the workload generator models explicitly.

### Run

```sh
cargo test                       # correctness tests
cargo run --release --bin bench  # constraint validation benchmark
```
