# 20261210

Repository initialized for 20261210.

## SST partial-fault isolation

`sst.py` implements a block-structured sorted string table whose reader
supports a fault-isolation mode: every data block carries a magic, a
header checksum, and a payload checksum, and a footer index records each
block's key range. When a single block is unreadable or fails
verification, the reader skips it, reports the affected key range
explicitly (`BlockFault`), and keeps serving all healthy blocks. Only
records from verified blocks are ever returned.

- `python3 -m unittest test_sst` — unit tests (fault injection, scope
  accuracy, no unverified data, baseline fail-fast).
- `python3 acceptance.py [--quick]` — acceptance harness; writes
  `artifacts/sst-isolation-acceptance[-quick].json` and checks: fault
  location accuracy 100%, healthy block read rate 100%, zero unverified
  leaks, query memory <= 512 MiB, scan volume increase <= 15%, and
  throughput >= 80% of the unverified baseline.
