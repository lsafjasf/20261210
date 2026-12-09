# tlv — nested TLV parser with per-batch resource budgets

## TLV wire format

Every element has a fixed 4-byte header followed by its value:

```
 0                   1                   2                   3
 +-------------------+-------------------+-------------------+-------------------+
 |        tag (uint16, big-endian)       |     length (uint16, big-endian)       |
 +-------------------+-------------------+-------------------+-------------------+
 |                                  value (`length` bytes) ...                     |
 +-------------------------------------------------------------------------------+
```

The high bit of the tag (`ConstructedBit = 0x8000`) marks a nested value:
its bytes must be a complete sequence of child TLVs that consumes the
declared length exactly. A leaf node's value is opaque.

## Resource budget model

Budgets are selected per batch via `tlv.Limits` and `tlv.NewBudget`:

- `MaxDepth` — business-selected nesting depth ceiling.
- `MaxMessageBytes` — maximum size of a single message.
- `MaxNodes` — maximum parsed nodes in one message.
- `totalBytes` / `totalNodes` — batch-wide quotas shared by all workers.

All limits clamp to hard ceilings (`HardMaxDepth`, `HardMaxMessageBytes`,
`HardMaxNodes`), so a caller can never configure an unbounded allocation.
Batch quotas are reserved atomically; an exhausted quota returns
`ClassBudget` immediately instead of growing memory.

## Failure classification

Every parse failure maps to one stable `ErrorClass`, independent of
scheduling or worker count:

| Class | Meaning |
| --- | --- |
| `ClassTruncated` | header/value runs past its frame |
| `ClassDepth` | node depth exceeds `MaxDepth` |
| `ClassMessageSize` | input exceeds `MaxMessageBytes` |
| `ClassNodeCount` | message would exceed `MaxNodes` |
| `ClassBudget` | batch byte/node quota spent |
| `ClassInvalidContainer` | constructed value not fully/solely consumed |
| `ClassEmpty` | zero-length input |

The parser is iterative (explicit frame stack, no recursion), performs
bounds checks before every read, and never panics on malformed input.
`Batch` additionally recovers any unexpected worker panic as a classified
outcome so a bad message can never crash a process.

## Concurrency and memory

`Batch` runs a fixed worker pool. A `BatchConfig.Feedback` callback (the
`MemoryGuard` implements it from live RSS) drives an adaptive semaphore:
under pressure the effective parallelism drops to
`Workers * (1 - MaxDegradation)` and no further. With the default
`MaxDegradation = 0.20` parallelism falls by at most 20%, and no message
is dropped by throttling.

`MemoryGuard` uses a 128 MiB RSS ceiling (`DefaultMemoryLimitBytes`) with
an 85% watermark, forcing a GC pass before throttling.

## Verification

- `go test ./tlv/ -race` — unit, budget, batch and memory tests.
- `go test ./tlv/ -fuzz FuzzParseNoPanic -fuzztime 30s` — millions of
  random inputs with zero crashes.
- `go run ./cmd/tlvdemo` — end-to-end batch report (success rate,
  parallelism floor/peak, budget consumption, peak RSS).

Observed properties in tests:

- bad-input crashes: 0; budget-exhaustion crashes: 0;
- boundary classification consistency: identical bytes always yield the
  same `ErrorClass` across repeated and concurrent runs;
- peak RSS stays far below 128 MiB;
- normal-message success rate at or above 99.9%;
- parallelism reduction bounded to 20% under sustained pressure.
