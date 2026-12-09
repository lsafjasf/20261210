# strictdecode

Selectable strict decoding for mixed-encoding text. Legal payloads stay on the
interpreter's built-in C decoders; rejected payloads are routed to byte-level
classifiers that map every problem to one stable, mutually exclusive error
category.

## Goals and measured results

| Requirement | Target | Measured |
| --- | --- | --- |
| Illegal sample acceptance rate | 0% | 0.0000% |
| Legal text restoration rate | 100% | 100.0000% |
| Category confusion rate | < 0.1% | 0.0000% |
| Strict-mode throughput overhead | <= 10% | ~2-4% (paired median) |
| Peak additional allocation | <= 64 MB | ~46 MB on 8 MB payloads |

Reproduce with:

```sh
python3 bench/evaluate.py    # acceptance, restoration, confusion
python3 bench/benchmark.py   # throughput (pinned core) and peak memory
python3 -m unittest discover -s tests
```

## API

```python
from strictdecode import decode, validate, is_valid, StrictDecodeError

# Lenient: never raises; illegal sequences become U+FFFD and are recorded.
result = decode(raw, encoding=None, strict=False)
result.valid          # bool
result.errors         # tuple[DecodeError]
result.encoding       # resolved canonical encoding
result.bom_removed    # whether a leading BOM was consumed

# Strict: raises StrictDecodeError on the first classified problem.
text = decode(raw, "utf-16-be", strict=True).text

# Non-raising classification with full error list.
report = validate(raw, "utf-8")
is_valid(raw, "utf-32-le")
```

`encoding` may be omitted to auto-detect from a leading BOM, defaulting to
UTF-8. Supported families are UTF-8, UTF-16 (LE/BE/BOM) and UTF-32
(LE/BE/BOM), with common aliases normalized automatically.

## Error categories

- `INVALID_SURROGATE` - lone or unpaired surrogate, or surrogate encoded in
  UTF-8 / UTF-32 where surrogates are never legal.
- `REVERSED_BOM` - a BOM whose byte order contradicts the declared encoding.
- `TRUNCATED_SEQUENCE` - a multi-byte or code-unit sequence cut short.
- `INVALID_SEQUENCE` - malformed lead/continuation structure.
- `OVERLONG_ENCODING` - a code point encoded with more bytes than necessary.
- `OUT_OF_RANGE` - code point above U+10FFFF or an impossible lead byte.

Non-characters (e.g. U+FFFE, U+FFFF, U+FDD0..) remain valid, matching Unicode.

## Design notes

- The strict fast path performs exactly one built-in `bytes.decode(encoding)`
  call using the default (implicit strict) handler. CPython's strict decoders
  already reject malformed bytes and surrogate code points, so no second scan
  or surrogate regex is needed on the hot path. Passing `errors="strict"`
  explicitly is deliberately avoided because it selects a slower wrapper.
- Classification scanners (`utf8`, `utf16`, `utf32`) run only on rejected
  inputs or via `validate`, so legal throughput matches the native decoder.
- Benchmarks interleave baseline and strict calls and report paired medians
  on a pinned CPU core, which removes cross-core migration and load-drift
  noise from sub-millisecond timings.
