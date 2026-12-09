# 20261210

Repository initialized for 20261210.

## BPKT strict parser

C11 binary packet entry point with a lenient baseline parser and a strict
parser that rejects bad magic, wrong version and unknown flag bits, with full
CRC32C and TLV validation.

- Protocol layout: `docs/protocol.md`
- Verification and metrics: `docs/verification.md`

```sh
make test           # unit tests, 10k-sample fuzz, throughput benchmark
make sanitize-test  # AddressSanitizer + UndefinedBehaviorSanitizer
./build/bpkt --strict --file frame.bpkt
```

Strict parser classification codes live in `src/bp_proto.h`
(`BP_ERR_BAD_MAGIC`, `BP_ERR_BAD_VERSION`, `BP_ERR_UNKNOWN_FLAGS`, ...).
