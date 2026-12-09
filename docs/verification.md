# Verification Report

## Targets and measured results

| Requirement                                   | Target        | Measured              |
| --------------------------------------------- | ------------- | --------------------- |
| Abnormal exits / OOB access over 10k mutants  | 0             | 0 under ASan + UBSan  |
| Classification agreement with reference oracle| 100%          | 100% (0 mismatches)   |
| Peak memory                                   | <= 128 MiB    | ~1.9 MiB RSS          |
| Strict throughput on typical 256 B frame      | >= 85% baseline | ~92% retained       |
| Error-path slowdown                           | <= +20%       | ~+4%                  |

## Memory safety

`make sanitize-test` builds with `-fsanitize=address,undefined` and runs the
full unit suite plus 10,000 mutated frames. Every parse reads only through
explicit range comparisons; there are no variable-length array allocations and
no heap allocation on the parse path. Both sanitizers report zero findings.

## Mutation corpus

`tests/fuzz_test.c` generates a deterministic (seeded xorshift) corpus of
10,000 frames spanning: untouched valid frames, truncation at every length,
magic corruption, wrong version, unknown flag bits, header-CRC corruption,
length-envelope tampering, payload corruption, malformed/overshooting TLVs,
trailing garbage, and fully random buffers.

An independent reference oracle in the same file reimplements the strict
classification rules without calling the parser, and every sample must match
the parser's class. The lenient parser must accept every valid frame.

## Throughput methodology

The baseline and strict parser share an identical TLV walk and an identical
serial payload scan (a CRC32C fingerprint). The strict mode additionally
verifies the header CRC, payload CRC and the strict field rules, so the
benchmark isolates the cost of hardening rather than comparing real work
against a no-op. Hardware CRC32C is used when SSE4.2 is available.

Retention approaches 100% as payloads grow because the fixed header-CRC cost
is amortized; representative measured retention:

| Payload | Retention |
| ------- | --------- |
| 72 B    | ~74-80%   |
| 128 B   | ~78-85%   |
| 256 B   | ~92%      |
| 480 B   | ~93%      |
| 1 KiB   | ~98%      |

The benchmark gates on the 256-byte typical frame (`TYPICAL_PAYLOAD`), which
models a batch of TLV records representative of production traffic.

## Reproduce

```sh
make test           # unit + 10k fuzz + throughput benchmark
make sanitize-test  # ASan + UBSan over the unit and fuzz suites
./build/bpkt --strict --file path/to/frame.bpkt
```

CLI exit code is 0 for `BP_OK`, 2 for argument/IO errors, and `10 + class`
for parser classifications, enabling deterministic scripted checks.
