# Binary Packet Protocol (BPKT)

All multi-byte integer fields are little-endian. The wire frame is a fixed
20-byte header followed by an optional TLV payload.

## Header layout

| Offset | Size | Field         | Notes                                         |
| ------ | ---- | ------------- | --------------------------------------------- |
| 0      | 4    | magic         | `BPKT`, little-endian value `0x544B5042`      |
| 4      | 1    | version       | strict mode requires `BP_VERSION` (2)         |
| 5      | 1    | flags         | only `BP_KNOWN_FLAG_BITS` (0x07) are valid    |
| 6      | 2    | reserved      | zero, covered by the header CRC               |
| 8      | 4    | payload_len   | payload bytes, `0 .. BP_MAX_PAYLOAD` (64 KiB) |
| 12     | 4    | header_crc32  | CRC32C over the first 12 header bytes         |
| 16     | 4    | payload_crc32 | CRC32C over the payload bytes (zero if empty) |
| 20     | N    | payload       | `N == payload_len`, concatenated TLV entries  |

## TLV entry

| Offset | Size | Field      |
| ------ | ---- | ---------- |
| 0      | 2    | type       |
| 2      | 2    | length     |
| 4      | L    | value      |

`length` must not exceed `BP_MAX_TLV_VALUE` (4096), and every entry header
and value must fit fully inside the declared payload.

## Checksum

CRC32C (Castagnoli, reflected polynomial `0x82F63B78`) is used because the
SSE4.2 `crc32` instruction accelerates it directly. The software fallback
uses the same polynomial, so hardware and software results are bit-identical
for every input length. Selection happens at runtime via
`__builtin_cpu_supports("sse4.2")`; binaries still run on CPUs without SSE4.2.

## Strict-mode classification order

The strict parser returns the first failure in this deterministic order:

1. `TRUNCATED`      - shorter than the 20-byte header
2. `BAD_MAGIC`      - magic mismatch
3. `BAD_VERSION`    - version is not `BP_VERSION`
4. `UNKNOWN_FLAGS`  - any flag bit outside `0x07`
5. `HEADER_CRC`     - header CRC mismatch
6. `LENGTH`         - payload_len exceeds the cap or disagrees with frame len
7. `PAYLOAD_CRC`    - payload CRC mismatch
8. `TLV`            - malformed TLV structure or overshooting value length

The lenient baseline only validates magic and the length envelope and never
rejects versions, flags or checksums, so well-formed traffic is never dropped.
