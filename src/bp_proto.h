#ifndef BP_PROTO_H
#define BP_PROTO_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/*
 * Binary packet wire format (all multi-byte fields are little-endian).
 *
 *   offset  size  field
 *   0       4     magic          BP_MAGIC = "BPKT" (0x544B5042 LE)
 *   4       1     version        must equal BP_VERSION
 *   5       1     flags          only BP_KNOWN_FLAG_BITS may be set
 *   6       2     reserved       must be zero, covered by header CRC
 *   8       4     payload_len    number of payload bytes (<= BP_MAX_PAYLOAD)
 *   12      4     header_crc32   CRC32 over the first 12 header bytes
 *   16      4     payload_crc32  CRC32 over the payload bytes
 *   20      N     payload        N == payload_len, sequence of TLV entries
 *
 * The fixed 20-byte header is followed immediately by the payload. All
 * multi-byte values are little-endian and the two fixed-width header fields
 * never overlap, so every bounds check is a plain range comparison.
 *
 * Payload is a concatenation of TLV entries:
 *   uint16 type
 *   uint16 length (value size, <= BP_MAX_TLV_VALUE)
 *   uint8  value[length]
 */

#define BP_MAGIC 0x544B5042u
#define BP_VERSION 2u
#define BP_HEADER_SIZE 20u
#define BP_MAX_PAYLOAD (64u * 1024u)
#define BP_MAX_PACKET (BP_HEADER_SIZE + BP_MAX_PAYLOAD)
#define BP_MAX_TLV_VALUE 4096u
#define BP_KNOWN_FLAG_BITS 0x07u

/* Reserved flags: bit0 CRC present (always required), bit1 last fragment,
 * bit2 acknowledgement. Any other flag bit is rejected in strict mode. */
#define BP_FLAG_CRC 0x01u
#define BP_FLAG_LAST 0x02u
#define BP_FLAG_ACK 0x04u

typedef enum {
    BP_OK = 0,
    BP_ERR_TRUNCATED = 1,
    BP_ERR_BAD_MAGIC = 2,
    BP_ERR_BAD_VERSION = 3,
    BP_ERR_UNKNOWN_FLAGS = 4,
    BP_ERR_HEADER_CRC = 5,
    BP_ERR_LENGTH = 6,
    BP_ERR_PAYLOAD_CRC = 7,
    BP_ERR_TLV = 8
} bp_status_t;

typedef struct {
    uint8_t version;
    uint8_t flags;
    uint32_t payload_len;
    uint32_t header_crc;
    uint32_t payload_crc;
    const uint8_t *payload;
    size_t tlv_count;
    uint32_t scan_sum;
} bp_packet_t;

uint32_t bp_crc32(const uint8_t *data, size_t len);

static inline uint16_t bp_load_le16(const uint8_t *p)
{
    return (uint16_t)((uint16_t)p[0] | ((uint16_t)p[1] << 8));
}

static inline uint32_t bp_load_le32(const uint8_t *p)
{
    return (uint32_t)p[0] | ((uint32_t)p[1] << 8) |
           ((uint32_t)p[2] << 16) | ((uint32_t)p[3] << 24);
}

static inline void bp_store_le16(uint8_t *p, uint16_t v)
{
    p[0] = (uint8_t)(v & 0xFFu);
    p[1] = (uint8_t)((v >> 8) & 0xFFu);
}

static inline void bp_store_le32(uint8_t *p, uint32_t v)
{
    p[0] = (uint8_t)(v & 0xFFu);
    p[1] = (uint8_t)((v >> 8) & 0xFFu);
    p[2] = (uint8_t)((v >> 16) & 0xFFu);
    p[3] = (uint8_t)((v >> 24) & 0xFFu);
}

const char *bp_status_name(bp_status_t status);

/* Lenient baseline parser: magic + framing length only. Never rejects
 * versions, flags or CRCs, and never dereferences outside [buf, buf+len). */
bp_status_t bp_parse_legacy(const uint8_t *buf, size_t len,
                            bp_packet_t *out);

/* Strict parser: full validation including magic, version, flags, both
 * CRCs, length envelope and TLV structural integrity. */
bp_status_t bp_parse_strict(const uint8_t *buf, size_t len,
                            bp_packet_t *out);

#ifdef __cplusplus
}
#endif

#endif
