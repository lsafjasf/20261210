#include <stdio.h>
#include <string.h>

#include "bp_build.h"
#include "bp_proto.h"

#define CHECK(cond)                                                          \
    do {                                                                     \
        if (!(cond)) {                                                       \
            printf("FAIL line=%d: %s\n", __LINE__, #cond);                  \
            return 1;                                                        \
        }                                                                    \
    } while (0)

static size_t build_basic(uint8_t *frame, size_t cap)
{
    uint8_t payload[32];
    size_t off = 0;
    uint8_t value[3] = { 0xAA, 0xBB, 0xCC };
    off += bp_append_tlv(payload, sizeof(payload), off, 7u, value, 3u);
    off += bp_append_tlv(payload, sizeof(payload), off, 9u, value, 1u);
    return bp_build_packet(frame, cap, BP_VERSION,
                           BP_FLAG_CRC | BP_FLAG_LAST, payload,
                           (uint32_t)off);
}

int main(void)
{
    uint8_t frame[BP_MAX_PACKET];
    uint8_t empty[BP_HEADER_SIZE];
    bp_packet_t pkt;

    size_t len = build_basic(frame, sizeof(frame));
    CHECK(len > BP_HEADER_SIZE);
    CHECK(bp_parse_strict(frame, len, &pkt) == BP_OK);
    CHECK(pkt.tlv_count == 2u);
    CHECK(pkt.payload_len == (uint32_t)(len - BP_HEADER_SIZE));

    size_t empty_len = bp_build_packet(empty, sizeof(empty), BP_VERSION,
                                       BP_FLAG_CRC, NULL, 0u);
    CHECK(empty_len == BP_HEADER_SIZE);
    CHECK(bp_parse_strict(empty, empty_len, &pkt) == BP_OK);
    CHECK(bp_parse_legacy(empty, empty_len, &pkt) == BP_OK);

    for (size_t cut = 0; cut < BP_HEADER_SIZE; ++cut) {
        bp_status_t st = bp_parse_strict(frame, cut, &pkt);
        CHECK(st == BP_ERR_TRUNCATED || st == BP_ERR_BAD_MAGIC);
    }
    CHECK(bp_parse_strict(frame, 4u, &pkt) == BP_ERR_TRUNCATED);
    CHECK(bp_parse_strict(frame, 12u, &pkt) == BP_ERR_TRUNCATED);
    CHECK(bp_parse_strict(frame, 19u, &pkt) == BP_ERR_TRUNCATED);

    uint8_t bad[BP_MAX_PACKET];

    memcpy(bad, frame, len);
    bad[0] ^= 0x01u;
    CHECK(bp_parse_strict(bad, len, &pkt) == BP_ERR_BAD_MAGIC);

    memcpy(bad, frame, len);
    bad[4] = BP_VERSION + 1u;
    bp_store_le32(bad + 12u, bp_crc32(bad, 12u));
    CHECK(bp_parse_strict(bad, len, &pkt) == BP_ERR_BAD_VERSION);

    memcpy(bad, frame, len);
    bad[5] |= 0x08u;
    bp_store_le32(bad + 12u, bp_crc32(bad, 12u));
    CHECK(bp_parse_strict(bad, len, &pkt) == BP_ERR_UNKNOWN_FLAGS);

    memcpy(bad, frame, len);
    bad[2] ^= 0x80u;
    CHECK(bp_parse_strict(bad, len, &pkt) == BP_ERR_BAD_MAGIC);

    memcpy(bad, frame, len);
    bad[10] ^= 0x10u;
    CHECK(bp_parse_strict(bad, len, &pkt) == BP_ERR_HEADER_CRC);

    memcpy(bad, frame, len);
    bp_store_le32(bad + 8u, (uint32_t)(len - BP_HEADER_SIZE) + 5u);
    bp_store_le32(bad + 12u, bp_crc32(bad, 12u));
    CHECK(bp_parse_strict(bad, len, &pkt) == BP_ERR_LENGTH);

    memcpy(bad, frame, len);
    bad[BP_HEADER_SIZE] ^= 0x01u;
    CHECK(bp_parse_strict(bad, len, &pkt) == BP_ERR_PAYLOAD_CRC);

    memcpy(bad, frame, len);
    bp_store_le16(bad + BP_HEADER_SIZE + 2u, 9000u);
    bp_store_le32(bad + 16u,
                  bp_crc32(bad + BP_HEADER_SIZE,
                           (uint32_t)(len - BP_HEADER_SIZE)));
    CHECK(bp_parse_strict(bad, len, &pkt) == BP_ERR_TLV);

    uint8_t zero_payload[4];
    size_t zero_len = bp_append_tlv(zero_payload, sizeof(zero_payload), 0u,
                                    1u, NULL, 0u);
    size_t zero_frame_len = bp_build_packet(bad, sizeof(bad), BP_VERSION,
                                            BP_FLAG_CRC, zero_payload,
                                            (uint32_t)zero_len);
    CHECK(bp_parse_strict(bad, zero_frame_len, &pkt) == BP_OK);
    CHECK(pkt.tlv_count == 1u);

    CHECK(bp_parse_strict(NULL, len, &pkt) == BP_ERR_TRUNCATED);
    CHECK(bp_parse_legacy(NULL, len, &pkt) == BP_ERR_TRUNCATED);
    CHECK(bp_parse_strict(frame, len, NULL) == BP_OK);

    puts("UNIT_OK");
    return 0;
}
