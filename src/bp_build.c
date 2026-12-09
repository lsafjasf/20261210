#include "bp_build.h"

#include <string.h>

size_t bp_append_tlv(uint8_t *dst, size_t dst_cap, size_t offset,
                     uint16_t type, const uint8_t *value, uint16_t value_len)
{
    if (dst == NULL || (size_t)offset + 4u + (size_t)value_len > dst_cap) {
        return 0;
    }
    bp_store_le16(dst + offset, type);
    bp_store_le16(dst + offset + 2u, value_len);
    if (value_len > 0u && value != NULL) {
        memcpy(dst + offset + 4u, value, value_len);
    }
    return 4u + (size_t)value_len;
}

void bp_refresh_crcs(uint8_t *frame, size_t frame_len)
{
    if (frame == NULL || frame_len < BP_HEADER_SIZE) {
        return;
    }
    uint32_t payload_len = bp_load_le32(frame + 8u);
    bp_store_le32(frame + 12u, bp_crc32(frame, 12u));
    if ((size_t)BP_HEADER_SIZE + (size_t)payload_len <= frame_len) {
        bp_store_le32(frame + 16u,
                      bp_crc32(frame + BP_HEADER_SIZE, payload_len));
    } else {
        bp_store_le32(frame + 16u, 0u);
    }
}

size_t bp_build_packet(uint8_t *dst, size_t dst_cap, uint8_t version,
                       uint8_t flags, const uint8_t *payload,
                       uint32_t payload_len)
{
    size_t total = (size_t)BP_HEADER_SIZE + (size_t)payload_len;
    if (dst == NULL || payload_len > BP_MAX_PAYLOAD || total > dst_cap) {
        return 0;
    }

    bp_store_le32(dst, BP_MAGIC);
    dst[4] = version;
    dst[5] = flags;
    dst[6] = 0u;
    dst[7] = 0u;
    bp_store_le32(dst + 8u, payload_len);
    bp_store_le32(dst + 12u, 0u);
    bp_store_le32(dst + 16u, 0u);
    if (payload_len > 0u && payload != NULL) {
        memcpy(dst + BP_HEADER_SIZE, payload, payload_len);
    }
    bp_refresh_crcs(dst, total);
    return total;
}
