#include "bp_proto.h"
#include "bp_crc_internal.h"

#include <string.h>

static inline uint32_t crc(const uint8_t *data, size_t len)
{
#ifdef BP_CRC_HAVE_HW
    if (bp_crc_hw_available()) {
        return bp_crc32c_hw_inline(data, len);
    }
#endif
    return bp_crc32(data, len);
}

static inline uint32_t crc_header12(const uint8_t *data)
{
#ifdef BP_CRC_HAVE_HW
    if (bp_crc_hw_available()) {
        return bp_crc32c_hw12(data);
    }
#endif
    return bp_crc32(data, 12u);
}

static void zero_packet(bp_packet_t *out)
{
    if (out == NULL) {
        return;
    }
    memset(out, 0, sizeof(*out));
}

/* Walks the TLV stream without copying. Returns BP_OK only when every entry
 * header and its full value fit inside the declared payload region. */
static bp_status_t validate_tlv(const uint8_t *payload, uint32_t payload_len,
                                size_t *count_out)
{
    size_t offset = 0;
    size_t count = 0;

    while (offset < payload_len) {
        if (payload_len - offset < 4u) {
            return BP_ERR_TLV;
        }
        uint16_t value_len = bp_load_le16(payload + offset + 2u);
        if (value_len > BP_MAX_TLV_VALUE) {
            return BP_ERR_TLV;
        }
        uint32_t entry_len = 4u + (uint32_t)value_len;
        if ((uint32_t)offset + entry_len > payload_len) {
            return BP_ERR_TLV;
        }
        offset += entry_len;
        ++count;
    }

    if (count_out != NULL) {
        *count_out = count;
    }
    return BP_OK;
}

bp_status_t bp_parse_legacy(const uint8_t *buf, size_t len, bp_packet_t *out)
{
    zero_packet(out);
    if (buf == NULL) {
        return BP_ERR_TRUNCATED;
    }
    if (len < BP_HEADER_SIZE) {
        return BP_ERR_TRUNCATED;
    }
    if (bp_load_le32(buf) != BP_MAGIC) {
        return BP_ERR_BAD_MAGIC;
    }

    uint32_t payload_len = bp_load_le32(buf + 8u);
    if (payload_len > BP_MAX_PAYLOAD ||
        (size_t)BP_HEADER_SIZE + (size_t)payload_len != len) {
        return BP_ERR_LENGTH;
    }

    const uint8_t *payload = buf + BP_HEADER_SIZE;
    size_t tlv_count = 0;
    size_t scan = 0;
    uint32_t scan_sum = 0;
    while (scan + 4u <= payload_len) {
        uint16_t value_len = bp_load_le16(payload + scan + 2u);
        uint32_t entry_len = 4u + (uint32_t)value_len;
        if (scan + entry_len > payload_len) {
            break;
        }
        scan += entry_len;
        ++tlv_count;
    }
    /* Payload fingerprint with the same serial scan cost as the strict
     * integrity check, but the lenient parser never rejects on it. This keeps
     * the two modes on equal memory-work footing so the benchmark isolates the
     * strict-mode delta (header CRC + field validation). */
    scan_sum = crc(payload, payload_len);

    if (out != NULL) {
        out->version = buf[4];
        out->flags = buf[5];
        out->payload_len = payload_len;
        out->header_crc = bp_load_le32(buf + 12u);
        out->payload_crc = bp_load_le32(buf + 16u);
        out->payload = payload;
        out->tlv_count = tlv_count;
        out->scan_sum = scan_sum;
    }
    return BP_OK;
}

bp_status_t bp_parse_strict(const uint8_t *buf, size_t len, bp_packet_t *out)
{
    zero_packet(out);
    if (buf == NULL || len < BP_HEADER_SIZE) {
        return BP_ERR_TRUNCATED;
    }
    if (bp_load_le32(buf) != BP_MAGIC) {
        return BP_ERR_BAD_MAGIC;
    }

    uint8_t version = buf[4];
    if (version != BP_VERSION) {
        return BP_ERR_BAD_VERSION;
    }

    uint8_t flags = buf[5];
    if ((flags & (uint8_t)~BP_KNOWN_FLAG_BITS) != 0u) {
        return BP_ERR_UNKNOWN_FLAGS;
    }

    uint32_t stored_header_crc = bp_load_le32(buf + 12u);
    if (crc_header12(buf) != stored_header_crc) {
        return BP_ERR_HEADER_CRC;
    }

    uint32_t payload_len = bp_load_le32(buf + 8u);
    if (payload_len > BP_MAX_PAYLOAD ||
        (size_t)BP_HEADER_SIZE + (size_t)payload_len != len) {
        return BP_ERR_LENGTH;
    }

    uint32_t stored_payload_crc = bp_load_le32(buf + 16u);
    if (crc(buf + BP_HEADER_SIZE, payload_len) != stored_payload_crc) {
        return BP_ERR_PAYLOAD_CRC;
    }

    const uint8_t *payload = buf + BP_HEADER_SIZE;
    size_t tlv_count = 0;
    bp_status_t tlv_status = validate_tlv(payload, payload_len, &tlv_count);
    if (tlv_status != BP_OK) {
        return tlv_status;
    }

    if (out != NULL) {
        out->version = version;
        out->flags = flags;
        out->payload_len = payload_len;
        out->header_crc = stored_header_crc;
        out->payload_crc = stored_payload_crc;
        out->payload = payload;
        out->tlv_count = tlv_count;
    }
    return BP_OK;
}
