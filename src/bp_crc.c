#include "bp_crc_internal.h"

uint32_t bp_crc32(const uint8_t *data, size_t len)
{
#ifdef BP_CRC_HAVE_HW
    if (bp_crc_hw_available()) {
        return bp_crc32c_hw_inline(data, len);
    }
#endif
    static uint32_t table[256];
    static int table_ready = 0;

    if (!table_ready) {
        for (uint32_t i = 0; i < 256u; ++i) {
            uint32_t c = i;
            for (int k = 0; k < 8; ++k) {
                c = (c & 1u) ? (0x82F63B78u ^ (c >> 1)) : (c >> 1);
            }
            table[i] = c;
        }
        table_ready = 1;
    }

    uint32_t crc = 0xFFFFFFFFu;
    for (size_t i = 0; i < len; ++i) {
        crc = table[(crc ^ data[i]) & 0xFFu] ^ (crc >> 8);
    }
    return crc ^ 0xFFFFFFFFu;
}

const char *bp_status_name(bp_status_t status)
{
    switch (status) {
    case BP_OK:
        return "OK";
    case BP_ERR_TRUNCATED:
        return "TRUNCATED";
    case BP_ERR_BAD_MAGIC:
        return "BAD_MAGIC";
    case BP_ERR_BAD_VERSION:
        return "BAD_VERSION";
    case BP_ERR_UNKNOWN_FLAGS:
        return "UNKNOWN_FLAGS";
    case BP_ERR_HEADER_CRC:
        return "HEADER_CRC";
    case BP_ERR_LENGTH:
        return "LENGTH";
    case BP_ERR_PAYLOAD_CRC:
        return "PAYLOAD_CRC";
    case BP_ERR_TLV:
        return "TLV";
    }
    return "UNKNOWN";
}
