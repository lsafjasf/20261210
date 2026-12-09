#ifndef BP_CRC_INTERNAL_H
#define BP_CRC_INTERNAL_H

#include <stdint.h>
#include <string.h>

#include "bp_proto.h"

#if defined(__x86_64__) || defined(__i386__)
#include <nmmintrin.h>
#define BP_CRC_HAVE_HW 1
#endif

#ifdef BP_CRC_HAVE_HW
__attribute__((target("sse4.2")))
static inline uint32_t bp_crc32c_hw_inline(const uint8_t *data, size_t len)
{
    uint32_t crc = 0xFFFFFFFFu;
    while (len >= 8u) {
        uint64_t word;
        memcpy(&word, data, sizeof(word));
        crc = (uint32_t)_mm_crc32_u64((uint64_t)crc, word);
        data += 8u;
        len -= 8u;
    }
    if (len >= 4u) {
        uint32_t dword;
        memcpy(&dword, data, sizeof(dword));
        crc = _mm_crc32_u32(crc, dword);
        data += 4u;
        len -= 4u;
    }
    while (len > 0u) {
        crc = _mm_crc32_u8(crc, *data);
        ++data;
        --len;
    }
    return crc ^ 0xFFFFFFFFu;
}

__attribute__((target("sse4.2")))
static inline uint32_t bp_crc32c_hw12(const uint8_t *data)
{
    uint32_t crc = 0xFFFFFFFFu;
    uint64_t word;
    memcpy(&word, data, sizeof(word));
    crc = (uint32_t)_mm_crc32_u64((uint64_t)crc, word);
    uint32_t dword;
    memcpy(&dword, data + 8u, sizeof(dword));
    crc = _mm_crc32_u32(crc, dword);
    return crc ^ 0xFFFFFFFFu;
}
#endif

static inline int bp_crc_hw_available(void)
{
#ifdef BP_CRC_HAVE_HW
    return __builtin_cpu_supports("sse4.2") ? 1 : 0;
#else
    return 0;
#endif
}

#endif
