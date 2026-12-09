#include "unpacker.h"

#if defined(__x86_64__) || defined(__i386__)
#include <cpuid.h>
#endif

#define CRC32C_POLY 0x82F63B78u

static uint32_t crc32_table[256];
static uint32_t crc32_slice[8][256];
static int crc32_hw_available;

__attribute__((constructor))
static void crc32_init(void) {
    for (uint32_t i = 0; i < 256u; ++i) {
        uint32_t crc = i;
        for (int bit = 0; bit < 8; ++bit) {
            crc = (crc & 1u) ? (crc >> 1) ^ CRC32C_POLY : crc >> 1;
        }
        crc32_table[i] = crc;
    }
    for (uint32_t i = 0; i < 256u; ++i) {
        crc32_slice[0][i] = crc32_table[i];
        for (int level = 1; level < 8; ++level) {
            crc32_slice[level][i] =
                crc32_table[crc32_slice[level - 1][i] & 0xFFu] ^
                (crc32_slice[level - 1][i] >> 8);
        }
    }
#if defined(__x86_64__) || defined(__i386__)
    unsigned int eax = 0, ebx = 0, ecx = 0, edx = 0;
    if (__get_cpuid(1u, &eax, &ebx, &ecx, &edx)) {
        crc32_hw_available = (ecx & (1u << 20)) != 0;
    }
#endif
}

#if defined(__x86_64__) || defined(__i386__)
#include <nmmintrin.h>

__attribute__((target("sse4.2")))
static uint32_t crc32c_hw(const uint8_t *data, size_t len, uint32_t crc) {
    size_t i = 0;
#if defined(__x86_64__)
    while (i + 8u <= len) {
        uint64_t word;
        __builtin_memcpy(&word, data + i, sizeof(word));
        crc = (uint32_t)_mm_crc32_u64(crc, word);
        i += 8u;
    }
#endif
    while (i + 4u <= len) {
        uint32_t dword;
        __builtin_memcpy(&dword, data + i, sizeof(dword));
        crc = _mm_crc32_u32(crc, dword);
        i += 4u;
    }
    if (i + 2u <= len) {
        uint16_t word;
        __builtin_memcpy(&word, data + i, sizeof(word));
        crc = _mm_crc32_u16(crc, word);
        i += 2u;
    }
    if (i < len) {
        crc = _mm_crc32_u8(crc, data[i]);
    }
    return crc;
}
#endif

static uint32_t crc32c_sw(const uint8_t *data, size_t len, uint32_t crc) {
    size_t i = 0;
    while (i + 8u <= len) {
        uint32_t next;
        __builtin_memcpy(&next, data + i + 4u, sizeof(next));
        crc ^= next;
        uint32_t high;
        __builtin_memcpy(&high, data + i, sizeof(high));
        crc = crc32_slice[7][high & 0xFFu] ^
              crc32_slice[6][(high >> 8) & 0xFFu] ^
              crc32_slice[5][(high >> 16) & 0xFFu] ^
              crc32_slice[4][(high >> 24) & 0xFFu] ^
              crc32_slice[3][crc & 0xFFu] ^
              crc32_slice[2][(crc >> 8) & 0xFFu] ^
              crc32_slice[1][(crc >> 16) & 0xFFu] ^
              crc32_slice[0][(crc >> 24) & 0xFFu];
        i += 8u;
    }
    while (i < len) {
        crc = crc32_table[(crc ^ data[i]) & 0xFFu] ^ (crc >> 8);
        ++i;
    }
    return crc;
}

uint32_t unp_crc32(const uint8_t *data, size_t len) {
    uint32_t crc = 0xFFFFFFFFu;
#if defined(__x86_64__) || defined(__i386__)
    if (crc32_hw_available) {
        return crc32c_hw(data, len, crc) ^ 0xFFFFFFFFu;
    }
#endif
    return crc32c_sw(data, len, crc) ^ 0xFFFFFFFFu;
}
