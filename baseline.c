#include "baseline.h"

void base_init(base_reader_t *br)
{
    br->chunk = NULL;
    br->chunk_len = 0;
    br->chunk_pos = 0;
    br->bit_pos = 0;
    br->total_bits = 0;
}

void base_feed(base_reader_t *br, const uint8_t *data, size_t len)
{
    br->chunk = data;
    br->chunk_len = len;
    br->chunk_pos = 0;
}

/*
 * Bit-at-a-time reference path. For aligned 8-bit reads the original byte
 * is returned directly; that shortcut is exactly the padding-dependent
 * behaviour strict mode removes.
 */
int base_read(base_reader_t *br, unsigned n, uint64_t *out)
{
    uint64_t value = 0;
    size_t start_pos;
    const uint8_t *start_chunk;
    unsigned start_bit;

    if (n == 0u || n > 64u)
        return 0;

    if (n == 8u && br->bit_pos == 0u) {
        if (br->chunk_pos >= br->chunk_len)
            return 0;
        *out = br->chunk[br->chunk_pos++];
        br->total_bits += 8u;
        return 1;
    }

    start_pos = br->chunk_pos;
    start_chunk = br->chunk;
    start_bit = br->bit_pos;

    for (unsigned i = 0; i < n; ++i) {
        if (br->chunk_pos >= br->chunk_len) {
            br->chunk = start_chunk;
            br->chunk_pos = start_pos;
            br->bit_pos = start_bit;
            return 0;
        }
        unsigned bit = (br->chunk[br->chunk_pos] >> (7u - br->bit_pos)) & 1u;
        value = (value << 1) | bit;
        br->total_bits++;
        if (++br->bit_pos == 8u) {
            br->bit_pos = 0;
            br->chunk_pos++;
        }
    }
    *out = value;
    return 1;
}

uint64_t base_bits_consumed(const base_reader_t *br)
{
    return br->total_bits;
}
