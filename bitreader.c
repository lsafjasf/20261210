#include "bitreader.h"
#include <string.h>

void br_init(bit_reader_t *br)
{
    br->chunk = NULL;
    br->chunk_len = 0;
    br->chunk_pos = 0;
    br->sub = 0;
    br->carry_need = 0;
    br->carry_got = 0;
    br->carry_value = 0;
    br->total_bits = 0;
}

void br_feed(bit_reader_t *br, const uint8_t *data, size_t len)
{
    br->chunk = data;
    br->chunk_len = len;
    br->chunk_pos = 0;
}

static inline uint64_t br_load_be64(const uint8_t *p)
{
    uint64_t raw;
    memcpy(&raw, p, sizeof(raw));
#if defined(__GNUC__) || defined(__clang__)
    return __builtin_bswap64(raw);
#else
    return ((raw & 0x00000000000000FFULL) << 56) |
           ((raw & 0x000000000000FF00ULL) << 40) |
           ((raw & 0x0000000000FF0000ULL) << 24) |
           ((raw & 0x00000000FF000000ULL) << 8)  |
           ((raw & 0x000000FF00000000ULL) >> 8)  |
           ((raw & 0x0000FF0000000000ULL) >> 24) |
           ((raw & 0x00FF000000000000ULL) >> 40) |
           ((raw & 0xFF00000000000000ULL) >> 56);
#endif
}

static inline unsigned br_chunk_bits(const bit_reader_t *br)
{
    if (br->chunk_pos >= br->chunk_len)
        return 0;
    return (unsigned)((br->chunk_len - br->chunk_pos) * 8u) - br->sub;
}

static inline uint64_t br_assemble(const uint8_t *data, size_t base,
                                   unsigned sub, unsigned n)
{
    uint64_t value = 0;
    size_t byte_idx = base;
    unsigned bit_idx = sub;
    for (unsigned i = 0; i < n; ++i) {
        unsigned bit = (data[byte_idx] >> (7u - bit_idx)) & 1u;
        value = (value << 1) | bit;
        if (++bit_idx == 8u) {
            bit_idx = 0;
            byte_idx++;
        }
    }
    return value;
}

static inline void br_advance(bit_reader_t *br, unsigned n)
{
    br->sub += n;
    br->chunk_pos += (size_t)(br->sub >> 3);
    br->sub &= 7u;
    br->total_bits += n;
}

static br_status_t br_resume(bit_reader_t *br, uint64_t *out);
br_status_t br_read_slow(bit_reader_t *br, unsigned n, uint64_t *out)
{
    if (n == 0u || n > 64u)
        return BR_ERR_WIDTH;

    if (br->carry_need > 0u)
        return br_resume(br, out);

    unsigned available = br_chunk_bits(br);

    /* Fast path: the whole field lives inside the current chunk. */
    if (available >= n) {
        uint64_t value;
        if (br->sub == 0u && n == 8u) {
            value = br->chunk[br->chunk_pos];
        } else if (br->sub + n <= 64u &&
                   br->chunk_pos + 8u <= br->chunk_len) {
            uint64_t word = br_load_be64(br->chunk + br->chunk_pos);
            value = (n == 64u) ? (word << br->sub)
                               : (word << br->sub) >> (64u - n);
        } else {
            value = br_assemble(br->chunk, br->chunk_pos, br->sub, n);
        }
        br_advance(br, n);
        *out = value;
        return BR_OK;
    }

    /*
     * Cross-chunk field. Fold the still-available prefix into the carry and
     * move to the chunk edge. Repeating after each br_feed lets a field span
     * any number of chunks. Bits are counted as consumed only when the field
     * completes, so a hard end-of-stream reports EOF without partial data.
     */
    uint64_t part = br_assemble(br->chunk, br->chunk_pos, br->sub, available);
    if (br->carry_need == 0u) {
        br->carry_value = part;
        br->carry_got = available;
        br->carry_need = n;
    } else {
        br->carry_value = (br->carry_value << available) | part;
        br->carry_got += available;
    }
    br->chunk_pos = br->chunk_len;
    br->sub = 0;
    return BR_ERR_EOF;
}

/*
 * Complete a suspended cross-chunk field after a new chunk was fed. Returns
 * BR_OK and consumes the remaining bits, or BR_ERR_EOF if still short.
 */
static br_status_t br_resume(bit_reader_t *br, uint64_t *out)
{
    unsigned prefix = br->carry_got;
    unsigned need = br->carry_need - prefix;
    unsigned available = br_chunk_bits(br);
    if (available < need) {
        /* Fold this whole chunk into the carry and wait for more. */
        uint64_t part =
            br_assemble(br->chunk, br->chunk_pos, br->sub, available);
        br->carry_value = (br->carry_value << available) | part;
        br->carry_got += available;
        br->chunk_pos = br->chunk_len;
        br->sub = 0;
        return BR_ERR_EOF;
    }

    /* Suffix starts at the fresh chunk's active cursor (sub is reset). */
    uint64_t low = br_assemble(br->chunk, br->chunk_pos, br->sub, need);
    br->sub += need;
    br->chunk_pos += (size_t)(br->sub >> 3);
    br->sub &= 7u;
    br->total_bits += prefix;
    br->total_bits += need;
    *out = (br->carry_value << need) | low;
    br->carry_need = 0;
    br->carry_got = 0;
    br->carry_value = 0;
    return BR_OK;
}

br_status_t br_skip(bit_reader_t *br, unsigned n)
{
    uint64_t discarded;
    return br_read(br, n, &discarded);
}

br_status_t br_read_aligned8(bit_reader_t *br, uint64_t *out)
{
    if (br->sub != 0u || br->carry_need > 0u)
        return br_read(br, 8u, out);
    if (br->chunk_pos >= br->chunk_len)
        return BR_ERR_EOF;
    *out = br->chunk[br->chunk_pos++];
    br->total_bits += 8u;
    return BR_OK;
}

uint64_t br_bits_consumed(const bit_reader_t *br)
{
    return br->total_bits;
}

unsigned br_bits_buffered(const bit_reader_t *br)
{
    return br_chunk_bits(br);
}

br_status_t br_read(bit_reader_t *br, unsigned n, uint64_t *out)
{
    return br_read_inline(br, n, out);
}
