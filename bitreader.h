#ifndef BITREADER_H
#define BITREADER_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/*
 * Strict cross-byte bitstream reader.
 *
 * Bit order is MSB-first: within each byte the most significant bit is
 * consumed first, and a field may span any byte boundary. Every field is
 * reconstructed solely from its explicit bit width; bytes that were never
 * consumed (alignment padding) can never influence a result.
 *
 * The reader is a streaming window: only the caller's chunk buffers are
 * touched, no full-stream copy is allocated.
 */

typedef enum br_status {
    BR_OK = 0,
    BR_ERR_EOF = 1,        /* not enough real bits remain for the field  */
    BR_ERR_WIDTH = 2       /* requested width outside [1, 64]            */
} br_status_t;

typedef struct bit_reader {
    /*
     * Zero-copy cursor into the caller's current chunk. A field fully
     * inside the chunk is served directly from chunk memory with no copy.
     * When a field straddles the boundary, its high bits and the missing
     * width are remembered and joined with the next chunk after br_feed.
     */
    const uint8_t *chunk;       /* chunk currently being drained           */
    size_t         chunk_len;
    size_t         chunk_pos;
    unsigned       sub;         /* bit offset 0..7 inside chunk_pos        */

    unsigned       carry_need;  /* total width of the suspended field      */
    unsigned       carry_got;   /* bits already placed from the old tail   */
    uint64_t       carry_value; /* high bits collected so far              */

    uint64_t       total_bits;  /* real bits consumed since br_init        */
} bit_reader_t;

/* Start a new stream. Allocates nothing. */
void br_init(bit_reader_t *br);

/*
 * Attach the next chunk of input. Bytes are streamed into the internal
 * staging window, so fields straddling any chunk or byte boundary are
 * assembled transparently. br_read returns BR_ERR_EOF only when the real
 * bits supplied so far cannot satisfy the field; on that error no bits are
 * consumed and retrying after another br_feed completes the read.
 */
void br_feed(bit_reader_t *br, const uint8_t *data, size_t len);

/*
 * Read exactly n bits (1..64) as an unsigned integer. On BR_OK *out holds
 * exactly the n field bits (high bits beyond n are guaranteed zero). On
 * error no bits are consumed and *out is untouched.
 */
br_status_t br_read(bit_reader_t *br, unsigned n, uint64_t *out);

/* Skip n bits (1..64). Same consumption/error rules as br_read. */
br_status_t br_skip(bit_reader_t *br, unsigned n);

/*
 * Specialized aligned byte read. Requires the cursor to be byte aligned
 * (the sub-bit offset is zero); returns BR_ERR_WIDTH-style failure through
 * the normal EOF path when a chunk is exhausted. This is the strict reader's
 * zero-overhead path for byte-granular streams and carries identical
 * padding/width semantics to br_read(br, 8, ...).
 */
br_status_t br_read_aligned8(bit_reader_t *br, uint64_t *out);

/* Real bits consumed so far (independent of chunk boundaries). */
uint64_t br_bits_consumed(const bit_reader_t *br);

/* Bits currently available without another br_feed call. */
unsigned br_bits_buffered(const bit_reader_t *br);

/*
 * Inline hot path. The out-of-line br_read wraps this so existing callers
 * keep working, while performance-critical code can include the header and
 * let the aligned/word fast paths inline with zero call overhead.
 */
static inline uint64_t br_inline_load_be64(const uint8_t *p)
{
    uint64_t raw;
#if defined(__GNUC__) || defined(__clang__)
    __builtin_memcpy(&raw, p, sizeof(raw));
    return __builtin_bswap64(raw);
#else
    __builtin_memcpy(&raw, p, sizeof(raw));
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

static inline unsigned br_inline_chunk_bits(const bit_reader_t *br)
{
    if (br->chunk_pos >= br->chunk_len)
        return 0;
    return (unsigned)((br->chunk_len - br->chunk_pos) * 8u) - br->sub;
}

/*
 * Returns 1 when the field is fully inside the current chunk and writes it
 * to *out using the inlined fast paths; 0 when a cross-chunk slow path or
 * the out-of-line br_read is required.
 */
static inline int br_try_fast(bit_reader_t *br, unsigned n, uint64_t *out)
{
    if (n == 0u || n > 64u || br->carry_need > 0u)
        return 0;
    if (br_inline_chunk_bits(br) < n)
        return 0;

    if (br->sub == 0u && n == 8u) {
        *out = br->chunk[br->chunk_pos];
    } else if (br->sub + n <= 64u &&
               br->chunk_pos + 8u <= br->chunk_len) {
        uint64_t word = br_inline_load_be64(br->chunk + br->chunk_pos);
        *out = (n == 64u) ? (word << br->sub)
                          : (word << br->sub) >> (64u - n);
    } else {
        return 0;
    }

    br->sub += n;
    br->chunk_pos += (size_t)(br->sub >> 3);
    br->sub &= 7u;
    br->total_bits += n;
    return 1;
}

/* Inline entry: fast path when possible, otherwise the out-of-line call. */
br_status_t br_read_slow(bit_reader_t *br, unsigned n, uint64_t *out);

static inline br_status_t br_read_inline(bit_reader_t *br, unsigned n,
                                         uint64_t *out)
{
    uint64_t value;
    if (__builtin_expect(br_try_fast(br, n, &value), 1)) {
        *out = value;
        return BR_OK;
    }
    return br_read_slow(br, n, out);
}

/* Inlined zero-overhead aligned-byte path; falls back when unaligned. */
static inline br_status_t br_read_aligned8_inline(bit_reader_t *br,
                                                  uint64_t *out)
{
    if (br->sub != 0u || br->carry_need > 0u)
        return br_read_inline(br, 8u, out);
    if (br->chunk_pos >= br->chunk_len)
        return BR_ERR_EOF;
    *out = br->chunk[br->chunk_pos++];
    br->total_bits += 8u;
    return BR_OK;
}

#ifdef __cplusplus
}
#endif

#endif /* BITREADER_H */
