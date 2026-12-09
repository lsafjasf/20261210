#ifndef BASELINE_H
#define BASELINE_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/*
 * Baseline reader: the pre-strict-mode implementation.
 *
 * It only has a fast path for byte-aligned 8-bit reads, which hand back
 * the raw byte and therefore leak alignment padding into results. Every
 * other width falls back to a simple bit-at-a-time loop. It shares the
 * strict reader's streaming chunk interface so the two can be benchmarked
 * on identical input.
 */

typedef struct base_reader {
    const uint8_t *chunk;
    size_t         chunk_len;
    size_t         chunk_pos;
    unsigned       bit_pos;       /* 0..7 inside the current byte */
    uint64_t       total_bits;
} base_reader_t;

void base_init(base_reader_t *br);
void base_feed(base_reader_t *br, const uint8_t *data, size_t len);

/* Returns 1 on success, 0 when the field crosses end of input. */
int base_read(base_reader_t *br, unsigned n, uint64_t *out);

uint64_t base_bits_consumed(const base_reader_t *br);

#ifdef __cplusplus
}
#endif

#endif /* BASELINE_H */
