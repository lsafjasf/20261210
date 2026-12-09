#ifndef TEST_UTIL_H
#define TEST_UTIL_H

#include <stddef.h>
#include <stdint.h>

#include "unpacker.h"

typedef struct {
    uint64_t state;
} rng_t;

static inline uint32_t rng_next(rng_t *r) {
    r->state ^= r->state << 13;
    r->state ^= r->state >> 7;
    r->state ^= r->state << 17;
    return (uint32_t)(r->state & 0xFFFFFFFFu);
}

static inline uint32_t rng_below(rng_t *r, uint32_t bound) {
    return bound ? rng_next(r) % bound : 0u;
}

typedef struct {
    int kind;
    uint64_t offset;
    size_t span;
    uint16_t payload_len;
    uint8_t *payload;
} expect_event_t;

#define EV_OK 0
#define EV_EMAGIC 1
#define EV_ELEN 2
#define EV_ECRC 3
#define EV_ETRUNC 4

typedef struct {
    expect_event_t *items;
    size_t len;
    size_t cap;
} expect_list_t;

typedef struct {
    uint8_t *data;
    size_t len;
    size_t cap;
} byte_buf_t;

void bb_init(byte_buf_t *b);
void bb_append(byte_buf_t *b, const uint8_t *data, size_t len);

void el_init(expect_list_t *l);
void el_push(expect_list_t *l, int kind, uint64_t offset, size_t span,
             uint16_t payload_len, const uint8_t *payload);

void put_le16(uint8_t *p, uint16_t v);
void put_le32(uint8_t *p, uint32_t v);
void make_valid_frame(byte_buf_t *b, expect_list_t *ev, rng_t *r,
                      int corrupt_friendly);
void make_crc_bad_frame(byte_buf_t *b, expect_list_t *ev, rng_t *r);
void make_len_drift_frame(byte_buf_t *b, expect_list_t *ev, rng_t *r);
void make_inrange_drift_frame(byte_buf_t *b, expect_list_t *ev, rng_t *r);
void make_garbage_region(byte_buf_t *b, expect_list_t *ev, rng_t *r);

#endif
