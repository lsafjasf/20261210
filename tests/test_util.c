#include "test_util.h"

#include <stdlib.h>
#include <string.h>

void bb_init(byte_buf_t *b) {
    b->cap = 1u << 16;
    b->len = 0;
    b->data = (uint8_t *)malloc(b->cap);
}

static void bb_reserve(byte_buf_t *b, size_t extra) {
    if (b->len + extra <= b->cap) {
        return;
    }
    while (b->len + extra > b->cap) {
        b->cap *= 2u;
    }
    b->data = (uint8_t *)realloc(b->data, b->cap);
}

void bb_append(byte_buf_t *b, const uint8_t *data, size_t len) {
    bb_reserve(b, len);
    memcpy(b->data + b->len, data, len);
    b->len += len;
}

void el_init(expect_list_t *l) {
    l->cap = 1u << 14;
    l->len = 0;
    l->items = (expect_event_t *)malloc(l->cap * sizeof(*l->items));
}

void el_push(expect_list_t *l, int kind, uint64_t offset, size_t span,
             uint16_t payload_len, const uint8_t *payload) {
    if (l->len == l->cap) {
        l->cap *= 2u;
        l->items = (expect_event_t *)realloc(
            l->items, l->cap * sizeof(*l->items));
    }
    l->items[l->len++] = (expect_event_t){kind, offset, span, payload_len,
                                          (uint8_t *)payload};
}

void put_le16(uint8_t *p, uint16_t v) {
    p[0] = (uint8_t)(v & 0xFFu);
    p[1] = (uint8_t)(v >> 8);
}

void put_le32(uint8_t *p, uint32_t v) {
    p[0] = (uint8_t)(v & 0xFFu);
    p[1] = (uint8_t)((v >> 8) & 0xFFu);
    p[2] = (uint8_t)((v >> 16) & 0xFFu);
    p[3] = (uint8_t)((v >> 24) & 0xFFu);
}

static void random_payload(rng_t *r, uint8_t *p, size_t n,
                           int no_magic_byte) {
    for (size_t i = 0; i < n; ++i) {
        uint8_t v;
        do {
            v = (uint8_t)rng_next(r);
        } while (no_magic_byte &&
                 (v == UNP_MAGIC_HI || v == UNP_MAGIC_LO));
        p[i] = v;
    }
}

void make_valid_frame(byte_buf_t *b, expect_list_t *ev, rng_t *r,
                      int corrupt_friendly) {
    uint16_t n = (uint16_t)rng_below(r, 400u);
    uint8_t *payload = (uint8_t *)malloc(n ? n : 1u);
    random_payload(r, payload, n, corrupt_friendly);

    size_t frame_len = UNP_HEADER_LEN + n + UNP_CRC_LEN;
    bb_reserve(b, frame_len);
    uint8_t *p = b->data + b->len;
    p[0] = UNP_MAGIC_LO;
    p[1] = UNP_MAGIC_HI;
    put_le16(p + 2u, n);
    if (n) {
        memcpy(p + UNP_HEADER_LEN, payload, n);
    }
    uint32_t crc = unp_crc32(p, UNP_HEADER_LEN + n);
    put_le32(p + UNP_HEADER_LEN + n, crc);
    el_push(ev, EV_OK, (uint64_t)b->len, frame_len, n, payload);
    b->len += frame_len;
}

void make_crc_bad_frame(byte_buf_t *b, expect_list_t *ev, rng_t *r) {
    uint16_t n = (uint16_t)(1u + rng_below(r, 300u));
    uint8_t *payload = (uint8_t *)malloc(n);
    random_payload(r, payload, n, 1);

    size_t frame_len = UNP_HEADER_LEN + n + UNP_CRC_LEN;
    bb_reserve(b, frame_len);
    uint8_t *p = b->data + b->len;
    p[0] = UNP_MAGIC_LO;
    p[1] = UNP_MAGIC_HI;
    put_le16(p + 2u, n);
    memcpy(p + UNP_HEADER_LEN, payload, n);
    uint32_t crc = unp_crc32(p, UNP_HEADER_LEN + n);
    crc = (uint16_t)(crc ^ (1u << rng_below(r, 16)));
    put_le32(p + UNP_HEADER_LEN + n, crc);
    el_push(ev, EV_ECRC, (uint64_t)b->len, frame_len, 0, NULL);
    b->len += frame_len;
    free(payload);
}

void make_len_drift_frame(byte_buf_t *b, expect_list_t *ev, rng_t *r) {
    uint16_t n = (uint16_t)(1u + rng_below(r, 200u));
    uint8_t *payload = (uint8_t *)malloc(n);
    random_payload(r, payload, n, 1);

    size_t frame_len = UNP_HEADER_LEN + n + UNP_CRC_LEN;
    bb_reserve(b, frame_len);
    uint8_t *p = b->data + b->len;
    p[0] = UNP_MAGIC_LO;
    p[1] = UNP_MAGIC_HI;
    uint16_t drifted =
        (uint16_t)(UNP_MAX_PAYLOAD + 1u + rng_below(r, 3u));
    put_le16(p + 2u, drifted);
    memcpy(p + UNP_HEADER_LEN, payload, n);
    uint32_t crc = unp_crc32(p, UNP_HEADER_LEN + n);
    put_le32(p + UNP_HEADER_LEN + n, crc);
    el_push(ev, EV_ELEN, (uint64_t)b->len, frame_len, 0, NULL);
    b->len += frame_len;
    free(payload);
}

void make_inrange_drift_frame(byte_buf_t *b, expect_list_t *ev, rng_t *r) {
    uint16_t n = (uint16_t)(4u + rng_below(r, 200u));
    uint16_t shift = (uint16_t)(1u + rng_below(r, 3u));
    uint16_t declared = (uint16_t)(n + shift);
    uint8_t *payload = (uint8_t *)malloc(n);
    random_payload(r, payload, n, 1);

    size_t wire_len = UNP_HEADER_LEN + n + UNP_CRC_LEN;
    bb_reserve(b, wire_len);
    uint8_t *p = b->data + b->len;
    p[0] = UNP_MAGIC_LO;
    p[1] = UNP_MAGIC_HI;
    put_le16(p + 2u, declared);
    memcpy(p + UNP_HEADER_LEN, payload, n);
    uint32_t crc = unp_crc32(p, UNP_HEADER_LEN + n);
    put_le32(p + UNP_HEADER_LEN + n, crc);
    el_push(ev, EV_ECRC, (uint64_t)b->len, wire_len, 0, NULL);
    b->len += wire_len;
    free(payload);
}

void make_garbage_region(byte_buf_t *b, expect_list_t *ev, rng_t *r) {
    size_t n = 1u + rng_below(r, 64u);
    bb_reserve(b, n);
    uint64_t offset = (uint64_t)b->len;
    for (size_t i = 0; i < n; ++i) {
        uint8_t v;
        do {
            v = (uint8_t)rng_next(r);
        } while (v == UNP_MAGIC_HI);
        b->data[b->len++] = v;
    }
    el_push(ev, EV_EMAGIC, offset, n, 0, NULL);
}
