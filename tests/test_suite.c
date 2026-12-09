#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "test_util.h"

#include <stdint.h>

#define SAMPLE_COUNT 50000
#define TEST_MAX_FRAME 2048u

typedef struct {
    int kind;
    uint64_t offset;
    size_t span;
    uint16_t payload_len;
    uint8_t *payload;
} got_event_t;

typedef struct {
    got_event_t *items;
    size_t len;
    size_t cap;
} got_list_t;

static void got_push(got_list_t *g, int kind, uint64_t offset, size_t span,
                     size_t payload_len, const uint8_t *payload) {
    if (g->len == g->cap) {
        g->cap *= 2u;
        g->items = (got_event_t *)realloc(
            g->items, g->cap * sizeof(*g->items));
    }
    got_event_t *e = &g->items[g->len++];
    e->kind = kind;
    e->offset = offset;
    e->span = span;
    e->payload_len = (uint16_t)payload_len;
    e->payload = NULL;
    if (kind == EV_OK && payload_len > 0u) {
        e->payload = (uint8_t *)malloc(payload_len);
        memcpy(e->payload, payload, payload_len);
    }
}

static int run_parser(byte_buf_t *stream, got_list_t *got,
                      rng_t *chunk_rng, int chunked) {
    unpacker_t u;
    if (unpacker_init(&u, TEST_MAX_FRAME) != UNP_OK) {
        return -1;
    }
    size_t pos = 0;
    uint8_t out[UNP_HEADER_LEN + UNP_MAX_PAYLOAD + UNP_CRC_LEN];

    while (pos < stream->len) {
        size_t take = stream->len - pos;
        if (chunked) {
            take = 1u + rng_below(chunk_rng, 4096u);
            if (take > stream->len - pos) {
                take = stream->len - pos;
            }
        }
        if (unpacker_feed(&u, stream->data + pos, take) != UNP_OK) {
            unpacker_free(&u);
            return -1;
        }
        pos += take;

        for (;;) {
            size_t out_len = 0;
            uint64_t offset = 0;
            int rc = unpacker_next(&u, out, sizeof(out), &out_len, &offset);
            if (rc == UNP_NEED_MORE) {
                break;
            }
            if (rc == UNP_OK) {
                got_push(got, EV_OK, offset,
                         UNP_HEADER_LEN + out_len + UNP_CRC_LEN, out_len,
                         out);
            } else if (rc == UNP_EMAGIC) {
                got_push(got, EV_EMAGIC, offset, out_len, 0, NULL);
            } else if (rc == UNP_ELEN) {
                got_push(got, EV_ELEN, offset, out_len, 0, NULL);
            } else if (rc == UNP_ECRC) {
                got_push(got, EV_ECRC, offset, out_len, 0, NULL);
            } else {
                unpacker_free(&u);
                return -1;
            }
        }
    }

    uint64_t tail = 0;
    int rc = unpacker_finish(&u, &tail);
    if (rc != UNP_OK) {
        for (;;) {
            size_t out_len = 0;
            uint64_t offset = 0;
            int erc =
                unpacker_next(&u, out, sizeof(out), &out_len, &offset);
            if (erc == UNP_NEED_MORE) {
                break;
            }
            if (erc == UNP_OK) {
                got_push(got, EV_OK, offset,
                         UNP_HEADER_LEN + out_len + UNP_CRC_LEN,
                         out_len, out);
            } else if (erc == UNP_EMAGIC) {
                got_push(got, EV_EMAGIC, offset, out_len, 0, NULL);
            } else if (erc == UNP_ELEN) {
                got_push(got, EV_ELEN, offset, out_len, 0, NULL);
            } else if (erc == UNP_ECRC) {
                got_push(got, EV_ECRC, offset, out_len, 0, NULL);
            } else {
                break;
            }
        }
        if (u.len - u.consumed > 0u) {
            got_push(got, EV_ETRUNC, u.stream_pos, 0, 0, NULL);
        }
    }
    unpacker_free(&u);
    return 0;
}

static const char *kind_name(int kind) {
    static const char *names[] = {"OK", "EMAGIC", "ELEN", "ECRC", "ETRUNC"};
    return names[kind];
}

static int compare_events(const expect_list_t *ev, const got_list_t *got,
                          const char *mode) {
    size_t ei = 0;
    size_t gi = 0;
    int mismatches = 0;

    while (ei < ev->len || gi < got->len) {
        const expect_event_t *e = ei < ev->len ? &ev->items[ei] : NULL;
        const got_event_t *g = gi < got->len ? &got->items[gi] : NULL;

        if (e != NULL && e->kind == EV_EMAGIC) {
            uint64_t start = e->offset;
            uint64_t end = e->offset + e->span;
            size_t sub = 0;
            while (g != NULL && g->kind == EV_EMAGIC &&
                   (uint64_t)g->offset >= start &&
                   ((uint64_t)g->offset < end ||
                    ((uint64_t)g->offset == end && g->span == 1u))) {
                sub += g->span;
                ++gi;
                g = gi < got->len ? &got->items[gi] : NULL;
            }
            if ((uint64_t)sub != (end - start)) {
                fprintf(stderr,
                        "[%s] EMAGIC span mismatch at off %llu want %zu "
                        "got %zu\n",
                        mode, (unsigned long long)start, e->span, sub);
                ++mismatches;
            }
            ++ei;
            continue;
        }

        if (e == NULL || g == NULL || e->kind != g->kind ||
            e->offset != g->offset) {
            fprintf(stderr,
                    "[%s] event mismatch idx e=%zu g=%zu want=%s@%llu "
                    "got=%s@%llu\n",
                    mode, ei, gi, e ? kind_name(e->kind) : "END",
                    e ? (unsigned long long)e->offset : 0,
                    g ? kind_name(g->kind) : "END",
                    g ? (unsigned long long)g->offset : 0);
            ++mismatches;
            if (mismatches > 10) {
                return mismatches;
            }
            if (e) ++ei;
            if (g) ++gi;
            continue;
        }

        if (e->kind == EV_OK) {
            int payload_bad =
                e->payload_len != g->payload_len ||
                (e->payload_len > 0u &&
                 memcmp(e->payload, g->payload, e->payload_len) != 0);
            if (payload_bad) {
                fprintf(stderr,
                        "[%s] payload mismatch at off %llu len %u/%u\n",
                        mode, (unsigned long long)e->offset,
                        e->payload_len, g->payload_len);
                ++mismatches;
            }
        } else if (e->kind == EV_EMAGIC &&
                   g->offset + (uint64_t)g->span !=
                       e->offset + (uint64_t)e->span) {
            fprintf(stderr,
                    "[%s] %s span mismatch at off %llu want end %llu got "
                    "end %llu\n",
                    mode, kind_name(e->kind),
                    (unsigned long long)e->offset,
                    (unsigned long long)(e->offset + e->span),
                    (unsigned long long)(g->offset + g->span));
            ++mismatches;
        }
        ++ei;
        ++gi;
    }
    return mismatches;
}

static int test_truncation(rng_t *r) {
    int failures = 0;
    for (int trial = 0; trial < 2000; ++trial) {
        byte_buf_t one;
        expect_list_t unused_ev;
        bb_init(&one);
        el_init(&unused_ev);
        make_valid_frame(&one, &unused_ev, r, 1);
        size_t cut = 1u + rng_below(r, (uint32_t)one.len - 1u);

        unpacker_t u;
        unpacker_init(&u, TEST_MAX_FRAME);
        unpacker_feed(&u, one.data, cut);
        size_t out_len = 0;
        uint64_t off = 0;
        int rc = unpacker_next(&u, NULL, 0, &out_len, &off);
        if (rc != UNP_NEED_MORE) {
            fprintf(stderr, "trunc trial %d: expected NEED_MORE got %d\n",
                    trial, rc);
            ++failures;
        }
        uint64_t tail = 0;
        rc = unpacker_finish(&u, &tail);
        if (rc != UNP_ETRUNC || tail != 0) {
            fprintf(stderr,
                    "trunc trial %d: expected ETRUNC@0 got %d@%llu\n",
                    trial, rc, (unsigned long long)tail);
            ++failures;
        }

        unpacker_reset(&u);
        unpacker_feed(&u, one.data, cut);
        unpacker_feed(&u, one.data + cut, one.len - cut);
        size_t frame_cap = one.len + 1u;
        uint8_t *out = (uint8_t *)malloc(frame_cap);
        rc = unpacker_next(&u, out, frame_cap, &out_len, &off);
        if (rc != UNP_OK || off != 0) {
            fprintf(stderr, "trunc trial %d: reassembly failed rc=%d\n",
                    trial, rc);
            ++failures;
        }
        if (unpacker_finish(&u, &tail) != UNP_OK) {
            fprintf(stderr, "trunc trial %d: finish after reassembly failed\n",
                    trial);
            ++failures;
        }
        unpacker_free(&u);
        free(out);
        free(unused_ev.items[0].payload);
        free(unused_ev.items);
        free(one.data);
    }
    return failures;
}

int main(void) {
    rng_t gen_rng = {0x123456789abcdef0ULL};
    rng_t chunk_rng = {0x0fedcba987654321ULL};

    byte_buf_t stream;
    expect_list_t expect;
    bb_init(&stream);
    el_init(&expect);

    int count_by_kind[5] = {0};
    int valid_after_corrupt = 0;
    for (int i = 0; i < SAMPLE_COUNT; ++i) {
        uint32_t pick = rng_below(&gen_rng, 100u);
        if (pick < 70) {
            make_valid_frame(&stream, &expect, &gen_rng, 0);
            ++count_by_kind[EV_OK];
        } else if (pick < 78) {
            make_crc_bad_frame(&stream, &expect, &gen_rng);
            ++count_by_kind[EV_ECRC];
            make_valid_frame(&stream, &expect, &gen_rng, 0);
            ++count_by_kind[EV_OK];
            ++valid_after_corrupt;
        } else if (pick < 85) {
            make_inrange_drift_frame(&stream, &expect, &gen_rng);
            ++count_by_kind[EV_ECRC];
            make_valid_frame(&stream, &expect, &gen_rng, 0);
            ++count_by_kind[EV_OK];
            ++valid_after_corrupt;
        } else if (pick < 93) {
            make_len_drift_frame(&stream, &expect, &gen_rng);
            ++count_by_kind[EV_ELEN];
            make_valid_frame(&stream, &expect, &gen_rng, 0);
            ++count_by_kind[EV_OK];
            ++valid_after_corrupt;
        } else {
            make_garbage_region(&stream, &expect, &gen_rng);
            ++count_by_kind[EV_EMAGIC];
            make_valid_frame(&stream, &expect, &gen_rng, 0);
            ++count_by_kind[EV_OK];
        }
    }

    int failures = 0;
    for (int mode = 0; mode < 2; ++mode) {
        got_list_t got = {.items = malloc(sizeof(got_event_t) * 256u),
                          .len = 0,
                          .cap = 256};
        if (run_parser(&stream, &got, &chunk_rng, mode) != 0) {
            fprintf(stderr, "parser error in mode %d\n", mode);
            return 1;
        }
        failures += compare_events(&expect, &got, mode ? "chunked" : "oneshot");
        for (size_t i = 0; i < got.len; ++i) {
            free(got.items[i].payload);
        }
        free(got.items);
    }

    failures += test_truncation(&gen_rng);

    for (size_t i = 0; i < expect.len; ++i) {
        free(expect.items[i].payload);
    }
    free(expect.items);
    free(stream.data);

    printf("stream bytes=%zu events=%zu (OK=%d CRC/drift=%d ELEN=%d "
           "EMAGIC=%d)\n",
           stream.len, expect.len, count_by_kind[EV_OK],
           count_by_kind[EV_ECRC], count_by_kind[EV_ELEN],
           count_by_kind[EV_EMAGIC]);
    printf("truncation trials=2000 (cut + reassembly)\n");
    if (failures == 0) {
        puts("RESULT: PASS — error locations and event sequence 100% match");
        return 0;
    }
    printf("RESULT: FAIL — %d mismatches\n", failures);
    return 1;
}
