#include "../src/frame_validate.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

extern int failures;
extern int checks;

#define CHECK(cond)                                                          \
    do {                                                                     \
        checks++;                                                            \
        if (!(cond)) {                                                       \
            failures++;                                                      \
            printf("FAIL %s:%d: %s\n", __FILE__, __LINE__, #cond);          \
        }                                                                    \
    } while (0)

struct Collect {
    size_t ok_count;
    size_t bad_count;
    size_t first_begin[64];
    size_t first_end[64];
    FvStatus first_status[64];
    size_t recorded;
};

static void collect_cb(const FvResult *r, void *user_data) {
    struct Collect *c = user_data;
    if (r->status == FV_OK) {
        c->ok_count++;
    } else {
        c->bad_count++;
    }
    if (c->recorded < 64) {
        c->first_begin[c->recorded] = r->err_begin;
        c->first_end[c->recorded] = r->err_end;
        c->first_status[c->recorded] = r->status;
        c->recorded++;
    }
}

static void test_back_to_back_boundaries(void) {
    FvConfig cfg = {FV_MODE_FULL_INTERVAL, FV_MAX_PAYLOAD};
    unsigned char stream[4096];
    size_t total = 0;
    size_t frame_offsets[16];
    size_t frame_ends[16];
    unsigned char payload[32];
    memset(payload, 0x5C, sizeof(payload));

    for (int i = 0; i < 8; ++i) {
        size_t n = sizeof(stream) - total;
        frame_offsets[i] = total;
        CHECK(fv_encode_frame(payload, (uint32_t)((unsigned)i * 3u),
                              stream + total, &n) == 1);
        total += n;
        frame_ends[i] = total;
    }

    struct Collect c;
    memset(&c, 0, sizeof(c));
    size_t accepted = fv_scan_stream(stream, total, &cfg, collect_cb, &c);
    CHECK(accepted == 8);
    CHECK(c.ok_count == 8);
    CHECK(c.bad_count == 0);
    for (int i = 0; i < 8; ++i) {
        CHECK(c.first_begin[i] == frame_offsets[i]);
        CHECK(c.first_end[i] == frame_ends[i]);
    }
}

static void test_garbage_resync(void) {
    FvConfig cfg = {FV_MODE_FULL_INTERVAL, FV_MAX_PAYLOAD};
    unsigned char payload[16];
    memset(payload, 0x11, sizeof(payload));
    unsigned char frame[64];
    size_t frame_size = sizeof(frame);
    CHECK(fv_encode_frame(payload, 16, frame, &frame_size) == 1);

    /* Garbage prefix (no magic bytes) then two valid frames. */
    unsigned char stream[256];
    memset(stream, 0x77, 10);
    size_t total = 10;
    memcpy(stream + total, frame, frame_size);
    size_t first_frame = total;
    total += frame_size;
    memcpy(stream + total, frame, frame_size);
    size_t second_frame = total;
    total += frame_size;

    struct Collect c;
    memset(&c, 0, sizeof(c));
    size_t accepted = fv_scan_stream(stream, total, &cfg, collect_cb, &c);
    CHECK(accepted == 2);
    CHECK(c.first_begin[c.recorded - 2] == first_frame);
    CHECK(c.first_begin[c.recorded - 1] == second_frame);
}

static void test_corrupted_frame_preserves_neighbor(void) {
    FvConfig cfg = {FV_MODE_FULL_INTERVAL, FV_MAX_PAYLOAD};
    unsigned char payload[16];
    memset(payload, 0x22, sizeof(payload));
    unsigned char frame[64];
    size_t frame_size = sizeof(frame);
    CHECK(fv_encode_frame(payload, 16, frame, &frame_size) == 1);

    unsigned char stream[128];
    memcpy(stream, frame, frame_size);
    stream[FV_HEADER_SIZE + 2] ^= 0x01; /* corrupt first frame payload */
    memcpy(stream + frame_size, frame, frame_size); /* healthy neighbor */

    struct Collect c;
    memset(&c, 0, sizeof(c));
    size_t accepted =
        fv_scan_stream(stream, frame_size * 2, &cfg, collect_cb, &c);
    CHECK(accepted == 1);
    CHECK(c.ok_count == 1);
    int found_neighbor = 0;
    for (size_t i = 0; i < c.recorded; ++i) {
        if (c.first_status[i] == FV_OK && c.first_begin[i] == frame_size) {
            found_neighbor = 1;
        }
    }
    CHECK(found_neighbor);

    /* Magic-corrupted first frame: neighbor must still be found. */
    memcpy(stream, frame, frame_size);
    stream[0] = 0x00;
    memset(&c, 0, sizeof(c));
    accepted = fv_scan_stream(stream, frame_size * 2, &cfg, collect_cb, &c);
    CHECK(accepted == 1);
    found_neighbor = 0;
    for (size_t i = 0; i < c.recorded; ++i) {
        if (c.first_status[i] == FV_OK && c.first_begin[i] == frame_size) {
            found_neighbor = 1;
        }
    }
    CHECK(found_neighbor);
}

void run_scanner_tests(void) {
    test_back_to_back_boundaries();
    test_garbage_resync();
    test_corrupted_frame_preserves_neighbor();
}
