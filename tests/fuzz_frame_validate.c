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

static uint64_t rng_state = 0x123456789ABCDEF0ull;

static uint64_t rng_next(void) {
    rng_state ^= rng_state << 13;
    rng_state ^= rng_state >> 7;
    rng_state ^= rng_state << 17;
    return rng_state;
}

static uint32_t rng_range(uint32_t hi) {
    return hi == 0 ? 0 : (uint32_t)(rng_next() % hi);
}

/*
 * Independent oracle for a single-byte mutation of an originally valid frame.
 * The mutated frame is passed in, so its length field already carries the
 * new value. Interval-conflict failures are structural and localize to the
 * conflicting field interval, which the caller checks separately.
 */
static FvStatus expected_single_mutation(const unsigned char *frame,
                                         size_t frame_size, size_t pos) {
    if (pos < 2) {
        return FV_ERR_MAGIC;
    }
    if (pos < FV_HEADER_SIZE) {
        uint32_t new_len = (uint32_t)frame[2] | ((uint32_t)frame[3] << 8) |
                           ((uint32_t)frame[4] << 16) |
                           ((uint32_t)frame[5] << 24);
        if (new_len > FV_MAX_PAYLOAD) {
            return FV_ERR_LENGTH;
        }
        if ((uint64_t)FV_HEADER_SIZE + new_len + FV_CHECKSUM_SIZE >
            frame_size) {
            if ((uint64_t)FV_HEADER_SIZE + new_len <= frame_size) {
                return FV_ERR_TRUNCATED; /* payload fits, CRC tail missing */
            }
            return FV_ERR_PAYLOAD_RANGE;
        }
        return FV_ERR_CHECKSUM; /* length byte changed -> CRC no longer matches */
    }
    return FV_ERR_CHECKSUM; /* payload or checksum byte altered */
}

static void test_single_byte_mutation_oracle(void) {
    FvConfig cfg = {FV_MODE_FULL_INTERVAL, FV_MAX_PAYLOAD};
    unsigned char payload[128];
    for (size_t i = 0; i < sizeof(payload); ++i) {
        payload[i] = (unsigned char)rng_next();
    }
    unsigned char frame[256];
    size_t frame_size = sizeof(frame);
    CHECK(fv_encode_frame(payload, 128, frame, &frame_size) == 1);

    for (size_t pos = 0; pos < frame_size; ++pos) {
        for (int flip = 0; flip < 3; ++flip) {
            unsigned char mutated[256];
            memcpy(mutated, frame, frame_size);
            static const unsigned char deltas[3] = {0x01, 0x40, 0x80};
            unsigned char delta = deltas[flip];
            mutated[pos] ^= delta;

            FvResult r;
            int ok = fv_validate_frame(mutated, frame_size, &cfg, &r);
            CHECK(ok == 0); /* illegal acceptance rate must be zero */
            FvStatus want = expected_single_mutation(mutated, frame_size, pos);
            CHECK(r.status == want);
            /*
             * Localization accuracy:
             * - byte-level errors (magic/checksum) must cover the mutated
             *   byte and stay within the window;
             * - structural errors (length/range) must localize to the exact
             *   field interval named by the wire format.
             */
            if (r.status == FV_ERR_MAGIC) {
                CHECK(r.err_begin == 0 && r.err_end == 2);
                CHECK(r.err_begin <= pos && pos < r.err_end);
            } else if (r.status == FV_ERR_LENGTH) {
                CHECK(r.err_begin == 2 && r.err_end == FV_HEADER_SIZE);
            } else if (r.status == FV_ERR_PAYLOAD_RANGE) {
                CHECK(r.err_begin == FV_HEADER_SIZE);
                CHECK(r.err_end ==
                      FV_HEADER_SIZE + ((uint32_t)mutated[2] |
                                        ((uint32_t)mutated[3] << 8) |
                                        ((uint32_t)mutated[4] << 16) |
                                        ((uint32_t)mutated[5] << 24)));
            } else if (r.status == FV_ERR_TRUNCATED) {
                /* Full checksum field interval, extending past the window. */
                CHECK(r.err_end == r.err_begin + FV_CHECKSUM_SIZE);
                CHECK(r.err_begin <= frame_size && frame_size < r.err_end);
            } else {
                /* Checksum failure localizes to the checksum field. */
                uint32_t cur_len =
                    (uint32_t)mutated[2] | ((uint32_t)mutated[3] << 8) |
                    ((uint32_t)mutated[4] << 16) |
                    ((uint32_t)mutated[5] << 24);
                size_t cs_b = FV_HEADER_SIZE + cur_len;
                CHECK(r.err_begin == cs_b);
                CHECK(r.err_end == cs_b + FV_CHECKSUM_SIZE);
                CHECK(r.err_end <= frame_size);
            }
        }
    }
}

static void test_random_windows_and_lengths(void) {
    FvConfig full = {FV_MODE_FULL_INTERVAL, FV_MAX_PAYLOAD};
    FvConfig field = {FV_MODE_FIELDWISE, FV_MAX_PAYLOAD};
    unsigned char payload[FV_MAX_PAYLOAD];
    for (size_t i = 0; i < sizeof(payload); ++i) {
        payload[i] = (unsigned char)rng_next();
    }
    unsigned char frame[FV_HEADER_SIZE + FV_MAX_PAYLOAD +
                       FV_CHECKSUM_SIZE];
    uint32_t lengths[] = {0, 1, 7, 64, 1000, FV_MAX_PAYLOAD};

    for (size_t li = 0; li < sizeof(lengths) / sizeof(lengths[0]); ++li) {
        uint32_t len = lengths[li];
        size_t frame_size = sizeof(frame);
        CHECK(fv_encode_frame(payload, len, frame, &frame_size) == 1);

        for (size_t window = 0; window <= frame_size; ++window) {
            FvResult rf, rw;
            int ok_f = fv_validate_frame(frame, window, &field, &rf);
            int ok_w = fv_validate_frame(frame, window, &full, &rw);
            CHECK(ok_f == ok_w);
            CHECK(rf.status == rw.status);
            if (ok_w) {
                CHECK(rw.frame_end == frame_size);
                CHECK(rw.err_end == window);
            } else {
                /* Every reported interval lies inside the window or points
                 * exactly at the first missing byte. */
                CHECK(rw.err_begin <= window);
            }
        }

        /* Inflate declared length beyond the real payload. */
        unsigned char tampered[sizeof(frame)];
        memcpy(tampered, frame, frame_size);
        uint32_t bogus = FV_MAX_PAYLOAD;
        if (len != FV_MAX_PAYLOAD) {
            tampered[2] = (unsigned char)bogus;
            tampered[3] = (unsigned char)(bogus >> 8);
            tampered[4] = (unsigned char)(bogus >> 16);
            tampered[5] = (unsigned char)(bogus >> 24);
            FvResult r;
            CHECK(fv_validate_frame(tampered, frame_size, &full, &r) == 0);
            int acceptable =
                (bogus <= FV_MAX_PAYLOAD) &&
                ((uint64_t)FV_HEADER_SIZE + bogus <=
                 frame_size - FV_CHECKSUM_SIZE);
            if (acceptable) {
                CHECK(r.status == FV_ERR_CHECKSUM);
            } else {
                CHECK(r.status == FV_ERR_PAYLOAD_RANGE ||
                      r.status == FV_ERR_LENGTH);
            }
        }
    }
}

struct StreamCount {
    size_t ok;
    size_t bad;
};

static void count_cb(const FvResult *r, void *user_data) {
    struct StreamCount *c = user_data;
    if (r->status == FV_OK) {
        c->ok++;
        CHECK(r->frame_end > r->frame_begin);
    } else {
        c->bad++;
    }
}

/* Independent verifier: any accepted frame must be a genuine encoded frame. */
static int independently_valid(const unsigned char *buf, size_t begin,
                               size_t end) {
    if (end - begin < FV_HEADER_SIZE + FV_CHECKSUM_SIZE) {
        return 0;
    }
    if (buf[begin] != FV_MAGIC0 || buf[begin + 1] != FV_MAGIC1) {
        return 0;
    }
    uint32_t len = (uint32_t)buf[begin + 2] |
                   ((uint32_t)buf[begin + 3] << 8) |
                   ((uint32_t)buf[begin + 4] << 16) |
                   ((uint32_t)buf[begin + 5] << 24);
    if (len > FV_MAX_PAYLOAD ||
        end != begin + FV_HEADER_SIZE + len + FV_CHECKSUM_SIZE) {
        return 0;
    }
    uint32_t crc = fv_crc32(buf + begin, FV_HEADER_SIZE + len);
    uint32_t got = (uint32_t)buf[begin + FV_HEADER_SIZE + len] |
                   ((uint32_t)buf[begin + FV_HEADER_SIZE + len + 1] << 8) |
                   ((uint32_t)buf[begin + FV_HEADER_SIZE + len + 2] << 16) |
                   ((uint32_t)buf[begin + FV_HEADER_SIZE + len + 3] << 24);
    return crc == got;
}

struct VerifyCtx {
    const unsigned char *buf;
    int all_valid;
};

static void verify_cb(const FvResult *r, void *user_data) {
    struct VerifyCtx *v = user_data;
    if (r->status == FV_OK &&
        !independently_valid(v->buf, r->frame_begin, r->frame_end)) {
        v->all_valid = 0;
    }
}

static void test_random_stream_fuzz(void) {
    FvConfig cfg = {FV_MODE_FULL_INTERVAL, FV_MAX_PAYLOAD};
    unsigned char stream[8192];
    for (int iter = 0; iter < 2000; ++iter) {
        size_t total = 0;
        int pieces = 4 + (int)rng_range(12);
        for (int p = 0; p < pieces && total + 64 < sizeof(stream); ++p) {
            int kind = (int)rng_range(3);
            if (kind == 0) { /* valid frame */
                uint32_t len = rng_range(200);
                unsigned char payload[200];
                for (uint32_t i = 0; i < len; ++i) {
                    payload[i] = (unsigned char)rng_next();
                }
                size_t n = sizeof(stream) - total;
                if (fv_encode_frame(payload, len, stream + total, &n)) {
                    total += n;
                }
            } else if (kind == 1) { /* random garbage incl. stray magic */
                size_t run = 1 + rng_range(8);
                for (size_t i = 0; i < run && total < sizeof(stream); ++i) {
                    stream[total++] =
                        (rng_range(20) == 0)
                            ? (i % 2 ? FV_MAGIC1 : FV_MAGIC0)
                            : (unsigned char)rng_next();
                }
            } else { /* truncated frame tail */
                unsigned char payload[32];
                for (size_t i = 0; i < sizeof(payload); ++i) {
                    payload[i] = (unsigned char)rng_next();
                }
                unsigned char frame[64];
                size_t n = sizeof(frame);
                if (fv_encode_frame(payload, 32, frame, &n)) {
                    size_t cut = n - (size_t)rng_range((uint32_t)n);
                    memcpy(stream + total, frame, cut);
                    total += cut;
                }
            }
        }
        struct StreamCount c = {0, 0};
        fv_scan_stream(stream, total, &cfg, count_cb, &c);
        struct VerifyCtx v = {stream, 1};
        fv_scan_stream(stream, total, &cfg, verify_cb, &v);
        CHECK(v.all_valid); /* illegal acceptance rate == 0 */
    }
}

void run_fuzz_tests(void) {
    test_single_byte_mutation_oracle();
    test_random_windows_and_lengths();
    test_random_stream_fuzz();
}
