#include "../src/frame_validate.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

int failures;
int checks;

#define CHECK(cond)                                                          \
    do {                                                                     \
        checks++;                                                            \
        if (!(cond)) {                                                       \
            failures++;                                                      \
            printf("FAIL %s:%d: %s\n", __FILE__, __LINE__, #cond);          \
        }                                                                    \
    } while (0)

static void test_crc32_known_vector(void) {
    const unsigned char *vec = (const unsigned char *)"123456789";
    CHECK(fv_crc32(vec, 9) == 0xCBF43926u);
    CHECK(fv_crc32(vec, 0) == 0x00000000u);
}

static void test_encode_decode_happy(void) {
    unsigned char frame[FV_HEADER_SIZE + FV_MAX_PAYLOAD + FV_CHECKSUM_SIZE];
    unsigned char payload[FV_MAX_PAYLOAD];
    for (uint32_t i = 0; i < FV_MAX_PAYLOAD; ++i) {
        payload[i] = (unsigned char)(i * 7u + 3u);
    }
    FvConfig cfg = {FV_MODE_FULL_INTERVAL, FV_MAX_PAYLOAD};

    uint32_t sizes[] = {0, 1, 2, 5, 255, 1024, FV_MAX_PAYLOAD};
    for (size_t s = 0; s < sizeof(sizes) / sizeof(sizes[0]); ++s) {
        size_t out_size = sizeof(frame);
        CHECK(fv_encode_frame(payload, sizes[s], frame, &out_size) == 1);
        CHECK(out_size == FV_HEADER_SIZE + sizes[s] + FV_CHECKSUM_SIZE);

        FvResult r;
        CHECK(fv_validate_frame(frame, out_size, &cfg, &r) == 1);
        CHECK(r.status == FV_OK);
        CHECK(r.frame_end == out_size);
        CHECK(r.payload_size == sizes[s]);
        if (sizes[s] > 0) {
            CHECK(memcmp(r.payload, payload, sizes[s]) == 0);
        }
        CHECK(r.err_begin == 0 && r.err_end == out_size);
    }
}

static void check_error(const unsigned char *buf, size_t buf_size,
                        const FvConfig *cfg, FvStatus want,
                        size_t want_begin, size_t want_end) {
    FvResult r;
    CHECK(fv_validate_frame(buf, buf_size, cfg, &r) == 0);
    CHECK(r.status == want);
    CHECK(r.err_begin == want_begin);
    CHECK(r.err_end == want_end);
}

static void test_error_localization(void) {
    FvConfig cfg = {FV_MODE_FULL_INTERVAL, FV_MAX_PAYLOAD};
    unsigned char payload[256];
    memset(payload, 0xAB, sizeof(payload));
    unsigned char frame[128];
    size_t frame_size = sizeof(frame);
    CHECK(fv_encode_frame(payload, 64, frame, &frame_size) == 1);

    /* Bad magic -> magic bytes [0,2). */
    unsigned char bad[128];
    memcpy(bad, frame, frame_size);
    bad[0] = 0x00;
    check_error(bad, frame_size, &cfg, FV_ERR_MAGIC, 0, 2);
    memcpy(bad, frame, frame_size);
    bad[1] = 0xFF;
    check_error(bad, frame_size, &cfg, FV_ERR_MAGIC, 0, 2);

    /* Truncated fixed header: only 3 of 6 bytes present. */
    check_error(frame, 3, &cfg, FV_ERR_TRUNCATED, 3, FV_HEADER_SIZE);
    check_error(frame, 0, &cfg, FV_ERR_TRUNCATED, 0, FV_HEADER_SIZE);

    /* Declared length above bound -> length field [2,6). */
    memcpy(bad, frame, frame_size);
    bad[2] = (unsigned char)(FV_MAX_PAYLOAD + 1u);
    bad[3] = (unsigned char)((FV_MAX_PAYLOAD + 1u) >> 8);
    bad[4] = (unsigned char)((FV_MAX_PAYLOAD + 1u) >> 16);
    bad[5] = (unsigned char)((FV_MAX_PAYLOAD + 1u) >> 24);
    check_error(bad, frame_size, &cfg, FV_ERR_LENGTH, 2, FV_HEADER_SIZE);

    /*
     * Payload-range conflict: declared length stays within the bound but the
     * implied payload interval escapes the observed window. Re-encode a
     * length-100 frame, then present only the bytes that would hold 64.
     */
    unsigned char big_frame[256];
    size_t big_size = sizeof(big_frame);
    CHECK(fv_encode_frame(payload, 100, big_frame, &big_size) == 1);
    size_t clipped_window = FV_HEADER_SIZE + 64; /* cuts payload in half */
    check_error(big_frame, clipped_window, &cfg, FV_ERR_PAYLOAD_RANGE,
                FV_HEADER_SIZE, FV_HEADER_SIZE + 100u);

    /* Truncated checksum tail: payload fits, last CRC byte missing. */
    check_error(frame, frame_size - 1, &cfg, FV_ERR_TRUNCATED,
                frame_size - FV_CHECKSUM_SIZE, frame_size);

    /* Checksum mismatch -> checksum interval localized. */
    memcpy(bad, frame, frame_size);
    bad[frame_size - 1] ^= 0x01;
    check_error(bad, frame_size, &cfg, FV_ERR_CHECKSUM,
                FV_HEADER_SIZE + 64, FV_HEADER_SIZE + 64 + FV_CHECKSUM_SIZE);

    /* Payload corruption is also reported on the checksum interval. */
    memcpy(bad, frame, frame_size);
    bad[FV_HEADER_SIZE + 10] ^= 0x80;
    check_error(bad, frame_size, &cfg, FV_ERR_CHECKSUM,
                FV_HEADER_SIZE + 64, FV_HEADER_SIZE + 64 + FV_CHECKSUM_SIZE);
}

static void test_acceptance_equivalence_both_modes(void) {
    /* Both modes must accept/reject identically; only localization differs. */
    FvConfig full = {FV_MODE_FULL_INTERVAL, FV_MAX_PAYLOAD};
    FvConfig field = {FV_MODE_FIELDWISE, FV_MAX_PAYLOAD};
    unsigned char frame[128];
    unsigned char payload[64];
    memset(payload, 0x33, sizeof(payload));
    size_t frame_size = sizeof(frame);
    fv_encode_frame(payload, 64, frame, &frame_size);

    for (size_t window = 0; window <= frame_size; ++window) {
        FvResult a, b;
        int ok_a = fv_validate_frame(frame, window, &full, &a);
        int ok_b = fv_validate_frame(frame, window, &field, &b);
        CHECK(ok_a == ok_b);
        CHECK(a.status == b.status);
    }
}

void run_unit_tests(void) {
    test_crc32_known_vector();
    test_encode_decode_happy();
    test_error_localization();
    test_acceptance_equivalence_both_modes();
}
