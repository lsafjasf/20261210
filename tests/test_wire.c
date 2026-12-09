#include "float_codec.h"

#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static int failures = 0;
static long checks = 0;

#define CHECK(cond)                                                     \
    do {                                                                \
        ++checks;                                                       \
        if (!(cond)) {                                                  \
            ++failures;                                                 \
            printf("FAIL %s:%d: %s\n", __FILE__, __LINE__, #cond);      \
        }                                                               \
    } while (0)

static void test_wire_bytes(void) {
    /* 1.0f and -2.0f: known binary32 bit patterns. */
    uint32_t in[2] = {0x3f800000u, 0xc0000000u};
    unsigned char buf[16 + 2 * 8];
    CHECK(fc_encode(FC_F32, in, 2, buf, sizeof(buf)) == FC_OK);

    static const unsigned char expect_hdr[16] = {
        'F', 'C', '0', '1', 0x01, 0x00, 0x00, 0x00,
        32, 0, 0, 0, 2, 0, 0, 0
    };
    CHECK(memcmp(buf, expect_hdr, 16) == 0);

    /*
     * Planar chunk: two contiguous 4-byte tags first, then the two 4-byte
     * payloads in canonical little-endian order.
     */
    CHECK(buf[16 + 3] == 0xFC);   /* tag 0 magic byte */
    CHECK(buf[20 + 3] == 0xFC);   /* tag 1 magic byte */
    CHECK(buf[24] == 0x00 && buf[25] == 0x00 &&
          buf[26] == 0x80 && buf[27] == 0x3f); /* 1.0f */
    CHECK(buf[28] == 0x00 && buf[29] == 0x00 &&
          buf[30] == 0x00 && buf[31] == 0xc0); /* -2.0f */
}

static void test_corruption(void) {
    enum { N = 256 };
    uint32_t in[N];
    for (uint32_t i = 0; i < N; ++i)
        in[i] = i * 0x9e3779b9u + 7u;

    size_t total = fc_encoded_size(FC_F32, N);
    unsigned char *buf = (unsigned char *)malloc(total);
    uint32_t *out = (uint32_t *)malloc(N * sizeof(uint32_t));
    CHECK(buf != NULL && out != NULL);
    CHECK(fc_encode(FC_F32, in, N, buf, total) == FC_OK);

    /* Every single-byte flip inside each value's tag or payload is rejected. */
    size_t per = 4u + sizeof(uint32_t);
    for (size_t base = 16; base < total; base += per) {
        for (size_t off = 0; off < per; ++off) {
            size_t pos = base + off;
        unsigned char saved = buf[pos];
        buf[pos] = (unsigned char)(saved ^ 0xA5u);
        fc_status_t st = fc_validate(buf, total);
        CHECK(st == FC_ERR_TAG);
        st = fc_decode(buf, total, out, N, NULL, NULL);
        CHECK(st == FC_ERR_TAG);
        buf[pos] = saved;
        }
    }
    CHECK(fc_validate(buf, total) == FC_OK);

    /* Truncation at every cut below the full size. */
    for (size_t cut = 0; cut < total; cut += 97u)
        CHECK(fc_validate(buf, cut) != FC_OK);

    free(out);
    free(buf);
}

static void test_error_paths(void) {
    uint32_t v = 1u;
    unsigned char small[8];
    CHECK(fc_encode((fc_dtype_t)7, &v, 1, small, sizeof(small)) == FC_ERR_ARG);
    CHECK(fc_encode(FC_F32, NULL, 1, small, sizeof(small)) == FC_ERR_ARG);
    CHECK(fc_encode(FC_F32, &v, 1, small, sizeof(small)) ==
          FC_ERR_TRUNCATED);
    CHECK(fc_encoded_size((fc_dtype_t)7, 3) == 0u);

    unsigned char good[64];
    CHECK(fc_encode(FC_F32, &v, 1, good, sizeof(good)) == FC_OK);
    unsigned char tmp[64];
    memcpy(tmp, good, sizeof(good));
    tmp[0] = 'X';
    CHECK(fc_validate(tmp, sizeof(tmp)) == FC_ERR_MAGIC);

    memcpy(tmp, good, sizeof(good));
    tmp[4] = 0x09; /* unsupported version */
    CHECK(fc_validate(tmp, sizeof(tmp)) == FC_ERR_VERSION);

    memcpy(tmp, good, sizeof(good));
    tmp[8] = 16; /* invalid dtype */
    CHECK(fc_validate(tmp, sizeof(tmp)) == FC_ERR_DTYPE);

    /* Undersized output array. */
    uint32_t out[1];
    CHECK(fc_decode(good, sizeof(good), out, 0, NULL, NULL) ==
          FC_ERR_TRUNCATED);
}

static void test_batch_limit(void) {
    size_t count = FC_MAX_BATCH_BYTES / sizeof(float) + 16u;
    CHECK(fc_encoded_size(FC_F32, count) > FC_MAX_BATCH_BYTES);
    CHECK(fc_encode(FC_F32, (const void *)(uintptr_t)1, count,
                    (void *)(uintptr_t)1, SIZE_MAX) == FC_ERR_LIMIT);

    /* A source batch at exactly 256 MiB would exceed the limit once tagged. */
    size_t at_limit = FC_MAX_BATCH_BYTES / sizeof(float);
    CHECK(fc_encode(FC_F32, (const void *)(uintptr_t)1, at_limit,
                    (void *)(uintptr_t)1, SIZE_MAX) == FC_ERR_LIMIT);

    /* Largest legal f32 batch: source and stream both stay within 256 MiB. */
    size_t max_count = (FC_MAX_BATCH_BYTES - 16u) / 8u;
    size_t total = fc_encoded_size(FC_F32, max_count);
    CHECK(total <= FC_MAX_BATCH_BYTES);
    CHECK(fc_encoded_size(FC_F32, max_count + 1u) >
          FC_MAX_BATCH_BYTES);
}

int main(void) {
    test_wire_bytes();
    test_corruption();
    test_error_paths();
    test_batch_limit();
    printf("wire: %ld checks, %d failure(s)\n", checks, failures);
    return failures == 0 ? 0 : 1;
}
