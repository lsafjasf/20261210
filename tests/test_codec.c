#include "float_codec.h"

#include <inttypes.h>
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

static uint64_t rng_state = 0x0fedcba987654321u;
static uint64_t rng_next(void) {
    rng_state ^= rng_state << 13;
    rng_state ^= rng_state >> 7;
    rng_state ^= rng_state << 17;
    return rng_state;
}

static void test_f32_roundtrip(void) {
    enum { N = 4096 };
    uint32_t in[N], out[N];
    static unsigned char buf[16 + N * 8];

    uint32_t specials[] = {
        0x00000000u, 0x80000000u, 0x00000001u, 0x007fffffu, 0x00800000u,
        0x7f7fffffu, 0xff7fffffu, 0x7f800000u, 0xff800000u, 0x7fc00000u,
        0x7ff80000u, 0x7f800001u, 0xffbfffffu, 0xff800001u, 0x7fffffffu,
        0x3f800000u, 0xbf800000u, 0x33800000u, 0x4f000000u,
    };
    for (size_t i = 0; i < N; ++i) {
        if (i < sizeof(specials) / sizeof(specials[0]))
            in[i] = specials[i];
        else
            in[i] = (uint32_t)rng_next();
    }

    CHECK(fc_encode(FC_F32, in, N, buf, sizeof(buf)) == FC_OK);
    CHECK(fc_encoded_size(FC_F32, N) == 16u + N * 8u);

    fc_dtype_t dt = 0;
    size_t cnt = 0;
    CHECK(fc_decode(buf, sizeof(buf), out, N, &dt, &cnt) == FC_OK);
    CHECK(dt == FC_F32);
    CHECK(cnt == N);
    CHECK(memcmp(in, out, sizeof(in)) == 0);
    CHECK(fc_validate(buf, sizeof(buf)) == FC_OK);
}

static void test_f64_roundtrip(void) {
    enum { N = 4096 };
    uint64_t in[N], out[N];
    static unsigned char buf[16 + N * 12];

    uint64_t specials[] = {
        UINT64_C(0x0000000000000000), UINT64_C(0x8000000000000000),
        UINT64_C(0x0000000000000001), UINT64_C(0x000fffffffffffff),
        UINT64_C(0x0010000000000000), UINT64_C(0x7fefffffffffffff),
        UINT64_C(0x7ff0000000000000), UINT64_C(0xfff0000000000000),
        UINT64_C(0x7ff8000000000000), UINT64_C(0x7ff7ffffffffffff),
        UINT64_C(0x7ff0000000000001), UINT64_C(0xffffffffffffffff),
        UINT64_C(0x3ff0000000000000), UINT64_C(0xbff0000000000000),
    };
    for (size_t i = 0; i < N; ++i) {
        if (i < sizeof(specials) / sizeof(specials[0]))
            in[i] = specials[i];
        else
            in[i] = rng_next();
    }

    CHECK(fc_encode(FC_F64, in, N, buf, sizeof(buf)) == FC_OK);
    CHECK(fc_encoded_size(FC_F64, N) == 16u + N * 12u);

    fc_dtype_t dt = 0;
    size_t cnt = 0;
    CHECK(fc_decode(buf, sizeof(buf), out, N, &dt, &cnt) == FC_OK);
    CHECK(dt == FC_F64);
    CHECK(cnt == N);
    CHECK(memcmp(in, out, sizeof(in)) == 0);
}

static void test_native_roundtrip(void) {
    enum { N = 1024 };
    uint64_t in[N], out[N];
    static unsigned char buf[16 + N * 8];
    for (size_t i = 0; i < N; ++i)
        in[i] = rng_next();

    CHECK(fc_encode_native(FC_F64, in, N, buf, sizeof(buf)) == FC_OK);
    fc_dtype_t dt = 0;
    size_t cnt = 0;
    CHECK(fc_decode_native(buf, sizeof(buf), out, N, &dt, &cnt) == FC_OK);
    CHECK(dt == FC_F64 && cnt == N);
    CHECK(memcmp(in, out, sizeof(in)) == 0);
}

int main(void) {
    test_f32_roundtrip();
    test_f64_roundtrip();
    test_native_roundtrip();
    printf("codec: %ld checks, %d failure(s)\n", checks, failures);
    return failures == 0 ? 0 : 1;
}
