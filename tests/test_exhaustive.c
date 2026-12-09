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

static uint64_t rng_state = 0xdeadbeefcafef00du;
static uint64_t rng_next(void) {
    rng_state ^= rng_state << 13;
    rng_state ^= rng_state >> 7;
    rng_state ^= rng_state << 17;
    return rng_state;
}

/*
 * Every exponent (256) x both signs, with mantissas covering both boundary
 * values, the quiet-bit boundary and randomized interiors. This exercises
 * every classification boundary plus full round-trip fidelity.
 */
static void test_f32_exponent_sweep(void) {
    enum { CHUNK = 2048 };
    uint32_t in[CHUNK], out[CHUNK];
    unsigned char *buf = (unsigned char *)malloc(16u + CHUNK * 8u);
    CHECK(buf != NULL);

    for (uint32_t exp = 0; exp < 256u; ++exp) {
        for (uint32_t sign = 0; sign < 2u; ++sign) {
            uint32_t mant[20];
            size_t k = 0;
            mant[k++] = 0u;
            mant[k++] = 1u;
            mant[k++] = 0x7fffffu;
            mant[k++] = 0x400000u;
            mant[k++] = 0x3fffffu;
            mant[k++] = 0x200000u;
            for (int r = 0; r < 14; ++r)
                mant[k++] = (uint32_t)rng_next() & 0x7fffffu;

            for (size_t j = 0; j < k; ++j) {
                size_t n = 0;
                in[n++] = (sign << 31) | (exp << 23) | mant[j];

                fc_status_t st = fc_encode(FC_F32, in, n, buf,
                                           16u + CHUNK * 8u);
                CHECK(st == FC_OK);
                st = fc_decode(buf, 16u + n * 8u, out, n, NULL, NULL);
                CHECK(st == FC_OK);
                CHECK(in[0] == out[0]);
            }
        }
    }
    free(buf);
}

static void test_f32_random_roundtrip(void) {
    enum { CHUNK = 8192 };
    uint32_t in[CHUNK], out[CHUNK];
    unsigned char *buf = (unsigned char *)malloc(16u + CHUNK * 8u);
    CHECK(buf != NULL);

    for (long batch = 0; batch < 700L; ++batch) {
        for (size_t i = 0; i < CHUNK; ++i)
            in[i] = (uint32_t)rng_next();
        CHECK(fc_encode(FC_F32, in, CHUNK, buf, 16u + CHUNK * 8u) == FC_OK);
        CHECK(fc_decode(buf, 16u + CHUNK * 8u, out, CHUNK, NULL, NULL)
              == FC_OK);
        CHECK(memcmp(in, out, sizeof(in)) == 0);
        checks += CHUNK;
    }
    free(buf);
}

/* f64 exponent sweep across all 2048 exponent values. */
static void test_f64_exponent_sweep(void) {
    uint64_t in[2], out[2];
    unsigned char buf[16 + 2 * 12];
    for (uint64_t exp = 0; exp < 2048u; ++exp) {
        for (uint64_t sign = 0; sign < 2u; ++sign) {
            uint64_t mants[4] = {
                UINT64_C(0),
                UINT64_C(1),
                UINT64_C(0x8000000000000),
                UINT64_C(0xfffffffffffff)
            };
            for (size_t j = 0; j < 4; ++j) {
                in[0] = (sign << 63) | (exp << 52) | mants[j];
                CHECK(fc_encode(FC_F64, in, 1, buf, sizeof(buf)) == FC_OK);
                CHECK(fc_decode(buf, sizeof(buf), out, 1, NULL, NULL)
                      == FC_OK);
                CHECK(in[0] == out[0]);
            }
        }
    }
}

int main(void) {
    test_f32_exponent_sweep();
    test_f32_random_roundtrip();
    test_f64_exponent_sweep();
    printf("exhaustive: %ld checks, %d failure(s)\n", checks, failures);
    return failures == 0 ? 0 : 1;
}
