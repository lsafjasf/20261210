#include "float_codec.h"

#include <inttypes.h>
#include <stdio.h>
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

/* Independent reference implementation, kept separate on purpose. */
static fc_class_t ref_f32(uint32_t b) {
    uint32_t e = (b >> 23) & 0xffu;
    uint32_t m = b & 0x7fffffu;
    if (e == 0u)
        return m == 0u ? FC_CLASS_ZERO : FC_CLASS_SUBNORMAL;
    if (e != 0xffu)
        return FC_CLASS_NORMAL;
    if (m == 0u)
        return FC_CLASS_INF;
    return (m & 0x00400000u) ? FC_CLASS_QNAN : FC_CLASS_SNAN;
}

static fc_class_t ref_f64(uint64_t b) {
    uint64_t e = (b >> 52) & 0x7ffu;
    uint64_t m = b & UINT64_C(0xfffffffffffff);
    if (e == 0u)
        return m == 0u ? FC_CLASS_ZERO : FC_CLASS_SUBNORMAL;
    if (e != 0x7ffu)
        return FC_CLASS_NORMAL;
    if (m == 0u)
        return FC_CLASS_INF;
    return (m & UINT64_C(0x8000000000000)) ? FC_CLASS_QNAN : FC_CLASS_SNAN;
}

static void test_f32_anchors(void) {
    struct { uint32_t bits; fc_class_t cls; const char *name; } cases[] = {
        {0x00000000u, FC_CLASS_ZERO,      "+0"},
        {0x80000000u, FC_CLASS_ZERO,      "-0"},
        {0x00000001u, FC_CLASS_SUBNORMAL, "smallest subnormal"},
        {0x007fffffu, FC_CLASS_SUBNORMAL, "largest subnormal"},
        {0x807fffffu, FC_CLASS_SUBNORMAL, "-largest subnormal"},
        {0x00800000u, FC_CLASS_NORMAL,    "smallest normal"},
        {0x7f7fffffu, FC_CLASS_NORMAL,    "max finite"},
        {0xff7fffffu, FC_CLASS_NORMAL,    "-max finite"},
        {0x3f800000u, FC_CLASS_NORMAL,    "1.0"},
        {0xbf800000u, FC_CLASS_NORMAL,    "-1.0"},
        {0x7f800000u, FC_CLASS_INF,       "+inf"},
        {0xff800000u, FC_CLASS_INF,       "-inf"},
        {0x7fc00000u, FC_CLASS_QNAN,      "canonical qnan"},
        {0x7fc00001u, FC_CLASS_QNAN,      "qnan with payload"},
        {0x7ff80000u, FC_CLASS_QNAN,      "qnan quiet bit set"},
        {0x7f800001u, FC_CLASS_SNAN,      "snan"},
        {0xffbfffffu, FC_CLASS_SNAN,      "-snan quiet bit clear"},
        {0xff800001u, FC_CLASS_SNAN,      "-snan"},
        {0x7fffffffu, FC_CLASS_QNAN,      "all-ones qnan"},
    };
    for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); ++i) {
        fc_class_t got = fc_classify_f32_bits(cases[i].bits);
        CHECK(got == cases[i].cls);
        CHECK(got == ref_f32(cases[i].bits));
    }
}

static void test_f64_anchors(void) {
    struct { uint64_t bits; fc_class_t cls; } cases[] = {
        {UINT64_C(0x0000000000000000), FC_CLASS_ZERO},
        {UINT64_C(0x8000000000000000), FC_CLASS_ZERO},
        {UINT64_C(0x0000000000000001), FC_CLASS_SUBNORMAL},
        {UINT64_C(0x000fffffffffffff), FC_CLASS_SUBNORMAL},
        {UINT64_C(0x0010000000000000), FC_CLASS_NORMAL},
        {UINT64_C(0x7fefffffffffffff), FC_CLASS_NORMAL},
        {UINT64_C(0x7ff0000000000000), FC_CLASS_INF},
        {UINT64_C(0xfff0000000000000), FC_CLASS_INF},
        {UINT64_C(0x7ff8000000000000), FC_CLASS_QNAN},
        {UINT64_C(0x7ff7ffffffffffff), FC_CLASS_SNAN},
        {UINT64_C(0x7ff0000000000001), FC_CLASS_SNAN},
        {UINT64_C(0xffffffffffffffff), FC_CLASS_QNAN},
    };
    for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); ++i) {
        CHECK(fc_classify_f64_bits(cases[i].bits) == cases[i].cls);
        CHECK(fc_classify_f64_bits(cases[i].bits) == ref_f64(cases[i].bits));
    }
}

/* Deterministic 64-bit PRNG so the coverage is reproducible. */
static uint64_t rng_state = 0x123456789abcdef0u;
static uint64_t rng_next(void) {
    rng_state ^= rng_state << 13;
    rng_state ^= rng_state >> 7;
    rng_state ^= rng_state << 17;
    return rng_state;
}

static void test_f32_random(void) {
    for (long i = 0; i < 20000000L; ++i) {
        uint32_t bits = (uint32_t)rng_next();
        CHECK(fc_classify_f32_bits(bits) == ref_f32(bits));
    }
}

static void test_f64_random(void) {
    for (long i = 0; i < 20000000L; ++i) {
        uint64_t bits = rng_next();
        CHECK(fc_classify_f64_bits(bits) == ref_f64(bits));
    }
}

int main(void) {
    test_f32_anchors();
    test_f64_anchors();
    test_f32_random();
    test_f64_random();
    printf("classify: %ld checks, %d failure(s)\n", checks, failures);
    return failures == 0 ? 0 : 1;
}
