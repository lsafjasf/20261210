#include "float_codec.h"

#include <inttypes.h>
#include <stdio.h>
#include <string.h>

static int failures = 0;

#define CHECK(cond)                                                     \
    do {                                                                \
        if (!(cond)) {                                                  \
            ++failures;                                                 \
            printf("FAIL %s:%d: %s\n", __FILE__, __LINE__, #cond);      \
        }                                                               \
    } while (0)

int main(void) {
    /*
     * Same logical values as test_wire.c's wire-byte case. Regardless of
     * the host endianness the encoded bytes must be identical.
     */
    uint32_t f32[2] = {0x3f800000u, 0xc0000000u};
    unsigned char buf[16 + 2 * 8];
    CHECK(fc_encode(FC_F32, f32, 2, buf, sizeof(buf)) == FC_OK);
    static const unsigned char expect_hdr[16] = {
        'F', 'C', '0', '1', 0x01, 0x00, 0x00, 0x00,
        32, 0, 0, 0, 2, 0, 0, 0
    };
    CHECK(memcmp(buf, expect_hdr, 16) == 0);
    CHECK(buf[16 + 3] == 0xFC && buf[20 + 3] == 0xFC);
    CHECK(buf[24] == 0x00 && buf[25] == 0x00 &&
          buf[26] == 0x80 && buf[27] == 0x3f);
    CHECK(buf[28] == 0x00 && buf[29] == 0x00 &&
          buf[30] == 0x00 && buf[31] == 0xc0);

    /* Host-side decode must restore the original bit pattern. */
    uint32_t out[2];
    CHECK(fc_decode(buf, sizeof(buf), out, 2, NULL, NULL) == FC_OK);
    CHECK(out[0] == f32[0] && out[1] == f32[1]);

    uint64_t f64[3] = {
        UINT64_C(0x7ff8000000000000),
        UINT64_C(0x8000000000000000),
        UINT64_C(0x0000000000000001)
    };
    unsigned char b64[16 + 3 * 12];
    CHECK(fc_encode(FC_F64, f64, 3, b64, sizeof(b64)) == FC_OK);
    uint64_t o64[3];
    CHECK(fc_decode(b64, sizeof(b64), o64, 3, NULL, NULL) == FC_OK);
    CHECK(memcmp(f64, o64, sizeof(f64)) == 0);

    if (failures == 0)
        printf("endian: all checks passed\n");
    return failures == 0 ? 0 : 1;
}
