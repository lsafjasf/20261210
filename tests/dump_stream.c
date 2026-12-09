#include "float_codec.h"

#include <stdint.h>
#include <stdio.h>
#include <string.h>

/* Emits one deterministic f32 + f64 stream to the file named in argv[1]. */
int main(int argc, char **argv) {
    if (argc != 2)
        return 2;
    uint32_t f32[4] = {0x3f800000u, 0x7fc00000u, 0x7f800001u, 0x80000000u};
    uint64_t f64[4] = {
        UINT64_C(0x3ff0000000000000),
        UINT64_C(0x7ff8000000000000),
        UINT64_C(0x7ff0000000000001),
        UINT64_C(0x0000000000000001)
    };
    unsigned char buf32[16 + 4 * 8];
    unsigned char buf64[16 + 4 * 12];
    if (fc_encode(FC_F32, f32, 4, buf32, sizeof(buf32)) != FC_OK)
        return 3;
    if (fc_encode(FC_F64, f64, 4, buf64, sizeof(buf64)) != FC_OK)
        return 3;

    FILE *f = fopen(argv[1], "wb");
    if (f == NULL)
        return 4;
    if (fwrite(buf32, 1, sizeof(buf32), f) != sizeof(buf32) ||
        fwrite(buf64, 1, sizeof(buf64), f) != sizeof(buf64)) {
        fclose(f);
        return 5;
    }
    fclose(f);
    return 0;
}
