#define _POSIX_C_SOURCE 200112L

#include "float_codec.h"

#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#define BENCH_COUNT (8u * 1024u * 1024u) /* 8M values */
#define ITERATIONS 30

static double now_sec(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (double)ts.tv_sec + (double)ts.tv_nsec / 1e9;
}

static uint64_t rng_state = 0x9e3779b97f4a7c15u;
static uint64_t rng_next(void) {
    rng_state ^= rng_state << 13;
    rng_state ^= rng_state >> 7;
    rng_state ^= rng_state << 17;
    return rng_state;
}

static double gb_per_sec(double seconds, size_t bytes) {
    return (double)bytes / seconds / (1024.0 * 1024.0 * 1024.0);
}

typedef struct {
    double enc_seconds;
    double dec_seconds;
} bench_result_t;

static bench_result_t run_native(const uint64_t *src, void *wire,
                                 size_t wire_size, uint64_t *dst,
                                 size_t count) {
    bench_result_t best = {1e300, 1e300};
    for (int it = 0; it < ITERATIONS; ++it) {
        double t0 = now_sec();
        fc_encode_native(FC_F64, src, count, wire, wire_size);
        double t1 = now_sec();
        fc_decode_native(wire, wire_size, dst, count, NULL, NULL);
        double t2 = now_sec();
        if (t1 - t0 < best.enc_seconds)
            best.enc_seconds = t1 - t0;
        if (t2 - t1 < best.dec_seconds)
            best.dec_seconds = t2 - t1;
    }
    return best;
}

static bench_result_t run_portable(const uint64_t *src, void *wire,
                                   size_t wire_size, uint64_t *dst,
                                   size_t count) {
    bench_result_t best = {1e300, 1e300};
    for (int it = 0; it < ITERATIONS; ++it) {
        double t0 = now_sec();
        fc_encode(FC_F64, src, count, wire, wire_size);
        double t1 = now_sec();
        fc_decode(wire, wire_size, dst, count, NULL, NULL);
        double t2 = now_sec();
        if (t1 - t0 < best.enc_seconds)
            best.enc_seconds = t1 - t0;
        if (t2 - t1 < best.dec_seconds)
            best.dec_seconds = t2 - t1;
    }
    return best;
}

int main(void) {
    const size_t count = BENCH_COUNT;
    size_t port_size = fc_encoded_size(FC_F64, count);
    size_t nat_size = 16u + count * sizeof(uint64_t);
    if (port_size > FC_MAX_BATCH_BYTES ||
        count * sizeof(uint64_t) > FC_MAX_BATCH_BYTES) {
        printf("benchmark batch exceeds 256 MiB policy, skipping\n");
        return 0;
    }

    uint64_t *src = NULL;
    void *port = NULL, *nat = NULL, *dstp = NULL;
    if (posix_memalign((void **)&src, 64, count * sizeof(uint64_t)) != 0 ||
        posix_memalign(&port, 64, port_size) != 0 ||
        posix_memalign(&nat, 64, nat_size) != 0 ||
        posix_memalign(&dstp, 64, count * sizeof(uint64_t)) != 0) {
        printf("allocation failed\n");
        return 2;
    }
    for (size_t i = 0; i < count; ++i)
        src[i] = rng_next();

    uint64_t *dst = (uint64_t *)dstp;

    /* Each mode measured in isolation with warm-up; best iteration wins. */
    run_native(src, nat, nat_size, dst, count);
    bench_result_t native = run_native(src, nat, nat_size, dst, count);
    run_portable(src, port, port_size, dst, count);
    bench_result_t portable = run_portable(src, port, port_size, dst, count);

    if (memcmp(src, dst, count * sizeof(uint64_t)) != 0) {
        printf("round-trip mismatch!\n");
        return 1;
    }

    double src_gib = (double)(count * sizeof(uint64_t)) /
                     (1024.0 * 1024.0 * 1024.0);
    double native_enc_rate = gb_per_sec(native.enc_seconds,
                                        count * sizeof(uint64_t));
    double native_dec_rate = gb_per_sec(native.dec_seconds,
                                        count * sizeof(uint64_t));
    double port_enc_rate = gb_per_sec(portable.enc_seconds,
                                      count * sizeof(uint64_t));
    double port_dec_rate = gb_per_sec(portable.dec_seconds,
                                      count * sizeof(uint64_t));
    double enc_retention = 100.0 * port_enc_rate / native_enc_rate;
    double dec_retention = 100.0 * port_dec_rate / native_dec_rate;

    printf("batch: %zu f64 values, source %.2f MiB, wire %.2f MiB\n",
           count, src_gib * 1024.0,
           (double)port_size / (1024.0 * 1024.0));
    printf("native  encode: %7.3f GiB/s   decode: %7.3f GiB/s\n",
           native_enc_rate, native_dec_rate);
    printf("portable encode: %7.3f GiB/s   decode: %7.3f GiB/s\n",
           port_enc_rate, port_dec_rate);
    printf("throughput retention: encode %.1f%%  decode %.1f%% (floor 75%%)\n",
           enc_retention, dec_retention);

    int pass = enc_retention >= 75.0 && dec_retention >= 75.0;
    printf("performance gate: %s\n", pass ? "PASS" : "FAIL");

    free(dst);
    free(nat);
    free(port);
    free(src);
    return pass ? 0 : 1;
}
