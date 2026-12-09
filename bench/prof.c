#define _POSIX_C_SOURCE 199309L

#include "float_codec.h"

#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <time.h>

static double now_sec(void) {
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return (double)t.tv_sec + (double)t.tv_nsec / 1e9;
}

#define PROF_N (8u * 1024u * 1024u)
#define ITER 30

int main(void) {
    uint64_t *src = malloc(PROF_N * 8);
    unsigned char *wire = malloc(PROF_N * 12 + 16);
    uint64_t *dst = malloc(PROF_N * 8);
    if (!src || !wire || !dst)
        return 2;
    for (size_t i = 0; i < PROF_N; ++i)
        src[i] = i * 2654435761u + 1;

    double t = now_sec();
    for (int r = 0; r < ITER; ++r)
        fc_encode(FC_F64, src, PROF_N, wire, PROF_N * 12 + 16);
    printf("enc %.2f GiB/s\n",
           (PROF_N * 8.0 * ITER) / (now_sec() - t) / 1073741824.0);

    t = now_sec();
    for (int r = 0; r < ITER; ++r)
        fc_decode(wire, PROF_N * 12 + 16, dst, PROF_N, NULL, NULL);
    printf("dec %.2f GiB/s\n",
           (PROF_N * 8.0 * ITER) / (now_sec() - t) / 1073741824.0);
    return 0;
}
