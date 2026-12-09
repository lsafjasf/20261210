#define _POSIX_C_SOURCE 199309L

#include "../src/frame_validate.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#define STREAM_BYTES (64u * 1024u * 1024u) /* 64 MB working envelope */
#define REPEAT 3

struct Count {
    size_t ok;
    size_t bad;
};

static void count_cb(const FvResult *r, void *user_data) {
    struct Count *c = user_data;
    if (r->status == FV_OK) {
        c->ok++;
    } else {
        c->bad++;
    }
}

static double now_seconds(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (double)ts.tv_sec + (double)ts.tv_nsec / 1e9;
}

static double run_mode(const unsigned char *stream, size_t size,
                       FvMode mode, size_t *ok_out) {
    FvConfig cfg = {mode, FV_MAX_PAYLOAD};
    double best = 1e300;
    struct Count total = {0, 0};
    for (int rep = 0; rep < REPEAT; ++rep) {
        struct Count c = {0, 0};
        double t0 = now_seconds();
        fv_scan_stream(stream, size, &cfg, count_cb, &c);
        double t1 = now_seconds();
        double elapsed = t1 - t0;
        if (elapsed < best) {
            best = elapsed;
        }
        total = c;
    }
    *ok_out = total.ok;
    return best;
}

int main(void) {
    unsigned char *stream = malloc(STREAM_BYTES);
    if (stream == NULL) {
        printf("allocation failed\n");
        return 2;
    }

    /* Fill the 64 MB window with deterministic back-to-back frames. */
    size_t total = 0;
    unsigned char payload[256];
    for (size_t i = 0; i < sizeof(payload); ++i) {
        payload[i] = (unsigned char)(i * 13u + 5u);
    }
    while (total + FV_HEADER_SIZE + sizeof(payload) + FV_CHECKSUM_SIZE <=
           STREAM_BYTES) {
        size_t n = STREAM_BYTES - total;
        if (!fv_encode_frame(payload, (uint32_t)sizeof(payload),
                             stream + total, &n)) {
            break;
        }
        total += n;
    }

    size_t ok_base = 0, ok_full = 0;
    double t_base = run_mode(stream, total, FV_MODE_FIELDWISE, &ok_base);
    double t_full =
        run_mode(stream, total, FV_MODE_FULL_INTERVAL, &ok_full);

    double mb_base = (double)total / (1024.0 * 1024.0) / t_base;
    double mb_full = (double)total / (1024.0 * 1024.0) / t_full;
    double retention = mb_full / mb_base * 100.0;
    double overhead = (t_full / t_base - 1.0) * 100.0;

    printf("stream_size=%zu MiB accepted_base=%zu accepted_full=%zu\n",
           total / (1024u * 1024u), ok_base, ok_full);
    printf("baseline: %.3f s  %.1f MiB/s\n", t_base, mb_base);
    printf("full_interval: %.3f s  %.1f MiB/s\n", t_full, mb_full);
    printf("throughput_retention=%.2f%% (requirement >=80%%)\n", retention);
    printf("time_overhead=%.2f%% (budget +10%%)\n", overhead);

    free(stream);
    if (ok_base != ok_full || retention < 80.0 || overhead > 10.0) {
        return 1;
    }
    return 0;
}
