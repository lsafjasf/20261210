#define _POSIX_C_SOURCE 200809L

#include "bitreader.h"
#include "baseline.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <sys/resource.h>

#define TOTAL_BITS   (1000000000ULL)   /* one billion bits              */
#define RING_BYTES   (1u * 1024u * 1024u)
#define CHUNK_BYTES  4096u
#define MIN_RATION   0.75
#define RSS_LIMIT    (64u * 1024u * 1024u)

typedef enum workload {
    WL_ALIGNED = 0,   /* byte-aligned 8-bit fields          */
    WL_MIXED = 1,     /* widths 1..32, mostly cross-byte    */
    WL_SINGLE = 2     /* width-1 fields, maximum per-bit    */
} workload_t;

static double now_seconds(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (double)ts.tv_sec + (double)ts.tv_nsec / 1e9;
}

static uint64_t rng_state = 0x9e3779b97f4a7c15ULL;
static uint64_t rng_next(void)
{
    uint64_t x = rng_state;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    rng_state = x;
    return x;
}

static inline __attribute__((always_inline)) unsigned
next_width(workload_t wl)
{
    switch (wl) {
    case WL_ALIGNED:
        return 8u;
    case WL_MIXED:
        return 1u + (unsigned)(rng_next() % 32u);
    case WL_SINGLE:
        return 1u;
    }
    return 8u;
}

static const char *wl_name(workload_t wl)
{
    static const char *names[] = {"aligned-8", "mixed-1..32", "single-bit"};
    return names[wl];
}

/*
 * One specialized runner per workload. Keeping the field-width pattern
 * compile-time constant lets the compiler optimize the inlined reader's
 * hot loop aggressively; a single runtime-width function is forced to keep
 * every width path live and loses most of that throughput. The ring is read
 * directly (no full-stream copy), so peak memory stays a few MiB.
 */
#define DEFINE_STRICT_RUNNER(name, width_expr)                                \
    static __attribute__((hot, noinline)) uint64_t name(                      \
        const uint8_t *ring, size_t ring_len, uint64_t target_bits)           \
    {                                                                         \
        bit_reader_t br;                                                      \
        uint64_t sink = 0;                                                    \
        uint64_t consumed = 0;                                                \
        br_init(&br);                                                         \
        br_feed(&br, ring, ring_len);                                         \
        while (consumed < target_bits) {                                      \
            while (consumed < target_bits) {                                  \
                unsigned n = (width_expr);                                    \
                if (consumed + n > target_bits)                               \
                    n = (unsigned)(target_bits - consumed);                   \
                uint64_t value = 0;                                           \
                if (br_read_inline(&br, n, &value) == BR_ERR_EOF)            \
                    break;                                                    \
                sink += value * (uint64_t)(n + 1u);                           \
                consumed += n;                                                \
            }                                                                 \
            br_feed(&br, ring, ring_len);                                     \
        }                                                                     \
        return sink;                                                          \
    }

static __attribute__((hot, noinline)) uint64_t
run_strict_aligned(const uint8_t *ring, size_t ring_len, uint64_t target_bits)
{
    bit_reader_t br;
    uint64_t sink = 0;
    uint64_t consumed = 0;
    br_init(&br);
    br_feed(&br, ring, ring_len);
    while (consumed < target_bits) {
        while (consumed < target_bits) {
            unsigned n = 8u;
            if (consumed + n > target_bits)
                n = (unsigned)(target_bits - consumed);
            uint64_t value = 0;
            if (n == 8u) {
                if (br_read_aligned8_inline(&br, &value) == BR_ERR_EOF)
                    break;
            } else if (br_read_inline(&br, n, &value) == BR_ERR_EOF) {
                break;
            }
            sink += value * (uint64_t)(n + 1u);
            consumed += n;
        }
        br_feed(&br, ring, ring_len);
    }
    return sink;
}
DEFINE_STRICT_RUNNER(run_strict_mixed, 1u + (unsigned)(rng_next() % 32u))
DEFINE_STRICT_RUNNER(run_strict_single, 1u)

static uint64_t run_strict(const uint8_t *ring, size_t ring_len,
                           workload_t wl, uint64_t target_bits)
{
    switch (wl) {
    case WL_ALIGNED:
        return run_strict_aligned(ring, ring_len, target_bits);
    case WL_MIXED:
        return run_strict_mixed(ring, ring_len, target_bits);
    case WL_SINGLE:
        return run_strict_single(ring, ring_len, target_bits);
    }
    return 0;
}

static uint64_t run_baseline(const uint8_t *ring, size_t ring_len,
                             workload_t wl, uint64_t target_bits)
{
    base_reader_t br;
    uint64_t sink = 0;
    uint64_t consumed = 0;
    size_t offset = 0;

    base_init(&br);
    base_feed(&br, ring, CHUNK_BYTES < ring_len ? CHUNK_BYTES : ring_len);
    offset = CHUNK_BYTES < ring_len ? CHUNK_BYTES : ring_len;
    while (consumed < target_bits) {
        unsigned n = next_width(wl);
        if (consumed + n > target_bits)
            n = (unsigned)(target_bits - consumed);
        uint64_t value = 0;
        if (!base_read(&br, n, &value)) {
            size_t take = CHUNK_BYTES;
            if (take > ring_len - offset)
                take = ring_len - offset;
            base_feed(&br, ring + offset, take);
            offset += take;
            if (offset == ring_len)
                offset = 0;
            if (!base_read(&br, n, &value))
                break;
        }
        sink += value * (uint64_t)(n + 1u);
        consumed += n;
    }
    return sink;
}

static double gbps(uint64_t bits, double seconds)
{
    return ((double)bits / 1e9) / seconds;
}

int main(void)
{
    uint8_t *ring = malloc(RING_BYTES);
    if (!ring) {
        perror("malloc");
        return 2;
    }
    for (unsigned i = 0; i < RING_BYTES; ++i)
        ring[i] = (uint8_t)rng_next();

    int failures = 0;
    printf("%-12s %12s %12s %8s\n", "workload", "baseline", "strict", "ratio");
    for (workload_t wl = WL_ALIGNED; wl <= WL_SINGLE; ++wl) {
        /*
         * The strict reader always processes the full billion-bit target.
         * The bit-at-a-time baseline is timed on a smaller representative
         * sample and normalized by Gbps, so wall-clock stays bounded while
         * the throughput ratio stays apples-to-apples.
         */
        uint64_t base_bits = TOTAL_BITS / 20u;

        rng_state = 0xdeadbeefcafef00dULL ^ (uint64_t)wl;
        double t0 = now_seconds();
        uint64_t s_strict =
            run_strict(ring, RING_BYTES, wl, TOTAL_BITS);
        double t_strict = now_seconds() - t0;

        rng_state = 0xdeadbeefcafef00dULL ^ (uint64_t)wl;
        t0 = now_seconds();
        uint64_t s_base = run_baseline(ring, RING_BYTES, wl, base_bits);
        double t_base = now_seconds() - t0;

        double g_base = gbps(base_bits, t_base);
        double g_strict = gbps(TOTAL_BITS, t_strict);
        double ratio = g_strict / g_base;
        printf("%-12s %9.3f Gbps %9.3f Gbps %7.2f%%%s\n",
               wl_name(wl), g_base, g_strict, ratio * 100.0,
               ratio < MIN_RATION ? "  <-- BELOW 75%" : "");
        if (ratio < MIN_RATION)
            failures++;
        if (s_base == 0 || s_strict == 0)
            failures++;
    }

    struct rusage ru;
    getrusage(RUSAGE_SELF, &ru);
    long peak_rss_kb = ru.ru_maxrss; /* Linux: kilobytes */
    long peak_rss = peak_rss_kb * 1024L;
    printf("peak RSS: %.2f MiB (limit 64 MiB)\n",
           (double)peak_rss / (1024.0 * 1024.0));
    if (peak_rss > RSS_LIMIT) {
        printf("memory limit exceeded\n");
        failures++;
    }

    free(ring);
    if (failures) {
        printf("bench: %d requirement(s) not met\n", failures);
        return 1;
    }
    printf("bench: throughput >= 75%% baseline and RSS <= 64 MiB\n");
    return 0;
}
