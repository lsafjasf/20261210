#define _POSIX_C_SOURCE 199309L

#include <stdio.h>
#include <string.h>
#include <time.h>

#include "bp_build.h"
#include "bp_proto.h"

#define ITERATIONS 3000000u
#define TYPICAL_PAYLOAD 256u

static double now_sec(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (double)ts.tv_sec + (double)ts.tv_nsec / 1000000000.0;
}

static double gbps(size_t frame_len, unsigned iters, double secs)
{
    double bytes = (double)frame_len * (double)iters;
    return secs > 0.0 ? bytes / secs / (1024.0 * 1024.0 * 1024.0) : 0.0;
}

static unsigned run_pair(const uint8_t *frame, size_t frame_len,
                         const char *label, volatile uint32_t *sink)
{
    bp_packet_t pkt;
    double t0 = now_sec();
    for (unsigned i = 0; i < ITERATIONS; ++i) {
        *sink += (uint32_t)bp_parse_legacy(frame, frame_len, &pkt);
        *sink += pkt.scan_sum;
    }
    double legacy_secs = now_sec() - t0;

    t0 = now_sec();
    for (unsigned i = 0; i < ITERATIONS; ++i) {
        *sink += (uint32_t)bp_parse_strict(frame, frame_len, &pkt);
        *sink += pkt.scan_sum;
    }
    double strict_secs = now_sec() - t0;

    double retain = legacy_secs / strict_secs;
    printf("[%s] frame_len=%zu legacy_ns=%.2f strict_ns=%.2f "
           "legacy_gbps=%.3f strict_gbps=%.3f retain=%.1f%%\n", label,
           frame_len, legacy_secs * 1e9 / ITERATIONS,
           strict_secs * 1e9 / ITERATIONS,
           gbps(frame_len, ITERATIONS, legacy_secs),
           gbps(frame_len, ITERATIONS, strict_secs), retain * 100.0);
    return retain >= 0.85 ? 0u : 1u;
}

static double run_error_path(const uint8_t *bad, const uint8_t *good,
                             size_t frame_len, volatile uint32_t *sink)
{
    bp_packet_t pkt;
    double t0 = now_sec();
    for (unsigned i = 0; i < ITERATIONS; ++i) {
        *sink += (uint32_t)bp_parse_strict(good, frame_len, &pkt);
    }
    double good_secs = now_sec() - t0;

    t0 = now_sec();
    for (unsigned i = 0; i < ITERATIONS; ++i) {
        *sink += (uint32_t)bp_parse_strict(bad, frame_len, &pkt);
    }
    double error_secs = now_sec() - t0;
    double penalty = error_secs / good_secs - 1.0;
    printf("strict_error_path_penalty=%.1f%% (budget +20%%)\n",
           penalty * 100.0);
    return penalty;
}
int main(void)
{
    volatile uint32_t sink = 0;
    static uint8_t payload[BP_MAX_PAYLOAD];
    uint8_t frame[BP_MAX_PACKET];
    for (size_t i = 0; i < sizeof(payload); ++i) {
        payload[i] = (uint8_t)i;
    }

    const size_t sweep[] = { 72u, 128u, TYPICAL_PAYLOAD, 480u, 1024u };
    unsigned failures = 0u;
    size_t typical_len = 0;
    for (size_t k = 0; k < sizeof(sweep) / sizeof(sweep[0]); ++k) {
        size_t payload_len = sweep[k];
        size_t frame_len = bp_build_packet(frame, sizeof(frame), BP_VERSION,
                                           BP_FLAG_CRC, payload,
                                           (uint32_t)payload_len);
        char label[32];
        snprintf(label, sizeof(label), "payload%zu", payload_len);
        unsigned failed = run_pair(frame, frame_len, label, &sink);
        if (payload_len == TYPICAL_PAYLOAD) {
            typical_len = frame_len;
            failures += failed;
        }
    }

    uint8_t bad[BP_MAX_PACKET];
    memcpy(bad, frame, typical_len);
    bad[BP_HEADER_SIZE] ^= 0xFFu;
    run_error_path(bad, frame, typical_len, &sink);
    printf("iters=%u sink=%u\n", ITERATIONS, (unsigned)sink);

    if (failures != 0u) {
        printf("BENCH_FAIL: %u-byte typical frame below 85%% baseline\n",
               (unsigned)TYPICAL_PAYLOAD);
        return 1;
    }
    puts("BENCH_OK");
    return 0;
}
