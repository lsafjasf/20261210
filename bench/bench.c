#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#include "unpacker.h"

#define BENCH_FRAMES 200000u
#define PAYLOAD_AVG 256u

static uint64_t now_ns(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000000ull + (uint64_t)ts.tv_nsec;
}

static uint32_t rng_state = 0x9e3779b9u;
static uint32_t xr(void) {
    rng_state ^= rng_state << 13;
    rng_state ^= rng_state >> 17;
    rng_state ^= rng_state << 5;
    return rng_state;
}

static size_t build_stream(uint8_t *buf, size_t cap) {
    size_t pos = 0;
    for (uint32_t i = 0; i < BENCH_FRAMES; ++i) {
        uint16_t n = (uint16_t)(xr() % PAYLOAD_AVG);
        size_t fl = UNP_HEADER_LEN + n + UNP_CRC_LEN;
        if (pos + fl > cap) {
            break;
        }
        uint8_t *p = buf + pos;
        p[0] = UNP_MAGIC_LO;
        p[1] = UNP_MAGIC_HI;
        p[2] = (uint8_t)(n & 0xFFu);
        p[3] = (uint8_t)(n >> 8);
        for (uint16_t k = 0; k < n; ++k) {
            p[UNP_HEADER_LEN + k] = (uint8_t)xr();
        }
        uint32_t crc = unp_crc32(p, UNP_HEADER_LEN + n);
        p[UNP_HEADER_LEN + n] = (uint8_t)(crc & 0xFFu);
        p[UNP_HEADER_LEN + n + 1u] = (uint8_t)((crc >> 8) & 0xFFu);
        p[UNP_HEADER_LEN + n + 2u] = (uint8_t)((crc >> 16) & 0xFFu);
        p[UNP_HEADER_LEN + n + 3u] = (uint8_t)((crc >> 24) & 0xFFu);
        pos += fl;
    }
    return pos;
}

static uint64_t baseline_scan(const uint8_t *buf, size_t len) {
    uint64_t sink = 0;
    size_t i = 0;
    while (i + UNP_HEADER_LEN <= len) {
        if (buf[i] != UNP_MAGIC_LO || buf[i + 1u] != UNP_MAGIC_HI) {
            sink += buf[++i];
            continue;
        }
        uint16_t n = (uint16_t)(buf[i + 2u] | (buf[i + 3u] << 8));
        size_t fl = UNP_HEADER_LEN + n + UNP_CRC_LEN;
        if (i + fl > len) {
            break;
        }
        for (size_t k = 0; k < n; ++k) {
            sink += buf[i + UNP_HEADER_LEN + k];
        }
        i += fl;
    }
    return sink;
}

int main(void) {
    size_t cap = (size_t)BENCH_FRAMES *
                 (UNP_HEADER_LEN + PAYLOAD_AVG + UNP_CRC_LEN);
    uint8_t *stream = (uint8_t *)malloc(cap);
    size_t len = build_stream(stream, cap);

    const int warmup = 3;
    const int rounds = 12;
    double best_base = 1e30;
    double best_crc = 1e30;
    double sum_ratio = 0.0;
    double worst_ratio = 1e30;
    uint32_t ok = 0;
    uint64_t base_sink = 0;
    uint64_t crc_sink = 0;

    for (int round = 0; round < warmup + rounds; ++round) {
        int measuring = round >= warmup;
        uint64_t t0 = now_ns();
        base_sink ^= baseline_scan(stream, len);
        uint64_t t1 = now_ns();

        unpacker_t u;
        unpacker_init(&u, 0);
        unpacker_feed(&u, stream, len);
        uint32_t round_ok = 0;
        uint64_t t2 = now_ns();
        for (;;) {
            const uint8_t *view = NULL;
            size_t ol = 0;
            uint64_t off = 0;
            int rc = unpacker_next_view(&u, &view, &ol, &off);
            if (rc == UNP_NEED_MORE) {
                break;
            }
            if (rc == UNP_OK) {
                ++round_ok;
                size_t k = 0;
                for (; k + sizeof(uint64_t) <= ol;
                     k += sizeof(uint64_t)) {
                    uint64_t word;
                    memcpy(&word, view + k, sizeof(word));
                    crc_sink += word;
                }
                for (; k < ol; ++k) {
                    crc_sink += view[k];
                }
            }
        }
        uint64_t t3 = now_ns();
        unpacker_free(&u);
        ok = round_ok;

        double base_ms = (double)(t1 - t0) / 1e6;
        double crc_ms = (double)(t3 - t2) / 1e6;
        if (measuring) {
            if (base_ms < best_base) {
                best_base = base_ms;
            }
            if (crc_ms < best_crc) {
                best_crc = crc_ms;
            }
            double ratio = base_ms / crc_ms * 100.0;
            sum_ratio += ratio;
            if (ratio < worst_ratio) {
                worst_ratio = ratio;
            }
        }
    }

    double base_mbps = (double)len / best_base / 1000.0;
    double crc_mbps = (double)len / best_crc / 1000.0;
    double base_gbps = base_mbps / 1000.0;
    double crc_gbps = crc_mbps / 1000.0;
    double overhead = (best_crc - best_base) / best_base * 100.0;
    double best_ratio = base_mbps / crc_mbps * 100.0;
    double avg_ratio = sum_ratio / rounds;
    double success = (double)ok / BENCH_FRAMES * 100.0;

    printf("stream=%zu bytes over %u frames, %d warmup + %d measured "
           "rounds (best-of)\n",
           len, BENCH_FRAMES, warmup, rounds);
    printf("baseline: %.2f ms  %.2f GB/s (%.0f MB/s)\n", best_base,
           base_gbps, base_mbps);
    printf("full crc: %.2f ms  %.2f GB/s (%.0f MB/s)  (decoded %u)\n",
           best_crc, crc_gbps, crc_mbps, ok);
    printf("check overhead: %.2f%%   throughput ratio: %.1f%% of baseline\n",
           overhead, best_ratio);
    printf("ratio avg=%.1f%%  worst=%.1f%%  success=%.4f%%\n", avg_ratio,
           worst_ratio, success);

    free(stream);
    if (base_sink == 0xdeadbeefull || crc_sink == 0xdeadbeefull) {
        puts("");
    }
    return ok == BENCH_FRAMES ? 0 : 1;
}
