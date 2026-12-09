#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "bp_build.h"
#include "bp_proto.h"

#define SAMPLE_COUNT 10000
#define MAX_CAP (BP_MAX_PACKET + 64u)

typedef struct {
    uint64_t state;
} rng_t;

static uint32_t rng_next(rng_t *rng)
{
    uint64_t x = rng->state;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    rng->state = x;
    return (uint32_t)(x >> 16);
}

static uint32_t rng_below(rng_t *rng, uint32_t bound)
{
    return bound == 0u ? 0u : rng_next(rng) % bound;
}

static uint32_t oracle_crc32(const uint8_t *data, size_t len)
{
    uint32_t crc = 0xFFFFFFFFu;
    for (size_t i = 0; i < len; ++i) {
        crc ^= data[i];
        for (int k = 0; k < 8; ++k) {
            uint32_t mask = (uint32_t)(-(int32_t)(crc & 1u));
            crc = (crc >> 1) ^ (0x82F63B78u & mask);
        }
    }
    return ~crc;
}

/* Independent reimplementation of the strict classification rules, written
 * without calling bp_parse_strict, used as the reference oracle. */
static bp_status_t oracle_classify(const uint8_t *buf, size_t len)
{
    if (buf == NULL || len < BP_HEADER_SIZE) {
        return BP_ERR_TRUNCATED;
    }
    uint32_t magic = (uint32_t)buf[0] | ((uint32_t)buf[1] << 8) |
                     ((uint32_t)buf[2] << 16) | ((uint32_t)buf[3] << 24);
    if (magic != BP_MAGIC) {
        return BP_ERR_BAD_MAGIC;
    }
    if (buf[4] != BP_VERSION) {
        return BP_ERR_BAD_VERSION;
    }
    if ((buf[5] & (uint8_t)~BP_KNOWN_FLAG_BITS) != 0u) {
        return BP_ERR_UNKNOWN_FLAGS;
    }
    uint32_t hdr_crc = (uint32_t)buf[12] | ((uint32_t)buf[13] << 8) |
                       ((uint32_t)buf[14] << 16) |
                       ((uint32_t)buf[15] << 24);
    if (oracle_crc32(buf, 12u) != hdr_crc) {
        return BP_ERR_HEADER_CRC;
    }
    uint32_t payload_len = (uint32_t)buf[8] | ((uint32_t)buf[9] << 8) |
                           ((uint32_t)buf[10] << 16) |
                           ((uint32_t)buf[11] << 24);
    if (payload_len > BP_MAX_PAYLOAD ||
        (size_t)BP_HEADER_SIZE + (size_t)payload_len != len) {
        return BP_ERR_LENGTH;
    }
    uint32_t pay_crc = (uint32_t)buf[16] | ((uint32_t)buf[17] << 8) |
                       ((uint32_t)buf[18] << 16) |
                       ((uint32_t)buf[19] << 24);
    const uint8_t *pay = buf + BP_HEADER_SIZE;
    if (oracle_crc32(pay, payload_len) != pay_crc) {
        return BP_ERR_PAYLOAD_CRC;
    }
    size_t off = 0;
    while (off < payload_len) {
        if (payload_len - off < 4u) {
            return BP_ERR_TLV;
        }
        uint16_t vlen = (uint16_t)((uint16_t)pay[off + 2u] |
                                   ((uint16_t)pay[off + 3u] << 8));
        if (vlen > BP_MAX_TLV_VALUE ||
            off + 4u + (size_t)vlen > payload_len) {
            return BP_ERR_TLV;
        }
        off += 4u + (size_t)vlen;
    }
    return BP_OK;
}
static size_t make_valid_frame(uint8_t *frame, rng_t *rng)
{
    uint8_t payload[BP_MAX_PAYLOAD];
    size_t off = 0;
    uint32_t entries = 1u + rng_below(rng, 12u);
    for (uint32_t i = 0; i < entries && off + 4u <= sizeof(payload); ++i) {
        uint16_t vlen = (uint16_t)rng_below(rng, 40u);
        if (off + 4u + vlen > sizeof(payload)) {
            break;
        }
        uint8_t value[64];
        for (uint16_t k = 0; k < vlen; ++k) {
            value[k] = (uint8_t)rng_next(rng);
        }
        off += bp_append_tlv(payload, sizeof(payload), off,
                             (uint16_t)rng_below(rng, 16u), value, vlen);
    }
    uint8_t flags = (uint8_t)rng_below(rng, (uint32_t)BP_KNOWN_FLAG_BITS + 1u);
    flags |= BP_FLAG_CRC;
    return bp_build_packet(frame, MAX_CAP, BP_VERSION, flags, payload,
                           (uint32_t)off);
}

static size_t make_sample(uint8_t *frame, size_t cap, rng_t *rng, int kind)
{
    size_t len = make_valid_frame(frame, rng);

    switch (kind) {
    case 0: /* valid, untouched */
        break;
    case 1: /* truncated anywhere from 0..len-1 */ {
        size_t cut = (size_t)rng_below(rng, (uint32_t)len + 1u);
        len = len > cut ? len - cut : 0u;
        break;
    }
    case 2: /* corrupt magic byte */
        frame[rng_below(rng, 4u)] ^=
            (uint8_t)(1u << rng_below(rng, 8u));
        break;
    case 3: /* wrong version */
        frame[4] = (uint8_t)(BP_VERSION + 1u + rng_below(rng, 250u));
        break;
    case 4: /* unknown flag bit */
        frame[5] |= (uint8_t)(1u << (3u + rng_below(rng, 5u)));
        break;
    case 5: /* corrupt header byte covered by header crc */
        frame[rng_below(rng, 12u)] ^= (uint8_t)(1u << rng_below(rng, 8u));
        break;
    case 6: { /* bogus payload_len envelope */
        uint32_t bogus = (uint32_t)rng_below(rng, 2u * BP_MAX_PAYLOAD);
        if (bogus == (uint32_t)(len - BP_HEADER_SIZE)) {
            bogus += 1u;
        }
        bp_store_le32(frame + 8u, bogus);
        break;
    }
    case 7: /* corrupt payload without refreshing crc */
        if (len > BP_HEADER_SIZE) {
            size_t pos = BP_HEADER_SIZE +
                         rng_below(rng, (uint32_t)(len - BP_HEADER_SIZE));
            frame[pos] ^= (uint8_t)(1u << rng_below(rng, 8u));
        }
        break;
    case 8: { /* malformed TLV header / overshooting value length */
        if (len > BP_HEADER_SIZE + 4u) {
            size_t pos = BP_HEADER_SIZE;
            uint16_t bad = (uint16_t)(BP_MAX_TLV_VALUE + 1u +
                                      rng_below(rng, 1000u));
            bp_store_le16(frame + pos + 2u, bad);
            bp_store_le32(frame + 16u,
                          bp_crc32(frame + BP_HEADER_SIZE,
                                   (uint32_t)(len - BP_HEADER_SIZE)));
        }
        break;
    }
    case 9: { /* append trailing garbage: envelope mismatch */
        if (len + 3u <= cap) {
            frame[len++] = (uint8_t)rng_next(rng);
            frame[len++] = (uint8_t)rng_next(rng);
            frame[len++] = (uint8_t)rng_next(rng);
        }
        break;
    }
    default: { /* random garbage buffer */
        len = rng_below(rng, BP_MAX_PACKET);
        for (size_t i = 0; i < len; ++i) {
            frame[i] = (uint8_t)rng_next(rng);
        }
        break;
    }
    }
    return len;
}

int main(void)
{
    rng_t rng = { .state = 0x123456789ABCDEF0u };
    uint8_t *frame = malloc(MAX_CAP);
    if (frame == NULL) {
        return 3;
    }

    size_t class_hist[BP_ERR_TLV + 1u] = {0};
    unsigned mismatch = 0;
    unsigned legacy_rejects_valid = 0;

    for (unsigned i = 0; i < SAMPLE_COUNT; ++i) {
        int kind = (int)(i % 11u);
        size_t len = make_sample(frame, MAX_CAP, &rng, kind);

        bp_packet_t strict_out;
        bp_packet_t legacy_out;
        bp_status_t got = bp_parse_strict(frame, len, &strict_out);
        bp_status_t legacy = bp_parse_legacy(frame, len, &legacy_out);
        bp_status_t expect = oracle_classify(frame, len);

        if (got != expect) {
            ++mismatch;
            fprintf(stderr,
                    "mismatch sample=%u kind=%d len=%zu got=%s expect=%s\n",
                    i, kind, len, bp_status_name(got),
                    bp_status_name(expect));
        }
        if (kind == 0 && legacy != BP_OK) {
            ++legacy_rejects_valid;
        }
        class_hist[got]++;
    }

    free(frame);

    printf("samples=%d\n", SAMPLE_COUNT);
    for (int c = 0; c <= BP_ERR_TLV; ++c) {
        printf("class %-13s %zu\n", bp_status_name((bp_status_t)c),
               class_hist[c]);
    }
    printf("classification_mismatches=%u\n", mismatch);
    printf("legacy_false_rejects=%u\n", legacy_rejects_valid);

    if (mismatch != 0u || legacy_rejects_valid != 0u) {
        return 1;
    }
    puts("FUZZ_OK");
    return 0;
}
