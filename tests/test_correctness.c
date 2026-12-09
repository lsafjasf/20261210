#include "bitreader.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static int failures;
static int checks;

#define CHECK(cond) do {                                            \
    checks++;                                                       \
    if (!(cond)) {                                                  \
        failures++;                                                 \
        printf("  FAIL %s:%d: %s\n", __FILE_NAME__, __LINE__, #cond); \
    }                                                               \
} while (0)

/* Deterministic xorshift64 so runs are reproducible. */
static uint64_t rng_state = 0x123456789abcdef0ULL;
static uint64_t rng_next(void)
{
    uint64_t x = rng_state;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    rng_state = x;
    return x;
}

/* Independent bit-at-a-time reference, writing into a plain buffer. */
typedef struct ref_reader {
    const uint8_t *data;
    size_t len;
    size_t bit_index;
} ref_reader_t;

static void ref_init(ref_reader_t *r, const uint8_t *data, size_t len)
{
    r->data = data;
    r->len = len;
    r->bit_index = 0;
}

static int ref_read(ref_reader_t *r, unsigned n, uint64_t *out)
{
    if (r->bit_index + n > r->len * 8u)
        return 0;
    uint64_t value = 0;
    for (unsigned i = 0; i < n; ++i) {
        size_t idx = r->bit_index++;
        unsigned bit = (r->data[idx / 8u] >> (7u - (idx % 8u))) & 1u;
        value = (value << 1) | bit;
    }
    *out = value;
    return 1;
}

/* Encode a field MSB-first at bit offset off within buf. */
static void ref_write(uint8_t *buf, size_t off, unsigned n, uint64_t value)
{
    for (unsigned i = 0; i < n; ++i) {
        unsigned bit = (unsigned)((value >> (n - 1u - i)) & 1u);
        size_t idx = off + i;
        if (bit)
            buf[idx / 8u] |= (uint8_t)(1u << (7u - (idx % 8u)));
    }
}

static void test_basic_fields(void)
{
    uint8_t buf[16] = {0};
    bit_reader_t br;
    uint64_t v;

    /*
     * B4=10110100 FF=11111111 00=00000000. MSB-first fields:
     * first 6 bits = 101101 (0x2D); next 8 = low 2 of B4 + high 6 of FF
     * = 00111111 (0x3F); next 2 = low 2 of FF (0x3).
     */
    buf[0] = 0xB4; /* 10110100 */
    buf[1] = 0xFF;
    buf[2] = 0x00;
    br_init(&br);
    br_feed(&br, buf, sizeof(buf));
    CHECK(br_read(&br, 6, &v) == BR_OK && v == 0x2D);
    CHECK(br_read(&br, 8, &v) == BR_OK && v == 0x3F);
    CHECK(br_read(&br, 2, &v) == BR_OK && v == 0x3);
    CHECK(br_bits_consumed(&br) == 16);
}

static void test_all_widths_aligned(void)
{
    /* For each width 1..64 an aligned field must round-trip exactly. */
    uint8_t buf[8];
    bit_reader_t br;

    for (unsigned n = 1; n <= 64; ++n) {
        uint64_t want = rng_next();
        if (n < 64)
            want &= ((1ULL << n) - 1ULL);
        memset(buf, 0, sizeof(buf));
        ref_write(buf, 0, n, want);
        br_init(&br);
        br_feed(&br, buf, sizeof(buf));
        uint64_t got = 0;
        CHECK(br_read(&br, n, &got) == BR_OK);
        CHECK(got == want);
    }
}

static void test_cross_byte_boundaries(void)
{
    /* Every start offset 0..7 x every width 1..40: all cross windows. */
    uint8_t buf[16];
    bit_reader_t br;
    ref_reader_t ref;

    for (unsigned start = 0; start < 8; ++start) {
        for (unsigned n = 1; n <= 40; ++n) {
            memset(buf, 0, sizeof(buf));
            uint64_t want = rng_next();
            if (n < 64)
                want &= ((1ULL << n) - 1ULL);
            ref_write(buf, start, n, want);

            br_init(&br);
            br_feed(&br, buf, sizeof(buf));
            ref_init(&ref, buf, sizeof(buf));
            uint64_t got = 0, expect = 0;
            uint64_t skip_val;
            if (start > 0u) {
                CHECK(br_read(&br, start, &skip_val) == BR_OK);
                ref_read(&ref, start, &expect);
            }
            CHECK(br_read(&br, n, &got) == BR_OK);
            CHECK(ref_read(&ref, n, &expect) == 1);
            CHECK(got == expect && got == want);
            CHECK(br_bits_consumed(&br) == (uint64_t)start + n);
        }
    }
}

static void test_padding_isolation(void)
{
    /*
     * A 4-bit field followed by 4 bits of alignment padding in the same
     * byte. The padding is skipped (never read); flipping any padding bit
     * must not change the field before it nor the field decoded after it.
     */
    uint8_t base[4] = {0xA7, 0x3C, 0x91, 0x5E};
    bit_reader_t br;
    uint64_t head_ref, tail_ref;

    br_init(&br);
    br_feed(&br, base, sizeof(base));
    CHECK(br_read(&br, 4, &head_ref) == BR_OK);
    CHECK(br_skip(&br, 4) == BR_OK);                 /* alignment padding */
    CHECK(br_read(&br, 8, &tail_ref) == BR_OK);

    for (unsigned pad = 0; pad < 4; ++pad) {
        uint8_t buf[4];
        memcpy(buf, base, sizeof(buf));
        buf[0] ^= (uint8_t)(1u << (3u - pad)); /* flip one padding bit */
        br_init(&br);
        br_feed(&br, buf, sizeof(buf));
        uint64_t head, tail;
        CHECK(br_read(&br, 4, &head) == BR_OK);
        CHECK(br_skip(&br, 4) == BR_OK);
        CHECK(br_read(&br, 8, &tail) == BR_OK);
        CHECK(head == head_ref);
        CHECK(tail == tail_ref);
    }

    /*
     * Garbage low nibble of the first byte never leaks into the 4-bit
     * field. The following 8-bit field is unaligned, so derive its value
     * from the independent bit reference rather than assuming alignment.
     */
    for (unsigned variant = 0; variant < 256; ++variant) {
        uint8_t buf[2] = {(uint8_t)variant, 0x66};
        br_init(&br);
        br_feed(&br, buf, sizeof(buf));
        ref_reader_t ref;
        ref_init(&ref, buf, sizeof(buf));
        uint64_t got;
        CHECK(br_read(&br, 4, &got) == BR_OK);
        CHECK(got == (variant >> 4));
        uint64_t expect = 0;
        CHECK(br_read(&br, 8, &got) == BR_OK);
        CHECK(ref_read(&ref, 4, &expect) == 1);
        CHECK(ref_read(&ref, 8, &expect) == 1);
        CHECK(got == expect);
    }
}

static void test_chunk_boundaries(void)
{
    /*
     * Feed the same stream through every possible chunk size (1..64
     * bytes). Fields straddling chunk edges must decode identically to
     * the contiguous reference, and resume after EOF must not lose bits.
     */
    enum { STREAM_BYTES = 512 };
    uint8_t stream[STREAM_BYTES];
    unsigned widths[400];
    uint64_t expected[400];
    size_t field_count = 0;

    for (unsigned i = 0; i < STREAM_BYTES; ++i)
        stream[i] = (uint8_t)rng_next();

    ref_reader_t ref;
    ref_init(&ref, stream, STREAM_BYTES);
    size_t used = 0;
    while (used + 64 <= STREAM_BYTES * 8u && field_count < 400) {
        unsigned n = 1u + (unsigned)(rng_next() % 64u);
        uint64_t value;
        if (!ref_read(&ref, n, &value))
            break;
        widths[field_count] = n;
        expected[field_count] = value;
        field_count++;
        used += n;
    }

    for (size_t chunk = 1; chunk <= 64; ++chunk) {
        bit_reader_t br;
        br_init(&br);
        size_t pos = 0, field = 0;
        while (field < field_count) {
            uint64_t got = 0;
            br_status_t st = br_read(&br, widths[field], &got);
            while (st == BR_ERR_EOF && pos < STREAM_BYTES) {
                size_t take = chunk;
                if (take > STREAM_BYTES - pos)
                    take = STREAM_BYTES - pos;
                br_feed(&br, stream + pos, take);
                pos += take;
                st = br_read(&br, widths[field], &got);
            }
            CHECK(st == BR_OK);
            CHECK(got == expected[field]);
            field++;
        }
        CHECK(field == field_count);
        CHECK(br_bits_consumed(&br) == used);
    }
}

static void test_random_differential(void)
{
    /*
     * Random-width fields over random bytes, decoded in parallel against
     * the independent reference. Any divergence is a field difference; the
     * consumed-bit counters also catch downstream misreads/desync.
     */
    enum { ROUNDS = 20000, STREAM_BYTES = 256 };
    uint8_t stream[STREAM_BYTES];

    for (int round = 0; round < ROUNDS; ++round) {
        for (unsigned i = 0; i < STREAM_BYTES; ++i)
            stream[i] = (uint8_t)rng_next();

        bit_reader_t br;
        ref_reader_t ref;
        br_init(&br);
        br_feed(&br, stream, STREAM_BYTES);
        ref_init(&ref, stream, STREAM_BYTES);

        size_t total = 0;
        while (total + 64 <= STREAM_BYTES * 8u) {
            unsigned n = 1u + (unsigned)(rng_next() % 64u);
            uint64_t got, want = 0;
            br_status_t st = br_read(&br, n, &got);
            int ok = ref_read(&ref, n, &want);
            CHECK(st == BR_OK && ok == 1);
            CHECK(got == want);
            total += n;
        }
        CHECK(br_bits_consumed(&br) == total);
    }
}

static void test_aligned8_path(void)
{
    /*
     * The dedicated aligned-byte entry must match the generic reader on an
     * aligned stream, honour EOF, and stay byte aligned across chunks.
     */
    uint8_t buf[32];
    for (unsigned i = 0; i < sizeof(buf); ++i)
        buf[i] = (uint8_t)(0x40 + i);

    bit_reader_t fast, generic;
    br_init(&fast);
    br_init(&generic);
    br_feed(&fast, buf, sizeof(buf));
    br_feed(&generic, buf, sizeof(buf));

    for (unsigned i = 0; i < sizeof(buf); ++i) {
        uint64_t a, b;
        CHECK(br_read_aligned8(&fast, &a) == BR_OK);
        CHECK(br_read(&generic, 8, &b) == BR_OK);
        CHECK(a == b);
        CHECK(a == (uint64_t)buf[i]);
    }
    CHECK(br_bits_consumed(&fast) == sizeof(buf) * 8u);

    /* EOF once every byte is consumed. */
    uint64_t tail;
    CHECK(br_read_aligned8(&fast, &tail) == BR_ERR_EOF);

    /* Unaligned cursor must fall back to the generic strict path. */
    bit_reader_t unaligned;
    br_init(&unaligned);
    br_feed(&unaligned, buf, sizeof(buf));
    uint64_t first;
    CHECK(br_read(&unaligned, 3, &first) == BR_OK);
    uint64_t via_aligned;
    CHECK(br_read_aligned8(&unaligned, &via_aligned) == BR_OK);
    uint64_t expected;
    br_init(&generic);
    br_feed(&generic, buf, sizeof(buf));
    br_read(&generic, 3, &first);
    CHECK(br_read(&generic, 8, &expected) == BR_OK);
    CHECK(via_aligned == expected);
}

static void test_eof_and_skip(void)
{
    uint8_t buf[3] = {0xDE, 0xAD, 0xBE};
    bit_reader_t br;
    uint64_t v;

    br_init(&br);
    br_feed(&br, buf, sizeof(buf));
    CHECK(br_read(&br, 20, &v) == BR_OK && v == 0xDEADB);
    CHECK(br_skip(&br, 3) == BR_OK);          /* remaining 1 bit */
    CHECK(br_read(&br, 2, &v) == BR_ERR_EOF); /* not enough: untouched */
    CHECK(br_bits_consumed(&br) == 23);

    /* A fresh reader can still read that final single bit on its own. */
    bit_reader_t tail;
    br_init(&tail);
    br_feed(&tail, buf, sizeof(buf));
    CHECK(br_skip(&tail, 23) == BR_OK);
    CHECK(br_read(&tail, 1, &v) == BR_OK);
    CHECK(br_read(&tail, 1, &v) == BR_ERR_EOF);

    /* Width validation. */
    CHECK(br_read(&br, 0, &v) == BR_ERR_WIDTH);
    CHECK(br_read(&br, 65, &v) == BR_ERR_WIDTH);
    CHECK(br_skip(&br, 0) == BR_ERR_WIDTH);

    /* skip and read must consume identical bits. */
    uint8_t a[4], b[4];
    for (unsigned i = 0; i < 4; ++i) {
        a[i] = b[i] = (uint8_t)rng_next();
    }
    bit_reader_t r1, r2;
    br_init(&r1);
    br_init(&r2);
    br_feed(&r1, a, sizeof(a));
    br_feed(&r2, b, sizeof(b));
    uint64_t skipped;
    CHECK(br_read(&r1, 13, &skipped) == BR_OK);
    CHECK(br_skip(&r2, 13) == BR_OK);
    uint64_t x, y;
    CHECK(br_read(&r1, 11, &x) == BR_OK);
    CHECK(br_read(&r2, 11, &y) == BR_OK);
    CHECK(x == y);
}

int main(void)
{
    test_basic_fields();
    test_all_widths_aligned();
    test_cross_byte_boundaries();
    test_padding_isolation();
    test_chunk_boundaries();
    test_random_differential();
    test_aligned8_path();
    test_eof_and_skip();

    printf("correctness: %d checks, %d failures\n", checks, failures);
    return failures ? 1 : 0;
}
