#include "float_codec.h"

#include <string.h>

#define FC_HEADER_SIZE 16u
#define FC_TAG_SIZE 4u
#define FC_VERSION 1u
#define FC_FLAG_NATIVE 0x1u

/* ------------------------------------------------------------------------- */
/* Host endianness, used by the native baseline header flag only.            */
/* ------------------------------------------------------------------------- */

#if !defined(__BYTE_ORDER__) || !defined(__ORDER_BIG_ENDIAN__)
static int fc_host_big_endian(void) {
    const uint16_t probe = 0x0102u;
    return ((const unsigned char *)&probe)[0] == 0x01u;
}
#define FC_HOST_BIG_ENDIAN fc_host_big_endian()
#else
#define FC_HOST_BIG_ENDIAN (__BYTE_ORDER__ == __ORDER_BIG_ENDIAN__)
#endif

/* Explicit little-endian load/store keeps the wire format free of padding. */
static void fc_store_le16(unsigned char *p, uint16_t v) {
    p[0] = (unsigned char)(v & 0xffu);
    p[1] = (unsigned char)((v >> 8) & 0xffu);
}

static void fc_store_le32(unsigned char *p, uint32_t v) {
    p[0] = (unsigned char)(v & 0xffu);
    p[1] = (unsigned char)((v >> 8) & 0xffu);
    p[2] = (unsigned char)((v >> 16) & 0xffu);
    p[3] = (unsigned char)((v >> 24) & 0xffu);
}

static void fc_store_le64(unsigned char *p, uint64_t v) {
    for (int i = 0; i < 8; ++i)
        p[i] = (unsigned char)((v >> (i * 8)) & 0xffu);
}

static uint16_t fc_load_le16(const unsigned char *p) {
    return (uint16_t)(p[0] | ((uint16_t)p[1] << 8));
}

static uint32_t fc_load_le32(const unsigned char *p) {
    return (uint32_t)p[0] | ((uint32_t)p[1] << 8) |
           ((uint32_t)p[2] << 16) | ((uint32_t)p[3] << 24);
}

static uint64_t fc_load_le64(const unsigned char *p) {
    uint64_t v = 0;
    for (int i = 0; i < 8; ++i)
        v |= (uint64_t)p[i] << (i * 8);
    return v;
}

/* ------------------------------------------------------------------------- */
/* CRC-16/CCITT-FALSE over the payload bit pattern                           */
/* ------------------------------------------------------------------------- */

/* ------------------------------------------------------------------------- */
/* Integrity checksum                                                        */
/*                                                                           */
/* A 16-bit checksum (low 16 bits of a CRC-32) spans the tag's class/sign    */
/* prefix followed by the payload bit pattern, so any tag or payload bit     */
/* flip invalidates the frame. Hardware CRC instructions are used when       */
/* available, with a portable scalar fallback otherwise.                     */
/* ------------------------------------------------------------------------- */

#if defined(__x86_64__) || defined(__i386__)
#include <nmmintrin.h>
#define FC_HAVE_HW_CRC32 1
#elif defined(__aarch64__) && defined(__ARM_FEATURE_CRC32)
#include <arm_acle.h>
#define FC_HAVE_HW_CRC32 1
#endif

#if defined(FC_HAVE_HW_CRC32)
static inline uint32_t fc_crc32_u32(uint32_t crc, uint32_t v) {
#if defined(__x86_64__) || defined(__i386__)
    return _mm_crc32_u32(crc, v);
#else
    return __crc32w(crc, v);
#endif
}

static inline uint32_t fc_crc32_u64(uint32_t crc, uint64_t v) {
#if defined(__x86_64__)
    return (uint32_t)_mm_crc32_u64(crc, v);
#else
    return __crc32d(crc, v);
#endif
}
#else
/* Portable CRC-32/ISO-HDLC scalar implementation (polynomial 0xEDB88320). */
static uint32_t fc_crc32_table[256];
static int fc_crc32_ready = 0;

static void fc_crc32_init(void) {
    for (uint32_t i = 0; i < 256u; ++i) {
        uint32_t c = i;
        for (int k = 0; k < 8; ++k)
            c = (c & 1u) ? (0xedb88320u ^ (c >> 1)) : (c >> 1);
        fc_crc32_table[i] = c;
    }
    fc_crc32_ready = 1;
}

static inline uint32_t fc_crc32_u32(uint32_t crc, uint32_t v) {
    if (!fc_crc32_ready)
        fc_crc32_init();
    crc = ~crc;
    for (int b = 0; b < 4; ++b)
        crc = fc_crc32_table[(crc ^ ((v >> (b * 8)) & 0xffu)) & 0xffu] ^
              (crc >> 8);
    return ~crc;
}

static inline uint32_t fc_crc32_u64(uint32_t crc, uint64_t v) {
    if (!fc_crc32_ready)
        fc_crc32_init();
    crc = ~crc;
    for (int b = 0; b < 8; ++b)
        crc = fc_crc32_table[(crc ^ ((v >> (b * 8)) & 0xffu)) & 0xffu] ^
              (crc >> 8);
    return ~crc;
}
#endif

/*
 * Single-instruction checksum. The class/sign prefix is folded into the
 * payload's otherwise-unused top bits so each value needs only one CRC
 * instruction while still covering both the tag prefix and the full bit
 * pattern. The low 16 bits of the CRC-32 are stored in the tag.
 */
static inline uint16_t fc_cksum_u32(uint16_t prefix, uint32_t bits) {
    return (uint16_t)fc_crc32_u32(0u, bits ^ ((uint32_t)prefix << 16));
}

static inline uint16_t fc_cksum_u64(uint16_t prefix, uint64_t bits) {
    return (uint16_t)fc_crc32_u64(0u, bits ^ (uint64_t)prefix);
}

/* ------------------------------------------------------------------------- */
/* Classification (bit pattern only, no floating-point operations)           */
/*                                                                           */
/* IEEE-754 binary32: 1 sign | 8 exponent bits | 23 mantissa bits           */
/* IEEE-754 binary64: 1 sign | 11 exponent bits | 52 mantissa bits          */
/* ------------------------------------------------------------------------- */

fc_class_t fc_classify_f32_bits(uint32_t bits) {
    uint32_t exponent = (bits >> 23) & 0xffu;
    uint32_t mantissa = bits & 0x007fffffu;
    /*
     * Normal finite values dominate real workloads, so test that case first
     * with a single highly predictable branch; the five special categories
     * only take the slow path.
     */
    if (exponent != 0u && exponent != 0xffu)
        return FC_CLASS_NORMAL;
    if (exponent == 0u)
        return mantissa == 0u ? FC_CLASS_ZERO : FC_CLASS_SUBNORMAL;
    if (mantissa == 0u)
        return FC_CLASS_INF;
    /* IEEE-754-2008: the most significant mantissa bit marks a quiet NaN. */
    return (mantissa & 0x00400000u) ? FC_CLASS_QNAN : FC_CLASS_SNAN;
}

fc_class_t fc_classify_f64_bits(uint64_t bits) {
    uint64_t exponent = (bits >> 52) & UINT64_C(0x7ff);
    uint64_t mantissa = bits & UINT64_C(0x000fffffffffffff);
    if (exponent != 0u && exponent != UINT64_C(0x7ff))
        return FC_CLASS_NORMAL;
    if (exponent == 0u)
        return mantissa == 0u ? FC_CLASS_ZERO : FC_CLASS_SUBNORMAL;
    if (mantissa == 0u)
        return FC_CLASS_INF;
    return (mantissa & UINT64_C(0x0008000000000000))
               ? FC_CLASS_QNAN
               : FC_CLASS_SNAN;
}

/*
 * Tag layout (32 bits, stored little-endian):
 *   bits  0..2  class (fc_class_t)
 *   bit      3  sign bit copied from the value
 *   bits  4..7  reserved, zero
 *   bits 8..23  low 16 bits of CRC-32 over class/sign prefix + payload
 *   bits 24..31 magic nibbles (0xF, 0xC) framing check
 */
#define FC_TAG_CLASS_MASK 0x7u
#define FC_TAG_SIGN_BIT   0x8u
#define FC_TAG_CRC_SHIFT  8
#define FC_TAG_CRC_MASK   0xffffu
#define FC_TAG_MAGIC      0xfc000000u
#define FC_TAG_MAGIC_MASK 0xff000000u
#define FC_TAG_RESERVED_MASK 0xf0u

static int fc_tag_magic_ok(uint32_t tag) {
    return (tag & FC_TAG_MAGIC_MASK) == FC_TAG_MAGIC;
}

static fc_class_t fc_tag_class(uint32_t tag) {
    return (fc_class_t)(tag & FC_TAG_CLASS_MASK);
}

static int fc_tag_sign(uint32_t tag) {
    return (tag & FC_TAG_SIGN_BIT) != 0;
}

static uint16_t fc_tag_crc(uint32_t tag) {
    return (uint16_t)((tag >> FC_TAG_CRC_SHIFT) & FC_TAG_CRC_MASK);
}

static int fc_tag_framing_ok(uint32_t tag) {
    return fc_tag_magic_ok(tag) &&
           (tag & FC_TAG_RESERVED_MASK) == 0u &&
           fc_tag_class(tag) <= FC_CLASS_SNAN;
}

static inline uint16_t fc_tag_prefix(fc_class_t cls, int sign) {
    return (uint16_t)((sign ? FC_TAG_SIGN_BIT : 0u) | (uint16_t)cls);
}

size_t fc_value_width(fc_dtype_t dtype) {
    return dtype == FC_F32 ? sizeof(uint32_t)
                           : dtype == FC_F64 ? sizeof(uint64_t) : 0u;
}

size_t fc_encoded_size(fc_dtype_t dtype, size_t count) {
    size_t width = fc_value_width(dtype);
    if (width == 0u)
        return 0u;
    size_t per = FC_TAG_SIZE + width;
    if (count > (SIZE_MAX - FC_HEADER_SIZE) / per)
        return SIZE_MAX;
    return FC_HEADER_SIZE + count * per;
}

/*
 * Whole-chunk planar encoders. Keeping each (dtype, endianness) combination
 * in its own noinline function gives the optimizer a small, single-purpose
 * register allocation scope and prevents the four paths from bloating one
 * another's hot loops.
 */
static void fc_encode_f64_le(uint32_t *tagp, uint64_t *payp,
                                   const uint64_t *src, size_t n) {
    memcpy(payp, src, n * sizeof(uint64_t));
    for (size_t j = 0; j < n; ++j) {
        uint64_t bits = src[j];
        unsigned e = (unsigned)((bits >> 52) & 0x7ffu);
        uint64_t m = bits & ((1ULL << 52) - 1ULL);
        unsigned c;
        if (!e)
            c = m ? 2u : 1u;
        else if (e != 0x7ffu)
            c = 0u;
        else if (!m)
            c = 3u;
        else
            c = (bits & (1ULL << 51)) ? 4u : 5u;
        unsigned sg = (unsigned)((bits >> 63) & 1u);
        uint16_t pfx = (uint16_t)(c | (sg << 3));
        tagp[j] = 0xfc000000u |
                  ((uint16_t)fc_crc32_u64(0u, bits ^ (uint64_t)pfx) << 8) |
                  (sg << 3) | c;
    }
}

static void fc_encode_f32_le(uint32_t *tagp, uint32_t *payp,
                                   const uint32_t *src, size_t n) {
    memcpy(payp, src, n * sizeof(uint32_t));
    for (size_t j = 0; j < n; ++j) {
        uint32_t bits = src[j];
        unsigned e = (bits >> 23) & 0xffu;
        unsigned m = bits & 0x7fffffu;
        unsigned c;
        if (!e)
            c = m ? 2u : 1u;
        else if (e != 0xffu)
            c = 0u;
        else if (!m)
            c = 3u;
        else
            c = (bits & 0x400000u) ? 4u : 5u;
        unsigned sg = (bits >> 31) & 1u;
        uint16_t pfx = (uint16_t)(c | (sg << 3));
        tagp[j] = 0xfc000000u |
                  ((uint16_t)fc_crc32_u32(
                       0u, bits ^ ((uint32_t)pfx << 16))
                   << 8) |
                  (sg << 3) | c;
    }
}

static void fc_encode_f64_be(unsigned char *cur, size_t m,
                                   const uint64_t *src, size_t off) {
    for (size_t j = 0; j < m; ++j) {
        uint64_t bits = src[off + j];
        fc_store_le64(cur + m * FC_TAG_SIZE + j * sizeof(uint64_t), bits);
        unsigned e = (unsigned)((bits >> 52) & 0x7ffu);
        uint64_t mm = bits & ((1ULL << 52) - 1ULL);
        unsigned c;
        if (!e)
            c = mm ? 2u : 1u;
        else if (e != 0x7ffu)
            c = 0u;
        else if (!mm)
            c = 3u;
        else
            c = (bits & (1ULL << 51)) ? 4u : 5u;
        unsigned sg = (unsigned)((bits >> 63) & 1u);
        uint16_t pfx = (uint16_t)(c | (sg << 3));
        uint32_t tag = 0xfc000000u |
                       ((uint16_t)fc_crc32_u64(0u, bits ^ (uint64_t)pfx)
                        << 8) |
                       (sg << 3) | c;
        fc_store_le32(cur + j * FC_TAG_SIZE, tag);
    }
}

static void fc_encode_f32_be(unsigned char *cur, size_t m,
                                   const uint32_t *src, size_t off) {
    for (size_t j = 0; j < m; ++j) {
        uint32_t bits = src[off + j];
        fc_store_le32(cur + m * FC_TAG_SIZE + j * sizeof(uint32_t), bits);
        unsigned e = (bits >> 23) & 0xffu;
        unsigned mm = bits & 0x7fffffu;
        unsigned c;
        if (!e)
            c = mm ? 2u : 1u;
        else if (e != 0xffu)
            c = 0u;
        else if (!mm)
            c = 3u;
        else
            c = (bits & 0x400000u) ? 4u : 5u;
        unsigned sg = (bits >> 31) & 1u;
        uint16_t pfx = (uint16_t)(c | (sg << 3));
        uint32_t tag = 0xfc000000u |
                       ((uint16_t)fc_crc32_u32(
                            0u, bits ^ ((uint32_t)pfx << 16))
                        << 8) |
                       (sg << 3) | c;
        fc_store_le32(cur + j * FC_TAG_SIZE, tag);
    }
}

/* ------------------------------------------------------------------------- */
/* Stream header                                                             */
/*                                                                           */
/* off  size  field                                                          */
/* 0    4     magic FC01 (little-endian u32)                                 */
/* 4    4     version (u16) | flags (u16)                                    */
/* 8    4     dtype (u32)                                                    */
/* 12   4     value count (u32)                                              */
/* ------------------------------------------------------------------------- */

static void fc_write_header(unsigned char *p, fc_dtype_t dtype, size_t count,
                            unsigned int flags) {
    fc_store_le32(p, FC_MAGIC);
    fc_store_le16(p + 4, (uint16_t)FC_VERSION);
    fc_store_le16(p + 6, (uint16_t)flags);
    fc_store_le32(p + 8, (uint32_t)dtype);
    fc_store_le32(p + 12, (uint32_t)count);
}

typedef struct fc_header {
    uint16_t version;
    uint16_t flags;
    uint32_t dtype;
    uint32_t count;
} fc_header_t;

static fc_status_t fc_read_header(const unsigned char *p, size_t size,
                                  fc_header_t *out) {
    if (size < FC_HEADER_SIZE)
        return FC_ERR_TRUNCATED;
    if (fc_load_le32(p) != FC_MAGIC)
        return FC_ERR_MAGIC;
    out->version = fc_load_le16(p + 4);
    out->flags = fc_load_le16(p + 6);
    out->dtype = fc_load_le32(p + 8);
    out->count = fc_load_le32(p + 12);
    if (out->version != FC_VERSION)
        return FC_ERR_VERSION;
    if (out->dtype != (uint32_t)FC_F32 && out->dtype != (uint32_t)FC_F64)
        return FC_ERR_DTYPE;
    return FC_OK;
}

static int fc_batch_over_limit(size_t bytes) {
    return bytes > FC_MAX_BATCH_BYTES;
}

/* ------------------------------------------------------------------------- */
/* Portable (canonical little-endian, per-value tag) encode/decode           */
/* ------------------------------------------------------------------------- */

fc_status_t fc_encode(fc_dtype_t dtype, const void *src, size_t count,
                      void *dst, size_t dst_size) {
    size_t width = fc_value_width(dtype);
    if (width == 0u || (src == NULL && count != 0u) || dst == NULL)
        return FC_ERR_ARG;
    if (count > UINT32_MAX || fc_batch_over_limit(count * width))
        return FC_ERR_LIMIT;
    size_t total = fc_encoded_size(dtype, count);
    if (total == SIZE_MAX || fc_batch_over_limit(total) || dst_size < total)
        return dst_size < total ? FC_ERR_TRUNCATED : FC_ERR_LIMIT;

    unsigned char *out = (unsigned char *)dst;
    fc_write_header(out, dtype, count, 0u);
    unsigned char *cur = out + FC_HEADER_SIZE;

    if (dtype == FC_F32) {
        const uint32_t *src32 = (const uint32_t *)src;
        if (FC_HOST_IS_LE) {
            uint32_t *tagp = (uint32_t *)cur;
            uint32_t *payp = (uint32_t *)(cur + count * FC_TAG_SIZE);
            fc_encode_f32_le(tagp, payp, src32, count);
        } else {
            fc_encode_f32_be(cur, count, src32, 0);
        }
    } else {
        const uint64_t *src64 = (const uint64_t *)src;
        if (FC_HOST_IS_LE) {
            uint32_t *tagp = (uint32_t *)cur;
            uint64_t *payp = (uint64_t *)(cur + count * FC_TAG_SIZE);
            fc_encode_f64_le(tagp, payp, src64, count);
        } else {
            fc_encode_f64_be(cur, count, src64, 0);
        }
    }
    return FC_OK;
}

static fc_status_t fc_decode_core(const void *src, size_t src_size,
                                  void *dst, size_t dst_count,
                                  fc_dtype_t *dtype_out, size_t *count_out) {
    if (src == NULL)
        return FC_ERR_ARG;
    const unsigned char *in = (const unsigned char *)src;
    fc_header_t hdr;
    fc_status_t st = fc_read_header(in, src_size, &hdr);
    if (st != FC_OK)
        return st;

    fc_dtype_t dtype = (fc_dtype_t)hdr.dtype;
    size_t width = fc_value_width(dtype);
    size_t per = FC_TAG_SIZE + width;
    size_t count = hdr.count;
    if (count > (SIZE_MAX - FC_HEADER_SIZE) / per)
        return FC_ERR_TRUNCATED;
    size_t total = FC_HEADER_SIZE + count * per;
    if (src_size < total)
        return FC_ERR_TRUNCATED;
    if (dst != NULL && dst_count < count)
        return FC_ERR_TRUNCATED;

    const unsigned char *cur = in + FC_HEADER_SIZE;
    unsigned char *out = (unsigned char *)dst;
    const unsigned char *tagbase = cur;
    const unsigned char *paybase = cur + count * FC_TAG_SIZE;

    if (dtype == FC_F32) {
        uint32_t *out32 = (uint32_t *)out;
        if (FC_HOST_IS_LE && out != NULL)
            memcpy(out32, paybase, count * sizeof(uint32_t));
        for (size_t j = 0; j < count; ++j) {
            uint32_t tag = fc_load_le32(tagbase + j * FC_TAG_SIZE);
            uint32_t bits = (FC_HOST_IS_LE && out != NULL)
                                ? out32[j]
                                : fc_load_le32(paybase +
                                               j * sizeof(uint32_t));
            uint16_t pfx =
                fc_tag_prefix(fc_tag_class(tag), fc_tag_sign(tag));
            if (!fc_tag_framing_ok(tag) ||
                fc_cksum_u32(pfx, bits) != fc_tag_crc(tag) ||
                fc_classify_f32_bits(bits) != fc_tag_class(tag) ||
                ((bits >> 31) != 0u) != fc_tag_sign(tag))
                return FC_ERR_TAG;
            if (!FC_HOST_IS_LE && out != NULL)
                out32[j] = bits;
        }
    } else {
        uint64_t *out64 = (uint64_t *)out;
        if (FC_HOST_IS_LE && out != NULL)
            memcpy(out64, paybase, count * sizeof(uint64_t));
        for (size_t j = 0; j < count; ++j) {
            uint32_t tag = fc_load_le32(tagbase + j * FC_TAG_SIZE);
            uint64_t bits = (FC_HOST_IS_LE && out != NULL)
                                ? out64[j]
                                : fc_load_le64(paybase +
                                               j * sizeof(uint64_t));
            uint16_t pfx =
                fc_tag_prefix(fc_tag_class(tag), fc_tag_sign(tag));
            if (!fc_tag_framing_ok(tag) ||
                fc_cksum_u64(pfx, bits) != fc_tag_crc(tag) ||
                fc_classify_f64_bits(bits) != fc_tag_class(tag) ||
                ((bits >> 63) != 0u) != fc_tag_sign(tag))
                return FC_ERR_TAG;
            if (!FC_HOST_IS_LE && out != NULL)
                out64[j] = bits;
        }
    }

    if (dtype_out != NULL)
        *dtype_out = dtype;
    if (count_out != NULL)
        *count_out = count;
    return FC_OK;
}

fc_status_t fc_decode(const void *src, size_t src_size,
                      void *dst, size_t dst_count,
                      fc_dtype_t *dtype_out, size_t *count_out) {
    if (dst == NULL)
        return FC_ERR_ARG;
    return fc_decode_core(src, src_size, dst, dst_count, dtype_out, count_out);
}

fc_status_t fc_validate(const void *src, size_t src_size) {
    return fc_decode_core(src, src_size, NULL, SIZE_MAX, NULL, NULL);
}

/* ------------------------------------------------------------------------- */
/* Native baseline (host-endian raw bit patterns, header only)               */
/* ------------------------------------------------------------------------- */

#define FC_FLAG_HOST_BIG_ENDIAN 0x2u

fc_status_t fc_encode_native(fc_dtype_t dtype, const void *src, size_t count,
                             void *dst, size_t dst_size) {
    size_t width = fc_value_width(dtype);
    if (width == 0u || (src == NULL && count != 0u) || dst == NULL)
        return FC_ERR_ARG;
    if (count > UINT32_MAX || fc_batch_over_limit(count * width))
        return FC_ERR_LIMIT;
    if (count > (SIZE_MAX - FC_HEADER_SIZE) / width)
        return FC_ERR_LIMIT;
    size_t total = FC_HEADER_SIZE + count * width;
    if (fc_batch_over_limit(total) || dst_size < total)
        return dst_size < total ? FC_ERR_TRUNCATED : FC_ERR_LIMIT;

    unsigned int flags = FC_FLAG_NATIVE |
                         (FC_HOST_BIG_ENDIAN ? FC_FLAG_HOST_BIG_ENDIAN : 0u);
    unsigned char *out = (unsigned char *)dst;
    fc_write_header(out, dtype, count, flags);
    memcpy(out + FC_HEADER_SIZE, src, count * width);
    return FC_OK;
}

fc_status_t fc_decode_native(const void *src, size_t src_size,
                             void *dst, size_t dst_count,
                             fc_dtype_t *dtype_out, size_t *count_out) {
    if (src == NULL || dst == NULL)
        return FC_ERR_ARG;
    const unsigned char *in = (const unsigned char *)src;
    fc_header_t hdr;
    fc_status_t st = fc_read_header(in, src_size, &hdr);
    if (st != FC_OK)
        return st;
    if ((hdr.flags & FC_FLAG_NATIVE) == 0u)
        return FC_ERR_ARG;

    unsigned int host_flag =
        FC_HOST_BIG_ENDIAN ? FC_FLAG_HOST_BIG_ENDIAN : 0u;
    if ((hdr.flags & FC_FLAG_HOST_BIG_ENDIAN) != host_flag)
        return FC_ERR_ENDIAN;

    fc_dtype_t dtype = (fc_dtype_t)hdr.dtype;
    size_t width = fc_value_width(dtype);
    size_t count = hdr.count;
    if (count > (SIZE_MAX - FC_HEADER_SIZE) / width)
        return FC_ERR_TRUNCATED;
    size_t total = FC_HEADER_SIZE + count * width;
    if (src_size < total)
        return FC_ERR_TRUNCATED;
    if (dst_count < count)
        return FC_ERR_TRUNCATED;

    memcpy(dst, in + FC_HEADER_SIZE, count * width);
    if (dtype_out != NULL)
        *dtype_out = dtype;
    if (count_out != NULL)
        *count_out = count;
    return FC_OK;
}

/* ------------------------------------------------------------------------- */
/* Diagnostics                                                               */
/* ------------------------------------------------------------------------- */

const char *fc_status_str(fc_status_t status) {
    switch (status) {
    case FC_OK:            return "ok";
    case FC_ERR_ARG:       return "invalid argument";
    case FC_ERR_LIMIT:     return "batch limit exceeded";
    case FC_ERR_MAGIC:     return "bad magic";
    case FC_ERR_VERSION:   return "unsupported version";
    case FC_ERR_TRUNCATED: return "truncated stream or buffer";
    case FC_ERR_TAG:       return "tag or checksum mismatch";
    case FC_ERR_DTYPE:     return "invalid dtype";
    case FC_ERR_ENDIAN:    return "native stream endianness mismatch";
    }
    return "unknown status";
}

const char *fc_class_str(fc_class_t cls) {
    switch (cls) {
    case FC_CLASS_NORMAL:    return "normal";
    case FC_CLASS_ZERO:      return "zero";
    case FC_CLASS_SUBNORMAL: return "subnormal";
    case FC_CLASS_INF:       return "infinity";
    case FC_CLASS_QNAN:      return "qnan";
    case FC_CLASS_SNAN:      return "snan";
    }
    return "unknown class";
}
