#ifndef FLOAT_CODEC_H
#define FLOAT_CODEC_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/*
 * float_codec: bit-exact, cross-platform transport for IEEE-754 binary32 and
 * binary64 values.
 *
 * Portable ("wire") stream layout
 * --------------------------------
 *   16-byte header, then a single planar body holding:
 *     - a contiguous array of 32-bit per-value tags (classification, sign,
 *       and a 16-bit CRC-32 checksum), one tag per value, then
 *     - a contiguous array of raw IEEE-754 bit patterns in canonical
 *       little-endian byte order, one payload per value.
 *
 *   Keeping all payloads contiguous lets the implementation move them with
 *   one bulk copy instead of per-value scatter stores, while the tag array
 *   is written sequentially. This stays within the four-byte-per-value
 *   overhead budget and keeps throughput close to the native memcpy path.
 *
 * Decoding reconstructs the exact original bit pattern (including NaN
 * payloads and signed zero) and independently re-derives the classification,
 * so the result is identical on every conforming platform regardless of host
 * endianness or the platform's NaN/arithmetic semantics.
 */

#define FC_MAGIC 0x31304346u /* bytes "FC01" when stored little-endian */

/* Maximum total size of any batch buffer (source array or encoded stream). */
#define FC_MAX_BATCH_BYTES (256u * 1024u * 1024u)

/*
 * The wire format is canonical little-endian. FC_WIRE_SWAP is 1 when the
 * host's in-memory integer representation differs from little-endian.
 * Defining FC_FORCE_BIG_ENDIAN forces the swap path for cross-endian tests.
 */
#if defined(FC_FORCE_BIG_ENDIAN)
#define FC_HOST_IS_LE 0
#elif defined(__BYTE_ORDER__) && defined(__ORDER_LITTLE_ENDIAN__)
#define FC_HOST_IS_LE (__BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__)
#else
#define FC_HOST_IS_LE 0
#endif

typedef enum fc_dtype {
    FC_F32 = 32,
    FC_F64 = 64
} fc_dtype_t;

/*
 * Stable, mutually exclusive IEEE-754 categories derived from the bit pattern
 * alone. "special" values are zero/subnormal/inf/qnan/snan; FC_CLASS_NORMAL
 * covers every finite value with a biased exponent in the normal range.
 */
typedef enum fc_class {
    FC_CLASS_NORMAL    = 0,
    FC_CLASS_ZERO      = 1,
    FC_CLASS_SUBNORMAL = 2,
    FC_CLASS_INF       = 3,
    FC_CLASS_QNAN      = 4,
    FC_CLASS_SNAN      = 5
} fc_class_t;

typedef enum fc_status {
    FC_OK            = 0,
    FC_ERR_ARG       = 1, /* NULL pointer or invalid dtype/parameter        */
    FC_ERR_LIMIT     = 2, /* batch would exceed FC_MAX_BATCH_BYTES          */
    FC_ERR_MAGIC     = 3, /* stream header magic does not match             */
    FC_ERR_VERSION   = 4, /* unsupported stream version                     */
    FC_ERR_TRUNCATED = 5, /* output buffer too small / stream truncated     */
    FC_ERR_TAG       = 6, /* per-value tag or payload checksum mismatch     */
    FC_ERR_DTYPE     = 7, /* header dtype is invalid                        */
    FC_ERR_ENDIAN    = 8  /* native stream produced on another endianness   */
} fc_status_t;

/* Wire width of one value's raw bit pattern. */
size_t fc_value_width(fc_dtype_t dtype);

/* Total encoded stream size for count values, including the 16-byte header. */
size_t fc_encoded_size(fc_dtype_t dtype, size_t count);

/* Classification from raw bit patterns; never performs floating-point math. */
fc_class_t fc_classify_f32_bits(uint32_t bits);
fc_class_t fc_classify_f64_bits(uint64_t bits);

/*
 * Portable encoding. Each value becomes one 32-bit tag plus its canonical
 * little-endian bit pattern. Returns FC_ERR_LIMIT when the source batch or
 * the resulting stream would exceed FC_MAX_BATCH_BYTES.
 */
fc_status_t fc_encode(fc_dtype_t dtype, const void *src, size_t count,
                      void *dst, size_t dst_size);

/*
 * Portable decoding. The tag's recorded class is re-verified against the
 * payload bit pattern and the CRC-16 must match, otherwise FC_ERR_TAG is
 * returned and no output is written.
 */
fc_status_t fc_decode(const void *src, size_t src_size,
                      void *dst, size_t dst_count,
                      fc_dtype_t *dtype_out, size_t *count_out);

/* Validate a stream without materializing the decoded values. */
fc_status_t fc_validate(const void *src, size_t src_size);

/*
 * Native baseline: raw host-endian bit patterns with only the shared header.
 * Used as the throughput reference the portable mode must stay within 75% of.
 */
fc_status_t fc_encode_native(fc_dtype_t dtype, const void *src, size_t count,
                             void *dst, size_t dst_size);
fc_status_t fc_decode_native(const void *src, size_t src_size,
                             void *dst, size_t dst_count,
                             fc_dtype_t *dtype_out, size_t *count_out);

const char *fc_status_str(fc_status_t status);
const char *fc_class_str(fc_class_t cls);

#ifdef __cplusplus
}
#endif

#endif /* FLOAT_CODEC_H */
