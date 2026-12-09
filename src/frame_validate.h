#ifndef FRAME_VALIDATE_H
#define FRAME_VALIDATE_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/*
 * Binary frame wire layout (little-endian, no implicit padding):
 *
 *   offset  size  field
 *   0       2     magic           FV_MAGIC0, FV_MAGIC1
 *   2       4     length          payload byte count, uint32 LE (<= max_payload)
 *   6       N     payload         N == length
 *   6+N     4     checksum        CRC-32/IEEE over magic+length+payload
 *
 * Fixed header size is FV_HEADER_SIZE; total frame size is
 * FV_HEADER_SIZE + length. Every field interval must be fully contained in
 * the observed message window and the implied payload interval must be
 * consistent with the declared length for a frame to be accepted.
 */

#define FV_MAGIC0 0xA5u
#define FV_MAGIC1 0x5Au
#define FV_HEADER_SIZE 6u
#define FV_CHECKSUM_SIZE 4u
#define FV_MAX_PAYLOAD 4096u

typedef enum FvMode {
    /*
     * Legacy field-wise checks: magic, length bound, checksum are evaluated
     * independently against the buffer. No interval-conflict reasoning. This
     * is the throughput baseline.
     */
    FV_MODE_FIELDWISE = 0,
    /*
     * Whole-message interval conflict detection: length validity, checksum
     * validity and payload-range containment must all hold jointly, and the
     * field intervals are proven non-overlapping inside the message window.
     * Failures carry the exact offending byte interval.
     */
    FV_MODE_FULL_INTERVAL = 1
} FvMode;

typedef enum FvStatus {
    FV_OK = 0,
    FV_ERR_MAGIC = 1,
    FV_ERR_TRUNCATED = 2,      /* fixed header or checksum tail not in window */
    FV_ERR_LENGTH = 3,         /* declared length exceeds configured maximum */
    FV_ERR_PAYLOAD_RANGE = 4,  /* declared payload interval escapes window */
    FV_ERR_CONFLICT = 5,       /* field intervals overlap/contradict each other */
    FV_ERR_CHECKSUM = 6
} FvStatus;

typedef struct FvResult {
    FvStatus status;
    /*
     * Error localization: byte interval [err_begin, err_end) relative to the
     * start of the scanned buffer. On FV_OK it describes the accepted frame.
     * err_begin == err_end means "no bytes" and only appears on degenerate
     * zero-window inputs.
     */
    size_t err_begin;
    size_t err_end;
    /* Parsed view of the candidate frame, fields valid to dereference only
     * when status == FV_OK. */
    uint32_t length;
    size_t frame_begin;
    size_t frame_end;
    const unsigned char *payload;
    size_t payload_size;
} FvResult;

typedef struct FvConfig {
    FvMode mode;
    uint32_t max_payload; /* 0 selects FV_MAX_PAYLOAD */
} FvConfig;

/* Returns a short human-readable name for a status code. */
const char *fv_status_str(FvStatus status);

/* CRC-32/IEEE (poly 0xEDB88320, init/xorout 0xFFFFFFFF). */
uint32_t fv_crc32(const unsigned char *data, size_t size);

/*
 * Validate one candidate frame that starts at buf[0].
 *
 * Returns 1 and fills result when the frame is accepted (FV_OK), otherwise
 * returns 0 with result.status describing the first failing predicate and
 * result.err_begin/err_end localizing the offending byte interval.
 *
 * The function never reads past buf[0..buf_size): every interval is range
 * checked before any byte is touched, so truncated/conflicting candidates
 * cannot disturb bytes belonging to an adjacent message.
 */
int fv_validate_frame(const unsigned char *buf, size_t buf_size,
                      const FvConfig *config, FvResult *result);

/*
 * Scan a stream buffer containing zero or more back-to-back frames, possibly
 * separated by garbage bytes, and validate every frame candidate.
 *
 * Each accepted frame or rejected candidate emits one FvResult via cb. The
 * scanner resynchronizes on magic after a failure by advancing a single
 * byte, which guarantees an adjacent valid frame is never skipped and its
 * boundary bytes are never consumed as part of a failed candidate.
 *
 * Returns the number of FV_OK frames observed. cb must not be NULL.
 */
typedef void (*FvResultCb)(const FvResult *result, void *user_data);

size_t fv_scan_stream(const unsigned char *buf, size_t buf_size,
                      const FvConfig *config, FvResultCb cb, void *user_data);

/*
 * Emit a complete frame into out (capacity *out_size). On success returns 1
 * and sets *out_size to the number of bytes written; returns 0 when the
 * payload is too large or the destination cannot hold the frame.
 */
int fv_encode_frame(const unsigned char *payload, uint32_t payload_size,
                    unsigned char *out, size_t *out_size);

#ifdef __cplusplus
}
#endif

#endif /* FRAME_VALIDATE_H */
