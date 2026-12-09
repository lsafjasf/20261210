#include "frame_validate.h"

#include <string.h>

static uint32_t crc_table[256];
static int crc_table_ready;

static void crc32_init(void) {
    for (uint32_t i = 0; i < 256u; ++i) {
        uint32_t c = i;
        for (int k = 0; k < 8; ++k) {
            c = (c & 1u) ? (0xEDB88320u ^ (c >> 1)) : (c >> 1);
        }
        crc_table[i] = c;
    }
    crc_table_ready = 1;
}

uint32_t fv_crc32(const unsigned char *data, size_t size) {
    if (!crc_table_ready) {
        crc32_init();
    }
    uint32_t crc = 0xFFFFFFFFu;
    for (size_t i = 0; i < size; ++i) {
        crc = crc_table[(crc ^ data[i]) & 0xFFu] ^ (crc >> 8);
    }
    return crc ^ 0xFFFFFFFFu;
}

const char *fv_status_str(FvStatus status) {
    switch (status) {
    case FV_OK:
        return "ok";
    case FV_ERR_MAGIC:
        return "bad-magic";
    case FV_ERR_TRUNCATED:
        return "truncated";
    case FV_ERR_LENGTH:
        return "length-out-of-range";
    case FV_ERR_PAYLOAD_RANGE:
        return "payload-range-conflict";
    case FV_ERR_CONFLICT:
        return "interval-conflict";
    case FV_ERR_CHECKSUM:
        return "checksum-mismatch";
    default:
        return "unknown";
    }
}

static uint32_t read_le32(const unsigned char *p) {
    return (uint32_t)p[0] | ((uint32_t)p[1] << 8) |
           ((uint32_t)p[2] << 16) | ((uint32_t)p[3] << 24);
}

static void write_le32(unsigned char *p, uint32_t v) {
    p[0] = (unsigned char)(v & 0xFFu);
    p[1] = (unsigned char)((v >> 8) & 0xFFu);
    p[2] = (unsigned char)((v >> 16) & 0xFFu);
    p[3] = (unsigned char)((v >> 24) & 0xFFu);
}

int fv_encode_frame(const unsigned char *payload, uint32_t payload_size,
                    unsigned char *out, size_t *out_size) {
    if (payload_size > FV_MAX_PAYLOAD) {
        return 0;
    }
    size_t needed = (size_t)FV_HEADER_SIZE + payload_size + FV_CHECKSUM_SIZE;
    if (out == NULL || out_size == NULL || *out_size < needed) {
        return 0;
    }
    out[0] = FV_MAGIC0;
    out[1] = FV_MAGIC1;
    write_le32(out + 2, payload_size);
    if (payload_size > 0 && payload != NULL) {
        memcpy(out + FV_HEADER_SIZE, payload, payload_size);
    }
    uint32_t crc = fv_crc32(out, (size_t)FV_HEADER_SIZE + payload_size);
    write_le32(out + FV_HEADER_SIZE + payload_size, crc);
    *out_size = needed;
    return 1;
}

/*
 * Interval arithmetic on size_t window offsets. Every containment check uses
 * explicit begin/end bounds so that no pointer is dereferenced before its
 * interval has been proven to lie inside [0, window_size).
 */
static int interval_inside(size_t begin, size_t end, size_t window_size) {
    return begin <= end && end <= window_size;
}

static int intervals_disjoint(size_t a_begin, size_t a_end,
                              size_t b_begin, size_t b_end) {
    return a_end <= b_begin || b_end <= a_begin;
}

static void set_error(FvResult *r, FvStatus status,
                      size_t begin, size_t end) {
    r->status = status;
    r->err_begin = begin;
    r->err_end = end;
    r->payload = NULL;
    r->payload_size = 0;
}

int fv_validate_frame(const unsigned char *buf, size_t buf_size,
                      const FvConfig *config, FvResult *result) {
    FvConfig default_config = {FV_MODE_FULL_INTERVAL, FV_MAX_PAYLOAD};
    if (config == NULL) {
        config = &default_config;
    }
    uint32_t max_payload =
        config->max_payload == 0 ? FV_MAX_PAYLOAD : config->max_payload;

    FvResult r;
    memset(&r, 0, sizeof(r));
    r.status = FV_OK;
    r.frame_begin = 0;

    /* Predicate 1: fixed header (magic + length) must be observable. */
    if (buf_size < FV_HEADER_SIZE) {
        size_t available = buf_size < FV_HEADER_SIZE ? buf_size
                                                     : FV_HEADER_SIZE;
        set_error(&r, FV_ERR_TRUNCATED, available, FV_HEADER_SIZE);
        *result = r;
        return 0;
    }

    /* Predicate 2: magic. */
    if (buf[0] != FV_MAGIC0 || buf[1] != FV_MAGIC1) {
        set_error(&r, FV_ERR_MAGIC, 0, 2);
        *result = r;
        return 0;
    }

    uint32_t length = read_le32(buf + 2);
    r.length = length;

    /* Field intervals, all relative to the candidate start. */
    const size_t magic_b = 0, magic_e = 2;
    const size_t len_b = 2, len_e = FV_HEADER_SIZE;
    const size_t payload_b = FV_HEADER_SIZE;
    /* uint64 keeps declared intervals representable for any uint32 length. */
    const uint64_t payload_end_64 = (uint64_t)FV_HEADER_SIZE + length;
    const uint64_t checksum_b_64 = payload_end_64;
    const uint64_t checksum_e_64 =
        checksum_b_64 + FV_CHECKSUM_SIZE;

    /* Predicate 3: declared length within configured bound. */
    if (length > max_payload) {
        set_error(&r, FV_ERR_LENGTH, len_b, len_e);
        r.length = length;
        *result = r;
        return 0;
    }

    size_t payload_end = (size_t)payload_end_64;
    size_t checksum_b = (size_t)checksum_b_64;
    size_t checksum_e = (size_t)checksum_e_64;

    /*
     * Predicate 4 (joint): payload interval must be fully inside the observed
     * message window. A declared payload that escapes the window is an
     * interval conflict against the window boundary.
     */
    if (!interval_inside(payload_b, payload_end, buf_size)) {
        set_error(&r, FV_ERR_PAYLOAD_RANGE, payload_b, payload_end);
        *result = r;
        return 0;
    }

    /* Predicate 5: checksum tail must also be inside the window. */
    if (!interval_inside(checksum_b, checksum_e, buf_size)) {
        set_error(&r, FV_ERR_TRUNCATED, checksum_b, checksum_e);
        *result = r;
        return 0;
    }

    /*
     * Predicate 6 (full-interval mode only): prove the field intervals are
     * pairwise disjoint and each contained in the window. The fixed layout
     * makes this an invariant for well-formed lengths; the explicit proof
     * turns any future layout contradiction into a located conflict instead
     * of a silently accepted frame.
     */
    if (config->mode == FV_MODE_FULL_INTERVAL) {
        const size_t whole_e = checksum_e;
        if (!interval_inside(magic_b, magic_e, whole_e) ||
            !interval_inside(len_b, len_e, whole_e) ||
            !interval_inside(payload_b, payload_end, whole_e) ||
            !interval_inside(checksum_b, checksum_e, whole_e) ||
            !intervals_disjoint(magic_b, magic_e, len_b, len_e) ||
            !intervals_disjoint(magic_b, magic_e, payload_b, payload_end) ||
            !intervals_disjoint(magic_b, magic_e, checksum_b, checksum_e) ||
            !intervals_disjoint(len_b, len_e, payload_b, payload_end) ||
            !intervals_disjoint(len_b, len_e, checksum_b, checksum_e) ||
            !intervals_disjoint(payload_b, payload_end, checksum_b,
                                checksum_e)) {
            size_t overlap_b = payload_b < checksum_b ? payload_b
                                                      : checksum_b;
            size_t overlap_e = payload_end < checksum_e ? payload_end
                                                        : checksum_e;
            set_error(&r, FV_ERR_CONFLICT, overlap_b, overlap_e);
            *result = r;
            return 0;
        }
    }

    /* Predicate 7: checksum over magic + length + payload. */
    uint32_t expect = fv_crc32(buf, payload_end);
    uint32_t actual = read_le32(buf + checksum_b);
    if (expect != actual) {
        set_error(&r, FV_ERR_CHECKSUM, checksum_b, checksum_e);
        *result = r;
        return 0;
    }

    r.status = FV_OK;
    r.err_begin = 0;
    r.err_end = checksum_e;
    r.frame_end = checksum_e;
    r.payload = buf + payload_b;
    r.payload_size = length;
    *result = r;
    return 1;
}

size_t fv_scan_stream(const unsigned char *buf, size_t buf_size,
                      const FvConfig *config, FvResultCb cb, void *user_data) {
    if (cb == NULL) {
        return 0;
    }
    size_t accepted = 0;
    size_t pos = 0;
    while (pos < buf_size) {
        FvResult r;
        int ok = fv_validate_frame(buf + pos, buf_size - pos, config, &r);

        /* Translate candidate-relative offsets to buffer-absolute offsets. */
        r.frame_begin += pos;
        r.frame_end += pos;
        r.err_begin += pos;
        r.err_end += pos;
        if (r.payload != NULL) {
            r.payload = buf + r.frame_begin + FV_HEADER_SIZE;
        }
        cb(&r, user_data);

        if (ok) {
            accepted++;
            pos = r.frame_end;
        } else {
            /*
             * Single-byte resynchronization: a rejected candidate never
             * consumes the bytes that follow it, so an adjacent valid frame
             * starting at the next magic is reached intact.
             */
            pos += 1;
        }
    }
    return accepted;
}
