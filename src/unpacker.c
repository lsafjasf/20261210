#include "unpacker.h"

#include <stdlib.h>
#include <string.h>

#define UNP_DEFAULT_CAP 4096u
#define UNP_MAX_FRAME (UNP_HEADER_LEN + UNP_MAX_PAYLOAD + UNP_CRC_LEN)

const char *unp_strerror(int status) {
    switch (status) {
    case UNP_OK:
        return "ok";
    case UNP_NEED_MORE:
        return "need more data";
    case UNP_EMAGIC:
        return "bad magic / out-of-frame byte";
    case UNP_ELEN:
        return "declared length inconsistent with limits";
    case UNP_ECRC:
        return "crc mismatch (length drift or corrupted payload)";
    case UNP_ETRUNC:
        return "truncated frame at end of stream";
    case UNP_ESIZE:
        return "output buffer too small";
    case UNP_ENOMEM:
        return "out of memory";
    default:
        return "unknown status";
    }
}

int unpacker_init(unpacker_t *u, size_t max_frame_len) {
    if (u == NULL) {
        return UNP_ELEN;
    }
    size_t cap = max_frame_len != 0 ? max_frame_len : UNP_MAX_FRAME;
    if (cap < UNP_HEADER_LEN + UNP_CRC_LEN + 1u) {
        cap = UNP_HEADER_LEN + UNP_CRC_LEN + 1u;
    }
    u->buf = (uint8_t *)malloc(cap);
    if (u->buf == NULL) {
        return UNP_ENOMEM;
    }
    u->cap = cap;
    u->len = 0;
    u->consumed = 0;
    u->stream_pos = 0;
    u->finished = 0;
    return UNP_OK;
}

void unpacker_free(unpacker_t *u) {
    if (u == NULL) {
        return;
    }
    free(u->buf);
    u->buf = NULL;
    u->cap = u->len = u->consumed = 0;
}

int unpacker_reset(unpacker_t *u) {
    if (u == NULL || u->buf == NULL) {
        return UNP_ELEN;
    }
    u->len = 0;
    u->consumed = 0;
    u->stream_pos = 0;
    u->finished = 0;
    return UNP_OK;
}

static int unpacker_grow(unpacker_t *u, size_t need) {
    size_t new_cap = u->cap ? u->cap : UNP_DEFAULT_CAP;
    while (new_cap < need) {
        if (new_cap > SIZE_MAX / 2u) {
            return UNP_ENOMEM;
        }
        new_cap *= 2u;
    }
    uint8_t *new_buf = (uint8_t *)realloc(u->buf, new_cap);
    if (new_buf == NULL) {
        return UNP_ENOMEM;
    }
    u->buf = new_buf;
    u->cap = new_cap;
    return UNP_OK;
}

int unpacker_feed(unpacker_t *u, const uint8_t *data, size_t data_len) {
    if (u == NULL || u->buf == NULL || (data == NULL && data_len > 0)) {
        return UNP_ELEN;
    }
    if (data_len == 0) {
        return UNP_OK;
    }
    if (u->consumed > 0) {
        memmove(u->buf, u->buf + u->consumed, u->len - u->consumed);
        u->len -= u->consumed;
        u->consumed = 0;
    }
    size_t need = u->len + data_len;
    if (need > u->cap) {
        int rc = unpacker_grow(u, need);
        if (rc != UNP_OK) {
            return rc;
        }
    }
    memcpy(u->buf + u->len, data, data_len);
    u->len += data_len;
    return UNP_OK;
}

static uint16_t load_le16(const uint8_t *p) {
    return (uint16_t)(p[0] | ((uint16_t)p[1] << 8));
}

static uint32_t load_le32(const uint8_t *p) {
    return (uint32_t)p[0] | ((uint32_t)p[1] << 8) |
           ((uint32_t)p[2] << 16) | ((uint32_t)p[3] << 24);
}

static size_t find_magic(const uint8_t *buf, size_t len) {
    for (size_t i = 0; i + 1u < len; ++i) {
        if (buf[i] == UNP_MAGIC_LO && buf[i + 1u] == UNP_MAGIC_HI) {
            return i;
        }
    }
    return (size_t)-1;
}

static int valid_frame_at(const uint8_t *p, size_t avail, size_t max_frame) {
    if (avail < UNP_HEADER_LEN) {
        return 0;
    }
    if (p[0] != UNP_MAGIC_LO || p[1] != UNP_MAGIC_HI) {
        return 0;
    }
    uint16_t payload_len = load_le16(p + 2u);
    size_t frame_len =
        UNP_HEADER_LEN + (size_t)payload_len + UNP_CRC_LEN;
    if (payload_len > UNP_MAX_PAYLOAD || frame_len > max_frame ||
        frame_len > avail) {
        return 0;
    }
    uint32_t expect = unp_crc32(p, UNP_HEADER_LEN + payload_len);
    uint32_t actual = load_le32(p + frame_len - UNP_CRC_LEN);
    return expect == actual;
}

static size_t find_valid_frame(const uint8_t *p, size_t len,
                               size_t max_frame) {
    for (size_t i = 0; i + UNP_HEADER_LEN <= len; ++i) {
        if (p[i] != UNP_MAGIC_LO || p[i + 1u] != UNP_MAGIC_HI) {
            continue;
        }
        if (valid_frame_at(p + i, len - i, max_frame)) {
            return i;
        }
    }
    return (size_t)-1;
}

static size_t find_valid_frame_near(const uint8_t *p, size_t len,
                                    size_t target, size_t max_frame) {
    size_t best = (size_t)-1;
    size_t best_dist = (size_t)-1;
    for (size_t i = 0; i + UNP_HEADER_LEN <= len; ++i) {
        if (p[i] != UNP_MAGIC_LO || p[i + 1u] != UNP_MAGIC_HI) {
            continue;
        }
        if (!valid_frame_at(p + i, len - i, max_frame)) {
            continue;
        }
        size_t dist = i >= target ? i - target : target - i;
        if (dist < best_dist) {
            best_dist = dist;
            best = i;
        }
    }
    return best;
}

static size_t resync_skip(const uint8_t *p, size_t len) {
    size_t at = find_magic(p, len);
    if (at != (size_t)-1) {
        return at;
    }
    return (len > 0u && p[len - 1u] == UNP_MAGIC_LO) ? len - 1u : len;
}


static int emit_error(unpacker_t *u, int rc, size_t skip,
                      uint64_t *frame_offset, size_t *out_len) {
    if (frame_offset != NULL) {
        *frame_offset = u->stream_pos;
    }
    if (out_len != NULL) {
        *out_len = skip;
    }
    u->stream_pos += (uint64_t)skip;
    u->consumed += skip;
    return rc;
}

int unpacker_next(unpacker_t *u, uint8_t *out, size_t out_cap,
                  size_t *out_len, uint64_t *frame_offset) {
    if (u == NULL || u->buf == NULL) {
        return UNP_ELEN;
    }
    size_t avail = u->len - u->consumed;
    if (avail == 0) {
        return UNP_NEED_MORE;
    }
    const uint8_t *p = u->buf + u->consumed;

    if (p[0] != UNP_MAGIC_LO || avail < 2u || p[1] != UNP_MAGIC_HI) {
        size_t skip = resync_skip(p, avail);
        if (skip == avail - 1u && avail > 0u &&
            p[avail - 1u] == UNP_MAGIC_LO && !u->finished) {
            return UNP_NEED_MORE;
        }
        if (skip == avail - 1u && u->finished) {
            skip = avail;
        }
        if (skip == 0u) {
            return UNP_NEED_MORE;
        }
        return emit_error(u, UNP_EMAGIC, skip, frame_offset, out_len);
    }

    if (avail < UNP_HEADER_LEN) {
        return UNP_NEED_MORE;
    }

    uint16_t payload_len = load_le16(p + 2u);
    size_t declared_frame =
        UNP_HEADER_LEN + (size_t)payload_len + UNP_CRC_LEN;
    if (payload_len > UNP_MAX_PAYLOAD) {
        size_t at = find_valid_frame(p, avail, u->cap);
        size_t skip = (at == (size_t)-1)
                          ? (u->finished ? avail : resync_skip(p, avail))
                          : at;
        if (skip == 0u) {
            return UNP_NEED_MORE;
        }
        return emit_error(u, UNP_ELEN, skip, frame_offset, out_len);
    }

    size_t frame_len = declared_frame;
    if (avail < frame_len) {
        return UNP_NEED_MORE;
    }

    uint32_t expect_crc = unp_crc32(p, UNP_HEADER_LEN + payload_len);
    uint32_t actual_crc = load_le32(p + frame_len - UNP_CRC_LEN);
#ifdef UNP_BENCH_NO_CRC
    expect_crc = actual_crc;
#endif
    if (expect_crc != actual_crc) {
        size_t skip;
        if (avail == frame_len) {
            if (!u->finished) {
                return UNP_NEED_MORE;
            }
            skip = frame_len;
        } else if (valid_frame_at(p + frame_len, avail - frame_len,
                                  u->cap)) {
            skip = frame_len;
        } else if (avail > frame_len) {
            size_t window = frame_len > 16u ? 16u : frame_len;
            size_t from = frame_len - window;
            size_t at = find_valid_frame_near(p + from, avail - from,
                                              window, u->cap);
            if (at == (size_t)-1) {
                if (!u->finished) {
                    return UNP_NEED_MORE;
                }
                skip = frame_len;
            } else {
                skip = from + at;
            }
        } else {
            skip = frame_len;
        }
        return emit_error(u, UNP_ECRC, skip, frame_offset, out_len);
    }

    if (payload_len > 0u && (out == NULL || out_cap < payload_len)) {
        if (frame_offset != NULL) {
            *frame_offset = u->stream_pos;
        }
        return UNP_ESIZE;
    }
    if (payload_len > 0u) {
        memcpy(out, p + UNP_HEADER_LEN, payload_len);
    }
    if (out_len != NULL) {
        *out_len = payload_len;
    }
    if (frame_offset != NULL) {
        *frame_offset = u->stream_pos;
    }
    u->stream_pos += (uint64_t)frame_len;
    u->consumed += frame_len;
    return UNP_OK;
}

int unpacker_next_view(unpacker_t *u, const uint8_t **payload,
                       size_t *payload_len, uint64_t *frame_offset) {
    if (u == NULL || u->buf == NULL) {
        return UNP_ELEN;
    }
    size_t avail = u->len - u->consumed;
    if (avail == 0) {
        return UNP_NEED_MORE;
    }
    const uint8_t *p = u->buf + u->consumed;
    if (p[0] != UNP_MAGIC_LO || avail < 2u || p[1] != UNP_MAGIC_HI) {
        return unpacker_next(u, NULL, 0, payload_len, frame_offset);
    }
    if (avail < UNP_HEADER_LEN) {
        return UNP_NEED_MORE;
    }
    uint16_t n = load_le16(p + 2u);
    size_t frame_len = UNP_HEADER_LEN + (size_t)n + UNP_CRC_LEN;
    if (n > UNP_MAX_PAYLOAD || frame_len > avail) {
        return unpacker_next(u, NULL, 0, payload_len, frame_offset);
    }
    uint32_t expect = unp_crc32(p, UNP_HEADER_LEN + n);
    uint32_t actual = load_le32(p + frame_len - UNP_CRC_LEN);
    if (expect != actual) {
        return unpacker_next(u, NULL, 0, payload_len, frame_offset);
    }
    if (payload != NULL) {
        *payload = n > 0u ? p + UNP_HEADER_LEN : NULL;
    }
    if (payload_len != NULL) {
        *payload_len = n;
    }
    if (frame_offset != NULL) {
        *frame_offset = u->stream_pos;
    }
    u->stream_pos += (uint64_t)frame_len;
    u->consumed += frame_len;
    return UNP_OK;
}

int unpacker_finish(unpacker_t *u, uint64_t *tail_offset) {
    if (u == NULL || u->buf == NULL) {
        return UNP_ELEN;
    }
    u->finished = 1;
    size_t avail = u->len - u->consumed;
    if (avail == 0) {
        return UNP_OK;
    }
    if (tail_offset != NULL) {
        *tail_offset = u->stream_pos;
    }
    return UNP_ETRUNC;
}
