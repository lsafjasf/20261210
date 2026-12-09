#ifndef UNPACKER_H
#define UNPACKER_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define UNP_MAGIC_LO 0x55u
#define UNP_MAGIC_HI 0xAAu
#define UNP_HEADER_LEN 4u
#define UNP_CRC_LEN 4u
#define UNP_MAX_PAYLOAD 65531u

typedef enum {
    UNP_OK = 0,
    UNP_NEED_MORE = 1,
    UNP_EMAGIC = -1,
    UNP_ELEN = -2,
    UNP_ECRC = -3,
    UNP_ETRUNC = -4,
    UNP_ESIZE = -5,
    UNP_ENOMEM = -6
} unp_status_t;

typedef struct {
    uint8_t *buf;
    size_t cap;
    size_t len;
    size_t consumed;
    uint64_t stream_pos;
    int finished;
} unpacker_t;

int unpacker_init(unpacker_t *u, size_t max_frame_len);
void unpacker_free(unpacker_t *u);
int unpacker_reset(unpacker_t *u);

int unpacker_feed(unpacker_t *u, const uint8_t *data, size_t data_len);
int unpacker_next(unpacker_t *u, uint8_t *out, size_t out_cap,
                  size_t *out_len, uint64_t *frame_offset);
int unpacker_next_view(unpacker_t *u, const uint8_t **payload,
                       size_t *payload_len, uint64_t *frame_offset);
int unpacker_finish(unpacker_t *u, uint64_t *tail_offset);

uint32_t unp_crc32(const uint8_t *data, size_t len);
const char *unp_strerror(int status);

#ifdef __cplusplus
}
#endif

#endif
