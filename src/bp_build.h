#ifndef BP_BUILD_H
#define BP_BUILD_H

#include <stddef.h>
#include <stdint.h>

#include "bp_proto.h"

#ifdef __cplusplus
extern "C" {
#endif

/* Builds a well-formed packet into dst (capacity >= BP_MAX_PACKET) using the
 * given TLV payload template. Returns total frame length. */
size_t bp_build_packet(uint8_t *dst, size_t dst_cap, uint8_t version,
                       uint8_t flags, const uint8_t *payload,
                       uint32_t payload_len);

/* Appends one TLV entry. Returns bytes written, 0 on capacity failure. */
size_t bp_append_tlv(uint8_t *dst, size_t dst_cap, size_t offset,
                     uint16_t type, const uint8_t *value, uint16_t value_len);

void bp_refresh_crcs(uint8_t *frame, size_t frame_len);

#ifdef __cplusplus
}
#endif

#endif
