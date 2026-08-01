#include <stdint.h>

// Freestanding C guest: no libc, WASI, imports, clock, allocator, or host callbacks.
__attribute__((export_name("srotara_predicate_v1")))
int32_t srotara_predicate_v1(const uint8_t *frame, int32_t length) {
    if (length < 56) {
        return 0;
    }
    uint32_t value_offset = 0;
    for (uint32_t byte = 0; byte < 4; ++byte) {
        value_offset |= ((uint32_t)frame[40 + byte]) << (byte * 8);
    }
    if (value_offset > (uint32_t)length || (uint32_t)length - value_offset < 8) {
        return 0;
    }
    uint64_t encoded = 0;
    for (uint32_t byte = 0; byte < 8; ++byte) {
        encoded |= ((uint64_t)frame[value_offset + byte]) << (byte * 8);
    }
    return ((int64_t)encoded >= 18) ? 1 : 0;
}
