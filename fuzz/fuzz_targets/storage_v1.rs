#![no_main]

use libfuzzer_sys::fuzz_target;
use srotara_storage::{COMMON_HEADER_LEN, checked_slice, validate_common_header};

fuzz_target!(|data: &[u8]| {
    let _ = validate_common_header(data);
    if data.len() >= COMMON_HEADER_LEN {
        for offset in [0, COMMON_HEADER_LEN, data.len(), usize::MAX] {
            for length in [0, 1, data.len(), usize::MAX] {
                let _ = checked_slice(data, offset, length);
            }
        }
    }
});
