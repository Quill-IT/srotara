#![no_std]

use core::panic::PanicInfo;

#[panic_handler]
fn panic(_info: &PanicInfo<'_>) -> ! {
    loop {}
}

/// Returns true when the first declared canonical `i64` field is at least 18.
#[unsafe(no_mangle)]
pub extern "C" fn srotara_predicate_v1(frame: *const u8, length: i32) -> i32 {
    if length < 56 {
        return 0;
    }
    // SAFETY: registration supplies the V1 ABI contract, and the host validates and copies the
    // complete frame into guest-owned memory before invoking this export.
    let value_offset = unsafe { (frame.add(40) as *const u32).read_unaligned().to_le() as usize };
    if value_offset.checked_add(8).is_none_or(|end| end > length as usize) {
        return 0;
    }
    // SAFETY: the checked range above is within the supplied guest-memory frame.
    let age = unsafe { (frame.add(value_offset) as *const i64).read_unaligned().to_le() };
    i32::from(age >= 18)
}
