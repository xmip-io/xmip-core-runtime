//! The call into Windows that reads the room left where a node keeps its
//! files (`crate::pressure::room`; ADR-0076 clause 1): the bytes free to
//! the calling process on the volume holding a directory
//! (`GetDiskFreeSpaceExW`). Here because the runtime keeps every unsafe
//! call in this folder (ADR-0050).
#![expect(
    unsafe_code,
    reason = "GetDiskFreeSpaceExW, in the runtime's one C boundary folder \
              (ADR-0050)"
)]

use std::os::windows::ffi::OsStrExt;
use std::path::Path;

use windows_sys::Win32::Storage::FileSystem::GetDiskFreeSpaceExW;

/// The bytes the calling process may still write on the volume holding
/// `directory`, within any quota on it, or `None` where Windows cannot
/// say: a directory that is not there, a volume that does not answer.
pub(crate) fn room(directory: &Path) -> Option<u64> {
    let wide: Vec<u16> = directory.as_os_str().encode_wide().chain(Some(0)).collect();
    let mut available = 0_u64;
    // SAFETY: `wide` is a NUL-terminated wide string that outlives the
    // call, and `available` a u64 Windows writes the bytes free to the
    // caller into; the volume's total and its free bytes are not asked
    // for, which the call allows as null.
    let read = unsafe {
        GetDiskFreeSpaceExW(
            wide.as_ptr(),
            &raw mut available,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
        )
    };
    (read != 0).then_some(available)
}
