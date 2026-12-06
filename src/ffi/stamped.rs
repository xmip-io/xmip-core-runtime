//! The calls into Windows that give an executable not running resources
//! of its own, and read back what it says it is: an image the System Tests
//! copy for one instance is stamped with the words and the icon that name
//! that instance (`BeginUpdateResourceW`, `UpdateResourceW`,
//! `EndUpdateResourceW`), and its version resource is read as Windows reads
//! it for Task Manager (`GetFileVersionInfoW`; ADR-0053, amendment
//! 2026-12-06). What the resources hold is `xmip-core-node`'s `executable`;
//! here only the calls, since the runtime keeps every unsafe call in this
//! folder (ADR-0050).
#![allow(unsafe_code)]

use std::io;
use std::os::windows::ffi::OsStrExt;
use std::path::Path;

use codec::resource::Resource;
use windows_sys::Win32::Storage::FileSystem::{GetFileVersionInfoSizeW, GetFileVersionInfoW};
use windows_sys::Win32::System::LibraryLoader::{
    BeginUpdateResourceW, EndUpdateResourceW, UpdateResourceW,
};

/// `path` as the NUL-terminated wide string Windows takes.
fn wide(path: &Path) -> Vec<u16> {
    path.as_os_str().encode_wide().chain(Some(0)).collect()
}

/// A resource's type or name by number, as Windows takes one in place of
/// a string (`MAKEINTRESOURCEW`).
fn numbered(number: u16) -> *const u16 {
    std::ptr::without_provenance(usize::from(number))
}

/// `image`, an executable no process is running, given each of
/// `resources`, each replacing any it held of the same type, name and
/// language, and keeping the rest: written whole when Windows ends the
/// update, or not at all.
///
/// # Errors
/// A resource past four gigabytes, which Windows cannot take; Windows
/// refused to open the image for update, to take a resource, or to write
/// the image, as Windows said.
pub fn stamp(image: &Path, resources: &[Resource]) -> io::Result<()> {
    // Each length counted before the update begins, so nothing leaves it
    // between its beginning and its end but Windows' own refusal.
    let lengths = resources
        .iter()
        .map(|resource| u32::try_from(resource.data.len()))
        .collect::<Result<Vec<u32>, _>>()
        .map_err(|_| io::Error::other("a resource past four gigabytes"))?;
    let named = wide(image);
    // SAFETY: `named` is a NUL-terminated wide string that outlives the
    // call; FALSE keeps the resources the image holds.
    let update = unsafe { BeginUpdateResourceW(named.as_ptr(), 0) };
    if update.is_null() {
        return Err(io::Error::last_os_error());
    }
    for (resource, length) in resources.iter().zip(lengths) {
        // SAFETY: `update` is the handle Windows opened above and has not
        // ended; the type and name are numbers, as MAKEINTRESOURCEW passes
        // them; `data` outlives the call, which copies `length` bytes of it.
        let taken = unsafe {
            UpdateResourceW(
                update,
                numbered(resource.kind),
                numbered(resource.name),
                resource.language,
                resource.data.as_ptr().cast(),
                length,
            )
        };
        if taken == 0 {
            let refused = io::Error::last_os_error();
            // SAFETY: the handle above, ended once, discarding the update.
            unsafe { EndUpdateResourceW(update, 1) };
            return Err(refused);
        }
    }
    // SAFETY: the handle above, ended once, writing the update.
    if unsafe { EndUpdateResourceW(update, 0) } == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// The version resource `executable` holds, as Windows reads it for what
/// lists processes, or `None` where it holds none or cannot be read.
#[must_use]
pub fn version(executable: &Path) -> Option<Vec<u8>> {
    let named = wide(executable);
    let mut ignored = 0_u32;
    // SAFETY: `named` is a NUL-terminated wide string that outlives the
    // call, and `ignored` a u32 Windows sets to zero.
    let size = unsafe { GetFileVersionInfoSizeW(named.as_ptr(), &raw mut ignored) };
    if size == 0 {
        return None;
    }
    let mut block = vec![0_u8; usize::try_from(size).ok()?];
    // SAFETY: `block` is `size` bytes Windows writes the version resource
    // into, as large as Windows said it needs.
    let read = unsafe { GetFileVersionInfoW(named.as_ptr(), 0, size, block.as_mut_ptr().cast()) };
    (read != 0).then_some(block)
}
