//! What a module lent the host, read: the bytes of a borrowed range, its
//! text, and the copy the host keeps of it. The runtime's one reading of a
//! value that crosses the module boundary by loan (specification section 4:
//! anything passed across is borrowed for the duration of one call).
#![expect(
    unsafe_code,
    reason = "a range a module lent is read through its pointer, in the runtime's one C \
              boundary folder (ADR-0050)"
)]

use std::borrow::Cow;

use abi::ffi::{Slice, Str};

/// The bytes a module lent in `slice`, for as long as it lends them: the
/// runtime's one reading of a borrowed range, empty for `{ NULL, 0 }`.
///
/// # Safety
///
/// `slice` is what a module lent across the boundary, or the host's own:
/// `ptr..ptr + len` readable and unchanged for `'a`, which header section 2
/// promises for the call it arrived in.
pub(crate) unsafe fn lent(slice: Slice<'_>) -> &[u8] {
    if slice.ptr.is_null() || slice.len == 0 {
        return &[];
    }
    // SAFETY: the caller's promise, above.
    unsafe { std::slice::from_raw_parts(slice.ptr, slice.len) }
}

/// The text a module lent in `text`, for as long as it lends it. Lossy
/// rather than check-and-refuse: a name that is not UTF-8 is refused by the
/// compatibility rule anyway, and mangling it into the refusal beats refusing
/// to print the name at all.
///
/// # Safety
///
/// As [`lent`].
pub(crate) unsafe fn lent_text(text: Str<'_>) -> Cow<'_, str> {
    // SAFETY: the caller's promise, which is `lent`'s.
    String::from_utf8_lossy(unsafe { lent(text.as_slice()) })
}

/// Copy a borrowed `XmipStr` into the host's own memory.
///
/// Specification section 4: anything passed across is borrowed for the
/// duration of one call, so a host that needs it longer copies it. Every
/// string this crate keeps out of a module is copied here, at the call it
/// arrived in, which is what lets a
/// [`LoadedModule`](crate::ffi::loaded_module::LoadedModule) outlive any
/// single call and what makes unloading sound at the end — no borrowed
/// pointer into the library is still held when it closes.
///
/// # Safety
///
/// As [`lent`].
pub(crate) unsafe fn read_str(text: Str<'_>) -> String {
    // SAFETY: the caller's promise, which is `lent`'s.
    unsafe { lent_text(text) }.into_owned()
}
