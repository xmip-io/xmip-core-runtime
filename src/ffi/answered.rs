//! An answer a module writes into the host's room (`include/xmip_module.h`
//! sections 13 and 15): asked for once with room for what an answer usually
//! takes, and again where the module says it needs more, up to a ceiling the
//! host sets, since how much it needs is the module's word alone.

use abi::ffi::status;

use crate::budget::{Ceiling, Over};

/// The room an answer is first given; a module asking for more is asked
/// again with what it said it needs, twice what it had at least, up to the
/// ceiling.
const FIRST_ROOM: usize = 4096;

/// What `ask` answered and what it wrote, `ask` handed the room, its
/// capacity and where the length goes.
///
/// # Errors
/// The module needs more than `ceiling`, and no room is made for it.
pub(crate) fn answered(
    ceiling: Ceiling,
    mut ask: impl FnMut(*mut u8, usize, *mut usize) -> i32,
) -> Result<(i32, Vec<u8>), Over> {
    let mut room = vec![0u8; FIRST_ROOM];
    loop {
        let mut written = 0usize;
        let answer = ask(room.as_mut_ptr(), room.len(), &raw mut written);
        if answer != status::CAPACITY || written <= room.len() {
            room.truncate(written);
            return Ok((answer, room));
        }
        ceiling.admits(u64::try_from(written).unwrap_or(u64::MAX))?;
        let most = usize::try_from(ceiling.bytes()).unwrap_or(usize::MAX);
        let twice = room.len().saturating_mul(2).min(most);
        room.resize(written.max(twice), 0);
    }
}
