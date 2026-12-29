//! A directory the operating system watches, and a thread told each time
//! it changes: how a program running a node is woken by a file another
//! process leaves for it — `xmip-service`'s orders (ADR-0018, amendment
//! 2026-09-30), a file Receive Location's drop directory (ADR-0024,
//! amendment 2026-10-20) — rather than looking again and again. A surface
//! is told, never asks (ADR-0052, amendment 2026-09-15), and a node is told
//! as a surface is.
//!
//! The thread waits in the kernel, using no processor, until a file is
//! created in the directory, renamed into it, closed after it was written,
//! a folder is made in it or, on Windows, a file is removed from it or
//! grown, and calls what it was given; a change during the call is kept and
//! tells it again at once, so none is lost. Dropping the watch ends the
//! wait and joins the thread. A watch that hears keeps, too, what the
//! system says of each file by name — on Linux and Android, inotify names
//! each file made, written to, closed after writing or renamed in — for a
//! drop directory's listing to take a file heard finished at once
//! ([`DirectoryWatch::heard`]; ADR-0024, amendment 2026-12-05); Windows,
//! macOS and the BSDs name none. Each operating system's own notification:
//! Windows a change notification (`ffi/directory_watch.rs`, where the
//! runtime keeps its unsafe calls), Linux and Android inotify, macOS and
//! the BSDs kqueue, the last two through `nix`'s safe calls.

use std::fmt;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use xcore::ending::Ends;

cfg_select! {
    windows => {
        use crate::ffi::directory_watch as os;
    }
    any(target_os = "linux", target_os = "android") => {
        mod inotify;
        use inotify as os;
    }
    any(
        target_os = "macos",
        target_os = "ios",
        target_os = "freebsd",
        target_os = "netbsd",
        target_os = "openbsd",
        target_os = "dragonfly"
    ) => {
        mod kqueue;
        use kqueue as os;
    }
    _ => {
        compile_error!(
            "a directory is watched on Windows, Linux, Android, macOS, iOS and the BSDs only"
        );
    }
}

/// What says whether a watched file changed: when it was last written,
/// when it was made and its length; equal while the file is left alone.
/// Each is the operating system's own count, compared and never read as a
/// time. On Linux "made" is the file's inode, so a file renamed over it is
/// told apart; on Windows it is the creation time, which Windows gives back
/// to a file renamed over one within seconds (tunneling), so a copy that
/// kept the write time and length is told apart only by [`identity`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Stamp {
    pub written: u64,
    pub made: u64,
    pub length: u64,
}

/// `path`'s stamp, or `None` where no file is there: asked of the operating
/// system without opening the file, so a surface asks it of a publication
/// on every question nothing told it of (`operate::surface::snapshot`) for
/// a few microseconds.
#[must_use]
pub fn stamp(path: &Path) -> Option<Stamp> {
    #[cfg(windows)]
    {
        crate::ffi::directory_watch::stamp(path)
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;

        let file = std::fs::metadata(path)
            .ok()
            .filter(std::fs::Metadata::is_file)?;
        Some(Stamp {
            written: nanoseconds(file.mtime(), file.mtime_nsec()),
            made: file.ino(),
            length: file.size(),
        })
    }
}

/// A file's time as a [`Stamp`] keeps it, `seconds` since 1970 and the
/// `past` nanoseconds after them. A stamp is only ever compared with
/// another, and a file's time may be set to any: one before 1970 or past
/// 2554 wraps, so it still differs from the ones about it.
#[cfg(unix)]
const fn nanoseconds(seconds: i64, past: i64) -> u64 {
    seconds
        .wrapping_mul(1_000_000_000)
        .wrapping_add(past)
        .cast_unsigned()
}

/// Which file is at `path`: the number its volume gives it, which no file
/// renamed over it shares, however alike their stamps; `None` where no file
/// is there or it will not open this moment, as when a publisher renames
/// over it. Windows opens the file to ask, its attributes only and every
/// sharing allowed, for some microseconds, so a follow asks it once per
/// notice and a question never (`operate::surface::snapshot`); Unix answers
/// the inode without opening it.
#[must_use]
pub fn identity(path: &Path) -> Option<u128> {
    #[cfg(windows)]
    {
        crate::ffi::directory_watch::identity(path)
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;

        let file = std::fs::metadata(path)
            .ok()
            .filter(std::fs::Metadata::is_file)?;
        Some(u128::from(file.dev()) << 64 | u128::from(file.ino()))
    }
}

/// How long a stopped watch waits for its thread, which ends once the call
/// it is in returns, before it is left to end alone.
const ENDS: Duration = Duration::from_secs(1);

/// A directory watched, and the thread told of its changes.
pub struct DirectoryWatch {
    changes: Arc<os::Changes>,
    thread: Option<Ends<()>>,
}

impl fmt::Debug for DirectoryWatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DirectoryWatch")
            .field("ended", &self.thread.as_ref().is_none_or(Ends::ended))
            .finish_non_exhaustive()
    }
}

impl DirectoryWatch {
    /// Watch `directory`, which exists, and call `changed` on a thread of
    /// its own each time it changes, until the watch is dropped.
    ///
    /// # Errors
    ///
    /// Where the operating system will not watch it, or start the thread.
    pub fn spawn(
        directory: &Path,
        changed: impl FnMut() + Send + 'static,
    ) -> std::io::Result<Self> {
        Self::watching(directory, false, changed)
    }

    /// [`DirectoryWatch::spawn`], what the system says of each file by name
    /// kept as well, a file written to among it, until it is asked
    /// ([`DirectoryWatch::heard`]): a drop directory's, whose listing takes
    /// a file heard finished at once (ADR-0024, amendment 2026-12-05).
    ///
    /// # Errors
    ///
    /// As [`DirectoryWatch::spawn`].
    pub fn spawn_hearing(
        directory: &Path,
        changed: impl FnMut() + Send + 'static,
    ) -> std::io::Result<Self> {
        Self::watching(directory, true, changed)
    }

    /// What the system said of each file by name since the watch was last
    /// asked, in its order, what it holds now read first: Linux and Android
    /// name each file made, written to, closed after writing or renamed in.
    /// Nothing where the watch does not hear, or the system names no file —
    /// Windows, macOS and the BSDs.
    #[must_use]
    pub fn heard(&self) -> Vec<transport::Heard> {
        self.changes.heard()
    }

    fn watching(
        directory: &Path,
        hearing: bool,
        mut tell: impl FnMut() + Send + 'static,
    ) -> std::io::Result<Self> {
        let changes = Arc::new(os::Changes::new(directory, hearing)?);
        let watching = Arc::clone(&changes);
        let named = std::thread::Builder::new().name("xmip-directory-watch".to_string());
        let thread = Ends::spawn(named, move || {
            while watching.next() {
                tell();
            }
        })?;
        Ok(Self {
            changes,
            thread: Some(thread),
        })
    }

    /// Stopped: its thread woken and waited for, at most [`ENDS`].
    ///
    /// # Errors
    ///
    /// Its thread had not ended by then, left to end alone, or panicked.
    pub fn stop(mut self) -> Result<(), String> {
        self.changes.end();
        self.thread.take().map_or(Ok(()), |thread| {
            thread.stopped_within(ENDS, "a directory watch")
        })
    }
}

/// Dropped unstopped, it asks its thread to end and waits for nothing.
impl Drop for DirectoryWatch {
    fn drop(&mut self) {
        self.changes.end();
    }
}

#[cfg(test)]
mod tests {
    use std::assert_matches;
    use std::sync::mpsc;

    use file::temporary::Folder;

    use std::time::Instant;

    use super::*;

    /// Seconds a file's time may be set to that nanoseconds from 1970 in
    /// 64 bits do not hold: each differs from the one a nanosecond on.
    #[cfg(unix)]
    #[test]
    fn a_file_time_past_what_nanoseconds_hold_is_still_told_from_the_next() {
        for seconds in [i64::MIN, -1, 0, 18_446_744_074, i64::MAX] {
            assert_ne!(nanoseconds(seconds, 0), nanoseconds(seconds, 1));
            assert_ne!(nanoseconds(seconds, 0), nanoseconds(seconds, 999_999_999));
        }
        assert_eq!(nanoseconds(2, 3), 2_000_000_003);
    }

    fn directory(name: &str) -> Folder {
        Folder::new(&format!("runtime-directory-watch-{name}"))
    }

    #[test]
    fn a_file_renamed_into_the_directory_tells_the_watch() {
        let directory = directory("renamed");
        let (told, tells) = mpsc::channel();
        let watch = DirectoryWatch::spawn(&directory, move || {
            told.send(Instant::now())
                .expect("the test should listen until its watch is stopped");
        })
        .expect("watched");

        let part = directory.join("order.xmip.part");
        std::fs::write(&part, "an order").expect("written");
        let left = Instant::now();
        std::fs::rename(&part, directory.join("order.xmip")).expect("renamed");
        // Every change up to the rename tells; the last is the rename's.
        let mut last = tells.recv_timeout(Duration::from_secs(5)).expect("told");
        while let Ok(later) = tells.recv_timeout(Duration::from_millis(50)) {
            last = later;
        }
        assert!(last >= left, "told of the rename");

        watch.stop().expect("its thread ends");
    }

    /// Linux names each file, in order: one written in place heard begun as
    /// it is made and written, and finished once its writer closes it, which
    /// is the word; one renamed in, finished; a folder, nothing of a file.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    #[test]
    fn a_watch_that_hears_names_each_file_begun_and_finished_in_order() {
        use std::io::Write;
        use transport::Heard;

        let directory = directory("heard");
        let staging = Folder::new("runtime-directory-watch-heard-staging");
        let (told, tells) = mpsc::channel();
        let watch = DirectoryWatch::spawn_hearing(&directory, move || {
            told.send(())
                .expect("the test should listen until its watch is stopped");
        })
        .expect("watched");

        let mut writing = std::fs::File::create(directory.join("order.edi")).expect("made");
        writing.write_all(b"ISA*00*").expect("written");
        let begun = watch.heard();
        assert!(
            !begun.is_empty()
                && begun
                    .iter()
                    .all(|heard| *heard == Heard::Begun("order.edi".to_string())),
            "made and written, nothing finished: {begun:?}"
        );
        drop(writing);
        tells
            .recv_timeout(Duration::from_secs(5))
            .expect("told as it is closed");
        assert_eq!(
            watch.heard(),
            [Heard::Finished("order.edi".to_string())],
            "closed by its writer"
        );

        std::fs::write(staging.join("arrived.edi"), "ISA").expect("written beside");
        std::fs::rename(staging.join("arrived.edi"), directory.join("arrived.edi"))
            .expect("renamed in");
        std::fs::create_dir(directory.join("made")).expect("made");
        // Told once its event is read and kept, the rename's before the
        // folder's.
        tells
            .recv_timeout(Duration::from_secs(5))
            .expect("told as it is renamed in");
        assert_eq!(
            watch.heard(),
            [Heard::Finished("arrived.edi".to_string())],
            "renamed in whole; the folder no file"
        );
        watch.stop().expect("its thread ends");
    }

    #[test]
    fn a_folder_made_in_the_directory_tells_the_watch() {
        // A follow whose publication's folder is not made yet waits on the
        // nearest folder above it (`operate::surface::snapshot_watch`): the
        // folder made there is what it waits for, on every system.
        let directory = directory("folder");
        let (told, tells) = mpsc::channel();
        let watch = DirectoryWatch::spawn(&directory, move || {
            told.send(())
                .expect("the test should listen until its watch is stopped");
        })
        .expect("watched");

        std::fs::create_dir(directory.join("made")).expect("made");
        tells
            .recv_timeout(Duration::from_secs(5))
            .expect("told of the folder made");

        watch.stop().expect("its thread ends");
    }

    #[test]
    fn a_stamp_stays_while_the_file_is_left_alone_and_moves_when_it_is_replaced() {
        let directory = directory("stamp");
        let file = directory.join("C1-snapshot.xmip");
        assert_eq!(stamp(&file), None, "no file, no stamp");
        assert_eq!(stamp(&directory), None, "a directory is no file");

        std::fs::write(&file, "a publication").expect("written");
        let first = stamp(&file).expect("stamped");
        assert_eq!(first.length, 13);
        assert_eq!(stamp(&file), Some(first), "left alone");

        let part = directory.join("C1-snapshot.xmip.part");
        std::fs::write(&part, "another publication").expect("written");
        std::fs::rename(&part, &file).expect("renamed over");
        let second = stamp(&file).expect("stamped");
        assert_ne!(second, first, "replaced");
    }

    #[test]
    fn a_copy_renamed_over_a_file_is_another_file_however_alike_their_stamps() {
        let directory = directory("identity");
        let source = directory.join("prepared.xmip");
        let file = directory.join("C1-snapshot.xmip");
        assert_eq!(identity(&file), None, "no file, no identity");
        assert_eq!(identity(&directory), None, "a directory is no file");

        std::fs::write(&source, "a publication").expect("written");
        std::fs::copy(&source, &file).expect("copied");
        let first = identity(&file).expect("identified");
        assert_eq!(identity(&file), Some(first), "left alone");

        // The copy keeps the write time and length, and Windows gives the
        // name's creation time back to the file renamed over it.
        let part = directory.join("C1-snapshot.xmip.part");
        std::fs::copy(&source, &part).expect("copied");
        std::fs::rename(&part, &file).expect("renamed over");
        assert_ne!(identity(&file), Some(first), "replaced");
    }

    #[test]
    fn a_directory_that_is_not_there_is_refused() {
        let folder = directory("missing");
        let missing = folder.join("not-there");
        assert_matches!(DirectoryWatch::spawn(&missing, || {}), Err(_));
    }
}
