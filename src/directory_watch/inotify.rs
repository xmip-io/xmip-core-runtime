//! A directory watch on Linux and Android: inotify for a file closed after
//! writing, anything renamed into the directory and a folder made in it,
//! and a pipe whose write ends the wait, both polled at once. A watch that
//! hears keeps what inotify says of each file by name, too — made, written,
//! closed after writing, renamed in — in the kernel's order, until it is
//! asked ([`Changes::heard`]).

use std::ffi::OsString;
use std::io::Write;
use std::os::fd::AsFd;
use std::path::Path;
use std::sync::Mutex;

use nix::errno::Errno;
use nix::poll::{PollFd, PollFlags, PollTimeout, poll};
use nix::sys::inotify::{AddWatchFlags, InitFlags, Inotify, InotifyEvent};
use transport::Heard;
use xcore::lock::Locked;
use xcore::told::told;

/// The most changes kept by name between two asks: past it they are let go
/// of for one [`Heard::Missed`], as the kernel's own queue says when full.
const KEPT: usize = 65_536;

/// A directory's changes, and the pipe that ends the wait for them.
pub(crate) struct Changes {
    inotify: Inotify,
    ending: std::io::PipeReader,
    end: std::io::PipeWriter,
    /// What was heard by name and not yet asked, where the watch hears:
    /// read from the kernel and kept under this one lock, by the watch's
    /// thread and by an ask alike, so neither overtakes the other.
    heard: Option<Mutex<Vec<Heard>>>,
}

impl Changes {
    /// `directory` watched; each file's changes kept by name where
    /// `hearing`, a file written to among them.
    pub(crate) fn new(directory: &Path, hearing: bool) -> std::io::Result<Self> {
        let inotify = Inotify::init(InitFlags::IN_NONBLOCK | InitFlags::IN_CLOEXEC)?;
        let mut watched =
            AddWatchFlags::IN_MOVED_TO | AddWatchFlags::IN_CLOSE_WRITE | AddWatchFlags::IN_CREATE;
        if hearing {
            watched |= AddWatchFlags::IN_MODIFY;
        }
        inotify.add_watch(directory, watched)?;
        let (ending, end) = std::io::pipe()?;
        Ok(Self {
            inotify,
            ending,
            end,
            heard: hearing.then(Mutex::default),
        })
    }

    /// Wait until the directory changes, `true`, or until [`Changes::end`],
    /// `false`, as is a wait the kernel refuses.
    pub(crate) fn next(&self) -> bool {
        loop {
            let mut fds = [
                PollFd::new(self.ending.as_fd(), PollFlags::POLLIN),
                PollFd::new(self.inotify.as_fd(), PollFlags::POLLIN),
            ];
            match poll(&mut fds, PollTimeout::NONE) {
                Ok(_) => {}
                Err(Errno::EINTR) => continue,
                Err(_) => return false,
            }
            if fds[0].any().unwrap_or(true) {
                return false;
            }
            if self.read() {
                return true;
            }
        }
    }

    /// What was heard of each file by name since the last ask, in order,
    /// with what the kernel holds now read first; nothing where the watch
    /// does not hear.
    pub(crate) fn heard(&self) -> Vec<Heard> {
        let Some(heard) = &self.heard else {
            return Vec::new();
        };
        self.read();
        std::mem::take(&mut *heard.locked())
    }

    pub(crate) fn end(&self) {
        told(
            (&self.end).write_all(&[1]),
            "a directory watch was not told to end",
        );
    }

    /// Every event waiting read, so the next poll waits for a new one, each
    /// kept by name where the watch hears: whether any is a change it tells.
    fn read(&self) -> bool {
        let mut kept = self.heard.as_ref().map(|heard| heard.locked());
        let mut changed = false;
        while let Ok(events) = self.inotify.read_events()
            && !events.is_empty()
        {
            for event in events {
                changed |= tells(event.mask);
                if let Some(kept) = kept.as_deref_mut() {
                    keep(kept, event);
                }
            }
        }
        changed
    }
}

// Whether an event is a change the watch tells: every one but a file only
// made or written to, which tells once it is closed, so a producer's file
// tells as it is finished, never as it is begun.
fn tells(mask: AddWatchFlags) -> bool {
    mask.contains(AddWatchFlags::IN_ISDIR)
        || !mask.intersects(AddWatchFlags::IN_CREATE | AddWatchFlags::IN_MODIFY)
}

/// `event`, as heard of a file by name, kept in `kept`: finished where it was
/// closed after writing or renamed in, begun where it was made or written
/// to, every change before it missed where the kernel's queue was full. A
/// folder's, or a name that is no text, is no file's arrival. The name the
/// event read is kept as it is, never copied.
fn keep(kept: &mut Vec<Heard>, event: InotifyEvent) {
    let heard = if event.mask.contains(AddWatchFlags::IN_Q_OVERFLOW) {
        Heard::Missed
    } else {
        if event.mask.contains(AddWatchFlags::IN_ISDIR) {
            return;
        }
        let Some(Ok(name)) = event.name.map(OsString::into_string) else {
            return;
        };
        if event
            .mask
            .intersects(AddWatchFlags::IN_CLOSE_WRITE | AddWatchFlags::IN_MOVED_TO)
        {
            Heard::Finished(name)
        } else {
            Heard::Begun(name)
        }
    };
    if kept.len() >= KEPT {
        kept.clear();
        kept.push(Heard::Missed);
    }
    kept.push(heard);
}
