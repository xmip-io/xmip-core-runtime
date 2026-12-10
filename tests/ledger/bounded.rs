//! A Stream far larger than a chunk carried through the receive path in
//! bounded memory (`runtime-model.md` section 3, *What proves it*: *a
//! Stream far larger than the memory allowed passes, with memory bounded*):
//! its body is a reader that makes its bytes as they are read, the Ledger
//! keeps it in chunks, and nothing on the way — the gates, Message
//! creation, promotion, Publication — holds it whole. What this process
//! allocates is counted while it is carried. It is a large Message, over
//! the node's ceiling, so its Receive Location and the Send Port it is
//! routed to take large Messages (`allow_large_message`; open problem 256).
//!
//! The count is the whole process's: one allocator, every thread. A test
//! that holds a figure of it to a bound runs [`alone`], in a process of its
//! own with no other test beside it, so what tests running in parallel
//! allocate never reaches its figure.

use std::io::Read;
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use receive::ReceivedStream;
use xcore::told::told;
use xmip_core_runtime::ledger::CHUNK;
use xmip_core_runtime::message_path::ReceiveCycle;
use xmip_core_runtime::outcome::Arrived;

use super::receive_cycle::receiving_large;
use super::{directory, test_node};

/// The estate's one counting allocator (`xcore::held`), as every test of
/// bounded memory installs it.
#[global_allocator]
static HELD: xcore::held::Counted = xcore::held::Counted;

/// The Stream's length: 64 MiB, four thousand chunks of the smallest size.
const LENGTH: u64 = 64 * 1024 * 1024;

/// A body that makes its bytes as they are read, `length` of them: byte
/// `n` is `n % 251`. What the tests of what is held carry and send.
pub(super) struct Made {
    at: u64,
    length: u64,
}

impl Made {
    /// `length` bytes, made as they are read.
    pub(super) const fn of(length: u64) -> Self {
        Self { at: 0, length }
    }
}

impl Read for Made {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        let left = self.length - self.at;
        let taken = out.len().min(usize::try_from(left).unwrap_or(usize::MAX));
        for byte in &mut out[..taken] {
            *byte = u8::try_from(self.at % 251).unwrap_or_default();
            self.at += 1;
        }
        Ok(taken)
    }
}

/// The environment variable naming the one test a process of its own runs
/// [`alone`].
const ALONE: &str = "XMIP_LEDGER_ALONE";

/// How long a test run [`alone`] may take before it is ended and fails: a
/// minute. Each of its own waits is bounded by its patience, so one that
/// fails ends long before; this bounds only a process that never ends, so a
/// hang fails here rather than holding the test that started it for good
/// (found 2026-11-15: a test run alone waited on Locations it never
/// stopped, and its parent waited on it, two and a half hours).
const ALONE_BOUND: Duration = Duration::from_mins(1);

/// Run `run`, the body of the test `test` (its path in this program, as
/// `--exact` takes it), alone: in this process where this process was
/// started for it, and otherwise in this test program started again for
/// that one test, on one test thread, its outcome this test's, ended and
/// failed where it runs past [`ALONE_BOUND`].
pub(super) fn alone(test: &str, run: impl FnOnce()) {
    if std::env::var(ALONE).is_ok_and(|named| named == test) {
        run();
        return;
    }
    let mut child = Command::new(std::env::current_exe().expect("this program"))
        .args([test, "--exact", "--nocapture", "--test-threads=1"])
        .env(ALONE, test)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("this program, started again");
    let (ended, came) = mpsc::channel();
    let pipes: [Box<dyn Read + Send>; 2] = [
        Box::new(child.stdout.take().expect("its output")),
        Box::new(child.stderr.take().expect("its errors")),
    ];
    // Each pipe read to its end, which comes when the process ends.
    let readers = pipes.map(|mut pipe| {
        let ended = ended.clone();
        std::thread::spawn(move || {
            let mut said = Vec::new();
            // What could not be read is missing from what the test reads,
            // which then fails naming the test.
            told(
                pipe.read_to_end(&mut said),
                "a test run alone, its output read",
            );
            #[expect(
                clippy::let_underscore_must_use,
                reason = "the word finds nobody only once the test stopped waiting for it"
            )]
            let _ = ended.send(());
            said
        })
    });
    let deadline = Instant::now() + ALONE_BOUND;
    let within = (0..readers.len()).all(|_| {
        let left = deadline.saturating_duration_since(Instant::now());
        came.recv_timeout(left).is_ok()
    });
    if !within {
        #[expect(
            clippy::let_underscore_must_use,
            reason = "an error here is a process already ended, and the wait that follows says how"
        )]
        let _ = child.kill();
    }
    let status = child.wait().expect("this program, ended");
    let said: String = readers
        .map(|reader| String::from_utf8_lossy(&reader.join().expect("read")).into_owned())
        .concat();
    eprintln!("{said}");
    assert!(within, "{test}, alone, never ended within {ALONE_BOUND:?}");
    assert!(status.success(), "{test}, alone, failed");
    assert!(said.contains("1 passed"), "{test}, alone, ran no test");
}

#[test]
fn a_stream_far_larger_than_a_chunk_is_carried_in_bounded_memory() {
    alone(
        "bounded::a_stream_far_larger_than_a_chunk_is_carried_in_bounded_memory",
        carried_in_bounded_memory,
    );
}

fn carried_in_bounded_memory() {
    let place = directory("bounded");
    let node = test_node(&place);
    let (most, carried) = receiving_large(&node, CHUNK, |carry| {
        xcore::held::above(|| carry(ReceivedStream::new(Made::of(LENGTH), "tcp://127.0.0.1:1")))
    });
    assert_eq!(
        carried.cycle(),
        ReceiveCycle::Completed,
        "{:?}",
        carried.arrived
    );
    // Four MiB is some sixty-five chunks: what the whole path held at its
    // most, against a Stream of sixty-four.
    eprintln!("BOUNDED a Stream of {LENGTH} bytes held {most} bytes at most");
    assert!(most < 4 * 1024 * 1024, "{most} bytes held at once");

    let Arrived::Routed { work, .. } = &carried.arrived else {
        panic!("routed: {:?}", carried.arrived);
    };
    let stream = &work.message.sections()[0].stream;
    assert_eq!(stream.length(), LENGTH);
    let mut read = stream.reader().expect("read back a chunk at a time");
    let mut piece = vec![0u8; 1 << 20];
    let mut at = 0u64;
    loop {
        let taken = read.read(&mut piece).expect("read");
        if taken == 0 {
            break;
        }
        for byte in &piece[..taken] {
            assert_eq!(u64::from(*byte), at % 251, "byte {at}");
            at += 1;
        }
    }
    assert_eq!(at, LENGTH, "every byte, as it arrived");
    drop(read);
    drop(carried);
    drop(node);
}
