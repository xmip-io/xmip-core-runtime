//! `[tuning]`: every outward and hardware assumption a node runs by,
//! configured per cluster and per node in `cluster.xmip`
//! (ADR-0031, amendment 2026-10-03: *All these outwards, hardware
//! assumptions and calculations should be configurable per cluster and
//! node*), read into the execution tree as the node starts.
//!
//! The keys are declared once, here, in `xmip-core`'s settings shape
//! ([`TUNING`]), and the table is read through that declaration as a
//! technology reads a Location's settings: an unknown key, a value of the
//! wrong kind or outside its bounds is refused at startup phase 3 in words.
//! Every key may be left out; its default is the constant the code beside
//! it keeps, so a constant is a default and never the only value, and
//! `favor` moves some (`favor::SPARING`; open problem 331):
//!
//! ```toml
//! [tuning]
//! favor = "speed"                             # favor::FAVORS, the first
//! tcp_segment = 1460                          # transport::TCP_SEGMENT
//! segments = 44                               # ledger::SEGMENTS
//! receive_threads_per_hardware_thread = 2     # pool::RECEIVE_THREADS_PER_HARDWARE_THREAD
//! receive_idle = "1m"                         # pool::RECEIVE_IDLE
//! receive_poll = "1s"                         # schedule's pace::RECEIVE_POLL
//! receive_sweep = "1s"                        # schedule's pace::RECEIVE_SWEEP
//! receive_backoff = "5s"                      # schedule's pace::RECEIVE_BACKOFF
//! receive_drain = "1s"                        # schedule's pace::RECEIVE_DRAIN
//! receive_handshake = "5s"                    # transport::guard::HANDSHAKE
//! receive_turn = "1m"                         # transport::serving::TURN
//! node_receive_threads_per_hardware_thread = 4  # budget::NODE_RECEIVE_THREADS_PER_HARDWARE_THREAD
//! receive_chunks_per_thread = 8               # budget::RECEIVE_CHUNKS_PER_THREAD
//! send_threads_per_hardware_thread = 2        # send_step::SEND_THREADS_PER_HARDWARE_THREAD
//! send_idle = "1m"                            # send_step::SEND_IDLE
//! send_lease = "30s"                          # send_step::SEND_LEASE
//! send_scan = "1s"                            # send_step::SEND_SCAN
//! work_threads_per_hardware_thread = 2        # work_step::WORK_THREADS_PER_HARDWARE_THREAD
//! work_scan = "1s"                            # work_step::WORK_SCAN
//! failed_window = 100                         # send_step::FAILED_WINDOW
//! send_chunks_per_thread = 16                 # budget::SEND_CHUNKS_PER_THREAD
//! # whole_chunks, left out: the smaller byte budget (budget::Ceiling::node)
//! large_threads = 4                           # budget::LARGE_THREADS
//! large_chunks_per_thread = 16                # budget::LARGE_CHUNKS_PER_THREAD
//! stream_stall = "100ms"                      # stream_share::STREAM_STALL
//! pressure_window = "1m"                     # observe's pressure::WINDOW
//! exhausted_share = 90                        # observe's pressure::EXHAUSTED_SHARE
//! storage_timeout = "5s"                      # persist's client::TIMEOUT
//! storage_pass_over = "5s"                    # persist's client::PASS_OVER
//! storage_beat = "100ms"                      # optional, otherwise measured
//! storage_silence = "1s"                      # optional, otherwise measured
//! storage_witness_renew = "250ms"            # optional, otherwise measured
//! storage_witness_retry = "1s"              # optional cap on reservation waits
//! storage_kept = 67108864                     # persist's standby::KEPT
//! storage_wait = "1m"                         # persist's storage::HOLD
//! storage_unwaited = 16384                    # persist's storage::UNWAITED
//! storage_writer_kept = 16777216              # persist's storage::WRITER_KEPT
//! storage_receipt_limit = 1000000             # indexed Receive receipts per Ledger
//! # storage_replay_window = "168h"             # optional, otherwise no expiry
//! storage_connections = 1024                  # persist's storage::LISTENER.connections
//! storage_handshakes = 64                     # persist's storage::LISTENER.handshakes
//! storage_handshake = "5s"                    # persist's storage::LISTENER.handshake_within
//! local_timeout = "2s"                        # plane::remote::LOCAL_TIMEOUT
//! operate_connections = 256                   # plane::limits::CONNECTIONS
//! operate_handshakes = 32                     # plane::limits::HANDSHAKES
//! operate_handshake = "10s"                   # secure_listener::HANDSHAKE_WITHIN
//! operate_act = "1s"                          # act_watch::OPERATE_ACT
//! sync_beat = "1s"                            # cluster's timing::BEAT
//! sync_silence = "3s"                         # cluster's timing::SILENCE
//! sync_handshake = "5s"                       # cluster's timing::HANDSHAKE
//! sync_watch = "50ms"                         # cluster's timing::WATCH
//! sync_connect = "2s"                         # cluster's timing::CONNECT
//! sync_write = "10s"                          # cluster's timing::WRITE
//! sync_retry = "50ms"                         # cluster's timing::RETRY
//! sync_retry_most = "1s"                      # cluster's timing::RETRY_MOST
//! sync_follow = "1m"                          # cluster's timing::FOLLOW
//! sync_connections = 256                      # cluster's timing::CONNECTIONS
//! sync_handshakes = 32                        # cluster's timing::HANDSHAKES
//! connect_retransmit = "1s"                   # net::RETRANSMISSION.first
//! connect_retransmissions = 1                 # net::RETRANSMISSION.times
//! ```

use std::time::Duration;

use configure::LocationSettings;
use net::accepting::Limits as Bounds;
mod timing;
use schedule::pace::Pace;
use serde::{Deserialize, Serialize};

use xcore::settings::Applies;

use crate::pool::Limits;

mod declared;
mod favor;
mod row;

pub use declared::TUNING;

/// The longest any `[tuning]` duration may be: an hour.
pub const LONGEST: Duration = Duration::from_hours(1);

/// `[tuning]` read: every value the node runs by, defaults taken.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Tuning {
    pub tcp_segment: usize,
    pub segments: usize,
    pub receive_threads_per_hardware_thread: usize,
    pub receive_idle: Duration,
    pub receive_poll: Duration,
    pub receive_sweep: Duration,
    pub receive_backoff: Duration,
    pub receive_drain: Duration,
    pub receive_handshake: Duration,
    pub receive_turn: Duration,
    pub node_receive_threads_per_hardware_thread: usize,
    pub receive_chunks_per_thread: usize,
    pub send_threads_per_hardware_thread: usize,
    pub send_idle: Duration,
    pub send_lease: Duration,
    pub send_scan: Duration,
    pub work_threads_per_hardware_thread: usize,
    pub work_scan: Duration,
    pub failed_window: usize,
    pub suspension_grace: Duration,
    pub dmq_grace: Duration,
    pub send_chunks_per_thread: usize,
    /// The ceiling of one Message held whole, in chunks; `None` where the
    /// node says none, and its byte budget is (`crate::budget::Ceiling`).
    pub whole_chunks: Option<usize>,
    /// Prefer Ledger references when collecting Batch members. Omit for automatic selection.
    pub batch_persist: Option<bool>,
    /// Stage Debatch Streams in Storage before publication. Omit for automatic selection.
    pub debatch_persist: Option<bool>,
    /// The threads of the node's large lane: the large Messages it carries
    /// in at once, and those it sends at once (`crate::budget::Lane`).
    pub large_threads: usize,
    /// The chunks of large Messages the large lane holds at once, per thread
    /// of it.
    pub large_chunks_per_thread: usize,
    pub stream_stall: Duration,
    /// How long pressure must last to be strain (`observe::pressure`).
    pub pressure_window: Duration,
    /// The share of its most, in percent, a resource is at its most at.
    pub exhausted_share: usize,
    pub storage_timeout: Duration,
    pub storage_pass_over: Duration,
    pub storage_beat: Option<Duration>,
    pub storage_silence: Option<Duration>,
    pub storage_witness_renew: Option<Duration>,
    pub storage_witness_retry: Option<Duration>,
    pub storage_kept: usize,
    pub storage_wait: Duration,
    pub storage_unwaited: usize,
    pub storage_writer_kept: usize,
    pub storage_receipt_limit: usize,
    pub storage_replay_window: Option<Duration>,
    pub storage_connections: usize,
    pub storage_handshakes: usize,
    pub storage_handshake: Duration,
    pub local_timeout: Duration,
    pub operate_connections: usize,
    pub operate_handshakes: usize,
    pub operate_handshake: Duration,
    pub operate_act: Duration,
    pub sync_beat: Duration,
    pub sync_silence: Duration,
    pub sync_handshake: Duration,
    pub sync_watch: Duration,
    pub sync_connect: Duration,
    pub sync_write: Duration,
    pub sync_retry: Duration,
    pub sync_retry_most: Duration,
    pub sync_follow: Duration,
    pub sync_connections: usize,
    pub sync_handshakes: usize,
    pub connect_retransmit: Duration,
    pub connect_retransmissions: usize,
}

impl Default for Tuning {
    /// Every default: what a node whose configuration says nothing of its
    /// tuning runs by.
    #[expect(clippy::unreachable, reason = "a default out of its bounds is a bug")]
    fn default() -> Self {
        Self::read(&LocationSettings::default()).unwrap_or_else(|problems| {
            unreachable!("the declaration's own defaults are refused: {problems:?}")
        })
    }
}

impl Tuning {
    /// `table` read through [`TUNING`], its `favor` moving defaults.
    ///
    /// # Errors
    /// Every key the declaration refuses, and every duration not above
    /// nothing or above [`LONGEST`], one sentence each.
    pub fn read(table: &LocationSettings) -> Result<Self, Vec<String>> {
        let given = favor::favored(table.given());
        let supplied = |key: &str| given.iter().any(|(name, _)| name == key);
        let read = TUNING.read(Applies::Both, &given).map_err(|refused| {
            refused
                .0
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
        })?;
        let count = |name| usize::try_from(read.integer(name)).unwrap_or(1);
        let mut problems = Vec::new();
        let mut duration = |name| {
            let duration = read.duration(name);
            if duration.is_zero() || duration > LONGEST {
                problems.push(format!(
                    "[tuning] reads \"{name}\" as a duration above nothing and at most an hour"
                ));
            }
            duration
        };
        let tuning = Self {
            tcp_segment: count("tcp_segment"),
            segments: count("segments"),
            receive_threads_per_hardware_thread: count("receive_threads_per_hardware_thread"),
            receive_idle: duration("receive_idle"),
            receive_poll: duration("receive_poll"),
            receive_sweep: duration("receive_sweep"),
            receive_backoff: duration("receive_backoff"),
            receive_drain: duration("receive_drain"),
            receive_handshake: duration("receive_handshake"),
            receive_turn: duration("receive_turn"),
            node_receive_threads_per_hardware_thread: count(
                "node_receive_threads_per_hardware_thread",
            ),
            receive_chunks_per_thread: count("receive_chunks_per_thread"),
            send_threads_per_hardware_thread: count("send_threads_per_hardware_thread"),
            send_idle: duration("send_idle"),
            send_lease: duration("send_lease"),
            send_scan: duration("send_scan"),
            work_threads_per_hardware_thread: count("work_threads_per_hardware_thread"),
            work_scan: duration("work_scan"),
            failed_window: count("failed_window"),
            suspension_grace: duration("suspension_grace"),
            dmq_grace: duration("dmq_grace"),
            send_chunks_per_thread: count("send_chunks_per_thread"),
            batch_persist: read.optional_boolean("batch_persist"),
            debatch_persist: read.optional_boolean("debatch_persist"),
            whole_chunks: read
                .optional_integer("whole_chunks")
                .and_then(|chunks| usize::try_from(chunks).ok()),
            large_threads: count("large_threads"),
            large_chunks_per_thread: count("large_chunks_per_thread"),
            stream_stall: duration("stream_stall"),
            pressure_window: duration("pressure_window"),
            exhausted_share: count("exhausted_share"),
            storage_timeout: duration("storage_timeout"),
            storage_pass_over: duration("storage_pass_over"),
            storage_beat: supplied("storage_beat").then(|| duration("storage_beat")),
            storage_silence: supplied("storage_silence").then(|| duration("storage_silence")),
            storage_witness_renew: supplied("storage_witness_renew")
                .then(|| duration("storage_witness_renew")),
            storage_witness_retry: supplied("storage_witness_retry")
                .then(|| duration("storage_witness_retry")),
            storage_kept: count("storage_kept"),
            storage_wait: duration("storage_wait"),
            storage_unwaited: count("storage_unwaited"),
            storage_writer_kept: count("storage_writer_kept"),
            storage_receipt_limit: count("storage_receipt_limit"),
            storage_replay_window: supplied("storage_replay_window")
                .then(|| read.duration("storage_replay_window")),
            storage_connections: count("storage_connections"),
            storage_handshakes: count("storage_handshakes"),
            storage_handshake: duration("storage_handshake"),
            local_timeout: duration("local_timeout"),
            operate_connections: count("operate_connections"),
            operate_handshakes: count("operate_handshakes"),
            operate_handshake: duration("operate_handshake"),
            operate_act: duration("operate_act"),
            sync_beat: duration("sync_beat"),
            sync_silence: duration("sync_silence"),
            sync_handshake: duration("sync_handshake"),
            sync_watch: duration("sync_watch"),
            sync_connect: duration("sync_connect"),
            sync_write: duration("sync_write"),
            sync_retry: duration("sync_retry"),
            sync_retry_most: duration("sync_retry_most"),
            sync_follow: duration("sync_follow"),
            sync_connections: count("sync_connections"),
            sync_handshakes: count("sync_handshakes"),
            connect_retransmit: duration("connect_retransmit"),
            connect_retransmissions: count("connect_retransmissions"),
        };
        if tuning
            .storage_replay_window
            .is_some_and(|span| span.is_zero())
        {
            problems.push("[tuning] storage_replay_window must be positive".to_string());
        }
        if problems.is_empty() {
            Ok(tuning)
        } else {
            Err(problems)
        }
    }

    /// The admission and retention policy applied by each Storage primary.
    #[must_use]
    pub const fn storage_receipts(&self) -> persist::storage::ReceiptPolicy {
        persist::storage::ReceiptPolicy {
            limit: self.storage_receipt_limit,
            window: self.storage_replay_window,
        }
    }

    /// The window pressure is read across and the share at which a
    /// resource is at its most (ADR-0076 clause 2).
    #[must_use]
    pub fn pressure(&self) -> observe::Limits {
        observe::Limits {
            window: self.pressure_window,
            exhausted_share: u8::try_from(self.exhausted_share).unwrap_or(100),
        }
    }

    /// The size a Stream is written to the Ledger in: [`Self::segments`]
    /// TCP segments of [`Self::tcp_segment`] bytes.
    #[must_use]
    pub const fn chunk(&self) -> usize {
        self.segments * self.tcp_segment
    }

    /// A Receive Location's pool on this machine.
    #[must_use]
    pub fn receive(&self) -> Limits {
        Limits::per_hardware_thread(self.receive_threads_per_hardware_thread, self.receive_idle)
    }

    /// The arrivals the node carries at once across all its Receive
    /// Locations, beside each Location's own pool: its most is the node's
    /// carry budget (`crate::budget::NodeBudget`).
    #[must_use]
    pub fn node_receive(&self) -> Limits {
        Limits::per_hardware_thread(
            self.node_receive_threads_per_hardware_thread,
            self.receive_idle,
        )
    }

    /// How a Receive Location rests before it asks a polled transport
    /// again.
    #[must_use]
    pub const fn pace(&self) -> Pace {
        Pace {
            poll: self.receive_poll,
            sweep: self.receive_sweep,
            backoff: self.receive_backoff,
            drain: self.receive_drain,
        }
    }

    /// The node's Send pool on this machine.
    #[must_use]
    pub fn send(&self) -> Limits {
        Limits::per_hardware_thread(self.send_threads_per_hardware_thread, self.send_idle)
    }

    /// The node's Work pool on this machine — its threads its own, each
    /// idle for a send thread's idle time before it ends — and how often
    /// its Work Process step reads every queue it runs. The pool's most
    /// bounds the turns the step holds too (ADR-0066, amendment 2026-11-12).
    #[must_use]
    pub fn work(&self) -> (Limits, Duration) {
        let pool =
            Limits::per_hardware_thread(self.work_threads_per_hardware_thread, self.send_idle);
        (pool, self.work_scan)
    }

    /// What bounds each of the node's operate listeners.
    #[must_use]
    pub const fn operate(&self) -> Bounds {
        Bounds {
            connections: self.operate_connections,
            handshakes: self.operate_handshakes,
            handshake_within: self.operate_handshake,
        }
    }

    /// What bounds the listener of the node's own Storage node, where it
    /// serves one (`persist::storage::StorageServer::limit`).
    #[must_use]
    pub const fn storage_listener(&self) -> Bounds {
        Bounds {
            connections: self.storage_connections,
            handshakes: self.storage_handshakes,
            handshake_within: self.storage_handshake,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::assert_matches;

    use super::*;
    use crate::budget::{
        NODE_RECEIVE_THREADS_PER_HARDWARE_THREAD, RECEIVE_CHUNKS_PER_THREAD, SEND_CHUNKS_PER_THREAD,
    };
    use crate::plane::remote::LOCAL_TIMEOUT;
    use crate::pool::{RECEIVE_IDLE, RECEIVE_THREADS_PER_HARDWARE_THREAD};
    use crate::send_step::{
        FAILED_WINDOW, SEND_IDLE, SEND_LEASE, SEND_SCAN, SEND_THREADS_PER_HARDWARE_THREAD,
    };
    use persist::storage::{client, standby};

    /// `text` read as a `[tuning]` table.
    #[expect(
        clippy::unwrap_in_result,
        reason = "the test's own TOML: a failed parse is the test failing"
    )]
    pub(super) fn read(text: &str) -> Result<Tuning, Vec<String>> {
        Tuning::read(&LocationSettings(text.parse().expect("TOML")))
    }

    /// `[tuning]` as the cluster file `text` slices it for the node `name`.
    #[expect(
        clippy::unwrap_in_result,
        reason = "the test's own cluster file: a failed slice is the test failing"
    )]
    pub(super) fn sliced(text: &str, name: &str) -> Result<Tuning, Vec<String>> {
        let slice = configure::cluster::slice(text, name).expect("sliced");
        let document = configure::parse_toml(&slice).expect("read");
        Tuning::read(&document.tuning)
    }

    #[test]
    fn the_declaration_is_sound_and_its_defaults_are_the_constants() {
        TUNING.assert_sound();
        let tuning = Tuning::default();
        assert_eq!(tuning.chunk(), crate::ledger::CHUNK);
        assert_eq!(tuning.receive_idle, RECEIVE_IDLE);
        assert_eq!(tuning.pace(), Pace::default());
        assert_eq!(tuning.storage_timeout, client::TIMEOUT);
        assert_eq!(tuning.storage_pass_over, client::PASS_OVER);
        assert_eq!(
            (
                tuning.storage_beat,
                tuning.storage_silence,
                tuning.storage_kept
            ),
            (None, None, standby::KEPT)
        );
        assert_eq!(tuning.storage_wait, persist::storage::HOLD);
        assert_eq!(tuning.storage_unwaited, persist::storage::UNWAITED);
        assert_eq!(tuning.storage_writer_kept, persist::storage::WRITER_KEPT);
        assert_eq!(tuning.local_timeout, LOCAL_TIMEOUT);
        assert_eq!(tuning.operate(), crate::plane::limits::OPERATE);
        assert_eq!(tuning.storage_listener(), persist::storage::LISTENER);
        assert_eq!(tuning.sync(), xcluster::Timing::default());
        let said = read("sync_beat = \"250ms\"\nsync_follow = \"5s\"").expect("read");
        assert_eq!(
            (said.sync().beat, said.sync().follow, said.sync().silence),
            (
                Duration::from_millis(250),
                Duration::from_secs(5),
                xcluster::timing::SILENCE
            )
        );
        assert_eq!(tuning.receive_handshake, transport::guard::HANDSHAKE);
        assert_eq!(tuning.receive_turn, transport::serving::TURN);
        assert_eq!(tuning.retransmission(), net::RETRANSMISSION);
        assert_eq!(
            tuning.receive().most,
            RECEIVE_THREADS_PER_HARDWARE_THREAD * crate::pool::hardware_threads()
        );
        assert_eq!(
            tuning.send().most,
            SEND_THREADS_PER_HARDWARE_THREAD * crate::pool::hardware_threads()
        );
        assert_eq!(
            (tuning.send_idle, tuning.send_lease, tuning.send_scan),
            (SEND_IDLE, SEND_LEASE, SEND_SCAN)
        );
        assert_eq!(
            tuning.work().0.most,
            crate::work_step::WORK_THREADS_PER_HARDWARE_THREAD * crate::pool::hardware_threads()
        );
        assert_eq!(tuning.work(), (tuning.send(), crate::work_step::WORK_SCAN));
        assert_eq!(tuning.failed_window, FAILED_WINDOW);
        assert_eq!(tuning.suspension_grace, Duration::from_mins(15));
        assert_eq!(tuning.dmq_grace, Duration::from_mins(15));
        assert_eq!(tuning.stream_stall, crate::stream_share::STREAM_STALL);
        assert_eq!(tuning.pressure(), observe::Limits::default());
        let said = read("pressure_window = \"5m\"\nexhausted_share = 75").expect("read");
        assert_eq!(
            (said.pressure().window, said.pressure().exhausted_share),
            (Duration::from_mins(5), 75)
        );
        assert_matches!(
            read("exhausted_share = 101"),
            Err(_),
            "a share is at most all"
        );
        assert_eq!(
            tuning.node_receive().most,
            NODE_RECEIVE_THREADS_PER_HARDWARE_THREAD * crate::pool::hardware_threads()
        );
        assert_eq!(
            (
                tuning.receive_chunks_per_thread,
                tuning.send_chunks_per_thread
            ),
            (RECEIVE_CHUNKS_PER_THREAD, SEND_CHUNKS_PER_THREAD)
        );
        assert_eq!((tuning.batch_persist, tuning.debatch_persist), (None, None));
        let explicit = read("batch_persist = true\ndebatch_persist = false").expect("persistence");
        assert_eq!(
            (explicit.batch_persist, explicit.debatch_persist),
            (Some(true), Some(false))
        );
        assert_eq!(tuning.whole_chunks, None, "the byte budget's, worked out");
        assert_eq!(
            (tuning.large_threads, tuning.large_chunks_per_thread),
            (
                crate::budget::LARGE_THREADS,
                crate::budget::LARGE_CHUNKS_PER_THREAD
            )
        );
    }

    #[test]
    fn what_a_node_says_is_what_it_runs_by() {
        let tuning = read(
            "tcp_segment = 1440\nsegments = 8\nreceive_threads_per_hardware_thread = 4\n\
             receive_idle = \"30s\"\nstorage_timeout = \"250ms\"\nstorage_pass_over = \"2s\"\n\
             send_threads_per_hardware_thread = 3\nsend_idle = \"20s\"\nsend_lease = \"5s\"\n\
             send_scan = \"200ms\"\nwork_scan = \"300ms\"\nreceive_poll = \"100ms\"\n\
             work_threads_per_hardware_thread = 5\n\
             receive_backoff = \"2s\"\n\
             receive_sweep = \"3s\"\n\
             receive_drain = \"250ms\"\nlocal_timeout = \"500ms\"\nfailed_window = 12\nsuspension_grace = \"2m\"\ndmq_grace = \"5m\"\n\
             node_receive_threads_per_hardware_thread = 5\nreceive_chunks_per_thread = 3\n\
             send_chunks_per_thread = 9\nstream_stall = \"40ms\"\noperate_connections = 8\n\
             operate_handshakes = 2\noperate_handshake = \"750ms\"\nstorage_wait = \"10s\"\n\
             storage_unwaited = 64\noperate_act = \"250ms\"\nconnect_retransmit = \"300ms\"\n\
             connect_retransmissions = 0\nstorage_writer_kept = 32\nstorage_connections = 40\n\
             storage_handshakes = 4\nstorage_handshake = \"2s\"\nsync_connections = 12\n\
             sync_handshakes = 3\nwhole_chunks = 7\nlarge_threads = 3\n\
             large_chunks_per_thread = 5\n",
        )
        .expect("reads");
        assert_eq!(tuning.whole_chunks, Some(7));
        assert_eq!(
            (tuning.large_threads, tuning.large_chunks_per_thread),
            (3, 5)
        );
        assert_eq!(
            crate::budget::Ceiling::node(&tuning).bytes(),
            7 * tuning.chunk() as u64,
            "in chunks of the node's own"
        );
        // What bounds the node's own Storage node's listener, and its sync
        // listener, against a peer that holds it up.
        assert_eq!(
            tuning.storage_listener(),
            Bounds {
                connections: 40,
                handshakes: 4,
                handshake_within: Duration::from_secs(2),
            }
        );
        assert_eq!(
            (tuning.sync().connections, tuning.sync().handshakes),
            (12, 3)
        );
        // What every Storage node's writer keeps: the only one's, and a
        // primary's among several, through what bounds its dealings.
        assert_eq!(tuning.storage_writer_kept, 32);
        assert_eq!(tuning.storage().writer_kept, 32);
        assert_eq!(tuning.storage_wait, Duration::from_secs(10));
        assert_eq!(tuning.operate_act, Duration::from_millis(250));
        assert_eq!(
            tuning.retransmission(),
            net::Retransmission {
                first: Duration::from_millis(300),
                times: 0,
            }
        );
        // Every Storage node's watch bound: the only one's, and a primary's
        // among several, through what bounds its dealings with the others.
        assert_eq!(tuning.storage_unwaited, 64);
        assert_eq!(tuning.storage().unwaited, 64);
        assert_eq!(
            tuning.operate(),
            Bounds {
                connections: 8,
                handshakes: 2,
                handshake_within: Duration::from_millis(750),
            }
        );
        assert_eq!(tuning.failed_window, 12);
        assert_eq!(tuning.suspension_grace, Duration::from_mins(2));
        assert_eq!(tuning.dmq_grace, Duration::from_mins(5));
        assert_eq!(
            tuning.node_receive().most,
            5 * crate::pool::hardware_threads()
        );
        assert_eq!(
            (
                tuning.receive_chunks_per_thread,
                tuning.send_chunks_per_thread
            ),
            (3, 9)
        );
        assert_eq!(tuning.local_timeout, Duration::from_millis(500));
        assert_eq!(tuning.send().most, 3 * crate::pool::hardware_threads());
        assert_eq!(tuning.send_lease, Duration::from_secs(5));
        assert_eq!(tuning.send_scan, Duration::from_millis(200));
        assert_eq!(tuning.work().1, Duration::from_millis(300));
        // The Work pool's threads are its own, never the Send pool's.
        assert_eq!(tuning.work().0.most, 5 * crate::pool::hardware_threads());
        assert_eq!(tuning.stream_stall, Duration::from_millis(40));
        assert_eq!(
            tuning.pace(),
            Pace {
                poll: Duration::from_millis(100),
                sweep: Duration::from_secs(3),
                backoff: Duration::from_secs(2),
                drain: Duration::from_millis(250),
            }
        );
        assert_eq!(tuning.chunk(), 8 * 1440);
        assert_eq!(tuning.receive_idle, Duration::from_secs(30));
        assert_eq!(tuning.storage_timeout, Duration::from_millis(250));
        assert_eq!(tuning.storage_pass_over, Duration::from_secs(2));
        assert_eq!(tuning.receive().most, 4 * crate::pool::hardware_threads());
    }

    #[test]
    fn an_unknown_key_a_wrong_kind_and_a_value_out_of_bounds_are_refused_in_words() {
        let refused = read(
            "segments = 0\ntcp_segment = \"1460\"\ncolor = \"lime\"\nreceive_idle = \"0s\"\n\
             storage_timeout = \"2h\"\nwork_threads_per_hardware_thread = 65\n",
        )
        .expect_err("refused");
        let said = refused.join("\n");
        let words = [
            "segments",
            "tcp_segment",
            "color",
            "work_threads_per_hardware_thread",
            "[tuning]",
        ];
        for word in words {
            assert!(said.contains(word), "names {word}: {said}");
        }
        let durations = read("receive_idle = \"0s\"\nstorage_timeout = \"2h\"\n")
            .expect_err("refused")
            .join("\n");
        assert!(durations.contains("receive_idle") && durations.contains("storage_timeout"));
        // A scan of nothing would ask Xmip Storage without pause, every
        // wait on a step's queues bounded by it (`crate::queue_watch`).
        let scans = read("send_scan = \"0ms\"\nwork_scan = \"0s\"\nstorage_wait = \"0s\"\n")
            .expect_err("refused")
            .join("\n");
        for key in ["send_scan", "work_scan", "storage_wait"] {
            assert!(scans.contains(key), "{key}: {scans}");
        }
        // A connect that waits no time for an answer, or sends its SYN more
        // often than any system's own setting allows; a ceiling of nothing,
        // or of more than a node's memory could hold of one Message.
        for (said, key) in [
            ("connect_retransmit = \"0s\"\n", "connect_retransmit"),
            ("connect_retransmissions = 9\n", "connect_retransmissions"),
            ("whole_chunks = 0\n", "whole_chunks"),
            ("whole_chunks = 1048577\n", "whole_chunks"),
            ("whole_chunks = \"64MiB\"\n", "whole_chunks"),
        ] {
            let refused = read(said).expect_err("refused").join("\n");
            assert!(refused.contains(key), "{key}: {refused}");
        }
    }

    #[test]
    fn a_receive_turn_is_as_the_cluster_toml_says_the_node_s_own_winning() {
        let cluster = configure::fixture::test_cluster();
        let (first, second) = (&cluster.node(0).name, &cluster.node(1).name);
        let text = format!(
            "[service]\nname = \"xmip\"\ncluster_name = \"{}\"\n\n\
             [tuning]\nreceive_turn = \"90s\"\n\n\
             [nodes.{first}.tuning]\nreceive_turn = \"20s\"\n\n[nodes.{second}]\n",
            cluster.name
        );
        let node = |text: &str, name: &str| sliced(text, name).map(|tuning| tuning.receive_turn);
        assert_eq!(node(&text, first), Ok(Duration::from_secs(20)));
        assert_eq!(node(&text, second), Ok(Duration::from_secs(90)));
        let unsaid = text.replace("receive_turn", "receive_idle");
        assert_eq!(node(&unsaid, second), Ok(transport::serving::TURN));
        for out in ["\"0s\"", "\"2h\"", "60"] {
            let refused = text.replace("\"90s\"", out);
            let said = node(&refused, second).expect_err(out).join("\n");
            assert!(said.contains("receive_turn"), "{out}: {said}");
        }
    }

    #[test]
    fn a_connect_retransmits_as_the_cluster_toml_says_the_node_s_own_winning() {
        let cluster = configure::fixture::test_cluster();
        let (first, second) = (&cluster.node(0).name, &cluster.node(1).name);
        let text = format!(
            "[service]\nname = \"xmip\"\ncluster_name = \"{}\"\n\n\
             [tuning]\nconnect_retransmissions = 0\n\n\
             [nodes.{first}.tuning]\nconnect_retransmit = \"250ms\"\n\n[nodes.{second}]\n",
            cluster.name
        );
        let node = |name: &str| sliced(&text, name).expect("tuning").retransmission();
        let quick = Duration::from_millis(250);
        assert_eq!(
            node(first),
            net::Retransmission {
                first: quick,
                times: 0
            }
        );
        assert_eq!(
            node(second),
            net::Retransmission {
                first: net::RETRANSMISSION.first,
                times: 0
            }
        );
    }

    #[test]
    fn what_a_storage_writer_keeps_is_as_the_cluster_toml_says_the_node_s_winning() {
        let cluster = configure::fixture::test_cluster();
        let (first, second) = (&cluster.node(0).name, &cluster.node(1).name);
        let text = format!(
            "[service]\nname = \"xmip\"\ncluster_name = \"{}\"\n\n\
             [tuning]\nstorage_writer_kept = 1024\n\n\
             [nodes.{first}.tuning]\nstorage_writer_kept = 0\n\n[nodes.{second}]\n",
            cluster.name
        );
        let node =
            |text: &str, name: &str| sliced(text, name).map(|tuning| tuning.storage().writer_kept);
        assert_eq!(node(&text, first), Ok(0), "none kept: each read");
        assert_eq!(node(&text, second), Ok(1024));
        // The ceiling of a Message held whole, the same way: the cluster's,
        // the node's own winning, and the byte budget where neither says.
        let ceiling = |text: &str, name: &str| sliced(text, name).map(|tuning| tuning.whole_chunks);
        let whole = text
            .replace("storage_writer_kept = 1024", "whole_chunks = 100")
            .replace("storage_writer_kept = 0", "whole_chunks = 2");
        assert_eq!(ceiling(&whole, first), Ok(Some(2)));
        assert_eq!(ceiling(&whole, second), Ok(Some(100)));
        assert_eq!(ceiling(&text, second), Ok(None), "the byte budget's");
        let unsaid = text.replace("storage_writer_kept", "storage_unwaited");
        assert_eq!(node(&unsaid, second), Ok(persist::storage::WRITER_KEPT));
        for out in ["68719476737", "-1", "\"many\""] {
            let refused = text.replace("1024", out);
            let said = node(&refused, second).expect_err(out).join("\n");
            assert!(said.contains("storage_writer_kept"), "{out}: {said}");
        }
    }

    #[test]
    fn witness_retry_cap_is_optional_and_independent() {
        assert_eq!(read("").expect("defaults").cadence().witness_retry, None);
        let policy = read("storage_witness_retry = \"350ms\"")
            .expect("valid tuning")
            .cadence();
        assert_eq!(policy.witness_retry, Some(Duration::from_millis(350)));
        assert_eq!(policy.witness_renew, None);
        assert!(read("storage_witness_retry = \"0ms\"").is_err());
    }

    #[test]
    fn witness_renewal_is_optional_and_positive() {
        assert_eq!(read("").expect("defaults").cadence().witness_renew, None);
        let tuning = read("storage_witness_renew = \"250ms\"").expect("valid tuning");
        assert_eq!(
            tuning.cadence().witness_renew,
            Some(Duration::from_millis(250))
        );
        assert!(read("storage_witness_renew = \"0ms\"").is_err());
    }

    #[test]
    fn receipt_expiry_is_opt_in_and_independent_of_heartbeat_timeouts() {
        assert_eq!(
            Tuning::default().storage_receipts(),
            persist::storage::ReceiptPolicy::DEFAULT
        );
        let policy = read(
            r#"storage_receipt_limit = 5
storage_replay_window = "168h""#,
        )
        .expect("week")
        .storage_receipts();
        assert_eq!(policy.limit, 5);
        assert_eq!(policy.window, Some(Duration::from_hours(168)));
        assert!(read("storage_receipt_limit = 0").is_err());
        assert!(read(r#"storage_replay_window = "0s""#).is_err());
    }

    #[test]
    fn storage_overrides_are_independent_even_at_the_old_defaults() {
        let ms = Duration::from_millis;
        let intervals = |settings| {
            let value = read(settings).expect("valid tuning").storage();
            (value.beat, value.silence)
        };
        assert_eq!(intervals("storage_timeout = \"2s\""), (ms(40), ms(400)));
        assert_eq!(
            intervals("storage_timeout = \"2s\"\nstorage_beat = \"100ms\""),
            (ms(100), ms(1000))
        );
        assert_eq!(
            intervals("storage_timeout = \"2s\"\nstorage_silence = \"1s\""),
            (ms(40), ms(1000))
        );
        assert_eq!(
            intervals("storage_beat = \"50ms\"\nstorage_silence = \"700ms\""),
            (ms(50), ms(700))
        );
        assert!(read("storage_beat = \"0ms\"").is_err());
    }
}
