//! What `[tuning]` may say: each key, its kind, its bounds and its default,
//! declared once (`super`).

use observe::pressure;
use persist::storage::{client, standby};
use schedule::pace::{RECEIVE_BACKOFF, RECEIVE_DRAIN, RECEIVE_POLL, RECEIVE_SWEEP};
use xcluster::timing;
use xcore::settings::Settings;

use super::favor::FAVORS;
use super::row::{choice, count, duration, measured, optional};
use crate::act_watch::OPERATE_ACT;
use crate::budget::{
    LARGE_CHUNKS_PER_THREAD, LARGE_THREADS, NODE_RECEIVE_THREADS_PER_HARDWARE_THREAD,
    RECEIVE_CHUNKS_PER_THREAD, SEND_CHUNKS_PER_THREAD,
};
use crate::ledger::SEGMENTS;
use crate::plane::limits;
use crate::plane::remote::LOCAL_TIMEOUT;
use crate::pool::{RECEIVE_IDLE, RECEIVE_THREADS_PER_HARDWARE_THREAD};
use crate::secure_listener::HANDSHAKE_WITHIN;
use crate::send_step::{
    FAILED_WINDOW, SEND_IDLE, SEND_LEASE, SEND_SCAN, SEND_THREADS_PER_HARDWARE_THREAD,
};
use crate::stream_share::STREAM_STALL;
use crate::work_step::{WORK_SCAN, WORK_THREADS_PER_HARDWARE_THREAD};

/// What `[tuning]` may say, each key's kind, bounds and default.
pub const TUNING: &Settings = &Settings {
    technology: "[tuning]",
    settings: &[
        choice(
            "favor",
            FAVORS,
            "What the node favors where a key trades one for the other: speed, every key at \
             its default, or resources, fewer threads in each Receive Location's pool, some \
             25% less memory at its peak through a burst of small files for some 3% of its \
             speed. It moves only the defaults of the keys whose meaning names it, never what \
             the node takes; a key set by hand wins.",
        ),
        count(
            "tcp_segment",
            (536, 9000),
            transport::TCP_SEGMENT,
            "The bytes one TCP segment carries on this node's network, a chunk's unit.",
        ),
        count(
            "segments",
            (1, 1024),
            SEGMENTS,
            "The TCP segments one chunk of a Stream written to the Ledger holds.",
        ),
        count(
            "receive_threads_per_hardware_thread",
            (1, 64),
            RECEIVE_THREADS_PER_HARDWARE_THREAD,
            "The most threads a Receive Location's pool runs per hardware thread; 1 where \
             favor is resources.",
        ),
        duration(
            "receive_idle",
            RECEIVE_IDLE,
            "How long a receive thread with nothing to do waits before it ends.",
        ),
        duration(
            "receive_poll",
            RECEIVE_POLL,
            "How long a polled Receive Location that found nothing rests.",
        ),
        duration(
            "receive_sweep",
            RECEIVE_SWEEP,
            "How long a Receive Location whose far end tells it of a change rests when no word \
             comes: its recovery sweep.",
        ),
        duration(
            "receive_backoff",
            RECEIVE_BACKOFF,
            "How long a polled Receive Location rests after a failure that may mend.",
        ),
        duration(
            "receive_drain",
            RECEIVE_DRAIN,
            "How long a stopping Receive Location goes on taking what its far end already let \
             go of.",
        ),
        duration(
            "receive_handshake",
            transport::guard::HANDSHAKE,
            "The most each read of a TLS handshake a Receive Location terminates waits on the \
             client, apart from the Location's own wait.",
        ),
        duration(
            "receive_turn",
            transport::serving::TURN,
            "The most one caller's turn on a Receive Location takes, every read of it given only \
             what is left; a caller past it is turned away.",
        ),
        count(
            "node_receive_threads_per_hardware_thread",
            (1, 256),
            NODE_RECEIVE_THREADS_PER_HARDWARE_THREAD,
            "The most arrivals the node carries at once across all its Receive Locations, per \
             hardware thread.",
        ),
        count(
            "receive_chunks_per_thread",
            (1, 4096),
            RECEIVE_CHUNKS_PER_THREAD,
            "The chunks of Streams the node's carries hold at once, per arrival the node carries \
             at once.",
        ),
        count(
            "send_threads_per_hardware_thread",
            (1, 64),
            SEND_THREADS_PER_HARDWARE_THREAD,
            "The most threads the Send pool runs per hardware thread.",
        ),
        duration(
            "send_idle",
            SEND_IDLE,
            "How long a send thread with nothing to do waits before it ends.",
        ),
        duration(
            "send_lease",
            SEND_LEASE,
            "How long a claim on a Message holds before it lapses, unless renewed.",
        ),
        duration(
            "send_scan",
            SEND_SCAN,
            "How often the queues this node sends are read for unclaimed Messages, apart from as \
             soon as another node puts one in: the bound on one wait.",
        ),
        count(
            "work_threads_per_hardware_thread",
            (1, 64),
            WORK_THREADS_PER_HARDWARE_THREAD,
            "The most threads the Work pool runs per hardware thread, and so the most turns the \
             Work Process step holds at once.",
        ),
        duration(
            "work_scan",
            WORK_SCAN,
            "How often the queues of the Work Processes this node runs are read, apart from as \
             soon as another node puts a Message in one: the bound on one wait.",
        ),
        duration(
            "suspension_grace",
            std::time::Duration::from_mins(15),
            "Time a suspended Message may wait before Operators see an error.",
        ),
        duration(
            "dmq_grace",
            std::time::Duration::from_mins(15),
            "Time an unmatched Message may remain in DMQ before Operators see an error.",
        ),
        count(
            "failed_window",
            (1, 10_000),
            FAILED_WINDOW,
            "The oldest failed Messages of each Send Port the node keeps and publishes.",
        ),
        count(
            "send_chunks_per_thread",
            (1, 65_536),
            SEND_CHUNKS_PER_THREAD,
            "The chunks of Messages the node's sends hold at once, per thread of the Send pool.",
        ),
        super::row::persistence(
            "batch_persist",
            "Collect Batch members through Ledger references. Omit for automatic selection.",
        ),
        super::row::persistence(
            "debatch_persist",
            "Stage Debatch children in Storage. Omit for automatic selection.",
        ),
        optional(
            "whole_chunks",
            (1, 1_048_576),
            "The node's ceiling, in chunks: the most of one Message a step that must hold it \
             whole takes — a bound schema, a path into its content, a transport that gathers \
             it. A Message above it is large: a Receive Location without allow_large_message \
             refuses it in words before its sender is told, and routing sends it only to a \
             destination that takes large Messages. Where it says nothing, the smaller of the \
             node's byte budgets, its carries' and its sends'.",
        ),
        count(
            "large_threads",
            (1, 4096),
            LARGE_THREADS,
            "The threads of the node's large lane: the large Messages — over the ceiling, at a \
             Location or Port with allow_large_message — it carries in at once, and those it \
             sends at once, apart from the small ones' places.",
        ),
        count(
            "large_chunks_per_thread",
            (1, 65_536),
            LARGE_CHUNKS_PER_THREAD,
            "The chunks of large Messages the node's large lane holds at once, per thread of \
             it: its byte budget for what it carries in, and for what it sends.",
        ),
        duration(
            "stream_stall",
            STREAM_STALL,
            "How long a send taking no chunk of a Stream holds the sends of it ahead back before \
             they leave it behind to read from Storage.",
        ),
        duration(
            "pressure_window",
            pressure::WINDOW,
            "How long work must wait for room in a resource the node bounds, arrivals \
             outrunning completions and the oldest wait growing, before the resource is said \
             Stressed: pressure sustained, not a queue's depth.",
        ),
        count(
            "exhausted_share",
            (1, 100),
            pressure::EXHAUSTED_SHARE as usize,
            "The share of a resource's most, in percent, it holds when it is at its most: \
             Stressed and holding this much, it is said Exhausted.",
        ),
        duration(
            "storage_timeout",
            client::TIMEOUT,
            "What bounds each connect to and each read from a Storage node.",
        ),
        duration(
            "storage_pass_over",
            client::PASS_OVER,
            "How long a Storage node that did not answer is asked only after the rest.",
        ),
        measured(
            "storage_beat",
            "Override the idle heartbeat interval calculated from Storage peer round trips.",
        ),
        measured(
            "storage_witness_retry",
            "Limit a refused witness reservation wait. Defaults to Storage peer silence.",
        ),
        measured(
            "storage_witness_renew",
            "Override the writer renewal interval calculated from peer silence and witness replies.",
        ),
        measured(
            "storage_silence",
            "Override the measured wait for a Storage peer, how often a primary asks the \
             others what they are, and the least time between two rounds of asking them again \
             for a node's certificate none presented.",
        ),
        count(
            "storage_kept",
            (1_048_576, 68_719_476_736),
            standby::KEPT,
            "The bytes of each database's writes a primary keeps for a standby behind it.",
        ),
        duration(
            "storage_wait",
            persist::storage::HOLD,
            "The longest a Storage node holds one node's wait on its queues before it answers \
             that nothing moved.",
        ),
        count(
            "storage_unwaited",
            (0, 4_194_304),
            persist::storage::UNWAITED,
            "How many of what no node waits on now a Storage node keeps where its writer left it, \
             so a wait on one again reads nothing; past it the longest unwaited is let go and \
             read again when next waited on.",
        ),
        count(
            "storage_receipt_limit",
            (1, 2_147_483_647),
            persist::storage::ReceiptPolicy::DEFAULT.limit,
            "Maximum indexed Receive receipts per Ledger. At capacity, only known sources can retry.",
        ),
        measured(
            "storage_replay_window",
            "Minimum time to retain a Receive receipt from first publication. Omit to keep indefinitely.",
        ),
        count(
            "storage_writer_kept",
            (0, 68_719_476_736),
            persist::storage::WRITER_KEPT,
            "The bytes of the records it wrote a Storage node's writer keeps, so a write that \
             decides on one does not read it from the store; past them the first kept is let go \
             and read again by the next write that asks.",
        ),
        count(
            "storage_connections",
            (1, 65_536),
            persist::storage::LISTENER.connections,
            "The connections the node's own Storage node answers at once; one past them is \
             closed as it is accepted.",
        ),
        count(
            "storage_handshakes",
            (1, 4096),
            persist::storage::LISTENER.handshakes,
            "The connections to the node's own Storage node that may be in their handshake at \
             once; one past them is closed as it is accepted.",
        ),
        duration(
            "storage_handshake",
            persist::storage::LISTENER.handshake_within,
            "How long a handshake with the node's own Storage node may take in all, however it \
             is read.",
        ),
        duration(
            "local_timeout",
            LOCAL_TIMEOUT,
            "How long a surface's call to this node's local endpoint waits for it.",
        ),
        count(
            "operate_connections",
            (1, 65_536),
            limits::CONNECTIONS,
            "The connections each operate listener of this node answers at once; one past them \
             is closed as it is accepted.",
        ),
        count(
            "operate_handshakes",
            (1, 4096),
            limits::HANDSHAKES,
            "The connections to the operate listener that may be in their handshake at once; \
             one past them is closed as it is accepted.",
        ),
        duration(
            "operate_handshake",
            HANDSHAKE_WITHIN,
            "How long a handshake with the operate listener may take in all, however it is read.",
        ),
        duration(
            "operate_act",
            OPERATE_ACT,
            "How long this node, as the door an operator's act is asked at, holds the asker's \
             call while the node it is asked of takes it; past it the asker is told the act is \
             asked, and its node takes it as soon as it runs.",
        ),
        duration(
            "sync_beat",
            timing::BEAT,
            "How often an idle sync link says it is alive.",
        ),
        duration(
            "sync_silence",
            timing::SILENCE,
            "How long a sync link may say nothing before it is taken for broken.",
        ),
        duration(
            "sync_handshake",
            timing::HANDSHAKE,
            "How long a sync link's TLS handshake may take: in all, however it is read, where \
             the sync listener answers it; each read where the node links to another.",
        ),
        duration(
            "sync_watch",
            timing::WATCH,
            "How often a sync link waiting to read looks whether its side is ending.",
        ),
        duration(
            "sync_connect",
            timing::CONNECT,
            "The most a connect to another member's sync listener waits.",
        ),
        duration(
            "sync_write",
            timing::WRITE,
            "The most a sync link's write waits on a node that does not read.",
        ),
        duration(
            "sync_retry",
            timing::RETRY,
            "The first wait before a member that could not be reached is tried again, \
             doubled each time it is not.",
        ),
        duration(
            "sync_retry_most",
            timing::RETRY_MOST,
            "The longest wait before a member that could not be reached is tried again.",
        ),
        duration(
            "sync_follow",
            timing::FOLLOW,
            "How often the cluster's members are read again when nothing says they changed.",
        ),
        count(
            "sync_connections",
            (1, 65_536),
            timing::CONNECTIONS,
            "The connections the node's sync listener answers at once; one past them is closed \
             as it is accepted.",
        ),
        count(
            "sync_handshakes",
            (1, 4096),
            timing::HANDSHAKES,
            "The connections to the sync listener that may be in their handshake at once; one \
             past them is closed as it is accepted.",
        ),
        duration(
            "connect_retransmit",
            net::RETRANSMISSION.first,
            "How long a TCP connect waits for the peer's answer before it sends its SYN again, \
             each later wait twice the one before: the initial retransmission timeout, at most \
             65,534 ms on Windows.",
        ),
        count(
            "connect_retransmissions",
            (0, 8),
            net::RETRANSMISSION.times as usize,
            "How many times a TCP connect sends a SYN nobody answered again; a refusal is \
             answered at once and never asked again.",
        ),
    ],
};
