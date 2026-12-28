//! Translate configuration into sync, network and Storage timing policies.
use super::Tuning;
use persist::storage::standby::{Cadence, Timings};
use xcluster::Timing;

impl Tuning {
    /// Every bound the node's sync plane runs by (`xcluster::sync`).
    #[must_use]
    pub const fn sync(&self) -> Timing {
        Timing {
            beat: self.sync_beat,
            silence: self.sync_silence,
            handshake: self.sync_handshake,
            watch: self.sync_watch,
            connect: self.sync_connect,
            write: self.sync_write,
            retry: self.sync_retry,
            retry_most: self.sync_retry_most,
            follow: self.sync_follow,
            connections: self.sync_connections,
            handshakes: self.sync_handshakes,
        }
    }

    /// How every TCP connect the node's process makes sends a SYN nobody
    /// answered again (`net::connect`), which the node lends the process as
    /// it starts.
    #[must_use]
    pub fn retransmission(&self) -> net::Retransmission {
        net::Retransmission {
            first: self.connect_retransmit,
            times: u8::try_from(self.connect_retransmissions).unwrap_or(u8::MAX),
        }
    }

    /// Storage peer intervals explicitly set in the node or cluster.
    pub(crate) const fn cadence(&self) -> Cadence {
        Cadence {
            beat: self.storage_beat,
            silence: self.storage_silence,
            witness_renew: self.storage_witness_renew,
            witness_retry: self.storage_witness_retry,
        }
    }

    /// What bounds a node's dealings with Storage nodes, and a Storage
    /// node's with the others, what it keeps of their waits and of the
    /// records it writes as their primary among them
    /// (`persist::storage::standby`).
    #[must_use]
    pub fn storage(&self) -> Timings {
        let (beat, silence) = self.cadence().initial(self.storage_timeout);
        Timings {
            beat,
            silence,
            timeout: self.storage_timeout,
            pass_over: self.storage_pass_over,
            kept: self.storage_kept,
            unwaited: self.storage_unwaited,
            writer_kept: self.storage_writer_kept,
            chunk: self.chunk(),
        }
    }
}
