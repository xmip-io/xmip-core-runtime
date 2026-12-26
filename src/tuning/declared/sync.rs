//! The rows of `[tuning]` that bound the sync plane (`xcluster::timing`),
//! which carries the membership from node to node.

use xcluster::timing;
use xcore::settings::Setting;

use crate::tuning::row::{count, duration};

pub(super) const BEAT: Setting = duration(
    "sync_beat",
    timing::BEAT,
    "How often an idle sync link says it is alive.",
);

pub(super) const SILENCE: Setting = duration(
    "sync_silence",
    timing::SILENCE,
    "How long a sync link may say nothing before it is taken for broken.",
);

pub(super) const HANDSHAKE: Setting = duration(
    "sync_handshake",
    timing::HANDSHAKE,
    "How long a sync link's TLS handshake may take: in all, however it is read, where \
     the sync listener answers it; each read where the node links to another.",
);

pub(super) const WATCH: Setting = duration(
    "sync_watch",
    timing::WATCH,
    "How often a sync link waiting to read looks whether its side is ending.",
);

pub(super) const CONNECT: Setting = duration(
    "sync_connect",
    timing::CONNECT,
    "The most a connect to another member's sync listener waits.",
);

pub(super) const WRITE: Setting = duration(
    "sync_write",
    timing::WRITE,
    "The most a sync link's write waits on a node that does not read.",
);

pub(super) const RETRY: Setting = duration(
    "sync_retry",
    timing::RETRY,
    "The first wait before a member that could not be reached is tried again, \
     doubled each time it is not.",
);

pub(super) const RETRY_MOST: Setting = duration(
    "sync_retry_most",
    timing::RETRY_MOST,
    "The longest wait before a member that could not be reached is tried again.",
);

pub(super) const FOLLOW: Setting = duration(
    "sync_follow",
    timing::FOLLOW,
    "How often the cluster's members are read again when nothing says they changed.",
);

pub(super) const CONNECTIONS: Setting = count(
    "sync_connections",
    (1, 65_536),
    timing::CONNECTIONS,
    "The connections the node's sync listener answers at once; one past them is closed \
     as it is accepted.",
);

pub(super) const HANDSHAKES: Setting = count(
    "sync_handshakes",
    (1, 4096),
    timing::HANDSHAKES,
    "The connections to the sync listener that may be in their handshake at once; one \
     past them is closed as it is accepted.",
);
