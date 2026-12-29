//! The Xmip runtime: a node started from its configuration, the message path
//! it runs, and the operate plane's two ends. The native library the
//! operator surfaces load is xmip-core-operate's, over this crate (ADR-0058,
//! amendment 2026-11-16).
//!
//! [`running::activation::started`] starts a node by the slices its trust
//! admits ([`signed`]), in order: [`running::Running::start`] runs ADR-0018's
//! nine startup phases over one slice and the technologies the process was
//! built with ([`linked::Linked`]), loading each module the configuration
//! needs once, and, once activated, the node runs every Message that arrives
//! through [`arrival`], routing and the Ledger, and [`send_step`] sends it
//! from there through [`departure`], until it is stopped. [`start`] is the first three phases
//! alone, for a surface that validates and plans a node without running it.
//!
//! Two builds (ADR-0014, amendment 2026-10-14). The `node` feature, the
//! default, is all of the above. The `remote` feature alone is a surface
//! that follows nodes over their operate listener and runs none, the
//! phone: [`plane`]'s surface end, which xmip-core-operate's remote build
//! exports (`xmip_operate.h` sections 7, 8, 9, 18 and section 17's client).

#[cfg(feature = "node")]
pub mod act_watch;
#[cfg(feature = "node")]
pub mod applied;
#[cfg(feature = "node")]
pub mod arrival;
#[cfg(feature = "node")]
pub mod budget;
#[cfg(feature = "node")]
pub mod capability_registry;
#[cfg(feature = "node")]
pub mod catalogue;
#[cfg(feature = "node")]
pub mod configured_subscription;
#[cfg(feature = "node")]
pub mod configured_topology;
#[cfg(feature = "node")]
pub mod crossed;
#[cfg(feature = "node")]
pub mod dead_message;
#[cfg(feature = "node")]
pub mod debugging;
pub mod declared;
#[cfg(feature = "node")]
pub mod departure;
#[cfg(feature = "node")]
pub mod directory_watch;
#[cfg(feature = "node")]
mod encoding;
#[cfg(feature = "node")]
pub mod execution_tree;
pub mod ffi;
#[cfg(all(feature = "node", any(test, feature = "test-support")))]
#[expect(
    clippy::expect_used,
    reason = "test support: a failed expect in what a test stands up is the test failing"
)]
pub mod fixture;
#[cfg(feature = "node")]
pub mod flow;
#[cfg(feature = "node")]
pub mod generation;
#[cfg(feature = "node")]
mod handovers;
#[cfg(feature = "node")]
pub mod held_work;
#[cfg(feature = "node")]
pub mod host;
#[cfg(feature = "node")]
mod journey_act;
#[cfg(feature = "node")]
mod kept;
#[cfg(feature = "node")]
pub mod ledger;
#[cfg(feature = "node")]
pub mod library;
#[cfg(feature = "node")]
pub mod linked;
#[cfg(feature = "node")]
pub mod membership;
#[cfg(feature = "node")]
pub mod message_path;
#[cfg(feature = "node")]
pub mod operator_certificate;
#[cfg(feature = "node")]
pub mod outcome;
#[cfg(feature = "node")]
pub mod parties;
#[cfg(feature = "node")]
pub mod party_secret;
#[cfg(feature = "node")]
pub mod pickup;
#[cfg(feature = "remote")]
pub mod plane;
#[cfg(feature = "node")]
pub mod pool;
#[cfg(feature = "node")]
pub mod presented;
#[cfg(feature = "node")]
pub mod presenting;
#[cfg(feature = "node")]
pub mod pressure;
#[cfg(all(feature = "node", feature = "loader"))]
pub mod process_design;
#[cfg(feature = "node")]
mod protection;
#[cfg(all(feature = "node", feature = "loader"))]
pub mod provided;
#[cfg(feature = "node")]
mod proxied;
#[cfg(feature = "node")]
mod queue_watch;
#[cfg(feature = "node")]
pub mod receive_certificate;
#[cfg(feature = "node")]
pub mod receiving;
#[cfg(feature = "node")]
pub mod registration;
#[cfg(feature = "node")]
mod registry;
#[cfg(feature = "node")]
pub mod report;
#[cfg(feature = "node")]
pub mod running;
#[cfg(feature = "node")]
pub mod scope_pause;
#[cfg(feature = "node")]
pub mod secret;
#[cfg(feature = "node")]
pub mod secure_listener;
#[cfg(feature = "node")]
mod secured;
#[cfg(feature = "node")]
pub mod send_step;
#[cfg(feature = "node")]
pub mod sending;
#[cfg(feature = "node")]
pub mod sequence;
#[cfg(feature = "node")]
pub mod service;
#[cfg(feature = "node")]
pub mod service_control;
#[cfg(feature = "node")]
pub mod signed;
#[cfg(feature = "node")]
pub mod split;
#[cfg(feature = "node")]
pub mod start;
#[cfg(feature = "node")]
mod startup;
#[cfg(feature = "node")]
pub mod stopping;
#[cfg(feature = "node")]
pub mod storage;
#[cfg(feature = "node")]
pub mod stream_share;
#[cfg(feature = "node")]
pub mod tuning;
#[cfg(feature = "node")]
pub mod work_step;
