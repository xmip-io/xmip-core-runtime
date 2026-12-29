//! The runtime's C boundary facing in, in one folder (ADR-0050, refined
//! 2026-09-25): the loader that opens a module's library and calls through
//! its table (ADR-0057), and the Windows calls a directory watch makes
//! (`directory_watch`; ADR-0018, amendment 2026-10-17). The boundary facing
//! out, the operator's table and the exports a surface calls
//! (`xmip_operate.h`), is xmip-core-operate's (ADR-0050, amendment
//! 2026-11-16). Unsafe code is allowed in these files and nowhere else in the
//! runtime; each file lowers the crate's `deny` at its top, and
//! `test/Unsafe.Test.ps1` holds the folder.

/// An answer a module writes into the host's room, asked for again where it
/// needs more.
#[cfg(all(feature = "node", feature = "loader"))]
pub(crate) mod answered;
#[cfg(all(windows, feature = "node"))]
pub(crate) mod directory_watch;
/// The table a module is created with (`XmipHost`), kept beside it.
#[cfg(feature = "loader")]
pub(crate) mod host_table;
/// What a module lent the host, read and copied: the one reading of a
/// borrowed range.
#[cfg(feature = "loader")]
pub(crate) mod lent;
/// The lifecycle every table begins with (header section 8), and a module
/// held started.
#[cfg(feature = "loader")]
pub mod lifecycle;
/// The content traits of a loaded module: a unit that prepares, demotes,
/// transforms or splits content (header section 15).
#[cfg(feature = "dynamic-loading")]
pub mod loaded_content;
/// The contract trait of a loaded module (ADR-0057 clause 8 step 2).
#[cfg(feature = "dynamic-loading")]
pub mod loaded_contract;
/// The design format trait of a loaded module: a Work Process design drawn,
/// edited and compiled (header section 16; ADR-0066).
#[cfg(all(feature = "node", feature = "loader"))]
pub mod loaded_design_format;
/// Opening a module for real: what a node opens with, and what a probe
/// asks through.
#[cfg(feature = "loader")]
pub mod loaded_module;
/// The promote trait of a loaded module: a Promote unit, written in any
/// language that exports the table (header section 14; ADR-0075).
#[cfg(feature = "dynamic-loading")]
pub mod loaded_promotion;
/// A step unit's module, started once, and what a step entry opens of it.
#[cfg(feature = "dynamic-loading")]
pub mod loaded_step;
/// The work process trait of a loaded module: a Work Process unit compiled
/// from a design (ADR-0066, amendment 2026-10-22).
#[cfg(feature = "dynamic-loading")]
pub mod loaded_work_process;
/// What a module library declares, judged once for every surface
/// (`xmip_module_probe_v1`; ADR-0012, amendment 2026-11-17).
#[cfg(feature = "loader")]
pub mod probed;
/// The room left where a node keeps its files, as Windows says it
/// (`crate::pressure::room`; ADR-0076 clause 1).
#[cfg(all(windows, feature = "node"))]
pub(crate) mod room;
/// A module the tests link, which holds its host to the lifecycle every
/// table begins with and records each call (header section 8).
#[cfg(all(test, feature = "dynamic-loading"))]
pub(crate) mod strict_unit;
