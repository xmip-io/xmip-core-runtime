//! The databases of a stopped node that keeps Xmip Storage, opened by
//! another program to read what it left: a test's judgment of its audit.

use std::path::Path;
use std::sync::Arc;

use persist::Engine;
use persist::storage::Embedded;
use secret::KekName;

use super::opened::engines;
use super::{KEK, Planned, plan};
use crate::linked::Linked;

/// A node's databases, each on the engine its configuration names.
pub type Databases = Embedded<Arc<dyn Engine>, Arc<dyn Engine>>;

/// The databases of the node configured at `path`, which is not running and
/// keeps Xmip Storage itself, opened with the engines and the key store
/// `linked` carries. Nothing is served and no other node is asked.
///
/// # Errors
///
/// In words, where its configuration does not read or names no database of
/// its own, or a database does not open: a node still running holds its.
pub fn stopped(path: &Path, linked: &Linked) -> Result<Databases, String> {
    let at = path.display().to_string();
    let text = std::fs::read_to_string(path).map_err(|error| format!("{at}: {error}"))?;
    let document = configure::parse_toml(&text).map_err(|why| format!("{at}: {why}"))?;
    let planned = plan(&document, &at, linked).map_err(|refused| format!("{at}: {refused}"))?;
    let Planned::Kept {
        places,
        key_store,
        keys,
        ..
    } = planned
    else {
        return Err(format!("{at}: this node keeps no database of its own"));
    };
    let ([runtime, administration, audit], keys) = engines(linked, &places, &key_store, &keys)?;
    let kek = KekName::new(KEK).map_err(|error| error.to_string())?;
    Embedded::open(runtime, administration, audit, keys.as_ref(), &kek)
        .map_err(|error| format!("{at}: {error}"))
}
