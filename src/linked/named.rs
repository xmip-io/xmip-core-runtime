//! The implementations chosen by name: Storage engines, key stores and archives.

use super::{Carried, OpenArchive, OpenEngine, OpenKeyStore};
use persist::{Engine, PersistError};
use secret::KeyStore;
use std::path::Path;
use transport::Presenting;

/// An engine linked into the program, by its module name: the runtime
/// database's, `xmip-core-persist-rocksdb` (`configure::store::ENGINE`),
/// or the administration database's, `xmip-core-persist-sqlite`
/// (`crate::storage::ADMINISTRATION`) — the two engines of an embedded
/// Storage node (ADR-0015, amendment 2026-10-01).
#[derive(Debug)]
pub struct LinkedEngine {
    technology: &'static str,
    open: OpenEngine,
}

impl LinkedEngine {
    /// The engine called `technology`, opened by `open`.
    #[must_use]
    pub const fn new(technology: &'static str, open: OpenEngine) -> Self {
        Self { technology, open }
    }

    /// Its module name.
    #[must_use]
    pub const fn technology(&self) -> &'static str {
        self.technology
    }

    /// Open it at `place`.
    ///
    /// # Errors
    /// The engine's refusal: the place cannot be opened, or another
    /// process holds it.
    pub fn open(&self, place: &Path) -> Result<Box<dyn Engine>, PersistError> {
        (self.open)(place)
    }
}

/// A key store linked into the program (`xmip-core-secret`'s technologies),
/// by the module name a node's `[store]` names it by.
#[derive(Debug)]
pub struct LinkedKeyStore {
    technology: &'static str,
    open: OpenKeyStore,
}

impl LinkedKeyStore {
    /// The key store called `technology`, built by `open`.
    #[must_use]
    pub const fn new(technology: &'static str, open: OpenKeyStore) -> Self {
        Self { technology, open }
    }

    /// Its module name.
    #[must_use]
    pub const fn technology(&self) -> &'static str {
        self.technology
    }

    /// Build it over `keys`.
    #[must_use]
    pub fn open(&self, keys: &Path) -> Box<dyn KeyStore> {
        (self.open)(keys)
    }
}

/// An archive technology a program carries, which a Storage node's
/// `[retention]` names (ADR-0040, amendment 2026-12-28).
#[derive(Debug)]
pub struct LinkedArchive {
    technology: &'static str,
    carried: Option<Carried>,
    open: OpenArchive,
}

impl LinkedArchive {
    /// One that asks nobody who files into it.
    #[must_use]
    pub const fn new(technology: &'static str, open: OpenArchive) -> Self {
        Self {
            technology,
            carried: None,
            open,
        }
    }

    /// It is presented an identity, carried as `carried` says.
    #[must_use]
    pub const fn carrying(mut self, carried: Carried) -> Self {
        self.carried = Some(carried);
        self
    }

    /// Where it carries an identity; `None` where it is presented none.
    #[must_use]
    pub const fn carried(&self) -> Option<Carried> {
        self.carried
    }

    /// Its module name.
    #[must_use]
    pub const fn technology(&self) -> &'static str {
        self.technology
    }

    /// The archive at `place`, presented `presenting`.
    #[must_use]
    pub fn open(
        &self,
        place: &Path,
        presenting: Option<Presenting>,
    ) -> Box<dyn archive::ArchiveStore> {
        (self.open)(place, presenting)
    }
}
