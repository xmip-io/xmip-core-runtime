//! How a node reaches Xmip Storage, the doorway to the Ledger, decided as
//! it starts (`runtime-model.md` section 3, *The Ledger*; ADR-0056,
//! amendment 2026-10-01, the Storage role): one `Arc<dyn XmipStorage>` the
//! message path writes through, whichever is behind it.
//!
//! - **The program's own.** A program that opened Xmip Storage itself — a
//!   test's Storage node — hands it over in [`Linked::storage`], and that
//!   one is the node's.
//! - **The node's own Storage node.** Only a node with the Storage role
//!   stores (the owner, 2026-10-20; ADR-0056, amendment 2026-10-20). One
//!   whose `[storage]` lists no Storage node is the only one, embedded
//!   (`deployment-model.md` section 3: *A one-node deployment is its own
//!   Storage node*). One that lists them — every Storage node of the
//!   cluster, itself among them — is one of several: the primary or a
//!   standby copying it, as they settle it among themselves
//!   (`persist::storage::standby`; ADR-0056, amendment 2026-10-22). Each
//!   data domain's database is where its table, `[runtime]`,
//!   `[administration]` or `[audit]`, says — its `storage` and its
//!   `connection`, a path relative to the configuration file — and, where
//!   the table is left out, under the data directory: `RocksDB` at
//!   `<data>/storage/runtime`, `SQLite` at
//!   `<data>/storage/administration.sqlite` and at
//!   `<data>/storage/audit.sqlite` ([`FILES`]); all three sealed under the
//!   key store `[store]` names, with the key [`KEK`]. Where `[storage]
//!   listen` names an address, the node serves Xmip Storage there to the
//!   nodes reaching it, over Xmip's mutual TLS with what `[storage]`
//!   presents. Phase 3 refuses a table Xmip Storage does not read, a
//!   database server, whose backend is not built yet, a program that was
//!   not built with both engines — what `deploy/profile/role/storage.toml`
//!   builds — a key store that does not answer, and one of several that
//!   names nowhere to serve them; phase 9 one whose databases do not open
//!   or whose listener does not bind.
//! - **The Storage nodes `[storage]` lists**, reached over Xmip's mutual
//!   TLS with the certificate, key and anchors `[storage]` names, the
//!   primary asked and the standbys passed over
//!   (`persist::storage::client`). One listing them and naming nothing to
//!   present is refused at phase 3.
//!
//! A node declaring neither the Storage role nor `[storage] nodes` is
//! refused at phase 3, in words naming both.
//!
//! Where each data domain is kept, by the node's configuration alone, is
//! [`keeping`]: the one decision [`plan`] starts a node by and the Quests
//! probe a node's configuration by (`crate::report`; ADR-0072, amendment
//! 2026-11-10).

mod arbitration;
mod archived_page;
mod archiving;
mod keeping;
mod opened;
mod reached;
mod refusals;
mod stopped;
mod turned;

pub use archived_page::{read_page, whole_page};
pub use keeping::{Keeping, Kept, domains, keeping};
pub use reached::Reached;
pub use stopped::{Databases, stopped};

use std::path::{Path, PathBuf};
use std::sync::Arc;

use configure::XmipConfigurationDocument;
use node::NodeRole;
use persist::storage::XmipStorage;
use persist::storage::database;

use secret::KekName;

use archiving::Archiving;

use crate::linked::{Linked, LinkedKeyStore};
use crate::running::Refusal;
use crate::service::StartupPhase;

/// The key-encryption key a Storage node's data keys are wrapped under.
pub const KEK: &str = "storage";

/// Where a Storage node keeps its databases, under the node's data
/// directory.
pub const PLACE: &str = "storage";

/// The leaf beneath a node what it reaches Xmip Storage through is
/// published at, and one record to each data domain it keeps beneath it
/// ([`Reached::published`]).
pub const DATABASES: &str = "storage";

/// Where each data domain's database is in [`PLACE`] where its table is
/// left out: the runtime, the administration and the audit database.
pub const FILES: [&str; 3] = ["runtime", "administration.sqlite", "audit.sqlite"];

/// The administration and audit databases' engine on a Storage node that
/// keeps them itself, by module name (`deployment-model.md` section 7).
pub const ADMINISTRATION: &str = "xmip-core-persist-sqlite";

/// What a node will reach Xmip Storage through, once phase 3 has held it
/// to what the program linked.
pub enum Planned {
    /// A local arbitration database and a separate client for application traffic.
    Arbitrating {
        local: Box<Self>,
        application: Box<Self>,
    },
    /// The program's own.
    Given(Arc<dyn XmipStorage>),
    /// The node's own Storage node, each data domain's database at its
    /// place — runtime, administration, audit — sealed by the key store
    /// named `key_store` keeping its keys in `keys`, and served where
    /// `serving` says.
    Kept {
        places: [PathBuf; 3],
        key_store: String,
        keys: PathBuf,
        serving: Option<Box<Serving>>,
        /// How long it keeps its audit, and where that goes then.
        archiving: Option<Box<Archiving>>,
    },
    /// The Storage nodes listed, reached presenting `identity`.
    Reaching {
        listed: Vec<String>,
        identity: tls::Identity,
    },
}

impl std::fmt::Debug for Planned {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Arbitrating { .. } => f.debug_struct("Arbitrating").finish_non_exhaustive(),
            Self::Given(_) => f.debug_tuple("Given").finish_non_exhaustive(),
            Self::Kept {
                places, serving, ..
            } => f
                .debug_struct("Kept")
                .field("places", places)
                .field("serving", serving)
                .finish_non_exhaustive(),
            Self::Reaching { listed, .. } => f
                .debug_struct("Reaching")
                .field("listed", listed)
                .finish_non_exhaustive(),
        }
    }
}

/// Where a Storage node serves Xmip Storage, what it presents, every
/// Storage node of the cluster, itself among them — none where it is the
/// only one — and every node of the cluster, the only callers it admits as
/// nodes (`configure::ServiceConfiguration::cluster_nodes`; ADR-0034,
/// amendment 2026-12-06).
pub struct Serving {
    /// The node: `xmip:///<cluster>/node/<name>`, whose acts its audit
    /// names.
    pub scope: String,
    pub listen: String,
    pub witness: Option<configure::storage::WitnessConfiguration>,
    pub identity: tls::Identity,
    pub listed: Vec<String>,
    pub nodes: Vec<String>,
}

impl std::fmt::Debug for Serving {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Serving")
            .field("listen", &self.listen)
            .field("listed", &self.listed)
            .field("nodes", &self.nodes)
            .finish_non_exhaustive()
    }
}

/// How the node configured at `path` reaches Xmip Storage, held to what
/// `linked` carries.
///
/// # Errors
///
/// Refused at phase 3 where its roles are not role words; where it
/// declares no Storage role and lists no Storage node; where it lists
/// Storage nodes and names nothing to present to them; or where it keeps
/// Xmip Storage itself and a data domain's table is not one Xmip Storage
/// reads, names a database server, its program was not built with both
/// engines, or it is one of several and names nowhere to serve them.
pub fn plan(
    document: &XmipConfigurationDocument,
    path: &str,
    linked: &Linked,
) -> Result<Planned, Refusal> {
    if let Some(given) = &linked.storage {
        return Ok(Planned::Given(Arc::clone(given)));
    }
    let refused = |problem: String| Refusal::at(StartupPhase::ValidateStartup, vec![problem]);
    let kept = keeping(document).map_err(refused)?;
    let listed: Vec<String> = document
        .storage
        .nodes
        .iter()
        .map(|node| node.as_str().to_string())
        .collect();
    let file = Path::new(path);
    let presented = || -> Result<tls::Identity, Vec<String>> {
        let named = document
            .storage
            .presented()
            .map_err(|problem| vec![problem])?;
        let presented = named.ok_or_else(|| {
            vec![
                "[storage] names no certificate, key and anchors: what this node presents to \
                 the Storage nodes and trusts of them over Xmip's mutual TLS"
                    .to_string(),
            ]
        })?;
        let files = [presented.certificate, presented.key, presented.anchors];
        crate::presented::identity(file, "storage", files).map_err(|problem| vec![problem])
    };
    let refused_all = |problems| Refusal::at(StartupPhase::ValidateStartup, problems);
    if kept.iter().all(|(_, kept)| *kept == Ok(Keeping::Listed)) {
        let identity = presented().map_err(refused_all)?;
        let roles = NodeRole::declared(document.roles.as_deref().unwrap_or("")).map_err(refused)?;
        if roles.contains(&NodeRole::Witness) {
            return arbitration::plan(
                document,
                file,
                linked,
                listed,
                identity,
                presented().map_err(refused_all)?,
            );
        }
        return Ok(Planned::Reaching { listed, identity });
    }
    let serving = match (&document.storage.listen, listed.is_empty()) {
        (None, true) => None,
        (None, false) => {
            return Err(refused(
                "this node declares the storage role and [storage] nodes lists the cluster's \
                 Storage nodes, and [storage] names no listen to serve the others on"
                    .to_string(),
            ));
        }
        (Some(address), _) => Some(Serving {
            scope: crate::running::publication::location(
                &document.service.cluster_name,
                &document.service.node_name,
            ),
            listen: address.clone(),
            witness: document.storage.witness.clone(),
            identity: presented().map_err(refused_all)?,
            listed,
            nodes: document.service.cluster_nodes(),
        }),
    };
    own(document, file, &kept, linked, serving)
}

/// The node's own Storage node, each domain kept as `kept` says, held to
/// what `linked` carries. A table `kept` could not read is refused by
/// [`database::problems`], in the same words, beside every other problem.
fn own(
    document: &XmipConfigurationDocument,
    file: &Path,
    kept: &Kept,
    linked: &Linked,
    serving: Option<Serving>,
) -> Result<Planned, Refusal> {
    let data = document.service.data_directory(file);
    let base = file.parent().unwrap_or_else(|| Path::new(""));
    let store = document.store.resolve(&data, base);
    let named = domains(document);
    let password = document
        .storage
        .database
        .as_ref()
        .map(|d| d.password.as_str());
    let mut problems = database::problems(&named, password);
    for (word, kept) in kept {
        if let Ok(Keeping::Server(server)) = kept {
            problems.push(format!(
                "[{word}] storage names {}, and Xmip Storage has no {} backend built yet; it \
                 follows as its own technology of xmip-core-persist",
                server.word(),
                server.word()
            ));
        }
    }
    for (engine, technology, database) in [
        (&linked.engine, configure::store::ENGINE, "runtime"),
        (
            &linked.administration,
            ADMINISTRATION,
            "administration and audit",
        ),
    ] {
        if engine.is_none() {
            problems.push(format!(
                "this node keeps Xmip Storage itself (the storage role), and was not built \
                 with {technology}, its {database} databases' engine"
            ));
        }
    }
    match linked.key_store(&store.key_store) {
        None => problems.push(format!(
            "[store] names the key store '{}', which this node was not built with",
            store.key_store
        )),
        Some(key_store) => problems.extend(unanswered(linked, key_store, &store.keys)),
    }
    let archiving = document.retention.resolve(&data, base).and_then(|asked| {
        Archiving::plan(asked, &document.parties, linked)
            .map_err(|why| problems.push(why))
            .ok()
    });
    if !problems.is_empty() {
        return Err(Refusal::at(StartupPhase::ValidateStartup, problems));
    }
    let place = data.join(PLACE);
    let tables = document.domains();
    let places = [0, 1, 2].map(|at| {
        tables[at].1.map_or_else(
            || place.join(FILES[at]),
            |table| base.join(&table.connection),
        )
    });
    Ok(Planned::Kept {
        places,
        key_store: store.key_store,
        keys: store.keys,
        serving: serving.map(Box::new),
        archiving: archiving.map(Box::new),
    })
}

/// The key store `[store]` names, asked before anything starts whether it
/// keeps and gives [`KEK`], read or made as the Storage node's first wrap
/// would make it; in words where it does not, naming the others this node
/// was built with. The macOS keychain keeps no key for a node outside a
/// login session, which was refused at phase 9 until 2026-12-06 (open
/// problem 226).
fn unanswered(linked: &Linked, key_store: &LinkedKeyStore, keys: &Path) -> Option<String> {
    let kek = KekName::new(KEK).ok()?;
    let error = key_store.open(keys).reached(&kek).err()?;
    let others: Vec<&str> = linked
        .key_stores
        .iter()
        .map(LinkedKeyStore::technology)
        .filter(|other| *other != key_store.technology())
        .collect();
    let instead = if others.is_empty() {
        "this node was built with no other".to_string()
    } else {
        format!("[store] key_store may name {} instead", others.join(" or "))
    };
    Some(format!(
        "[store] names the key store '{}', which does not answer: {error}; {instead}",
        key_store.technology()
    ))
}

#[cfg(test)]
mod tests {
    use std::assert_matches;

    use super::*;
    use crate::ledger::CHUNK;
    use crate::linked::LinkedEngine;
    use crate::tuning::Tuning;
    use observe::Health;
    use persist::Engine;
    use persist::PersistError;
    use persist::storage::Embedded;
    use persist::storage::database::Server;
    use secret::KekName;
    use secret::KeyStore;
    use xcore::lock::Locked as _;

    /// The test cluster's first node declaring [`STORAGE`], and its
    /// `[service]` section, and the file name it is read from.
    fn service() -> (String, String) {
        let cluster = configure::fixture::test_cluster();
        let node = &cluster.node(0).name;
        let head = format!(
            "{STORAGE}[service]\nname = \"xmip-{node}\"\ncluster_name = \"{}\"\n\
             node_name = \"{node}\"\n",
            cluster.name
        );
        (head, format!("{node}.xmip"))
    }

    /// What a node keeping Xmip Storage itself declares.
    const STORAGE: &str = "roles = \"receiving, work-processing, sending, storage\"\n";

    #[expect(
        clippy::unnecessary_wraps,
        reason = "an engine's opener, as `LinkedEngine` takes one"
    )]
    fn memory(_: &Path) -> Result<Box<dyn Engine>, PersistError> {
        Ok(Box::new(persist::fixture::Memory::default()))
    }

    fn keys(_: &Path) -> Box<dyn KeyStore> {
        Box::new(secret::Held::new(secret::fixture::Memory::default()))
    }

    fn linked() -> Linked {
        Linked {
            engine: Some(LinkedEngine::new("xmip-core-persist-memory", memory)),
            administration: Some(LinkedEngine::new("xmip-core-persist-memory", memory)),
            key_stores: vec![LinkedKeyStore::new("xmip-core-secret-memory", keys)],
            ..Linked::default()
        }
    }

    fn document(text: &str) -> XmipConfigurationDocument {
        configure::parse_toml(text).expect("parses")
    }

    /// Each store [`recorded`] opened, by where, so a test reads what was
    /// kept in each.
    static OPENED: std::sync::Mutex<Vec<(PathBuf, &'static persist::fixture::Memory)>> =
        std::sync::Mutex::new(Vec::new());

    #[expect(
        clippy::unnecessary_wraps,
        reason = "an engine's opener, as `LinkedEngine` takes one"
    )]
    fn recorded(place: &Path) -> Result<Box<dyn Engine>, PersistError> {
        let store: &'static persist::fixture::Memory = Box::leak(Box::default());
        OPENED.locked().push((place.to_path_buf(), store));
        Ok(Box::new(store))
    }

    fn opened_at(place: &Path) -> &'static persist::fixture::Memory {
        let found = OPENED
            .locked()
            .iter()
            .find(|(at, _)| at == place)
            .map(|(_, store)| *store);
        found.expect("opened there")
    }

    #[test]
    fn an_audit_database_named_elsewhere_keeps_the_audit_there_and_none_in_administration() {
        let directory = file::temporary::Folder::new("runtime-storage-audit");
        let (head, file) = service();
        let text = format!(
            "{head}data = \"state\"\n[store]\nkey_store = \"xmip-core-secret-memory\"\n\
             [audit]\nstorage = \"sqlite\"\nconnection = \"elsewhere/audit.sqlite\"\n"
        );
        let linked = Linked {
            engine: Some(LinkedEngine::new("xmip-core-persist-memory", recorded)),
            administration: Some(LinkedEngine::new("xmip-core-persist-memory", recorded)),
            ..linked()
        };
        let path = directory.join(file);
        let reached = plan(&document(&text), path.to_str().expect("UTF-8"), &linked)
            .expect("planned")
            .open(&linked, &Tuning::default())
            .expect("opened");

        assert!(directory.join("elsewhere").is_dir(), "{}", reached.said());
        assert!(reached.said().contains("elsewhere"), "{}", reached.said());
        let place = directory.join("state").join(PLACE);
        let administration = opened_at(&place.join(FILES[1]));
        let audit = opened_at(&directory.join("elsewhere/audit.sqlite"));
        let before = (administration.everything(), audit.everything());
        let entry = persist::storage::AuditEntry {
            id: xcore::AuditId::new(1),
            body: b"kept".to_vec(),
            audited: None,
            facts: persist::storage::AuditFacts::default(),
        };
        reached.storage().write_audit(&entry).expect("written");
        // The node's own keeper may have kept it already; either way it is
        // kept once this returns.
        reached.storage().keep_audit(10, CHUNK).expect("kept");
        let kept = reached.storage().read_kept_audit(entry.id).expect("read");
        assert_matches!(kept, Some(_), "kept");
        assert_eq!(administration.everything(), before.0, "nothing audit there");
        assert_ne!(audit.everything(), before.1, "kept in the audit database");
    }

    #[test]
    fn a_node_listing_no_storage_node_is_its_own() {
        let directory = file::temporary::Folder::new("runtime-storage");
        let (head, file) = service();
        let text =
            format!("{head}data = \"state\"\n[store]\nkey_store = \"xmip-core-secret-memory\"\n");
        let path = directory.join(file);
        let reached = plan(&document(&text), path.to_str().expect("UTF-8"), &linked())
            .expect("planned")
            .open(&linked(), &Tuning::default())
            .expect("opened");

        let said = reached.said();
        assert!(
            said.starts_with("its own Storage node, runtime at "),
            "{said}"
        );
        assert!(directory.join("state").join(PLACE).is_dir());
        for file in FILES {
            let beside = directory.join("state").join(PLACE).join(file);
            assert!(said.contains(&beside.display().to_string()), "{said}");
        }
        assert_eq!(reached.chunk(), CHUNK);
        let version = persist::storage::schema::VERSION;
        let schema = format!("runtime schema version {version} on memory");
        assert!(said.contains(&schema), "{said}");
        let node = &configure::fixture::test_cluster().node_scope(0);
        let published = reached.published(node);
        let at = |word: &str| format!("{node}/storage/{word}");
        assert_eq!(
            published[0],
            (format!("{node}/storage"), Health::Fine, reached.said())
        );
        assert_eq!(
            published[1..],
            ["runtime", "administration", "audit"].map(|word| (
                at(word),
                Health::Fine,
                format!("schema version {version} on memory")
            ))
        );
    }

    #[test]
    fn only_a_node_with_the_storage_role_stores() {
        let (head, file) = service();
        for roles in [
            "",
            "roles = \"receiving, work-processing, sending, monitoring\"\n",
        ] {
            let text = format!("{head}[store]\nkey_store = \"xmip-core-secret-memory\"\n")
                .replace(STORAGE, roles);
            let refused = plan(&document(&text), &file, &linked())
                .expect_err("neither the role nor a Storage node");
            assert_eq!(refused.phase, StartupPhase::ValidateStartup);
            assert!(
                refused.problems[0].contains("storage role")
                    && refused.problems[0].contains("[storage] nodes"),
                "{refused}"
            );
        }
        let unknown = head.replace(STORAGE, "roles = \"stores\"\n");
        let refused =
            plan(&document(&unknown), &file, &linked()).expect_err("no role is called stores");
        assert!(refused.problems[0].contains("stores"), "{refused}");
    }

    #[test]
    fn each_data_domain_is_kept_where_the_configuration_says() {
        let (head, _) = service();
        let server = format!(
            "{head}[runtime]\nstorage = \"postgresql\"\nconnection = \"host=db-1 dbname=x\"\n"
        );
        assert_eq!(
            keeping(&document(&server)).expect("kept"),
            [
                ("runtime", Ok(Keeping::Server(Server::PostgreSql))),
                ("administration", Ok(Keeping::Own)),
                ("audit", Ok(Keeping::Own)),
            ]
        );
        // A word that names no technology, or an engine its database is not
        // kept on, is kept nowhere: a node starting by it is refused for it.
        for (table, wrong) in [
            ("runtime", "postgres"),
            ("runtime", "sqlite"),
            ("audit", "rocksdb"),
        ] {
            let text = format!("{head}[{table}]\nstorage = \"{wrong}\"\nconnection = \"x\"\n");
            let kept = keeping(&document(&text)).expect("read");
            let refused = kept
                .iter()
                .find(|(word, _)| *word == table)
                .and_then(|(_, kept)| kept.clone().err())
                .expect("kept nowhere");
            assert!(
                refused.starts_with(&format!("[{table}] storage: ")),
                "{refused}"
            );
        }
        let listing = head.replace(STORAGE, "roles = \"receiving\"\n")
            + "[storage]\nnodes = [\"storage.example:7443\"]\n";
        let kept = keeping(&document(&listing)).expect("kept");
        assert_eq!(
            kept.map(|(_, kept)| kept),
            [const { Ok(Keeping::Listed) }; 3]
        );
        let neither = keeping(&document(&head.replace(STORAGE, ""))).expect_err("neither");
        assert!(neither.contains("[storage] nodes"), "{neither}");
    }

    /// A key store that does not answer, as the macOS keychain does not a
    /// node outside a login session (open problem 226).
    struct Locked;

    impl KeyStore for Locked {
        fn store(&self) -> secret::Store {
            secret::Store {
                technology: "locked",
                place: "nowhere".to_string(),
            }
        }

        fn wrap(&self, _: &KekName, _: &secret::DataKey) -> Result<Vec<u8>, secret::SecretError> {
            Err(secret::SecretError::store("locked"))
        }

        fn unwrap(&self, _: &KekName, _: &[u8]) -> Result<secret::DataKey, secret::SecretError> {
            Err(secret::SecretError::store("locked"))
        }

        fn reached(&self, _: &KekName) -> Result<(), secret::SecretError> {
            Err(secret::SecretError::store("locked"))
        }
    }

    fn locked(_: &Path) -> Box<dyn KeyStore> {
        Box::new(Locked)
    }

    #[test]
    fn a_key_store_that_does_not_answer_is_refused_at_phase_three_naming_the_others() {
        let built = Linked {
            key_stores: vec![
                LinkedKeyStore::new("xmip-core-secret-locked", locked),
                LinkedKeyStore::new("xmip-core-secret-memory", keys),
            ],
            ..linked()
        };
        let (head, file) = service();
        let named = format!("{head}[store]\nkey_store = \"xmip-core-secret-locked\"\n");
        let refused =
            plan(&document(&named), &file, &built).expect_err("the key store does not answer");
        assert_eq!(refused.phase, StartupPhase::ValidateStartup);
        assert_eq!(
            refused.problems,
            vec![
                "[store] names the key store 'xmip-core-secret-locked', which does not answer: \
                 key store: locked; [store] key_store may name xmip-core-secret-memory instead"
                    .to_string()
            ]
        );
        let answering = format!("{head}[store]\nkey_store = \"xmip-core-secret-memory\"\n");
        assert_matches!(plan(&document(&answering), &file, &built), Ok(_));
    }

    #[test]
    fn what_the_node_cannot_reach_storage_with_is_refused_at_phase_three() {
        let unbuilt = Linked {
            key_stores: vec![LinkedKeyStore::new("xmip-core-secret-memory", keys)],
            ..Linked::default()
        };
        let (head, file) = service();
        let named = format!("{head}[store]\nkey_store = \"xmip-core-secret-memory\"\n");
        let refused =
            plan(&document(&named), &file, &unbuilt).expect_err("neither engine is linked");
        assert_eq!(refused.phase, StartupPhase::ValidateStartup);
        assert_eq!(refused.problems.len(), 2, "{refused}");
        assert!(refused.problems[1].contains(ADMINISTRATION), "{refused}");

        let server = format!(
            "{head}[store]\nkey_store = \"xmip-core-secret-memory\"\n\
             [runtime]\nstorage = \"postgresql\"\nconnection = \"host=db-1 dbname=xmip_runtime\"\n\
             [administration]\nstorage = \"rocksdb\"\nconnection = \"administration\"\n\
             [storage.database]\npassword = \"xmip-storage-database\"\n"
        );
        let refused =
            plan(&document(&server), &file, &linked()).expect_err("a server and the wrong engine");
        assert_eq!(refused.problems.len(), 2, "{refused}");
        assert!(refused.problems[0].starts_with("[administration] storage"));
        assert!(refused.problems[1].contains("no postgresql backend built"));

        let listed = format!("{head}[storage]\nnodes = [\"storage.example:7443\"]\n");
        let refused =
            plan(&document(&listed), &file, &linked()).expect_err("no client was handed over");
        assert!(refused.problems[0].contains("[storage] nodes"), "{refused}");

        let given = Linked {
            storage: Some(Arc::new(
                Embedded::open(
                    persist::fixture::Memory::default(),
                    persist::fixture::Memory::default(),
                    persist::fixture::Memory::default(),
                    &secret::Held::new(secret::fixture::Memory::default()),
                    &KekName::new(KEK).expect("a name"),
                )
                .expect("opened"),
            )),
            ..Linked::default()
        };
        let reached = plan(&document(&listed), &file, &given)
            .expect("the program's own")
            .open(&given, &Tuning::default())
            .expect("reached");
        assert!(
            reached
                .said()
                .starts_with("the Xmip Storage its program opened")
        );
    }

    /// A node of the test cluster at `place` in `directory`, declaring
    /// `roles`, reaching the Storage nodes `listed`, serving at `serve_at`
    /// where it names one, presenting what `directory`'s `tls` holds; its
    /// `[service] nodes` every node of the test cluster, as its slice would
    /// list them.
    fn reaching_node(
        directory: &Path,
        (place, roles): (usize, &str),
        listed: &[String],
        serve_at: Option<&str>,
    ) -> (XmipConfigurationDocument, String) {
        let cluster = configure::fixture::test_cluster();
        let node = &cluster.node(place).name;
        let nodes: Vec<String> = listed.iter().map(|at| format!("\"{at}\"")).collect();
        let every: Vec<String> = cluster
            .nodes
            .iter()
            .map(|one| format!("\"{}\"", one.name))
            .collect();
        let every = every.join(", ");
        let serving = serve_at.map_or_default(|at| format!("listen = \"{at}\"\n"));
        let text = format!(
            "roles = \"{roles}\"\n[service]\nname = \"xmip-{node}\"\ncluster_name = \"{}\"\n\
             node_name = \"{node}\"\nnodes = [{every}]\ndata = \"state-{place}\"\n\
             [store]\nkey_store = \"xmip-core-secret-memory\"\n\
             [tuning]\nstorage_silence = \"300ms\"\nstorage_beat = \"20ms\"\n\
             storage_wait = \"20ms\"\n\
             [storage]\nnodes = [{}]\n{serving}certificate = \"tls/{node}.pem\"\n\
             key = \"tls/{node}.key\"\nanchors = \"tls/anchors.pem\"\n",
            cluster.name,
            nodes.join(", ")
        );
        let path = directory.join(format!("{node}.xmip"));
        (document(&text), path.display().to_string())
    }

    /// `authority`'s directory's `tls`: a certificate naming each of the
    /// test cluster's first `nodes` nodes, with its key, and the anchors.
    fn certified(authority: &crate::fixture::Authority, nodes: usize) {
        let tls = authority.directory.join("tls");
        std::fs::create_dir_all(&tls).expect("a folder");
        let cluster = configure::fixture::test_cluster();
        for place in 0..nodes {
            let node = &cluster.node(place).name;
            let (certificate, key, anchors) = authority.pem(node);
            for (file, pem) in [
                (format!("{node}.pem"), certificate),
                (format!("{node}.key"), key),
                ("anchors.pem".to_string(), anchors),
            ] {
                std::fs::write(tls.join(file), pem).expect("written");
            }
        }
    }

    fn opened(document: &XmipConfigurationDocument, path: &str) -> Reached {
        let tuning = Tuning::read(&document.tuning).expect("tuning");
        plan(document, path, &linked())
            .expect("planned")
            .open(&linked(), &tuning)
            .expect("opened")
    }

    /// The two Storage nodes listed, places 0 and 1, `open`ed together, as
    /// a cluster starts its nodes. A Storage node settles a primary only
    /// once every one listed answers, and its start waits that long —
    /// `[tuning] storage_silence` and `storage_timeout`, 5.3 s here — so
    /// the first opened before the second waited all of it for a peer not
    /// yet started (2026-11-13).
    fn together(open: impl Fn(usize) -> Reached + Sync) -> (Reached, Reached) {
        std::thread::scope(|both| {
            let first = both.spawn(|| open(0));
            let second = open(1);
            (first.join().expect("the first Storage node opened"), second)
        })
    }

    #[test]
    fn the_witness_listener_keeps_grants_apart_from_application_traffic() {
        let authority = crate::fixture::Authority::new();
        let directory = authority.directory.to_path_buf();
        certified(&authority, 3);
        let listed = [net::fixture::unheld().to_string()];
        let at = net::fixture::unheld().to_string();
        let (data, path) = reaching_node(&directory, (0, "storage"), &listed, Some(&listed[0]));
        let store = opened(&data, &path);
        let (mixed, path) = reaching_node(&directory, (1, "receiving,witness"), &listed, Some(&at));
        let mixed = opened(&mixed, &path);
        assert_eq!(mixed.serving().expect("grant listener").to_string(), at);
        let (reader, path) = reaching_node(&directory, (2, "sending"), &[at], None);
        let claims = opened(&reader, &path);
        let record = persist::storage::XmipJourneyRecord {
            journey: xcore::XmipJourneyId::new(7),
            body: b"only on application storage".to_vec(),
            facts: persist::storage::XmipJourneyFacts::default(),
        };
        mixed.storage().write_journey(&record).expect("application");
        assert!(
            store
                .storage()
                .read_journey(record.journey)
                .expect("read")
                .is_some()
        );
        assert!(
            claims
                .storage()
                .read_journey(record.journey)
                .expect("read")
                .is_none()
        );
        store.stop();
        assert!(
            claims
                .storage()
                .claim(
                    record.journey,
                    "owner",
                    1,
                    std::time::Duration::from_secs(5)
                )
                .expect("grant while application Storage is offline")
                .is_some()
        );
        mixed.stop();
    }

    #[test]
    fn a_node_reaches_the_storage_nodes_listed_and_reads_on_as_the_primary_stops_in_order() {
        let authority = crate::fixture::Authority::new();
        let directory = authority.directory.to_path_buf();
        certified(&authority, 3);
        let listed = [net::fixture::unheld(), net::fixture::unheld()].map(|a| a.to_string());
        let storage = |place: usize| {
            let (document, path) = reaching_node(
                &directory,
                (place, "storage"),
                &listed,
                Some(&listed[place]),
            );
            opened(&document, &path)
        };
        let (first, second) = together(storage);
        let (document, path) = reaching_node(&directory, (2, "receiving"), &listed, None);
        let reaching = opened(&document, &path);
        assert!(
            first.said().contains("the primary Storage node"),
            "{}",
            first.said()
        );
        assert!(second.said().contains("a standby"), "{}", second.said());

        let journey = persist::storage::XmipJourneyRecord {
            journey: xcore::XmipJourneyId::new(7),
            body: b"over the wire".to_vec(),
            facts: persist::storage::XmipJourneyFacts::default(),
        };
        reaching.storage().write_journey(&journey).expect("written");
        let node = configure::fixture::test_cluster().node_scope(2);
        let said = &reaching.published(&node)[0];
        assert_eq!(said.1, Health::Fine, "{}", said.2);
        assert!(
            said.2.contains(&format!("{} answered", listed[0])),
            "{}",
            said.2
        );

        // The primary holds no wait on queues longer than its `[tuning]
        // storage_wait`, whatever bound the node waiting asks.
        let waiter = Arc::new(persist::storage::Waiter::new());
        let seen = [persist::storage::Position::queue(9, 0)];
        let held = std::time::Instant::now();
        let long = std::time::Duration::from_secs(30);
        let moved = reaching.storage().wait_queues(&seen, (long, 0), &waiter);
        assert_eq!(moved.expect("answered"), []);
        assert!(held.elapsed() < long / 3, "held {:?}", held.elapsed());

        // Stopped in order, the primary hands over: its standby succeeds it
        // at once (ADR-0056, amendment 2026-11-23). One that vanishes is
        // waited for, never replaced (amendment 2026-11-08): persist's
        // standby tests hold it.
        first.stop();
        drop(first);
        let says = |node: &Reached, words: &str| {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            while !node.said().contains(words) && std::time::Instant::now() < deadline {
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
            assert!(node.said().contains(words), "{}", node.said());
        };
        says(&second, "the primary Storage node");
        let read = reaching
            .storage()
            .read_journey(journey.journey)
            .expect("read through the standby succeeding");
        assert_eq!(read.map(|r| r.body), Some(b"over the wire".to_vec()));

        // Back over what it kept, it follows its successor on.
        let again = storage(0);
        says(&again, "a standby Storage node of the primary");
        let read = reaching
            .storage()
            .read_journey(journey.journey)
            .expect("read");
        assert_eq!(read.map(|r| r.body), Some(b"over the wire".to_vec()));
        again.stop();
        second.stop();
        let gone = reaching.storage().read_journey(journey.journey);
        assert_matches!(gone, Err(_), "no Storage node answers");
        let said = &reaching.published(&node)[0];
        assert_eq!(said.1, Health::Done, "{}", said.2);
    }

    /// ADR-0052 and ADR-0056, amendments 2026-11-13: the primary of several
    /// hands the node it runs in each standby it copies to, by the node the
    /// standby's certificate names, with what it copied — what the node
    /// draws *copies to* — while a standby, and a node reaching Storage over
    /// the wire, hand none; a standby once ready — its first whole copy in,
    /// amendment 2026-11-15 — stands Fine.
    #[test]
    fn a_primary_hands_its_node_each_standby_it_copies_to_by_name_with_what_it_copied() {
        let authority = crate::fixture::Authority::new();
        let directory = authority.directory.to_path_buf();
        certified(&authority, 3);
        let listed = [net::fixture::unheld(), net::fixture::unheld()].map(|a| a.to_string());
        let storage = |place: usize| {
            let at = Some(listed[place].as_str());
            let (document, path) = reaching_node(&directory, (place, "storage"), &listed, at);
            opened(&document, &path)
        };
        let (first, second) = together(storage);
        let (document, path) = reaching_node(&directory, (2, "receiving"), &listed, None);
        let reaching = opened(&document, &path);
        let cluster = configure::fixture::test_cluster();
        let (standby, scope) = (cluster.node(1).name.clone(), cluster.node_scope(1));

        // Within one deadline: until the standby stands Fine and its
        // primary's first follower `holds`.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        let until = |holds: &dyn Fn(&persist::storage::standby::Follower) -> bool| loop {
            let followers = first.followers();
            let fine = second.published(&scope)[0].1 == Health::Fine;
            if fine && followers.first().is_some_and(holds) {
                break followers;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "{followers:?}: {} / {}",
                first.said(),
                second.said()
            );
            std::thread::sleep(std::time::Duration::from_millis(5));
        };
        // Ready only once its first whole copy is in (ADR-0056, amendment
        // 2026-11-15) and handed all its primary holds: a Journey written
        // from now is handed on as a write, never inside the copy's pages.
        let whole = until(&|copied| copied.behind == 0);
        let journey = persist::storage::XmipJourneyRecord {
            journey: xcore::XmipJourneyId::new(8),
            body: b"copied on".to_vec(),
            facts: persist::storage::XmipJourneyFacts::default(),
        };
        reaching.storage().write_journey(&journey).expect("written");
        let copied = until(&|copied| copied.writes > whole[0].writes && copied.behind == 0);
        assert_eq!(copied.len(), 1, "{copied:?}");
        assert_eq!(copied[0].node.as_deref(), Some(standby.as_str()));
        assert!(
            copied[0].bytes > whole[0].bytes,
            "{copied:?} after {whole:?}"
        );
        assert_eq!(second.followers(), [], "a standby copies to none");
        assert_eq!(reaching.followers(), [], "nor does a node reaching Storage");
        assert!(
            first.said().contains(&format!("standbys {standby} from ")),
            "{}",
            first.said()
        );
        // Every write it takes is kept twice, until its standby is stopped:
        // the primary itself says so, and stands Fine no more.
        let scope = cluster.node_scope(0);
        let stands = |health: Health| {
            while first.published(&scope)[0].1 != health {
                assert!(std::time::Instant::now() < deadline, "{}", first.said());
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
        };
        stands(Health::Fine);
        second.stop();
        stands(Health::Working);
        assert!(
            first.said().contains("kept on no other Storage node"),
            "{}",
            first.said()
        );
        first.stop();
    }

    /// A Storage handover is found afterwards in the audit: who was
    /// promoted, who handed over and to whom, each under its own node.
    #[test]
    fn a_handover_between_storage_nodes_is_kept_in_the_audit_of_each() {
        let authority = crate::fixture::Authority::new();
        let directory = authority.directory.to_path_buf();
        certified(&authority, 2);
        let listed = [net::fixture::unheld(), net::fixture::unheld()].map(|a| a.to_string());
        let kept = file::temporary::Folder::new("runtime-storage-turned");
        let audit = xaudit::program_audit::ProgramAudit::new(
            "xmip-runtime storage tests",
            Some(audit_file::FileSink::new(&*kept)),
        );
        let (first, second) = together(|place| {
            let at = Some(listed[place].as_str());
            let (document, path) = reaching_node(&directory, (place, "storage"), &listed, at);
            let tuning = Tuning::read(&document.tuning).expect("tuning");
            let linked = Linked {
                audit: Some(audit.clone()),
                ..linked()
            };
            plan(&document, &path, &linked)
                .expect("planned")
                .open(&linked, &tuning)
                .expect("opened")
        });
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        let scope = configure::fixture::test_cluster().node_scope(1);
        let until = |holds: &dyn Fn() -> bool| {
            while !holds() {
                assert!(std::time::Instant::now() < deadline, "{}", second.said());
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
        };
        until(&|| second.published(&scope)[0].1 == Health::Fine);
        first.stop();
        until(&|| second.said().contains("the primary Storage node, epoch 2"));
        second.stop();
        xaudit::keeper::settle();
        let text = std::fs::read_to_string(kept.join(xaudit::audit_store::FILE_NAME));
        let records = xaudit::audit_entry::parse(text.expect("kept").as_bytes()).entries;
        let acts = |place: usize| -> Vec<(String, String)> {
            let scope = configure::fixture::test_cluster().node_scope(place);
            let own = records.iter().filter(|one| one.properties["node"] == scope);
            own.map(|one| (one.action.clone(), one.properties["epoch"].clone()))
                .collect()
        };
        let act = |action: &str, epoch: &str| (action.to_string(), epoch.to_string());
        assert_eq!(
            acts(0),
            [
                act("storage.promoted", "1"),
                act("storage.handed-over", "1")
            ]
        );
        assert_eq!(
            acts(1),
            [
                act("storage.promoted", "2"),
                act("storage.unsucceeded", "2")
            ]
        );
    }

    /// Open problem 95 (ADR-0056, amendment 2026-11-22): a node reaching
    /// the Storage nodes shows each standby from its primary's list of who
    /// follows it, told through the wait its membership always has under
    /// way: a standby stopped is said not following as soon as its primary
    /// knows. Until that day it stayed *a standby Storage node, epoch 6,
    /// ready*, what it said when last asked.
    #[test]
    fn a_node_reaching_storage_says_a_standby_stopped_is_not_following() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let authority = crate::fixture::Authority::new();
        let directory = authority.directory.to_path_buf();
        certified(&authority, 3);
        let listed = [net::fixture::unheld(), net::fixture::unheld()].map(|a| a.to_string());
        let storage = |place: usize| {
            let at = Some(listed[place].as_str());
            let (document, path) = reaching_node(&directory, (place, "storage"), &listed, at);
            opened(&document, &path)
        };
        let (first, second) = together(storage);
        let (document, path) = reaching_node(&directory, (2, "receiving"), &listed, None);
        let reaching = opened(&document, &path);
        let waiting = Arc::new(AtomicBool::new(true));
        let thread = {
            let (storage, waiting) = (Arc::clone(reaching.storage()), Arc::clone(&waiting));
            std::thread::spawn(move || {
                let waiter = Arc::new(persist::storage::Waiter::new());
                let seen = [persist::storage::Position::queue(9, 0)];
                while waiting.load(Ordering::SeqCst) {
                    let bound = (std::time::Duration::from_millis(200), 0);
                    #[expect(
                        clippy::let_underscore_must_use,
                        reason = "the wait only keeps one under way: whatever it answers, it is \
                                  asked again"
                    )]
                    let _ = storage.wait_queues(&seen, bound, &waiter);
                }
            })
        };
        let node = configure::fixture::test_cluster().node_scope(2);
        let says = |words: &str| {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            loop {
                let said = reaching.published(&node)[0].2.clone();
                if said.contains(words) {
                    break said;
                }
                assert!(std::time::Instant::now() < deadline, "{said}");
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
        };
        // Its primary knows it follows, then knows it went.
        let primary_says = |count: usize| {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            while first.followers().len() != count {
                assert!(std::time::Instant::now() < deadline, "{}", first.said());
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
        };
        primary_says(1);
        second.stop();
        primary_says(0);
        let said = says(&format!("{} not following the primary", listed[1]));
        assert!(said.contains(&format!("{} answered", listed[0])), "{said}");
        assert!(!said.contains("ready"), "never its own words: {said}");
        waiting.store(false, Ordering::SeqCst);
        thread.join().expect("the waiting thread");
        first.stop();
    }

    #[test]
    fn a_node_listing_storage_nodes_with_nothing_to_present_is_refused_in_words() {
        let (head, file) = service();
        let text = head.replace(STORAGE, "roles = \"receiving\"\n")
            + "[storage]\nnodes = [\"storage.example:7443\"]\n";
        let refused = plan(&document(&text), &file, &linked()).expect_err("nothing to present");
        assert!(
            refused.problems[0].contains("names no certificate, key and anchors"),
            "{refused}"
        );
    }

    /// A node serving its own Storage node holds that listener to its
    /// `[tuning] storage_connections`, and says at `<node>/storage` while it
    /// closes connections past them (ADR-0031, amendment 2026-12-02).
    #[test]
    fn a_node_serving_its_storage_node_holds_the_listener_to_its_tuning_and_says_it_refuses() {
        use net::fixture::holding::{closed, silent};
        let authority = crate::fixture::Authority::new();
        let directory = authority.directory.to_path_buf();
        certified(&authority, 1);
        let listen = net::fixture::unheld().to_string();
        let roles = (0, "receiving, work-processing, sending, storage");
        let (mut document, path) = reaching_node(&directory, roles, &[], Some(&listen));
        let one = configure::LocationSettings("storage_connections = 1".parse().expect("TOML"));
        document.tuning.0.extend(one.0);
        let reached = opened(&document, &path);
        assert!(!reached.said().contains("refusing"), "{}", reached.said());
        let at = reached.serving().expect("serving");
        let patience = std::time::Duration::from_secs(5);
        let held = silent(at, patience);
        let mut past = silent(at, patience);
        assert!(closed(&mut past), "past its one connection");
        let said = reached.said();
        assert!(
            said.contains("refusing") && said.contains("storage_connections"),
            "{said}"
        );
        drop(held);
        reached.stop();
    }
}
