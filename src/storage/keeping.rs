//! Where each data domain is kept, by the node's configuration alone.

use configure::XmipConfigurationDocument;
use node::NodeRole;
use persist::storage::database::{self, Domain, Server, Technology};
use persist::storage::schema::Database;

/// Where a data domain's records are kept, as the node's configuration says.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Keeping {
    /// On the node's own Storage node: it declares the Storage role.
    Own,
    /// On the database server its table names, a node with the Storage
    /// role that keeps the domain there.
    Server(Server),
    /// On the Storage nodes `[storage] nodes` lists: the node does not
    /// declare the Storage role.
    Listed,
}

/// Where each data domain is kept, by the word
/// [`XmipConfigurationDocument::domains`] names it with; or, for a table
/// whose `storage` names no technology its database may be kept on, why
/// not, in [`database::technology`]'s words.
pub type Kept = [(&'static str, Result<Keeping, String>); 3];

/// Where each data domain of `document` is kept — runtime, administration,
/// audit — by its roles, `[storage] nodes` and each domain's table, the
/// table's `storage` read by [`database::technology`], the one reading a
/// node starting is held to ([`database::problems`]).
///
/// # Errors
/// Where its roles are not role words, or it declares no Storage role and
/// lists no Storage node, in words naming both.
pub fn keeping(document: &XmipConfigurationDocument) -> Result<Kept, String> {
    let roles = NodeRole::declared(document.roles.as_deref().unwrap_or(""))?;
    let witness = roles.contains(&NodeRole::Witness);
    if witness && (roles.contains(&NodeRole::Storage) || document.storage.listen.is_none()) {
        return Err("a witness requires a listener independent of the Storage replicas".into());
    }
    let stores = (witness && roles.len() == 1) || roles.contains(&NodeRole::Storage);
    if !stores && document.storage.nodes.is_empty() {
        return Err(
            "this node does not declare the storage role and [storage] nodes lists no \
             Storage node: only a node with the storage role keeps Xmip Storage, and any \
             other reaches it through [storage] nodes"
                .to_string(),
        );
    }
    let tables = document.domains();
    Ok(std::array::from_fn(|at| {
        let (word, table) = tables[at];
        let kept = match table {
            _ if !stores => Ok(Keeping::Listed),
            None => Ok(Keeping::Own),
            Some(table) => database::technology(&Domain {
                database: Database::ALL[at],
                storage: &table.storage,
                connection: &table.connection,
            })
            .map(|technology| match technology {
                Technology::Server(server) => Keeping::Server(server),
                Technology::RocksDb | Technology::Sqlite => Keeping::Own,
            }),
        };
        (word, kept)
    }))
}

/// The data domains' tables `document` holds, each with its database.
#[must_use]
pub fn domains(document: &XmipConfigurationDocument) -> Vec<Domain<'_>> {
    Database::ALL
        .into_iter()
        .zip(document.domains())
        .filter_map(|(database, (_, table))| {
            table.map(|table| Domain {
                database,
                storage: &table.storage,
                connection: &table.connection,
            })
        })
        .collect()
}
