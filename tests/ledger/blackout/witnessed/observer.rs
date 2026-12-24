//! Use the same witness protocol and activity checks for both writer
//! placements. A separate witness is opt-in for the mixed-host test.
use super::super::physical;
use super::{Authority, ChildProcess, STARTED, StorageServer, TcpListener, test_node};
use std::path::Path;

pub(super) enum Witness {
    Local(StorageServer),
    Remote(ChildProcess, String),
}

impl Witness {
    pub(super) fn start(root: &Path, authority: &Authority, mixed: bool) -> Self {
        if mixed && std::env::var_os("XMIP_TEST_WITNESS_LEDGER").is_some() {
            let (child, endpoint) = physical::address_for_witness(authority);
            eprintln!("independent witness process ready at {endpoint}");
            return Self::Remote(child, endpoint);
        }
        Self::Local(
            StorageServer::start(
                test_node(&root.join("witness")),
                TcpListener::bind("127.0.0.1:0").expect("witness listener"),
                &authority.identity("storage"),
                &["storage".into()],
            )
            .expect("independent witness"),
        )
    }

    pub(super) fn address(&self) -> String {
        match self {
            Self::Local(server) => server.address().to_string(),
            Self::Remote(_, address) => address.clone(),
        }
    }

    pub(super) fn exchanges(&mut self) -> u64 {
        match self {
            Self::Local(server) => physical::exchanges(server),
            Self::Remote(child, _) => {
                child.send("exchanges");
                child
                    .heard("exchanges ", STARTED)
                    .parse()
                    .expect("exchange count")
            }
        }
    }

    pub(super) fn stop(self) {
        match self {
            Self::Local(server) => server.stop(),
            Self::Remote(mut child, _) => {
                child.send("stop");
                assert!(child.closed().expect("witness stopped").success());
            }
        }
    }
}
