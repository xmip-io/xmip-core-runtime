//! Optional Windows / Linux run. The SSH supervisor holds a private test
//! folder across worker deaths. All Storage connections still use mutual TLS.
use super::{Authority, ChildProcess, Pair, STARTED, TcpListener, configure, directory, say};
use std::io::BufRead;
use std::path::Path;
use std::process::Command;

pub(super) fn connect<'a>(
    root: &'a Path,
    authority: Authority,
    witness: &str,
    remote: usize,
) -> Pair<'a> {
    let mut local = ChildProcess::start("blackout-store", &root.join((1 - remote).to_string()));
    local.send("127.0.0.1:0");
    let here = local.heard("bound ", STARTED);
    let listener = TcpListener::bind("127.0.0.1:0").expect("remote tunnel");
    let there = listener.local_addr().expect("port").to_string();
    let peer = tunnel(listener, &there, [(&here, &here), (witness, witness)]);
    let (listed, mut stores) = if remote == 0 {
        ([there, here], [peer, local])
    } else {
        ([here, there], [local, peer])
    };
    let mut endpoints = listed.to_vec();
    endpoints.push(witness.to_owned());
    for store in &mut stores {
        configure(store, &endpoints, &authority, "storage");
    }
    Pair {
        root,
        authority,
        listed,
        stores,
    }
}

/// Keep the supervisor on a separate channel from the test data connections.
pub(super) fn tunnel(
    listener: TcpListener,
    destination: &str,
    reverse: [(&str, &str); 2],
) -> ChildProcess {
    let there = listener.local_addr().expect("port").to_string();
    let host = std::env::var("XMIP_TEST_LINUX").expect("SSH destination");
    let executable = std::env::var("XMIP_TEST_LEDGER").expect("Linux ledger test executable");
    assert!(
        executable.starts_with('/')
            && executable
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"/_.-".contains(&b))
    );
    let mut ssh = Command::new("ssh");
    ssh.args([
        "-T",
        "-o",
        "BatchMode=yes",
        "-o",
        "ExitOnForwardFailure=yes",
        "-o",
        "StrictHostKeyChecking=yes",
    ]);
    if let Some(key) = std::env::var_os("XMIP_TEST_IDENTITY") {
        ssh.arg("-i").arg(key);
    }
    for (bind, target) in reverse {
        ssh.arg("-R").arg(format!("{bind}:{target}"));
    }
    ssh.arg("-L")
        .arg(format!("{there}:{destination}"))
        .arg("--")
        .arg(host)
        .arg("XMIP_LEDGER_CHILD=blackout-host XMIP_LEDGER_PLACE=unused")
        .arg(executable)
        .args(["child", "--exact", "--nocapture", "--test-threads=1"]);
    drop(listener);
    let mut peer = ChildProcess::piped(&mut ssh);
    assert_eq!(peer.heard("peer-os ", STARTED), "linux");
    peer.send(destination);
    assert_eq!(peer.heard("bound ", STARTED), destination);
    peer
}

/// Run on Linux in the same revision of the test program. Losing the SSH
/// channel drops the worker and the test folder, including its private keys.
pub(crate) fn host() {
    let root = directory("cross-os-witness");
    say(&format!("peer-os {}", std::env::consts::OS));
    supervise(&root);
}

pub(super) fn supervise(root: &Path) {
    let mut store: Option<ChildProcess> = None;
    let mut disk = root.to_path_buf();
    for command in std::io::stdin().lock().lines() {
        let command = command.expect("test supervisor");
        if command == "crash" || command == "lose-disk" {
            let child: ChildProcess = store.take().expect("running worker");
            child.killed();
            if command == "lose-disk" {
                disk = root.join("replacement");
                assert!(!disk.try_exists().expect("fresh disk"));
            }
            say("crashed linux");
        } else if let Some(child) = &mut store {
            child.send(&command);
            if command == "status" {
                say(&format!("state {}", child.heard("state ", STARTED)));
            } else if command == "snapshot" {
                say(&format!("entries {}", child.heard("entries ", STARTED)));
            } else if command.starts_with("offset ") {
                say(&format!("offset {}", child.heard("offset ", STARTED)));
            }
        } else {
            let mut child = ChildProcess::start("blackout-store", &disk);
            child.send(&command);
            say(&format!("bound {}", child.heard("bound ", STARTED)));
            store = Some(child);
        }
    }
}
