//! A node's local endpoint — a named pipe on Windows, a Unix domain socket
//! elsewhere — and a surface on it, with no certificate: what the plane's
//! tests on this machine and the module's timing program
//! (`tests/measured`) both stand up.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use audit_file::FileSink;
use xaudit::program_audit::ProgramAudit;
use xcore::SystemClock;
use xmip_core_runtime::plane::local::running_as;
use xmip_core_runtime::plane::{Board, Grants, Listener, Published, Remote, Role};

/// `names` listed under `role`, and no one else.
pub(crate) fn listing(role: Role, names: &[&str]) -> Grants {
    let names: Vec<String> = names.iter().map(ToString::to_string).collect();
    let mut lists: [&[String]; 4] = [&[], &[], &[], &[]];
    lists[role as usize] = &names;
    Grants::with_admins(lists)
}

/// This process's account, and `names` beside it, listed under `role`.
pub(crate) fn account_as(role: Role, names: &[&str]) -> Grants {
    let account = running_as().expect("this process's account");
    let mut listed = vec![account.as_str()];
    listed.extend_from_slice(names);
    listing(role, &listed)
}

/// An endpoint no other test or run uses.
pub(crate) fn endpoint() -> String {
    static NEXT: AtomicU32 = AtomicU32::new(0);
    let next = NEXT.fetch_add(1, Ordering::SeqCst);
    format!("xmip-operate-test-{}-{next}", std::process::id())
}

fn audit(directory: &Path) -> (ProgramAudit, PathBuf) {
    let sink = FileSink::new(directory);
    let audited = sink.path();
    (ProgramAudit::new("plane-local-test", Some(sink)), audited)
}

/// A node's local endpoint over `board`, each caller holding the role
/// `grants` grants it, its audit kept in the folder `audited`: the
/// listener, the file its audit is kept in and the endpoint's name. The
/// test makes the folder before the node, so it outlives the listener.
pub(crate) fn node(
    board: &Arc<Board>,
    grants: Grants,
    audited: &Path,
) -> (Listener, PathBuf, String) {
    let (audit, audited) = audit(audited);
    let called = endpoint();
    let published = Arc::clone(board) as Arc<dyn Published>;
    let admitting = xmip_core_runtime::plane::local::Admitting::default();
    let listener = Listener::local(
        &called,
        admitting,
        published,
        grants,
        &audit,
        Arc::new(SystemClock),
    )
    .expect("it serves");
    (listener, audited, called)
}

/// A surface on the endpoint `called`, stating no wait of its own.
pub(crate) fn surface(called: &str) -> Remote {
    let retry = vec![Duration::from_millis(50)];
    Remote::local_retrying(called, Duration::ZERO, retry, Arc::new(SystemClock)).expect("a surface")
}
