//! Direct invocations at the target, with no GUI or SSH client role check.
#![cfg(feature = "node")]
#![expect(
    clippy::expect_used,
    reason = "a failed fixture operation fails the test"
)]
use std::fs;
use std::io::Write;
use std::process::{Child, Command, Output, Stdio};

use codec::{digest::sha256, hex};
use file::temporary::Folder;
use xmip_core_runtime::plane::local::running_as;

const BINARY: &[u8] = b"\0\xffmodule\r\n";

struct Site {
    host: Folder,
    protected: Folder,
}

impl Site {
    fn new() -> Self {
        let site = Self {
            host: Folder::new("publication"),
            protected: Folder::new("publication-authority"),
        };
        site.members(1, "Developer", "one", 4_102_444_800);
        configure::directory::distribution::initialize(
            &site.host.join("members.toml"),
            &site.protected.join("anchor"),
            "lab",
        )
        .expect("init");
        let target = site.host.join("module");
        fs::write(&target, b"old").expect("old");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&target, fs::Permissions::from_mode(0o644)).expect("mode");
        }
        let policy = format!(
            "cluster = 'one'\ndestination = '{}'\nbytes = {}\nsha256 = '{}'\n",
            target.display(),
            BINARY.len(),
            hex::encode(&sha256(BINARY)),
        );
        fs::write(site.host.join("policy.toml"), policy).expect("policy");
        site
    }

    fn members(&self, issued: i64, role: &str, cluster: &str, expires: i64) {
        let account = running_as().expect("account");
        let text = format!(
            r"
directory_id = 'lab'
issued = {issued}
expires = {expires}
[[bindings]]
group_id = 'id'
scope = 'Cluster'
cluster = '{cluster}'
role = '{role}'
[[members]]
account = '{account}'
groups = ['id']
"
        );
        fs::write(self.host.join("members.toml"), text).expect("policy");
    }

    fn start(&self) -> Child {
        Command::new(env!("CARGO_BIN_EXE_xmip-publish"))
            .arg(self.host.join("policy.toml"))
            .env("XMIP_DIRECTORY_ID", "lab")
            .env("XMIP_DIRECTORY_SNAPSHOT", self.host.join("members.toml"))
            .env("XMIP_DIRECTORY_CHECKPOINT", self.protected.join("anchor"))
            .env("XMIP_INSTALLATION_MODE", "Installed")
            .env("XMIP_ROLE", "Administrator")
            .env("SSH_ORIGINAL_COMMAND", "../../different")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("receiver")
    }

    fn send(&self, data: &[u8]) -> Output {
        let mut child = self.start();
        let _closed_on_refusal = child.stdin.take().expect("stdin").write_all(data);
        child.wait_with_output().expect("finish")
    }

    fn unchanged(&self) {
        assert_eq!(fs::read(self.host.join("module")).expect("file"), b"old");
        assert_eq!(
            fs::read_dir(self.host.join("module").parent().expect("parent"))
                .expect("directory")
                .count(),
            3
        );
    }
}

#[test]
fn exact_approved_content_only() {
    let site = Site::new();
    for invalid in [
        b"".as_slice(),
        b"short",
        b"xxmodule\r\n",
        b"longer than approved",
    ] {
        assert!(!site.send(invalid).status.success());
        site.unchanged();
    }
    let result = site.send(BINARY);
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    assert_eq!(
        result.stdout,
        format!("{}\n", hex::encode(&sha256(BINARY))).as_bytes()
    );
    assert_eq!(
        fs::read(site.host.join("module")).expect("published"),
        BINARY
    );
}

#[test]
fn cumulative_rights_are_scoped_and_expire() {
    let site = Site::new();
    for (issued, role, cluster) in [
        (2, "Observer", "one"),
        (3, "Operator", "one"),
        (4, "Administrator", "two"),
    ] {
        site.members(issued, role, cluster, 4_102_444_800);
        assert!(!site.send(BINARY).status.success());
        site.unchanged();
    }
    site.members(5, "Administrator", "one", 6);
    assert!(!site.send(BINARY).status.success());
    site.unchanged();
    site.members(7, "Administrator", "one", 4_102_444_800);
    assert!(site.send(BINARY).status.success());
}

#[test]
fn rechecks_before_commit() {
    interrupted(
        |site| site.members(2, "Observer", "one", 4_102_444_800),
        "Developer required",
    );
}

#[test]
fn withdrawn_approval_stops_an_active_transfer() {
    interrupted(
        |site| {
            let path = site.host.join("policy.toml");
            let text = fs::read_to_string(&path).expect("approval");
            fs::write(path, text.replace("'one'", "'two'")).expect("change scope");
        },
        "approval changed",
    );
}

#[test]
fn missing_checkpoint_and_unapproved_destination_fail_closed() {
    let site = Site::new();
    let policy = site.host.join("policy.toml");
    let original = fs::read_to_string(&policy).expect("approval");
    fs::write(&policy, original.replace("module", "missing")).expect("missing target");
    assert!(!site.send(BINARY).status.success());
    site.unchanged();
    fs::write(&policy, original).expect("restore");
    fs::remove_file(site.protected.join("anchor")).expect("remove checkpoint");
    assert!(!site.send(BINARY).status.success());
    site.unchanged();
}

fn interrupted(change: impl FnOnce(&Site), reason: &str) {
    let site = Site::new();
    let mut child = site.start();
    let mut input = child.stdin.take().expect("stdin");
    input.write_all(&BINARY[..2]).expect("first");
    let start = std::time::Instant::now();
    let folder = site.host.join("module");
    while !fs::read_dir(folder.parent().expect("parent"))
        .expect("host")
        .flatten()
        .any(|entry| entry.file_name().to_string_lossy().starts_with(".publish-"))
    {
        assert!(child.try_wait().expect("status").is_none());
        assert!(start.elapsed().as_secs() < 30);
        std::thread::yield_now();
    }
    change(&site);
    input.write_all(&BINARY[2..]).expect("rest");
    drop(input);
    let result = child.wait_with_output().expect("finish");
    assert!(!result.status.success());
    assert!(String::from_utf8_lossy(&result.stderr).contains(reason));
    site.unchanged();
}
