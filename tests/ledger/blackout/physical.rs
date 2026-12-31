//! Optional physical Linux writer loss. The controller and the witness
//! stay online. This harness never operates machine power controls.
use super::super::test_node;
use super::{
    Authority, ChildProcess, Pair, Route, STARTED, StorageServer, TcpListener, client, configure,
    direct_recovery, directory, identity, line, mixed, say,
};
use std::path::Path;
use std::process::Command;
use std::time::{Duration, Instant};

fn boot() -> String {
    std::fs::read_to_string("/proc/sys/kernel/random/boot_id")
        .expect("Linux boot identity")
        .trim()
        .to_owned()
}

pub(crate) fn witness() {
    let root = directory("physical-witness");
    say(&format!("witness-boot {}", boot()));
    let socket = TcpListener::bind(line()).expect("witness port");
    let server = StorageServer::start(test_node(&root), socket, &identity(), &["storage".into()])
        .expect("witness listener");
    say("witness-ready yes");
    loop {
        match line().as_str() {
            "exchanges" => say(&format!("exchanges {}", exchanges(&server))),
            "stop" => break,
            _ => panic!("unknown witness command"),
        }
    }
    server.stop();
}

pub(crate) fn primary(run: &Path) {
    let name = run.to_str().expect("test name");
    assert!(
        name.starts_with("host-loss-")
            && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
    );
    let exe = std::env::current_exe().expect("Linux test executable");
    let root = exe.parent().expect("persistent build folder").join(name);
    say(&format!("writer-boot {}", boot()));
    let phase = line();
    let marker = root.join("xmip-host-test");
    match phase.as_str() {
        "new" => {
            std::fs::create_dir(&root).expect("fresh private test location");
            std::fs::write(&marker, name).expect("mark this test folder");
        }
        "return" => assert!(
            root.join("runtime").is_dir() && root.join("key").exists(),
            "the original Ledger and key store must survive"
        ),
        _ => panic!("missing test phase"),
    }
    assert_eq!(
        std::fs::read_to_string(&marker).expect("own test folder"),
        name
    );
    mixed::supervise(&root);
    if phase == "return" {
        std::fs::remove_dir_all(&root).expect("retire this run's test disks");
    }
}

fn address() -> String {
    TcpListener::bind("127.0.0.1:0")
        .expect("free port")
        .local_addr()
        .expect("address")
        .to_string()
}

fn setting(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("missing {name}"))
}

fn ssh() -> Command {
    let mut command = Command::new("ssh");
    command.args([
        "-T",
        "-o",
        "BatchMode=yes",
        "-o",
        "ExitOnForwardFailure=yes",
        "-o",
        "StrictHostKeyChecking=yes",
        "-o",
        "ConnectTimeout=5",
    ]);
    if let Some(key) = std::env::var_os("XMIP_TEST_IDENTITY") {
        command.arg("-i").arg(key);
    }
    command
}

fn start(cmd: &mut Command, host: &str, exe: &str, task: &str, run: &str) -> ChildProcess {
    assert!(
        exe.starts_with('/')
            && exe
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"/_.-".contains(&b))
    );
    cmd.arg("--")
        .arg(host)
        .arg(format!("XMIP_LEDGER_CHILD={task} XMIP_LEDGER_PLACE={run}"))
        .arg(exe)
        .args(["child", "--exact", "--nocapture", "--test-threads=1"]);
    ChildProcess::piped(cmd)
}

pub(super) fn exchanges(server: &StorageServer) -> u64 {
    server.peers().iter().map(|peer| peer.exchanges).sum()
}

pub(super) fn address_for_witness(authority: &Authority) -> (ChildProcess, String) {
    let endpoint = address();
    let (child, _) = arbiter(authority, &endpoint);
    (child, endpoint)
}

fn arbiter(authority: &Authority, endpoint: &str) -> (ChildProcess, String) {
    let exe = setting("XMIP_TEST_WITNESS_LEDGER");
    let (mut child, port) = if let Ok(distribution) = std::env::var("XMIP_TEST_WITNESS_WSL") {
        // WSL2 forwards its loopback listener to Windows. Keep the witness
        // process and its disk alive independently of both Storage processes.
        let mut cmd = Command::new("wsl.exe");
        cmd.args([
            "--distribution",
            &distribution,
            "--exec",
            "env",
            "XMIP_LEDGER_CHILD=physical-witness",
            "XMIP_LEDGER_PLACE=unused",
            &exe,
            "child",
            "--exact",
            "--nocapture",
            "--test-threads=1",
        ]);
        (ChildProcess::piped(&mut cmd), endpoint.to_owned())
    } else {
        let port = address();
        let mut cmd = ssh();
        cmd.arg("-L").arg(format!("{endpoint}:{port}"));
        let peer = start(
            &mut cmd,
            &setting("XMIP_TEST_WITNESS_HOST"),
            &exe,
            "physical-witness",
            "unused",
        );
        (peer, port)
    };
    let id = child.heard("witness-boot ", STARTED);
    configure(&mut child, &[port], authority, "storage");
    assert_eq!(child.heard("witness-ready ", STARTED), "yes");
    (child, id)
}

fn writer(endpoints: &[String], run: &str, phase: &str) -> (ChildProcess, String) {
    let mut cmd = ssh();
    for target in &endpoints[1..] {
        cmd.arg("-R").arg(format!("{target}:{target}"));
    }
    let here = &endpoints[0];
    cmd.arg("-L").arg(format!("{here}:{here}"));
    let mut child = start(
        &mut cmd,
        &setting("XMIP_TEST_LINUX"),
        &setting("XMIP_TEST_LEDGER"),
        "physical-primary",
        run,
    );
    let id = child.heard("writer-boot ", STARTED);
    child.send(phase);
    child.send(here);
    assert_eq!(child.heard("bound ", STARTED), *here);
    (child, id)
}

fn wait_for_reboot(old: &str, limit: Duration) {
    let start = Instant::now();
    loop {
        let reply = ssh()
            .arg("--")
            .arg(setting("XMIP_TEST_LINUX"))
            .arg("cat /proc/sys/kernel/random/boot_id")
            .output()
            .expect("SSH");
        if reply.status.success() {
            let id = String::from_utf8_lossy(&reply.stdout);
            if id.trim().len() == old.len() && id.trim() != old {
                return;
            }
        }
        assert!(start.elapsed() < limit, "no new Linux boot observed");
        std::thread::sleep(STARTED / 20);
    }
}

pub(super) fn exercise(mode: &str) {
    assert!(matches!(mode, "physical" | "rehearsal"));
    let physical = mode == "physical";
    let root = directory("physical-controller");
    let authority = Authority::new();
    let endpoint = address();
    let (mut witness, witness_boot) = arbiter(&authority, &endpoint);
    let mut local = ChildProcess::start("blackout-store", &root.join("standby"));
    local.send("127.0.0.1:0");
    let listed = [address(), local.heard("bound ", STARTED)];
    let mut all = listed.to_vec();
    all.push(endpoint);
    let run = format!(
        "host-loss-{}",
        xcore::Clock::unix_timestamp_nanos(&xcore::SystemClock)
    );
    let (remote, original) = writer(&all, &run, "new");
    if physical {
        assert_ne!(original, witness_boot, "witness shares the writer host");
    }
    let mut pair = Pair {
        root: &root,
        authority,
        listed,
        stores: [remote, local],
    };
    for child in &mut pair.stores {
        configure(child, &all, &pair.authority, "storage");
    }
    assert_eq!(pair.settled(), 0, "the Linux machine must be primary");
    let sender = pair.spawn("blackout-direct");
    let expected = direct_recovery::interrupted_at(sender, Route::Single, false);
    let limit = STARTED * 15;
    if physical {
        eprintln!("READY {run}: acknowledged Journey pending. Cut power to the Linux writer.");
    } else {
        eprintln!("REHEARSAL {run}: killing only the Linux writer process");
        pair.stores[0].send("crash");
        assert_eq!(pair.stores[0].heard("crashed ", STARTED), "linux");
    }
    let start = Instant::now();
    loop {
        pair.stores[1].send("status");
        if pair.stores[1]
            .heard("state ", STARTED)
            .starts_with("primary ")
        {
            break;
        }
        assert!(start.elapsed() < limit, "no takeover");
        std::thread::sleep(STARTED / 250);
    }
    let only = client(&pair.listed[1..], &pair.authority.identity("node"));
    let id = xcore::XmipJourneyId::new(702);
    assert!(only.claim(id, "isolated", 3, STARTED).is_err());
    if physical {
        eprintln!("RESTORE {run}: standby promoted and lone write refused. Restore writer power.");
        wait_for_reboot(&original, limit);
    }
    // Close the old tunnel before rebinding the original addresses.
    let mut old = pair.stores.into_iter();
    old.next().expect("writer tunnel").killed();
    let survivor = old.next().expect("standby");
    let (mut restored, current) = writer(&all, &run, "return");
    assert_eq!(
        original != current,
        physical,
        "unexpected Linux boot identity"
    );
    configure(&mut restored, &all, &pair.authority, "storage");
    pair.stores = [restored, survivor];
    assert_eq!(pair.settled(), 1);
    assert!(
        only.claim(id, "rejoined", 4, STARTED)
            .expect("write")
            .is_some()
    );
    direct_recovery::finish(|| pair.connect(), Route::Single, false, expected);
    pair.stores[0].send("crash");
    assert_eq!(pair.stores[0].heard("crashed ", STARTED), "linux");
    assert!(
        pair.stores[0]
            .closed()
            .expect("writer host stopped")
            .success()
    );
    pair.blackout();
    witness.send("stop");
    assert!(witness.closed().expect("witness stopped").success());
    eprintln!("{mode} {run}: confirmed rejoin, resumed writes and completed original Journey");
}
