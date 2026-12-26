//! Compare the same tiny round trip on warm loopback connections.
//! Set-up, authentication and the first exchanges precede sampling.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::time::{Duration, Instant};

use transport::socket::accept_tcp;
use xcore::latency::PlainWake;
use xmip_core_runtime::fixture::Authority;

use super::sending::PATIENCE;

const WARM: usize = 64;
const ROUNDS: usize = 1024;

fn samples(name: &str, mut one: impl FnMut() -> Duration) {
    let mut times: Vec<_> = (0..WARM + ROUNDS).map(|_| one()).skip(WARM).collect();
    times.sort_unstable();
    let us = |percent: usize| times[ROUNDS * percent / 100].as_secs_f64() * 1e6;
    super::say(&format!(
        "control {name} median_us={:.3} p95_us={:.3} p99_us={:.3}",
        us(50),
        us(95),
        us(99)
    ));
}

fn bounded(socket: TcpStream) -> TcpStream {
    socket.set_nodelay(true).expect("no delay");
    socket.set_read_timeout(Some(PATIENCE)).expect("read limit");
    socket
        .set_write_timeout(Some(PATIENCE))
        .expect("write limit");
    socket
}

fn echo(mut socket: impl Read + Write) {
    let mut buffer = [0; 64];
    for _ in 0..WARM + ROUNDS {
        socket.read_exact(&mut buffer).expect("request");
        socket.write_all(&buffer).expect("answer");
        socket.flush().expect("sent");
    }
}

fn ping(name: &str, mut socket: impl Read + Write) {
    let request = [42; 64];
    let mut answer = [0; 64];
    samples(name, || {
        let start = Instant::now();
        socket.write_all(&request).expect("request");
        socket.flush().expect("sent");
        socket.read_exact(&mut answer).expect("answer");
        let elapsed = start.elapsed();
        assert_eq!(answer, request);
        elapsed
    });
}

#[test]
fn warm_connections_beside_a_thread_wake() {
    let wake = PlainWake::start();
    samples("wake", || wake.round().0);
    let authority = Authority::new();
    let host = Arc::new(authority.identity("storage").server().expect("host"));
    let client = Arc::new(authority.identity("node").client().expect("node"));
    let listener = TcpListener::bind("127.0.0.1:0").expect("listener");
    let address = listener.local_addr().expect("address");
    std::thread::scope(|scope| {
        scope.spawn(|| {
            let accept = || bounded(accept_tcp(&listener, Some(PATIENCE)).expect("accepted").0);
            echo(accept());
            echo(tls::server(accept(), host).expect("server"));
        });
        let connect =
            || bounded(TcpStream::connect_timeout(&address, PATIENCE).expect("connected"));
        ping("tcp", connect());
        ping(
            "tls",
            tls::client_with("127.0.0.1", connect(), client).expect("session"),
        );
    });
}
