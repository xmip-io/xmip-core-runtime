//! Stall one direction of an encrypted stream, including already-open sessions.
//! Releasing the gate also exercises late replies. No host routing rules change.
use std::io::{Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use transport::LOOPBACK_TIMEOUT;
use transport::socket::connect_tcp;
use xcore::lock::{Locked, Waited};

#[derive(Default)]
struct State {
    blocked: bool,
    stopped: bool,
    cut: bool,
    delayed: usize,
}

#[derive(Default)]
pub(super) struct Gate {
    state: Mutex<State>,
    moved: Condvar,
}

impl Gate {
    /// Break the stream on the next frame and refuse subsequent handshakes.
    pub(super) fn cut(&self) {
        self.state.locked().cut = true;
    }

    pub(super) fn block(&self) {
        let mut state = self.state.locked();
        state.delayed = 0;
        state.blocked = true;
    }

    pub(super) fn delayed(&self) -> usize {
        self.state.locked().delayed
    }

    pub(super) fn resume(&self) {
        self.state.locked().blocked = false;
        self.moved.notify_all();
    }

    fn forward(&self, mut source: &TcpStream, mut sink: &TcpStream) {
        let mut buffer = [0; 8192];
        while let Ok(size) = source.read(&mut buffer) {
            if size == 0 {
                break;
            }
            let mut state = self.state.locked();
            if state.cut {
                break;
            }
            if state.blocked {
                state.delayed += size;
                while state.blocked {
                    state = self.moved.waited(state);
                }
            }
            drop(state);
            if sink.write_all(&buffer[..size]).is_err() {
                break;
            }
        }
        // A timed-out TLS session may have already closed either socket.
        drop(source.shutdown(Shutdown::Both));
        drop(sink.shutdown(Shutdown::Both));
    }
}

pub(super) struct Link {
    pub address: String,
    pub request: Arc<Gate>,
    pub reply: Arc<Gate>,
    worker: Option<JoinHandle<()>>,
}

impl Link {
    pub(super) fn new(target: String) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("test link");
        let address = listener.local_addr().expect("link address").to_string();
        let request = Arc::new(Gate::default());
        let reply = Arc::new(Gate::default());
        let send = Arc::clone(&request);
        let receive = Arc::clone(&reply);
        let worker = thread::spawn(move || {
            for incoming in listener.incoming() {
                if send.state.locked().stopped {
                    break;
                }
                let client = incoming.expect("test connection");
                let Ok(server) = connect_tcp(&target, Some(LOOPBACK_TIMEOUT)) else {
                    continue;
                };
                client.set_nodelay(true).expect("client");
                // It forwards for as long as the link stands, however quiet.
                server.set_read_timeout(None).expect("server");
                let upstream = Arc::clone(&send);
                let downstream = Arc::clone(&receive);
                thread::spawn(move || {
                    thread::scope(|scope| {
                        scope.spawn(|| upstream.forward(&client, &server));
                        downstream.forward(&server, &client);
                    });
                });
            }
        });
        Self {
            address,
            request,
            reply,
            worker: Some(worker),
        }
    }
}

impl Drop for Link {
    fn drop(&mut self) {
        self.request.state.locked().stopped = true;
        self.request.resume();
        self.reply.resume();
        drop(connect_tcp(&self.address, Some(LOOPBACK_TIMEOUT)));
        if let Some(worker) = self.worker.take() {
            drop(worker.join());
        }
    }
}
