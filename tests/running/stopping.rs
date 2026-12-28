//! A node's stop ends the wait of a Receive Location whose far end says
//! nothing: its transport is told (`Transport::stop_waiting`), and the node
//! waits out no far end.

use std::sync::{Arc, Condvar, Mutex, OnceLock, mpsc};

use file::temporary::Folder;
use net::fixture::unheld;
use transport::{Arrived, Configured, Directions, Result, Transport};
use xcore::lock::{Locked, Waited};
use xcore::settings::{Applies, Given, Read, Settings};
use xmip_core_runtime::fixture::started;
use xmip_core_runtime::linked::{LinkedTransport, OnNode, Opened, built_on};

use super::node::{linked, node, path_text, written};

/// Told as the one receive of this program's silent far end waits.
static WAITS: OnceLock<mpsc::Sender<()>> = OnceLock::new();

/// A far end that never says anything: a receive waits until told not to.
#[derive(Clone, Debug, Default)]
struct Silent(Arc<(Mutex<bool>, Condvar)>);

impl Transport for Silent {
    fn name(&self) -> &'static str {
        "silent"
    }

    fn directions(&self) -> Directions {
        Directions::RECEIVE
    }

    fn receive_up_to(&self, _most: usize) -> Result<Vec<Arrived>> {
        let (stopped, word) = &*self.0;
        let mut held = stopped.locked();
        if !*held {
            let told = WAITS.get().map(|waits| waits.send(()));
            if !matches!(told, Some(Ok(()))) {
                return Err(transport::TransportError::permanent("no test waits for it"));
            }
        }
        while !*held {
            held = word.waited(held);
        }
        drop(held);
        Ok(Vec::new())
    }

    fn stop_waiting(&self) {
        *self.0.0.locked() = true;
        self.0.1.notify_all();
    }

    fn arrivals(&self) -> transport::Arrivals {
        transport::Arrivals::Unordered("nothing arrives")
    }

    fn waiting(&self) -> transport::Waiting {
        transport::Waiting::Waits("its far end never says anything")
    }

    fn sending(&self) -> transport::Sending {
        transport::Sending::Gathered("it sends nothing")
    }

    fn taking(&self) -> transport::Taking {
        transport::Taking::Whole("nothing arrives")
    }

    fn send_from(&self, _target: &str, _outgoing: transport::Outgoing<'_>) -> Result<()> {
        Err(transport::TransportError::permanent("it sends nothing"))
    }
}

impl Configured for Silent {
    const SETTINGS: &'static Settings = &Settings {
        technology: "silent",
        settings: &[transport::configured::timeout(
            Applies::Both,
            None,
            "Read, and never waited for.",
        )],
    };
    const SCHEMES: &'static [&'static str] = &["silent"];

    fn configured(_address: &str, _settings: &Read) -> Result<Self> {
        Ok(Self::default())
    }
}

fn opened(address: &str, side: Applies, given: &[(String, Given)], on: OnNode<'_>) -> Opened {
    Ok(Box::new(built_on(
        Silent::open(address, side, given)?,
        side,
        on,
    )?))
}

#[test]
fn a_stop_ends_a_receive_whose_far_end_never_says_anything() {
    let (waits, waiting) = mpsc::channel();
    WAITS.set(waits).expect("one test sets it");
    let folder = Folder::new("runtime-running-stop-waiting");
    let configuration = node(&unheld().to_string(), &unheld().to_string()).replacen(
        "address = \"tcp://",
        "address = \"silent://",
        1,
    );
    let path = written(&folder, &configuration);
    let running = started(path_text(&path), || {
        let mut linked = linked(&path);
        let silent = LinkedTransport::opened_by::<Silent>(opened);
        linked.transports.push(silent);
        linked
    })
    .expect("the node starts");
    waiting.recv().expect("its receive waits");
    assert_eq!(running.stop().received, 0);
}
