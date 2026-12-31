//! Drop the reply after the SQLite destination commits and its consumer acts.
//! The real Send dispatcher must repeat the same Journey without a second order.
use super::{process_orders, queue, rows};
use crate::receive_cycle::{node, on_node};
use crate::send_claim::sent_through;
use crate::sending::{dispatching, journey, onward, order, out, sender, taking, waiting};
use crate::{directory, test_node};
use configure::{Failover, Retry};
use journey::XmipJourneyState;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use transport::{Outgoing, Transport, TransportError};
use xcore::lock::Locked;
use xmip_core_runtime::fixture::FarEnd;
use xmip_core_runtime::ledger::CHUNK;
use xmip_core_runtime::message_path::{ReceiveCycle, carry};

struct LostReply {
    place: PathBuf,
    irreversible: bool,
    calls: Arc<Mutex<Vec<String>>>,
}

impl Transport for LostReply {
    fn name(&self) -> &'static str {
        "lost-reply"
    }

    fn directions(&self) -> transport::Directions {
        transport::Directions::SEND
    }

    fn receive_up_to(&self, _: usize) -> transport::Result<Vec<transport::Arrived>> {
        Ok(Vec::new())
    }

    fn arrivals(&self) -> transport::Arrivals {
        transport::Arrivals::Unordered("send only")
    }

    fn waiting(&self) -> transport::Waiting {
        transport::Waiting::Polled("send only")
    }

    fn sending(&self) -> transport::Sending {
        queue(&self.place).sending()
    }

    fn taking(&self) -> transport::Taking {
        queue(&self.place).taking()
    }

    fn send_from(&self, target: &str, outgoing: Outgoing<'_>) -> transport::Result<()> {
        let key = outgoing.key().expect("Journey delivery key").to_owned();
        if self.irreversible {
            self.calls.locked().push(key);
            outgoing.report(transport::outgoing::Delivery::UnconfirmedNoReplay);
            return Err(TransportError::retryable("station reply lost"));
        }
        // The supplier can act before the caller sees a reply.
        outgoing.report(transport::outgoing::Delivery::Unconfirmed);
        queue(&self.place).send_from(target, outgoing)?;
        let mut calls = self.calls.locked();
        calls.push(key);
        let first = calls.len() == 1;
        drop(calls);
        if first {
            if process_orders(&self.place) != [b"order 1".to_vec()] {
                return Err(TransportError::permanent(
                    "supplier did not process the order",
                ));
            }
            return Err(TransportError {
                message: "connection lost after destination commit".into(),
                retryable: true,
            });
        }
        Ok(())
    }
}

#[test]
fn retry_after_a_lost_reply_does_not_repeat_the_order() {
    verify(false, false);
}

#[test]
fn another_location_using_the_same_receipts_does_not_repeat_the_order() {
    verify(true, false);
}

#[test]
fn an_uncertain_station_command_waits_for_review_before_retry_or_failover() {
    verify(false, true);
    verify(true, true);
}

fn verify(failover: bool, irreversible: bool) {
    let place = directory("lost-reply");
    let storage = test_node(&place);
    let calls = Arc::new(Mutex::new(Vec::new()));
    let port = out(|port| {
        if failover {
            port.send_locations = vec!["First".into(), "Second".into()];
            port.failover = Some(Failover::Next);
        } else {
            port.retry = Some(Retry {
                attempts: 1,
                backoff: "20ms".into(),
            });
        }
    });
    let far = || FarEnd::answering(taking()).0;
    let mut sending = sender(node(), far(), port);
    if failover {
        sending.sends.locations = vec![far().at("First"), far().at("Second")];
    }
    for location in &mut sending.sends.locations {
        location.transport = Box::new(LostReply {
            place: place.to_path_buf(),
            irreversible,
            calls: Arc::clone(&calls),
        });
    }
    on_node(
        &storage,
        (CHUNK, &onward()),
        sending,
        |runtime, pickup, gate| {
            let (id, _) = dispatching(runtime, |told| {
                let carried = carry(runtime, pickup, gate, order(1));
                assert_eq!(carried.cycle(), ReceiveCycle::Completed);
                let id = carried.journeys[0].journey_id();
                told.wait_for(id, if irreversible { "failed" } else { "completed" });
                id
            });
            if irreversible {
                assert_eq!(*calls.locked(), [id.to_string()]);
                let held = journey(storage.as_ref(), id);
                assert_eq!(held.state(), XmipJourneyState::Failed);
                assert_unconfirmed(&super::super::sending::entries(storage.as_ref(), id));
                return;
            }
            assert_eq!(*calls.locked(), [id.to_string(), id.to_string()]);
            if !failover {
                assert_unconfirmed(&super::super::sending::entries(storage.as_ref(), id));
            }
            let location = if failover { "Second" } else { "Out" };
            assert_eq!(
                sent_through(storage.as_ref(), id),
                [("Out".to_string(), location.to_string())]
            );
            assert_eq!(
                journey(storage.as_ref(), id).state(),
                XmipJourneyState::Completed
            );
            assert_eq!(waiting(runtime), [] as [xcore::XmipJourneyId; 0]);
        },
    );
    if irreversible {
        return;
    }
    assert_eq!(rows(&place), [b"order 1".to_vec()]);
    assert_eq!(process_orders(&place), [b"order 1".to_vec()]);
}

fn assert_unconfirmed(entries: &[journey::XmipJourneyEntry]) {
    assert!(
        entries
            .iter()
            .any(|e| e.outcome.contains("Delivery unconfirmed")),
        "{entries:?}"
    );
}

/// Real HTTP disconnect. The supplier uses its durable SQLite queue and
/// accepts a repeated request under the same key without processing it twice.
#[test]
fn http_resume_after_disconnect_preserves_the_delivery_key() {
    http_delivery(false);
}

#[test]
fn http_retry_after_timeout_preserves_the_delivery_key() {
    http_delivery(true);
}

fn http_delivery(timeout: bool) {
    use http::HttpTransport;
    use net::http::{Response, read_request, write_response};
    use transport::loopback::LOOPBACK_TIMEOUT;

    let place = directory("lost-http-reply");
    let storage = test_node(&place);
    let (listener, address) = HttpTransport::loopback().bind().expect("supplier");
    let retrying = out(|port| {
        port.retry = Some(Retry {
            attempts: 1,
            backoff: "20ms".into(),
        });
    });
    let mut sending = sender(node(), FarEnd::answering(taking()).0, retrying);
    let location = &mut sending.sends.locations[0];
    location.target = format!("http://{address}/orders");
    location.transport = Box::new(HttpTransport::loopback());
    on_node(
        &storage,
        (CHUNK, &onward()),
        sending,
        |runtime, pickup, gate| {
            let (id, _) = dispatching(runtime, |told| {
                let carried = carry(runtime, pickup, gate, order(1));
                assert_eq!(carried.cycle(), ReceiveCycle::Completed);
                let id = carried.journeys[0].journey_id();
                for answer in [false, true] {
                    let (mut socket, _) =
                        transport::socket::accept_tcp(&listener, Some(LOOPBACK_TIMEOUT))
                            .expect("HTTP delivery");
                    let request = read_request(&mut std::io::BufReader::new(&socket))
                        .expect("HTTP request")
                        .expect("POST");
                    let key = request.header_value("idempotency-key").expect("Journey");
                    assert_eq!(key, http::idempotency_key(&id.to_string()));
                    assert_eq!(request.body, b"order 1");
                    queue(&place)
                        .send_from("orders", Outgoing::held(&request.body).keyed(key))
                        .expect("supplier commit");
                    assert_eq!(process_orders(&place), [b"order 1".to_vec()]);
                    if answer {
                        write_response(&mut socket, &Response::new(http::server::ACCEPTED))
                            .expect("acknowledge retry");
                    } else if timeout {
                        // Hold the connection open until the configured retry is queued.
                        told.wait_for(id, "waiting");
                        assert_unconfirmed(&super::super::sending::entries(storage.as_ref(), id));
                    } else {
                        // A clean EOF before any HTTP response currently fails the Journey.
                        drop(socket);
                        told.wait_for(id, "failed");
                        let failed = journey(storage.as_ref(), id);
                        assert_eq!(failed.state(), XmipJourneyState::Failed);
                        assert_unconfirmed(&super::super::sending::entries(storage.as_ref(), id));
                        runtime
                            .send
                            .act(&id.to_string(), action::Act::Resume, "operator")
                            .expect("resume original Journey");
                    }
                }
                told.wait_for(id, "completed");
                id
            });
            assert_eq!(
                journey(storage.as_ref(), id).state(),
                XmipJourneyState::Completed
            );
            assert_eq!(waiting(runtime), [] as [xcore::XmipJourneyId; 0]);
        },
    );
    assert_eq!(rows(&place), [b"order 1".to_vec()]);
}
