//! What a running node says of itself: its snapshot — health, figures,
//! Subscriptions and the oldest of its Dead Message Queue — and its
//! publication, the snapshot with the node drawn as a topology, which the
//! program running it writes where a surface reads it
//! (`observe::Publication::write`; ADR-0018, amendment 2026-09-30).
//!
//! **Where each record sits**, beneath the node's location
//! `xmip:///<cluster>/node/<name>`:
//!
//! ```text
//! <node>                     running: what it loaded and started
//! <node>/system-process      alive, and the process it runs in (ADR-0053)
//! <node>/capability          the roles its slice declares (ADR-0056)
//! <node>/module/<module>     each capability loaded, and how
//! <node>/storage             its Storage: Fine, Working while a standby is
//!                            not ready yet, or Done where none answers
//! <node>/storage/<domain>    each database it keeps: its schema version
//! <node>/configuration       which slice it runs: Fine, or Stressed with
//!                            why its candidate was refused (`activation`)
//! <node>/membership          its membership: Working until its row is in
//!                            Xmip Storage, Stressed where its save is not
//!                            its peers' (`crate::membership`)
//! <node>/certificate/<use>  each certificate it presents: renewal due, Stressed
//! <node>/ReceivePort/<Port>/ReceiveLocation/<Location>
//!                            each Receive Location, beneath its Receive Port,
//! <node>/SendPort/<Port>/SendLocation/<Location>
//!                            and each Send Location, beneath the Send Port it
//!                            leaves by — a Location of no Port at
//!                            `<node>/ReceiveLocation/<Location>` or
//!                            `<node>/SendLocation/<Location>`: Fine while it
//!                            serves, Done with the reason once it stopped,
//!                            and Done saying `configure::NOT_STARTED` where
//!                            its configuration does not say `start = true`
//! <node>/SendPort/<Port>     each Send Port this node sends, apart from its
//!                            Send Locations: what it sent, what failed — the
//!                            last Message that did, and why — what waits,
//!                            and how many failed wait in its queue: Done
//!                            while any does, Fine once none does
//! <node>/Subscription/<name> each Subscription: Fine, or Paused by whom
//! <node>/pressure/<resource> each resource it bounds: Fine while nothing
//!                            waits for room in it, Working while work
//!                            waits and it keeps up, Stressed or Exhausted
//!                            from pressure sustained (`crate::pressure`)
//! ```
//!
//! Each artifact by kind and name, each name percent-encoded
//! (`node::artifact`; ADR-0027, amendment 2026-12-09).
//!
//! **The Messages that failed** at every Send Port the node sends are
//! published beside the records (`observe::FailedMessages`): how many wait
//! in its queue now — zero where none — whether they block its sequence,
//! and the oldest with why — `[tuning] failed_window` of them, a hundred
//! by default — so a surface offers Resume and Dismiss
//! on each at the Port's scope; apart from them, the last that failed there
//! since the node started, as history. The rest are read from Xmip Storage
//! a page at a time (`xmip_failed_messages_v1`).
//!
//! **The Instances of each Work Process** the node runs are published beside
//! them (`observe::WorkProcessInstances`; open problem 192): the newest it
//! knows, each running, waiting, failed or completed, its values and its
//! history, and the Messages that failed in its queue with why — Resume and
//! Dismiss on each (`crate::work_step::WorkStep::published`). The rest are
//! read from the Ledger (`xmip_instances_v1`).
//!
//! **Figures** follow `observe::Counted::at`. Send Ports also count retries
//! and waits. The node publishes its counter start time and keeps only
//! unassigned outcomes, including gate refusals.
//! At each resource it bounds, its pressure as four levels, and at
//! `<node>/storage` the Ledger's sync time and the room left where its
//! Storage files are kept (ADR-0076 clause 1; `pressed`).
//!
//! **The topology** is `observe::topology::draw`'s and `party`'s, the one
//! drawing every publisher calls: the cluster, the node — saying the roles
//! its configuration declares, what it is related, stands and is for by
//! (ADR-0052 and ADR-0056, amendments 2026-11-13) — its stages with an
//! endpoint per Location, and the Party on each side (ADR-0052, amendment
//! 2026-09-29). A node's configuration names its Parties (`[[parties]]`),
//! and a Receive Location the Parties it takes (`accept.party`), but its
//! publication does not yet say which a Location takes, so whoever its
//! Receive Locations accept and its Send Ports deliver to is drawn as the
//! one Party facing the node on each side, over every endpoint,
//! `observe::topology::party::facing`'s `TX-Party 1` and `RX-Party 1` (open
//! problem 33), each link saying the transport its Locations' addresses
//! chose, never a Location's name (ADR-0018, amendment 2026-11-11); a
//! cluster's drawing numbers them across its nodes. Its own publication
//! relates it to no other node: relations are the cluster's
//! (`observe::topology::relate`); a Storage node draws the traffic it
//! measured, named as the relation it crosses. What moved over it — each
//! link's rate, each drawn thing's activity — is stated by the window its
//! publisher keeps (`observe::topology::window`; ADR-0018, amendment
//! 2026-11-10); a stopped node is drawn still.

use node::Stage;
use node::artifact::{self, ArtifactKind};
use observe::topology::draw;
use observe::topology::window::Window;
use observe::{
    Count, FailedMessages, Health, HealthRecord, PauseState, Publication, Snapshot, Sustained,
    now_unix_nanos,
};

use std::collections::BTreeMap;

use super::Running;

mod drawn;
mod overdue;
mod pressed;
mod staged;
mod stopped;
mod traffic;

use crate::{capability_registry::Load, pickup::PUBLISHED, send_step::PortFigures};
use drawn::{Seen, counts, drawn};
pub(crate) use staged::Started;
use staged::{not_started_records, stage_records};
pub use stopped::stopped;

/// The file a node's program writes its publication to, in the node's data
/// directory, where a surface reads it, and where `--activation` reads what
/// the node runs (`activation::activation`).
pub const SNAPSHOT: &str = "snapshot.xmip";

/// The location of the node `node` of `cluster`: the scope it declares and
/// publishes beneath (ADR-0027 clause 4, ADR-0053).
pub(crate) fn location(cluster: &str, node: &str) -> String {
    format!("{}/node/{node}", cluster_location(cluster))
}

/// The location of the cluster `cluster`: `xmip:///<cluster>`.
#[must_use]
pub fn cluster_location(cluster: &str) -> String {
    format!("xmip:///{cluster}")
}

impl Running {
    /// The node's location, `xmip:///<cluster>/node/<name>`.
    #[must_use]
    pub fn location(&self) -> String {
        location(&self.cluster, &self.node)
    }

    /// What the node says of itself now: itself, the process it runs in,
    /// what it declares, each capability loaded, each Location with what it
    /// is doing, each Subscription with its standing, what it counted, and
    /// the pressure on what it bounds, read once: no window behind it, so
    /// no resource is more than Working (`observe::pressure::sustained`).
    #[must_use]
    pub fn snapshot(&self) -> Snapshot {
        self.snapshot_across(&mut self.sustained())
    }

    /// The readings of what it bounds a publisher keeps from one
    /// publication to the next, none yet: across `[tuning]
    /// pressure_window`, at its `exhausted_share` (ADR-0076 clause 2).
    #[must_use]
    pub fn sustained(&self) -> Sustained {
        Sustained::new(self.tuning.pressure())
    }

    /// [`Running::snapshot`], each resource's pressure read across what
    /// `sustained` kept of it.
    fn snapshot_across(&self, sustained: &mut Sustained) -> Snapshot {
        let now = now_unix_nanos();
        let node = self.location();
        let failures = self.tally.failures();
        let mut snapshot = self.deployed(now);
        let mut record = |scope: String, health: Health, evidence: String| {
            let (health, evidence) = self.pause.over(&scope, (health, evidence));
            snapshot.record_health(HealthRecord {
                scope,
                health,
                severity: health.severity(),
                evidence,
                observed_unix_nanos: now,
            });
        };

        record(
            node.clone(),
            Health::Fine,
            format!(
                "running: {} capability(ies) loaded, {} Location(s) started",
                self.capabilities.capabilities().count(),
                self.locations.len()
            ),
        );
        record(
            draw::system_process(&node),
            Health::Fine,
            format!("{}: process {}", draw::ALIVE, std::process::id()),
        );
        record(
            observe::capability::scope(&node),
            Health::Fine,
            self.declared().evidence(),
        );
        for capability in self.capabilities.capabilities() {
            let how = match &capability.load {
                Load::Linked => "linked".to_string(),
                Load::Library(path) => format!("from {}", path.display()),
            };
            record(
                format!("{node}/module/{}", capability.module),
                Health::Fine,
                format!("loaded ({how}), serving {}", capability.capability),
            );
        }
        self.storage.publish(&node, &mut record);
        if let Some(standing) = &self.standing {
            standing.publish(&node, &mut record);
        }
        if let Some(membership) = &self.membership {
            membership.followed().publish(&node, &mut record);
        }
        self.certificates.publish(&node, now, &mut record);
        let figures = self.send.figures();
        let mut overdue = overdue::Overdue::new(now, &self.tuning);
        let staged = not_started_records(&node, &self.not_started)
            .into_iter()
            .chain(stage_records(
                &node,
                &self.locations,
                &failures,
                &figures,
                overdue.suspension,
            ));
        // Its Subscriptions: none where it routes by none
        // (`Pickup::routing_none`; ADR-0018, amendment 2026-11-11).
        let subscriptions = self.pickup.standing();
        for subscription in &subscriptions {
            let scope = artifact::beneath(&node, ArtifactKind::Subscription, &subscription.name);
            match subscription.state {
                PauseState::Paused => record(
                    scope,
                    Health::Paused,
                    format!(
                        "paused by {}; holds {} Message(s)",
                        subscription.by, subscription.held
                    ),
                ),
                PauseState::Active => record(
                    scope,
                    Health::Fine,
                    format!("active; picked up {}", subscription.picked_up),
                ),
            }
        }
        for subscription in subscriptions {
            snapshot.record_subscription(subscription);
        }
        for (scope, (health, severity), evidence) in staged {
            // Paused, where an operator paused it or what holds it
            // (`crate::scope_pause`; ADR-0052 clause 4).
            let (said, evidence) = self.pause.over(&scope, (health, evidence));
            snapshot.record_health(HealthRecord {
                scope,
                health: said,
                severity: if said == health {
                    severity
                } else {
                    said.severity()
                },
                evidence,
                observed_unix_nanos: now,
            });
        }
        for (scope, health, evidence) in self.pause.stages() {
            snapshot.record_health(HealthRecord {
                scope,
                health,
                severity: health.severity(),
                evidence,
                observed_unix_nanos: now,
            });
        }
        // The oldest of its Dead Message Queue; one that cannot be read now
        // is published in the next publication.
        if let Ok((_, dead)) = self.pickup.dead_messages(PUBLISHED) {
            for entry in dead {
                overdue.dead(&entry);
                snapshot.record_dead_message(entry);
            }
        }
        for (port, sent) in &figures {
            if let Some(first) = sent.oldest_failing.first() {
                overdue.send(port, first.since_unix_nanos);
            }
        }
        for failed in failed_messages(&node, &figures) {
            snapshot.record_failed_messages(failed);
        }
        // The Instances of each Work Process it runs, the newest it knows,
        // and the Messages that failed in its queue (open problem 192).
        for instances in self
            .work
            .published_with_failures(|name, at| overdue.process(name, at))
        {
            for instance in &instances.instances {
                if instance.state == "failed" {
                    overdue.process(
                        &instances.work_process,
                        i128::from(instance.updated_unix_nanos),
                    );
                }
            }
            snapshot.record_work_process_instances(instances);
        }
        overdue.publish(&mut snapshot, &node, now);
        for population in self.populations.published() {
            snapshot.record_process_population(population);
        }
        // What it attempted across the firewall (`crate::crossed`).
        for crossing in self.send.crossed().published() {
            snapshot.record_crossing(crossing);
        }
        self.count(&mut snapshot, &node, now);
        self.pressure(&mut snapshot, &node, (now, sustained));
        snapshot
    }

    /// The node's publication, as `source` publishes it: its snapshot at
    /// its location, the pressure on what it bounds read across
    /// `sustained`, with the node drawn and what moved over it stated by
    /// `window` — both kept by its publisher from one publication to the
    /// next.
    #[must_use]
    pub fn publication(
        &self,
        source: &str,
        (window, sustained): (&mut Window, &mut Sustained),
    ) -> Publication {
        let snapshot = self.snapshot_across(sustained);
        let placed = self.tally.placed_counts();
        let peers = self.storage.peers();
        let copied = self.storage.followers();
        // Each Location by the endpoint it is drawn as — a Send Location
        // beneath its Port, as its Port (`draw::endpoint`) — and the
        // transport its address chose: what its Party's link says it runs
        // over; and each Send Location's endpoint by the Party it delivers
        // to, where one is named.
        let node = self.location();
        let mut transports: Vec<(String, String)> = Vec::new();
        let mut delivered: Vec<(String, String)> = Vec::new();
        let mut external = Vec::new();
        for (stage, beneath, configured, _) in &self.locations {
            let at = format!("{node}/{beneath}");
            let Some((_, endpoint)) = draw::endpoint(&at) else {
                continue;
            };
            let endpoint = endpoint.name();
            if let Some(peer) = &configured.external_peer {
                external.push(observe::topology::party::External {
                    stage: *stage,
                    endpoint: endpoint.clone(),
                    name: peer.name.clone(),
                    label: peer.label(),
                });
            }
            let party = self
                .delivered
                .iter()
                .find(|(name, _)| *stage == Stage::Send && *name == configured.name);
            if let Some((_, party)) = party
                && !delivered.iter().any(|(one, _)| *one == endpoint)
            {
                delivered.push((endpoint.clone(), party.clone()));
            }
            transports.push((endpoint, configured.scheme()));
        }
        let seen = Seen {
            placed: Some(&placed),
            peers: &peers,
            bound: &self.bound,
            members: &self.nodes,
            copied: &copied,
            transports: &transports,
            external: &external,
            delivered: &delivered,
            roles: &self.roles,
            standing: self.storage.elected(),
        };
        let mut topology = drawn(&self.cluster, &self.node, &snapshot, seen);
        if let Some(local) = topology.nodes.iter_mut().find(|item| item.scope == node) {
            local.load = self.peak_load();
        }
        traffic::incoming(&mut topology, &self.tally.placed_traffic());
        window.state(&mut topology, &snapshot);
        Publication::whole(source, &self.location(), &snapshot)
            .with_topology(Some(topology))
            .with_naming(Some(self.naming()))
    }

    /// What [`counts`] says the node counted, recorded at `now`.
    fn count(&self, snapshot: &mut Snapshot, node: &str, now: i64) {
        let figures = self.send.figures();
        let placed = self.tally.placed_counts();
        let tally = self.tally.outcomes();
        let mut measured = counts(node, tally, figures, &placed, &self.locations);
        measured.push((
            node.to_owned(),
            observe::Counted::PublisherStartedNs,
            self.publisher_started_ns,
        ));
        for (scope, counted, value) in measured {
            snapshot.record_count(Count {
                scope,
                counted,
                value,
                window_start_unix_nanos: now,
                window_end_unix_nanos: now,
                observed_unix_nanos: now,
            });
        }
    }
}

/// The Messages that failed at every Send Port of `figures`, each as
/// [`PortFigures::published`] says it — a Port with none now among them.
fn failed_messages(node: &str, figures: &BTreeMap<String, PortFigures>) -> Vec<FailedMessages> {
    let published = figures
        .iter()
        .map(|(port, figures)| figures.published(node, port));
    published.collect()
}

#[cfg(test)]
mod tests {
    use super::staged::BLOCKED_SEVERITY;
    use super::*;
    use crate::budget::Lane;
    use crate::outcome::Outcomes;
    use node::Stage;
    use observe::topology::link_id;
    use observe::{Counted, FailedMessage, Relation, Topology};

    #[test]
    fn one_message_sent_through_a_send_port_measures_one_at_the_node() {
        let node = configure::fixture::test_cluster().node_scope(0);
        let outcomes = Outcomes {
            received: 1,
            routed: 1,
            sent: 1,
            not_sent: 1,
            ..Outcomes::default()
        };
        let figures = PortFigures {
            sent: 1,
            sent_bytes: 8192,
            failed: 1,
            ..PortFigures::default()
        };
        let mut snapshot = Snapshot::new();
        for (scope, counted, value) in counts(
            &node,
            outcomes,
            [("Out".into(), figures)].into(),
            &Default::default(),
            &[],
        ) {
            snapshot.record_count(Count {
                scope,
                counted,
                value,
                window_start_unix_nanos: 0,
                window_end_unix_nanos: 0,
                observed_unix_nanos: 0,
            });
        }
        for counted in [
            Counted::Streams,
            Counted::Journeys,
            Counted::Messages,
            Counted::Failed,
        ] {
            let measured = snapshot.measure(&node, counted).expect("counted");
            assert_eq!(measured.value, 1, "{counted:?} at the node");
        }
        let sent = Stage::Send
            .begins(&node)
            .iter()
            .filter_map(|scope| snapshot.measure(scope, Counted::Bytes))
            .map(|count| count.value)
            .sum::<u64>();
        assert_eq!(
            sent, 8192,
            "payload bytes are counted once at the Send Port"
        );
    }

    /// ADR-0027, amendment 2026-12-09: what a Receive Location took is
    /// counted where it is published, beneath its Receive Port, and what no
    /// Location took at the kind the Receive stage configures.
    #[test]
    fn a_location_beneath_its_port_is_counted_where_it_is_published() {
        let node = configure::fixture::test_cluster().node_scope(0);
        let mut ported = at(Stage::Receive, "In");
        ported.1 = format!("ReceivePort/Orders/{}", ported.1);
        let outcomes = Outcomes {
            received: 5,
            ..Outcomes::default()
        };
        let placed = (vec![("In".to_string(), 3)], Vec::new());
        let counted = counts(&node, outcomes, BTreeMap::new(), &placed, &[ported]);
        let streams = |scope: String| {
            counted
                .iter()
                .find(|(at, counted, _)| *at == scope && *counted == Counted::Streams)
                .map(|(_, _, value)| *value)
        };
        let beneath = format!("{node}/ReceivePort/Orders/ReceiveLocation/In");
        assert_eq!(streams(beneath), Some(3));
        assert_eq!(
            streams(format!("{node}/ReceiveLocation")),
            Some(2),
            "the rest"
        );
    }

    /// A Location of no Port started at `stage`, published beneath its node
    /// by kind and name, in the small lane.
    fn at(stage: Stage, name: &str) -> Started {
        let kind = if stage == Stage::Send {
            ArtifactKind::SendLocation
        } else {
            ArtifactKind::ReceiveLocation
        };
        let scoped = artifact::relative(kind, name);
        (stage, scoped, configured(name), Lane::Small)
    }

    /// A Location that takes large Messages says so beside where it
    /// started, so every operator view shows which endpoints take them
    /// (open problem 256).
    #[test]
    fn a_location_taking_large_messages_says_so_in_its_evidence() {
        let node = configure::fixture::test_cluster().node_scope(0);
        let mut large = at(Stage::Receive, "Files");
        large.3 = Lane::Large;
        let locations = [large, at(Stage::Send, "Out")];
        let records = stage_records(&node, &locations, &[], &BTreeMap::new(), i128::MAX);
        let evidence = |scope: &str| {
            records
                .iter()
                .find(|(at, _, _)| *at == format!("{node}/{scope}"))
                .map(|(_, _, evidence)| evidence.clone())
                .expect("published")
        };
        assert_eq!(
            evidence("ReceiveLocation/Files"),
            "started at out; takes large Messages"
        );
        assert_eq!(evidence("SendLocation/Out"), "started at out");
    }

    fn configured(name: &str) -> configure::ConfiguredLocation {
        configure::ConfiguredLocation {
            connection: None,
            external_peer: None,
            name: name.to_string(),
            start: true,
            address: "out".to_string(),
            secret: None,
            party: None,
            contract: None,
            settings: configure::LocationSettings::default(),
            contract_settings: configure::LocationSettings::default(),
            accept: configure::Accept::default(),
            prepare: Vec::new(),
            transform: None,
            promote: None,
            demote: None,
            debatch: None,
            correlation: None,
        }
    }

    /// The mood and severity of the Port `Out`'s own record, figured
    /// `figures`, and its evidence.
    fn out_standing(figures: PortFigures) -> ((Health, u8), String) {
        let node = configure::fixture::test_cluster().node_scope(0);
        let figures = BTreeMap::from([("Out".to_string(), figures)]);
        let port = format!("{node}/SendPort/Out");
        stage_records(&node, &[], &[], &figures, i128::MAX)
            .into_iter()
            .find(|(scope, _, _)| *scope == port)
            .map(|(_, standing, evidence)| (standing, evidence))
            .expect("the Port's own record")
    }

    #[test]
    fn a_send_port_whose_queue_storage_does_not_read_is_done_with_since_and_why() {
        let unread = PortFigures {
            unread: Some((1_000_000_000, "not reached".to_string())),
            ..PortFigures::default()
        };
        let (standing, evidence) = out_standing(unread);
        assert_eq!(standing, (Health::Done, 90), "{evidence}");
        assert!(
            evidence.contains("has not answered a read of its queue since 1970-01-01T00:00:01"),
            "{evidence}"
        );
        assert!(evidence.contains("not reached"), "{evidence}");
    }

    #[test]
    fn a_send_port_with_failed_messages_waiting_now_is_done_and_blocked_the_worst() {
        let history = PortFigures {
            failed: 3,
            last_failure: Some(("j-1".to_string(), "refused".to_string())),
            ..PortFigures::default()
        };
        let (standing, evidence) = out_standing(history.clone());
        assert_eq!(standing, (Health::Fine, 0), "history alone: {evidence}");

        let failing = PortFigures {
            failing: 1,
            ..history.clone()
        };
        let (standing, _) = out_standing(failing);
        assert_eq!(standing, (Health::Done, 90), "waiting for an operator");

        let blocked = PortFigures {
            failing: 1,
            blocked: true,
            ..history
        };
        let (standing, evidence) = out_standing(blocked);
        assert_eq!(standing, (Health::Done, BLOCKED_SEVERITY));
        assert!(evidence.contains("blocked behind them"), "{evidence}");
        assert!(
            BLOCKED_SEVERITY > Health::Done.severity(),
            "the worst first"
        );
    }

    #[test]
    fn a_send_port_whose_renewal_storage_does_not_answer_is_done_naming_storage_since_when() {
        let unconfirmed = PortFigures {
            unconfirmed: 2,
            unanswered_since: Some(1_800_000_000_000_000_000),
            lost: 1,
            ..PortFigures::default()
        };
        let (standing, evidence) = out_standing(unconfirmed.clone());
        assert_eq!(
            standing,
            (Health::Done, Health::Done.severity()),
            "a flat-out error"
        );
        assert!(
            evidence.contains("Xmip Storage has not answered the renewal of its claims 2"),
            "{evidence}"
        );
        assert!(
            evidence.contains("since 2027-01-15T08:00:00.000000000Z"),
            "{evidence}"
        );
        assert!(evidence.contains("lost to another holder 1"), "{evidence}");

        let blocked = PortFigures {
            failing: 1,
            blocked: true,
            ..unconfirmed
        };
        let (standing, _) = out_standing(blocked);
        assert_eq!(
            standing,
            (Health::Done, BLOCKED_SEVERITY),
            "the worst first"
        );

        let lost_before = PortFigures {
            lost: 1,
            ..PortFigures::default()
        };
        let (standing, _) = out_standing(lost_before);
        assert_eq!(standing.0, Health::Fine, "a loss is history");
    }

    #[test]
    fn every_send_port_publishes_its_failed_messages_now_apart_from_its_last() {
        let node = configure::fixture::test_cluster().node_scope(0);
        let figures = BTreeMap::from([(
            "Out".to_string(),
            PortFigures {
                failed: 1,
                last_failure: Some(("j-1".to_string(), "refused".to_string())),
                ..PortFigures::default()
            },
        )]);

        let published = failed_messages(&node, &figures);

        assert_eq!(published.len(), 1, "none now is published too");
        let out = &published[0];
        assert_eq!((out.count, out.blocked), (0, false), "none now");
        assert_eq!(out.messages, [] as [FailedMessage; 0]);
        let last = out.last_failure.as_ref().expect("history kept apart");
        assert_eq!(
            (last.journey.as_str(), last.reason.as_str()),
            ("j-1", "refused")
        );
    }

    #[test]
    fn a_send_port_of_several_locations_publishes_its_figures_at_its_own_scope() {
        let cluster = configure::fixture::test_cluster();
        let node = cluster.node_scope(0);
        // Each Send Location beneath the Port it leaves by.
        let beneath = |name: &str| {
            let mut location = at(Stage::Send, name);
            location.1 = format!("SendPort/Out/{}", location.1);
            location
        };
        let locations = [beneath("Primary"), beneath("Backup")];
        let figures = BTreeMap::from([(
            "Out".to_string(),
            PortFigures {
                failed: 2,
                failing: 2,
                last_failure: Some(("j-2".to_string(), "refused".to_string())),
                ..PortFigures::default()
            },
        )]);

        let records = stage_records(&node, &locations, &[], &figures, i128::MAX);

        let port = format!("{node}/SendPort/Out");
        let (_, standing, evidence) = records
            .iter()
            .find(|(scope, _, _)| *scope == port)
            .expect("the Port's own record");
        assert_eq!(standing.0, Health::Done, "two wait for an operator");
        assert!(evidence.contains("failed in its queue 2"), "{evidence}");
        assert!(
            evidence.contains("the Message of the Journey j-2 failed: refused"),
            "{evidence}"
        );
        assert_eq!(records.len(), 3, "each Location, and the Port");
    }

    #[test]
    fn a_node_is_located_beneath_its_cluster() {
        let cluster = configure::fixture::test_cluster();
        assert_eq!(
            location(&cluster.name, &cluster.node(0).name),
            cluster.node_scope(0)
        );
    }

    /// A Location the configuration does not say `true` to is published
    /// by its kind and name, saying so, apart from what started.
    #[test]
    fn a_location_not_started_is_published_saying_the_configuration_does_not_say_true() {
        let node = configure::fixture::test_cluster().node_scope(0);
        let locations = [at(Stage::Receive, "In")];
        let not_started = ["ReceiveLocation/Off", "SendLocation/Out"].map(String::from);

        let records = not_started_records(&node, &not_started)
            .into_iter()
            .chain(stage_records(
                &node,
                &locations,
                &[],
                &BTreeMap::new(),
                i128::MAX,
            ))
            .collect::<Vec<_>>();

        for (scope, ended) in [
            ("ReceiveLocation/Off", true),
            ("SendLocation/Out", true),
            ("ReceiveLocation/In", false),
        ] {
            let scope = format!("{node}/{scope}");
            let (_, standing, evidence) = records
                .iter()
                .find(|(at, _, _)| *at == scope)
                .expect("published");
            assert_eq!(
                evidence == configure::NOT_STARTED,
                ended,
                "{scope}: {evidence}"
            );
            assert_eq!(standing.0 == Health::Done, ended, "{scope}");
        }
    }

    /// What the node counted at `second`, receiving over `In` and sending
    /// through the Port `Out`, drawn as it publishes itself: `received`
    /// incoming Streams and `sent` Messages batched into `sent_streams` Streams.
    fn drawn_at(second: i64, received: u64, sent: u64, sent_streams: u64) -> (Topology, Snapshot) {
        let cluster = configure::fixture::test_cluster();
        let (name, node) = (&cluster.node(0).name, cluster.node_scope(0));
        let locations = [at(Stage::Receive, "In"), at(Stage::Send, "Out")];
        let mut snapshot = Snapshot::new();
        for (scope, (health, severity), evidence) in
            stage_records(&node, &locations, &[], &BTreeMap::new(), i128::MAX)
        {
            snapshot.record_health(HealthRecord {
                scope,
                health,
                severity,
                evidence,
                observed_unix_nanos: 0,
            });
        }
        let outcomes = Outcomes {
            received,
            routed: received,
            ..Outcomes::default()
        };
        let figures = PortFigures {
            sent,
            sent_streams,
            ..PortFigures::default()
        };
        for (scope, counted, value) in counts(
            &node,
            outcomes,
            [("Out".into(), figures)].into(),
            &Default::default(),
            &[],
        ) {
            snapshot.record_count(Count {
                scope,
                counted,
                value,
                window_start_unix_nanos: 0,
                window_end_unix_nanos: 0,
                observed_unix_nanos: 0,
            });
        }
        let mut topology = drawn(&cluster.name, name, &snapshot, Seen::default());
        topology.observed_unix_nanos = second * 1_000_000_000;
        (topology, snapshot)
    }

    /// The owner, 2026-11-10: motion follows traffic. What the node counted
    /// moves its own drawing, stated by the window its publisher keeps: the
    /// Party sending in at what it received, the one delivered to at what
    /// the Port sent; drawn without one, nothing moves. That
    /// `Running::publication` states it through the window is held by the
    /// running tests (`tests/running`), over a node started as a program
    /// starts it.
    #[test]
    fn what_the_node_counted_moves_its_drawing_over_the_window_its_publisher_keeps() {
        let name = configure::fixture::test_cluster().node(0).name.clone();
        let mut window = Window::new();
        let (mut first, snapshot) = drawn_at(0, 0, 0, 0);
        window.state(&mut first, &snapshot);
        let (mut later, snapshot) = drawn_at(2, 8, 6, 4);
        let still = later.clone();
        window.state(&mut later, &snapshot);

        let rate = |topology: &Topology, id: &str| {
            topology
                .links
                .iter()
                .find(|link| link.id == id)
                .map(|link| link.rate)
        };
        let activity = |topology: &Topology, id: &str| {
            topology
                .nodes
                .iter()
                .find(|node| node.id == id)
                .map(|node| node.activity)
        };
        let (node, receive, send) = (
            format!("node/{name}"),
            format!("node/{name}/receive"),
            format!("node/{name}/send"),
        );
        let into = link_id(
            &format!("party/sending/{node}"),
            &receive,
            Relation::Traffic,
        );
        let out = link_id(&send, &format!("party/receiving/{node}"), Relation::Traffic);
        assert_eq!(
            rate(&later, &into),
            Some(4.0),
            "eight received in two seconds"
        );
        assert_eq!(
            rate(&later, &out),
            Some(2.0),
            "four Streams carry six Messages"
        );
        assert_eq!(activity(&later, &format!("node/{name}")), Some(4.0));
        assert_eq!(rate(&still, &into), Some(0.0), "drawn, not yet stated");
        assert!(
            still
                .nodes
                .iter()
                .all(|node| node.activity.abs() < f64::EPSILON),
            "{:?}",
            still.nodes
        );
    }
}
