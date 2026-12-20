//! A Subscription as a node takes it up from its configuration: the route
//! it is, the Xmip Application that draws it, the file that Application was
//! read from and its entry there, as the file says it (ADR-0013, amendment
//! 2026-09-30).
//!
//! A Subscription is configuration. It is added and removed by editing its
//! Application's section of `cluster.xmip` and nowhere else, so
//! this is read from what startup phase 1 read and never written back.

use configure::XmipApplication;
use configure::application::destination_words;
use route::{Subscriber, Subscription};

use crate::start::ApplicationFile;

/// One Subscription a node routes by, and where it is configured.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConfiguredSubscription {
    pub subscription: Subscription,
    /// The Xmip Application that draws it.
    pub application: String,
    /// The file that Application was read from.
    pub file: String,
    /// Its `[[subscriptions]]` entry, as the file says it.
    pub entry: String,
    /// The Send Ports it reaches, each its own Journey: its Send Port, or
    /// every Port of its Send Port Group in the Group's order
    /// (`runtime-model.md` section 10: *A Send Port Group is only a named
    /// set: routing already made one Journey per Send Port in it*). None
    /// for a Work Process, or a Group no Application it is drawn in
    /// declares.
    pub ports: Vec<String>,
    /// Nodes bound to the destination; None where bindings were not supplied.
    pub destination_nodes: Option<Vec<String>>,
    /// Whether its destination takes large Messages, as the Application
    /// drawing it says (`configure::takes_large`): a Message over the
    /// node's ceiling it matches goes there only where this holds (open
    /// problem 256).
    pub large: bool,
}

impl ConfiguredSubscription {
    /// Every Subscription of every bound Application, in the order the node
    /// binds them — the order routing asks them in — each with the file its
    /// Application was read from. `applications` and `files` are what
    /// startup phase 1 read, one file per Application.
    #[must_use]
    pub fn of(applications: &[XmipApplication], files: &[ApplicationFile]) -> Vec<Self> {
        applications
            .iter()
            .zip(files)
            .flat_map(|(application, file)| {
                Self::routes(application).map(move |mut configured| {
                    configured.application.clone_from(&file.name);
                    configured.file.clone_from(&file.file);
                    configured.entry = configure::subscription_entry(
                        &file.text,
                        &file.name,
                        &configured.subscription.id,
                    )
                    .unwrap_or_default();
                    configured
                })
            })
            .collect()
    }

    /// The topology needs routing and placement only. Keep file extraction
    /// on the startup path where the original entry is actually presented.
    pub(crate) fn routes(application: &XmipApplication) -> impl Iterator<Item = Self> {
        application
            .subscriptions
            .iter()
            .map(move |subscription| Self {
                ports: reached(&subscription.destination, application),
                destination_nodes: None,
                large: application.takes_large(&subscription.destination),
                subscription: subscription.clone(),
                application: application.name.clone(),
                file: String::new(),
                entry: String::new(),
            })
    }

    /// A Subscription no file configures: one a program or a test hands a
    /// node itself.
    #[must_use]
    pub fn unfiled(subscription: Subscription) -> Self {
        Self {
            ports: match &subscription.destination {
                Subscriber::SendPort(port) => vec![port.clone()],
                Subscriber::SendGroup(_) | Subscriber::WorkProcess(_) => Vec::new(),
            },
            subscription,
            application: String::new(),
            file: String::new(),
            entry: String::new(),
            large: false,
            destination_nodes: None,
        }
    }

    /// Attach the configured destination placement, including Send Port Groups.
    #[must_use]
    pub fn with_bindings(mut self, bindings: &[configure::binding::ApplicationBinding]) -> Self {
        let mut nodes = std::collections::BTreeSet::new();
        for binding in bindings
            .iter()
            .filter(|binding| binding.name == self.application)
        {
            match &self.subscription.destination {
                Subscriber::WorkProcess(name) => {
                    nodes.extend(
                        binding
                            .work_processes
                            .iter()
                            .filter(|work| work.name == *name)
                            .map(|work| work.node.clone()),
                    );
                }
                Subscriber::SendPort(_) | Subscriber::SendGroup(_) => {
                    nodes.extend(
                        binding
                            .send_ports
                            .iter()
                            .filter(|port| self.ports.contains(&port.location.name))
                            .map(|port| port.node.clone()),
                    );
                }
            }
        }
        self.destination_nodes = Some(nodes.into_iter().collect());
        self
    }

    /// Its configured name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.subscription.id
    }

    /// Where it leads, in the words a problem names a destination by.
    #[must_use]
    pub fn destination(&self) -> String {
        destination_words(&self.subscription.destination)
    }
}

/// The Send Ports `destination` reaches in `application`: its Send Port, or
/// every Port of the Send Port Group it names there.
fn reached(destination: &Subscriber, application: &XmipApplication) -> Vec<String> {
    match destination {
        Subscriber::SendPort(port) => vec![port.clone()],
        Subscriber::SendGroup(group) => application
            .send_port_groups
            .iter()
            .find(|declared| &declared.name == group)
            .map_or_default(|declared| declared.send_ports.clone()),
        Subscriber::WorkProcess(_) => Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn destination_placement_uses_artifact_bindings_in_its_own_application() {
        let cluster = configure::fixture::test_cluster();
        let document = configure::parse_toml(&format!(
            r#"
[service]
name = "binding-test"
cluster_name = "{}"
node_name = "{}"
[[applications]]
name = "chosen"
[[applications.send_ports]]
name = "Out"
node = "sender"
address = "/out"
[[applications.work_processes]]
name = "Flow"
node = "worker"
[[applications]]
name = "other"
[[applications.send_ports]]
name = "Out"
node = "unrelated"
address = "/other"
"#,
            cluster.name,
            cluster.node(0).name
        ))
        .expect("binding document");
        for (destination, expected) in [
            (Subscriber::SendPort("Out".to_string()), "sender"),
            (Subscriber::WorkProcess("Flow".to_string()), "worker"),
        ] {
            let subscription = Subscription::new(
                "route",
                destination,
                expression::Expression::parse("true").expect("filter"),
            );
            let mut configured = ConfiguredSubscription::unfiled(subscription);
            configured.application = "chosen".to_string();
            assert_eq!(
                configured
                    .with_bindings(&document.applications)
                    .destination_nodes,
                Some(vec![expected.to_string()])
            );
        }
    }
}
