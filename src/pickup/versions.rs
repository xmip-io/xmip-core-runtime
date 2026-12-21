//! Content versions of the rules this pickup actually uses. Compute once at
//! load, outside the Message path. The file, node and pause state may change
//! without changing the rule. Queue identity remains the Subscription ID.

use std::collections::BTreeMap;

use codec::digest::{Sha256, sha256};
use codec::field::{optional, text};
use codec::hex;
use codec::writer::ByteWriter;
use xcore::told::told;
use xcore::{ExecutionPhase, Severity};

use super::{ConfiguredSubscription, Pickup};

#[derive(Default)]
pub(crate) struct Versions {
    rules: Vec<Rule>,
    indices: BTreeMap<String, usize>,
    pub(crate) set: String,
}

struct Rule {
    name: String,
    application: String,
    version: String,
}

impl Versions {
    pub(crate) fn of(configured: &[ConfiguredSubscription]) -> Self {
        let mut versions = Self::default();
        let mut set = Sha256::default();
        set.update(b"xmip-subscription-set-v1");
        for (index, item) in configured.iter().enumerate() {
            let hash = fingerprint(item);
            set.update(&hash);
            let name = item.name().to_owned();
            versions.indices.entry(name.clone()).or_insert(index);
            versions.rules.push(Rule {
                name,
                application: item.application.clone(),
                version: format!("sha256:{}", hex::encode(&hash)),
            });
        }
        versions.set = format!("sha256:{}", hex::encode(&set.finish()));
        versions
    }

    pub(crate) fn get(&self, name: &str) -> Option<&str> {
        let index = *self.indices.get(name)?;
        Some(&self.rules[index].version)
    }
}

// Use the codec's length-delimited fields. The order of required capabilities
// is immaterial. Send Port Group order affects the Journeys a match opens.
fn fingerprint(item: &ConfiguredSubscription) -> [u8; 32] {
    let rule = &item.subscription;
    let mut bytes = b"xmip-subscription-v1".to_vec();
    text(&mut bytes, &item.application);
    text(&mut bytes, &rule.id);
    text(&mut bytes, rule.destination.kind());
    text(&mut bytes, rule.destination.name());
    text(&mut bytes, rule.filter.text());
    optional(&mut bytes, rule.required_contract.as_deref(), text);
    optional(&mut bytes, rule.transformation.as_deref(), text);
    bytes.byte(u8::from(item.large));
    let mut required: Vec<_> = rule.requires.iter().collect();
    required.sort_unstable();
    required.dedup();
    bytes.varint(required.len() as u64);
    for capability in required {
        text(&mut bytes, capability);
    }
    for port in &item.ports {
        text(&mut bytes, port);
    }
    sha256(&bytes)
}

impl Pickup {
    /// The version loaded for this Subscription on this node.
    #[must_use]
    pub fn subscription_version(&self, name: &str) -> Option<&str> {
        self.versions.get(name)
    }

    pub(super) fn loaded(&self) {
        if self.audit.is_none() {
            return;
        }
        for rule in &self.versions.rules {
            self.note_rule(rule, "subscription.loaded", BTreeMap::new());
        }
    }

    /// One record per matched rule in a committed Work Process turn, even
    /// when that turn published a large batch.
    pub(super) fn routed(&self, index: usize, instance: u128, picked: u64, held: u64) {
        self.note_rule(
            &self.versions.rules[index],
            "subscription.routed",
            BTreeMap::from([
                ("instance".into(), instance.to_string()),
                ("picked_up".into(), picked.to_string()),
                ("held".into(), held.to_string()),
            ]),
        );
    }

    fn note_rule(&self, rule: &Rule, action: &'static str, mut fields: BTreeMap<String, String>) {
        let Some(audit) = self.audit.clone() else {
            return;
        };
        fields.insert("application".into(), rule.application.clone());
        fields.insert("node".into(), self.node.clone());
        fields.insert("subscription".into(), rule.name.clone());
        fields.insert("subscription_version".into(), rule.version.clone());
        fields.insert("subscription_set_version".into(), self.versions.set.clone());
        xaudit::keeper::later(move || {
            told(
                audit.record(
                    action,
                    ExecutionPhase::Finished,
                    Severity::Information,
                    None,
                    fields,
                ),
                "a Subscription version was not audited",
            );
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fixture::subscription;

    #[test]
    fn placement_and_capability_order_are_independent_of_the_rule() {
        let mut item = ConfiguredSubscription::unfiled(subscription("orders"));
        item.subscription.requires = vec!["a".into(), "b".into()];
        let original = fingerprint(&item);
        item.destination_nodes = Some(vec!["other".into()]);
        item.file = "elsewhere.xmip".into();
        item.entry = "# reformatted".into();
        item.subscription.requires.reverse();
        assert_eq!(fingerprint(&item), original);
        item.subscription.requires.push("c".into());
        assert_ne!(fingerprint(&item), original);
    }

    #[test]
    fn versions_follow_the_loaded_rule_and_restore_on_rollback() {
        let first = ConfiguredSubscription::unfiled(subscription("orders"));
        let second = ConfiguredSubscription::unfiled(subscription("other"));
        let rules = [first, second];
        let before = Versions::of(&rules);
        let mut changed = rules.clone();
        changed[0].subscription.filter = expression::Expression::parse("false").expect("filter");
        let after = Versions::of(&changed);
        assert_ne!(before.get("orders"), after.get("orders"));
        assert_ne!(before.set, after.set);
        assert_eq!(before.get("other"), after.get("other"));
        assert_eq!(before.set, Versions::of(&rules).set);
        assert_eq!(before.get("unknown"), None);
    }

    #[test]
    fn contracts_transformations_and_ordered_destinations_are_versioned() {
        let mut item = ConfiguredSubscription::unfiled(subscription("orders"));
        let first = fingerprint(&item);
        item.subscription.required_contract = Some("Order".into());
        let second = fingerprint(&item);
        assert_ne!(first, second);
        item.subscription.transformation = Some("ToInvoice".into());
        assert_ne!(second, fingerprint(&item));
        item.subscription.destination = route::Subscriber::SendGroup("all".into());
        item.ports.push("Other".into());
        let third = fingerprint(&item);
        item.ports.reverse();
        assert_ne!(third, fingerprint(&item));
    }
}
