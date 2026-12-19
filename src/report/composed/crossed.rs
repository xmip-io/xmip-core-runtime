//! A report's firewall and proxy evidence, collected once when it is asked for.

use std::path::Path;

use configure::{ProxyConfiguration, XmipConfigurationDocument};
use xfirewall::{Crossing, Firewall};
use xproxy::Proxies;

pub(super) struct Crossed {
    pub(super) crossings: Result<Vec<Crossing>, String>,
    pub(super) firewall: Option<Firewall>,
    pub(super) proxies: Result<Option<Proxies>, String>,
    pub(super) proxied: Vec<(String, ProxyConfiguration)>,
}

impl Crossed {
    pub(super) fn read(
        cluster: Option<&str>,
        path: Option<&Path>,
        configuration: &XmipConfigurationDocument,
    ) -> Self {
        let own = configuration.service.node_name.clone();
        let proxied = configuration.proxy.clone().map(|proxy| (own, proxy));
        let mut read = Self {
            crossings: Ok(Vec::new()),
            firewall: None,
            proxies: Ok(None),
            proxied: proxied.into_iter().collect(),
        };
        let (Some(text), Some(path)) = (cluster, path) else {
            return read;
        };
        read.proxies = xproxy::beside(text, path);
        match xproxy::configured(text) {
            Ok(proxied) => read.proxied = proxied,
            Err(unread) => read.proxies = Err(unread),
        }
        read.crossings = xfirewall::beside(text, path).and_then(|firewall| {
            let crossings = xfirewall::every_crossing(text, firewall.as_ref())?;
            read.firewall = firewall;
            Ok(crossings)
        });
        read
    }
}
