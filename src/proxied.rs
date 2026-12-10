//! The node's crossings, reached and accepted as the infrastructure's
//! proxies rule them (ADR-0079; the owner, 2026-12-09: *Xmip may reach,
//! but firewall and proxy settings make the rules for reach of Xmip*).
//!
//! **Reach.** The proxy settings the node lives under, read from whoever
//! says them — the node's `[proxy]` where IT names a proxy there, the
//! environment's `HTTP_PROXY`, `HTTPS_PROXY`, `ALL_PROXY` and `NO_PROXY`,
//! the platform's own setting — the first naming one deciding, lent to the
//! process (`net::reach_by`): every crossing its transports dial reaches
//! within them, never around. A proxy's login `[proxy]` names is the
//! node's secret, read from Xmip Storage as each tunnel opens.
//!
//! **Accept.** The reverse proxies and load balancers `[[proxy.trusted]]`
//! declares, their names resolved as the node starts, lent to the process
//! (`net::front_by`): the transport reads the PROXY protocol by them as it
//! accepts, and the ip identifier the header each writes.
//!
//! Lent once Xmip Storage is open and before the Locations open; lent
//! anew, and nothing left of the last, each start.

use std::net::{IpAddr, ToSocketAddrs};
use std::sync::Arc;

use configure::ProxyConfiguration;
use net::NetError;
use proxy::{Login, Logins, Proxy, Reaching, Source};
use xcore::{SecretKind, SecretName, Secrets};

/// A proxy's login as the node's secrets hold it: `user`, and the password
/// the secret `secret` holds, read as each tunnel opens.
struct Stored {
    user: String,
    secret: SecretName,
    secrets: Arc<dyn Secrets>,
}

impl Logins for Stored {
    fn login(&self, _proxy: &Proxy) -> Result<Option<Login>, NetError> {
        let held = self
            .secrets
            .secret(&self.secret)
            .map_err(|failed| NetError::new(failed.to_string()))?
            .ok_or_else(|| {
                NetError::new(format!(
                    "the secret '{}' is not in Xmip's secrets",
                    self.secret.as_str()
                ))
            })?;
        let password = held
            .as_kind(SecretKind::Password, "a proxy's login")
            .map_err(|failed| NetError::new(failed.to_string()))?;
        Ok(Some(Login::new(self.user.clone(), password)))
    }
}

/// The reach the node's `configured` `[proxy]`, its environment `read` by
/// name, and its platform's setting say, the first naming a proxy
/// deciding; a login `[proxy]` names read from `secrets`. `None` where
/// none names one: every crossing reached directly.
///
/// # Errors
/// Each source that says a proxy and is none, by what said it.
fn reaching(
    configured: Option<&ProxyConfiguration>,
    read: impl Fn(&str) -> Option<String>,
    platform: impl FnOnce() -> Result<Option<proxy::Settings>, NetError>,
    secrets: Arc<dyn Secrets>,
) -> Result<Option<Reaching>, Vec<String>> {
    let node = match configured.map(ProxyConfiguration::settings).transpose() {
        Ok(node) => node.flatten(),
        Err(problem) => return Err(vec![problem]),
    };
    if let Some(settings) = node {
        let reaching = Reaching::new(Source::Node, settings);
        let login = configured
            .and_then(|configured| Some((configured.user.clone()?, configured.secret.clone()?)));
        let Some((user, secret)) = login else {
            return Ok(Some(reaching));
        };
        let secret = SecretName::new(secret).map_err(|problem| vec![problem])?;
        let stored = Stored {
            user,
            secret,
            secrets,
        };
        return Ok(Some(reaching.logging_in(Arc::new(stored))));
    }
    let environment = proxy::environment::settings(read).map_err(|failed| vec![failed.message])?;
    if let Some(settings) = environment {
        return Ok(Some(Reaching::new(Source::Environment, settings)));
    }
    let platform = platform().map_err(|failed| vec![failed.message])?;
    Ok(platform.map(|settings| Reaching::new(Source::Platform, settings)))
}

/// The addresses `name` resolves to, as the node starts.
fn resolved(name: &str) -> Vec<IpAddr> {
    (name, 0)
        .to_socket_addrs()
        .map(|found| found.map(|address| address.ip()).collect())
        .unwrap_or_default()
}

/// Lends the process the node's reach and the proxies it trusts in front
/// of its Receive Locations, from `configured` `[proxy]`, the environment
/// and the platform, a login read from `secrets`.
///
/// # Errors
/// Each source that says a proxy and is none, and each trusted proxy that
/// tells by no word or ends TLS nowhere; a name that resolves to no address
/// trusts nothing (`configure::ProxyConfiguration::trusted`).
pub fn lend(
    configured: Option<&ProxyConfiguration>,
    secrets: Arc<dyn Secrets>,
) -> Result<(), Vec<String>> {
    let reach = reaching(
        configured,
        |name| std::env::var(name).ok(),
        proxy::platform::settings,
        secrets,
    )?;
    let trusted = configured
        .map(|configured| configured.trusted(resolved))
        .transpose()
        .map_err(|problem| vec![problem])?
        .filter(|trusted| !trusted.proxies().is_empty());
    net::reach_by(reach.map(|reach| Arc::new(reach) as Arc<dyn net::Reach>));
    net::front_by(trusted.map(|trusted| Arc::new(trusted) as Arc<dyn net::Front>));
    Ok(())
}

#[cfg(test)]
mod tests;
