//! Xmip's own certificate as a secret: what a node presents where nothing
//! names a holder.

use std::path::{Path, PathBuf};

use xcore::{Failure, Secret, SecretKind, SecretName, Secrets};

/// Xmip's own certificate: the node's `[operate]` certificate chain and its
/// key, read from their files as each connection is made, so a certificate
/// renewed in place reaches the next connection.
#[derive(Debug)]
pub struct OwnCertificate {
    certificate: PathBuf,
    key: PathBuf,
}

impl OwnCertificate {
    /// The `[operate]` certificate and key the configuration at `base`'s
    /// document names; none where it names no pair.
    #[must_use]
    pub fn configured(
        operate: Option<&configure::OperateConfiguration>,
        base: &Path,
    ) -> Option<Self> {
        let operate = operate?;
        Some(Self {
            certificate: base.join(operate.certificate.as_deref()?),
            key: base.join(operate.key.as_deref()?),
        })
    }
}

impl Secrets for OwnCertificate {
    fn secret(&self, name: &SecretName) -> Result<Option<Secret>, Failure> {
        let read = |path: &Path| {
            std::fs::read(path).map_err(|failed| {
                Failure::retryable(format!(
                    "Xmip's own certificate, [operate], could not be read from {}: {failed}",
                    path.display()
                ))
            })
        };
        let mut pem = read(&self.certificate)?;
        pem.push(b'\n');
        pem.extend(read(&self.key)?);
        Secret::new(name.clone(), SecretKind::Certificate, pem)
            .map(Some)
            .map_err(Failure::permanent)
    }
}
