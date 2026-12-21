//! Start the Host Services this process can provide.
use crate::host::HostService;

/// Startup phase 5: the Host Service this process is, started; any other a
/// Module needs is refused, since this node starts no Host Service of its own
/// yet (ADR-0018 clause 3).
pub(crate) fn start_host_services(services: &mut [HostService]) -> Result<(), Vec<String>> {
    let mut problems = Vec::new();
    for service in services {
        if service.in_process() {
            service.start();
        } else {
            problems.push(format!(
                "{} Module(s) need a {}, a Host Service in a process of its own, and this \
                 node starts none yet",
                service.plan.modules.len(),
                service.plan.host_type
            ));
        }
    }
    if problems.is_empty() {
        Ok(())
    } else {
        Err(problems)
    }
}
