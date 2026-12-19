//! Successful transport Streams, apart from Messages written Completed.

use super::SendStep;
use super::figures::at;

impl SendStep {
    /// Count a Stream only when its transport confirms a successful delivery.
    pub(crate) fn sent_stream(&self, port: &str) {
        at(&mut self.lock().figures, port, |figures| {
            figures.sent_streams += 1;
        });
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn transport_deliveries_do_not_claim_completed_messages() {
        let step = super::super::fixture::step();
        step.sent_stream("Out");
        step.sent_stream("Out");
        let figures = step.figures();
        let port = figures.get("Out").expect("counted");
        assert_eq!(port.sent_streams, 2);
        assert_eq!(port.sent, 0, "no hand-on has been written");
    }
}
