//! Reconcile an uncertain single-Message Publication after Storage recovery.
use journey::Journey;
use persist::storage::XmipStorage;

/// A lost reply can leave a complete Publication on the surviving disk.
#[derive(Debug)]
pub struct AttemptedPublication {
    pub message: xcore::MessageId,
    pub journeys: Vec<xcore::JourneyId>,
}

impl AttemptedPublication {
    /// Check the original IDs after the writer has recovered and confirmed
    /// replication, before retention can remove any of these records.
    /// Only a wholly absent Publication permits the source to try again.
    ///
    /// # Errors
    /// A failed read or partial Publication leaves the outcome unresolved.
    pub fn recovered(&self, storage: &dyn XmipStorage) -> Result<bool, String> {
        let found = storage
            .read_message(self.message)
            .map_err(|e| e.to_string())?
            .is_some();
        for &id in &self.journeys {
            let record = storage.read_journey(id).map_err(|e| e.to_string())?;
            if record.is_some() != found {
                return Err(format!(
                    "incomplete Publication for Message {}",
                    self.message
                ));
            }
            if let Some(record) = record {
                let journey = Journey::from_record(&record.body).map_err(|e| e.to_string())?;
                if journey.journey_id() != id
                    || !journey
                        .messages()
                        .iter()
                        .any(|m| m.message_id == self.message)
                {
                    return Err(format!(
                        "Journey {id} does not match Message {}",
                        self.message
                    ));
                }
            }
        }
        Ok(found)
    }

    pub(super) fn new(message: xcore::MessageId, journeys: &[Journey]) -> Self {
        Self {
            message,
            journeys: journeys.iter().map(Journey::journey_id).collect(),
        }
    }
}
