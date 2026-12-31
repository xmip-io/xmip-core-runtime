//! A stored Work Process Instance as an operator reads it.

use super::super::keys::shown;
use super::{DISMISSED, Running};
use observe::{InstanceHandled, WorkProcessInstance};
use persist::storage::InstanceRecord;
use process::{Instance, State, form};
use xcore::{XmipJourneyId, XmipMessageId};

/// `record`, an Instance of `running`, as a surface says it; none where its
/// state does not read as an Instance.
#[must_use]
pub fn of(running: &Running, record: &InstanceRecord) -> Option<WorkProcessInstance> {
    let instance: Instance = form::read(&record.body).ok()?;
    Some(from_state(
        running,
        &instance,
        record.instance,
        record.ended,
        record.updated_unix_nanos,
    ))
}

/// A freshly committed turn already has its decoded state. Its batch
/// members are not part of the operator's Instance summary.
pub(super) fn from_state(
    running: &Running,
    instance: &Instance,
    id: u128,
    ended: bool,
    updated: u64,
) -> WorkProcessInstance {
    let state = instance.state();
    let (waits_for, until) = match &state {
        State::Waiting { message, until } => {
            let waits = match (*message, until.is_some()) {
                (true, true) => "message or time",
                (true, false) => "message",
                (false, true) => "time",
                (false, false) => "",
            };
            (waits, until.map(saturated))
        }
        _ => ("", None),
    };
    let (code, reason) = match &state {
        State::Failed { code, reason } => (code.clone(), reason.clone()),
        _ => (String::new(), String::new()),
    };
    let failed_by = instance
        .failed_by()
        .map_or_default(|journey| XmipJourneyId::new(journey).to_string());
    // Failed and ended: an operator dismissed the Message that failed it.
    let word = match &state {
        State::Failed { .. } if ended => DISMISSED,
        _ => state.word(),
    };
    // Include the finishing turn's work: the stored state stopped when Storage
    // wrote it, which may be after the Message that started that turn.
    let stopped = match &state {
        State::Completed | State::Failed { .. } => Some(saturated(i128::from(updated))),
        State::Running | State::Waiting { .. } => None,
    };
    WorkProcessInstance {
        expected_completion_unix_nanos: instance
            .ended
            .is_none()
            .then(|| {
                running
                    .flow
                    .expected_completion(instance, i128::from(updated))
            })
            .flatten()
            .and_then(|at| i64::try_from(at).ok()),
        instance: XmipJourneyId::new(id).to_string(),
        state: word.to_string(),
        waits_for: waits_for.to_string(),
        until_unix_nanos: until,
        correlations: instance
            .keys
            .iter()
            .map(|(set, key)| [running.set_name(*set).to_string(), shown(key)])
            .collect(),
        code,
        reason,
        failed_by,
        values: instance
            .values
            .iter()
            .map(|(name, value)| [name.clone(), value.clone()])
            .collect(),
        history: instance
            .history
            .iter()
            .map(|entry| InstanceHandled {
                at_unix_nanos: saturated(entry.at_unix_nanos),
                what: entry.what.word().to_string(),
                message: XmipMessageId::new(entry.message).to_string(),
                journey: XmipJourneyId::new(entry.journey).to_string(),
            })
            .collect(),
        earlier: instance.earlier,
        path: Vec::new(),
        updated_unix_nanos: i64::try_from(updated).unwrap_or(i64::MAX),
        started_unix_nanos: saturated(instance.started_unix_nanos),
        stopped_unix_nanos: stopped,
    }
}

/// A time in nanoseconds as a published record carries it.
fn saturated(nanos: i128) -> i64 {
    i64::try_from(nanos).unwrap_or(if nanos < 0 { i64::MIN } else { i64::MAX })
}
