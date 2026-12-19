//! Durable lifecycle facts captured from the actual Work Process Instance.

use persist::storage::{InstanceLife, LifeState};
use process::{Instance, State};

use super::Running;

pub(super) fn of(running: &Running, instance: &Instance, dismissed: bool) -> InstanceLife {
    facts(running.queue, instance, dismissed)
}

pub(super) fn facts(definition: u128, instance: &Instance, dismissed: bool) -> InstanceLife {
    let state = if dismissed {
        LifeState::Dismissed
    } else {
        match instance.state() {
            State::Running => LifeState::Running,
            State::Waiting { .. } => LifeState::Waiting,
            State::Failed { .. } => LifeState::Suspended,
            State::Completed => LifeState::Completed,
        }
    };
    InstanceLife {
        definition,
        state,
        started: saturated(instance.started_unix_nanos),
        // Storage stamps a terminal state in its atomic write, after the
        // final processing turn. A handled Message's time can precede its work.
        stopped: None,
    }
}

fn saturated(time: i128) -> u64 {
    u64::try_from(time).unwrap_or(if time < 0 { 0 } else { u64::MAX })
}

/// The durable population once per observation scan, never on a Work pool thread.
pub(super) fn population(
    work: &super::WorkStep,
    running: &Running,
) -> Option<observe::process_lifecycle::ProcessLifecycle> {
    read(
        work.storage.as_ref(),
        running.queue,
        &running.name,
        work.clock.unix_timestamp_nanos(),
    )
}

pub(crate) fn read(
    storage: &dyn persist::storage::XmipStorage,
    definition: u128,
    name: &str,
    now: i128,
) -> Option<observe::process_lifecycle::ProcessLifecycle> {
    use observe::process_lifecycle::ProcessLifecycle;
    use persist::storage::{Ask, DAY, ProcessPopulation, Query};

    let now = saturated(now);
    let population = storage
        .read_process_population(definition, Some(now / DAY))
        .ok()?;
    let population = if let Some(population) = population {
        population
    } else {
        // An empty indexed population is a known zero, not an empty recent
        // window mistaken for zero. Older populated stores remain unknown.
        let found = storage
            .query(&Query {
                ask: Ask::InstancesOf {
                    work_process: name.to_string(),
                },
                most: 1,
                newest_first: false,
            })
            .ok()?;
        if !found.is_empty() {
            return None;
        }
        ProcessPopulation {
            complete: true,
            history_complete: false,
            since: now,
            ..ProcessPopulation::default()
        }
    };
    Some(ProcessLifecycle {
        definition: format!("{definition:032x}"),
        observed_unix_nanos: signed(now),
        complete: population.complete,
        history_complete: population.history_complete,
        since_unix_nanos: signed(population.since),
        active: population
            .running
            .saturating_add(population.waiting)
            .saturating_add(population.suspended),
        running: population.running,
        waiting: population.waiting,
        suspended: population.suspended,
        dismissed: population.dismissed,
        history: periods(&population, now),
    })
}

fn periods(
    population: &persist::storage::ProcessPopulation,
    now: u64,
) -> Vec<observe::process_lifecycle::CompletionPeriod> {
    use persist::storage::{Completions, DAY};
    let mut periods = Vec::new();
    for (key, label, days) in observe::process_lifecycle::HISTORY_PERIODS {
        let Some(days) = days else {
            periods.push(period(key, label, 0, now, &population.completed));
            continue;
        };
        let first = (now / DAY).saturating_sub(days - 1);
        let mut completed = Completions::default();
        for (_, one) in population
            .days
            .iter()
            .filter(|(day, _)| *day >= first && *day <= now / DAY)
        {
            if one.timed > 0 {
                completed.shortest_nanos = if completed.timed == 0 {
                    one.shortest_nanos
                } else {
                    completed.shortest_nanos.min(one.shortest_nanos)
                };
                completed.longest_nanos = completed.longest_nanos.max(one.longest_nanos);
            }
            completed.count = completed.count.saturating_add(one.count);
            completed.timed = completed.timed.saturating_add(one.timed);
            completed.duration_nanos = completed.duration_nanos.saturating_add(one.duration_nanos);
        }
        periods.push(period(
            key,
            label,
            first.saturating_mul(DAY),
            now,
            &completed,
        ));
    }
    periods
}

fn period(
    key: &str,
    label: &str,
    from: u64,
    to: u64,
    completed: &persist::storage::Completions,
) -> observe::process_lifecycle::CompletionPeriod {
    observe::process_lifecycle::CompletionPeriod {
        period: key.to_string(),
        label: label.to_string(),
        from_unix_nanos: signed(from),
        to_unix_nanos: signed(to),
        completed: completed.count,
        timed: completed.timed,
        mean_nanos: (completed.timed > 0).then(|| {
            u64::try_from(completed.duration_nanos / u128::from(completed.timed))
                .unwrap_or(u64::MAX)
        }),
        shortest_nanos: (completed.timed > 0).then_some(completed.shortest_nanos),
        longest_nanos: (completed.timed > 0).then_some(completed.longest_nanos),
    }
}

fn signed(time: u64) -> i64 {
    i64::try_from(time).unwrap_or(i64::MAX)
}

#[cfg(test)]
mod tests;
