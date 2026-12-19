use super::periods;
use persist::storage::{Completions, DAY, ProcessPopulation};

#[test]
fn calendar_periods_have_inclusive_day_boundaries_and_exclude_future_buckets() {
    let completed = Completions {
        count: 1,
        timed: 1,
        duration_nanos: 500,
        shortest_nanos: 500,
        longest_nanos: 500,
    };
    let population = ProcessPopulation {
        complete: true,
        history_complete: true,
        completed: Completions {
            count: 5,
            ..Completions::default()
        },
        days: [10, 11, 33, 34, 40, 41]
            .into_iter()
            .map(|day| (day, completed.clone()))
            .collect(),
        ..ProcessPopulation::default()
    };
    let periods = periods(&population, 40 * DAY + DAY / 2);
    assert_eq!(
        periods.iter().map(|one| one.completed).collect::<Vec<_>>(),
        [5, 1, 2, 4]
    );
    assert_eq!(
        periods[2].from_unix_nanos,
        i64::try_from(34 * DAY).expect("fits")
    );
    assert_eq!((periods[3].timed, periods[3].mean_nanos), (4, Some(500)));
    let empty = periods
        .iter()
        .find(|period| period.period == "today")
        .expect("choice");
    assert_eq!(
        (empty.shortest_nanos, empty.longest_nanos),
        (Some(500), Some(500))
    );
}
