use crate::dsrv_fixtures::WithoutWarnings;
use crate::lang::dsrv::parser::parse_str;
use crate::{Value, dataflow::DataflowMonitor};
use proptest::prelude::*;

#[test]
fn std_time_helpers_and_std_timing_local_streams_check_strictly() {
    let source = r#"
use experimental::{modules, functions, generics, local_streams, tagged_unions, pattern_matching, newtypes, constants}
use std::option
use std::option::{Option, Some, None}
use std::time::{self, Instant, Duration, TimeInterval}
use std::timing
newtype JournalTime = Unit
const limit: Duration<JournalTime> = std::time::seconds(2.0)
in active: Bool
in seconds: Float
aux now: Instant<JournalTime> = std::time::instant(seconds)
aux start: Instant<JournalTime> = std::time::instant(1.0)
aux current: Option<Instant<JournalTime>> = Some(now)
aux event: Option<Instant<JournalTime>> = None
aux tracked = std::timing::while(active, current, event)
out elapsed: Duration<JournalTime> = std::time::duration(std::time::between(start, now))
out waited: Duration<JournalTime> = std::time::elapsed(start, now)
out late: Bool = std::time::exceeds(tracked.span, limit)
out short: Bool = std::time::shorter_than(std::option::some(std::time::between(start, now)), limit)
out backwards: Bool = std::time::is_backwards(std::time::between(now, start))
out since: Option<Instant<JournalTime>> = tracked.since
out span: Option<TimeInterval<JournalTime>> = std::time::since(std::option::some(start), current)
"#;
    parse_str(source)
        .unwrap()
        .check()
        .without_warnings()
        .unwrap();
}

#[test]
fn while_reports_the_old_interval_on_the_clearing_tick_and_comparisons_are_strict() {
    let source = r#"
use experimental::{modules, functions, generics, local_streams, tagged_unions, pattern_matching, newtypes, constants}
use std::option::{Option, Some, None}
use std::time::{Instant, Duration}
use std::timing
newtype JournalTime = Unit
const limit: Duration<JournalTime> = std::time::seconds(2.0)
in active: Bool
in now: Float
aux at: Option<Instant<JournalTime>> = Some(std::time::instant(now))
aux event: Option<Instant<JournalTime>> = None
aux tracked = std::timing::while(active, at, event)
out has_span: Bool = std::option::is_some(tracked.span)
out pending: Bool = std::option::is_some(tracked.since)
out late: Bool = std::time::exceeds(tracked.span, limit)
out short: Bool = std::time::shorter_than(tracked.span, limit)
"#;
    let checked = parse_str(source)
        .unwrap()
        .check_and_elaborate()
        .without_warnings()
        .unwrap();
    let mut monitor = DataflowMonitor::compile_checked(checked).unwrap();
    let inputs = monitor.input_vars().to_vec();
    let outputs = monitor.output_vars().to_vec();
    let mut observed = Vec::new();
    for (active, now) in [(true, 0.0), (true, 1.0), (false, 2.0), (false, 3.0)] {
        let values = inputs
            .iter()
            .map(|name| match name.name().as_str() {
                "active" => Value::Bool(active),
                "now" => Value::Float(now),
                other => panic!("unexpected input {other}"),
            })
            .collect::<Vec<_>>();
        let mut row = vec![Value::NoVal; outputs.len()];
        monitor.evaluate(&values, &mut row).unwrap();
        observed.push(
            outputs
                .iter()
                .map(|name| name.name())
                .zip(row)
                .collect::<std::collections::BTreeMap<_, _>>(),
        );
    }
    let column = |name: &str| {
        observed
            .iter()
            .map(|row| row[name].clone())
            .collect::<Vec<_>>()
    };
    assert_eq!(
        column("has_span"),
        [false, true, true, false].map(Value::Bool)
    );
    assert_eq!(
        column("pending"),
        [true, true, false, false].map(Value::Bool)
    );
    assert_eq!(
        column("late"),
        [false, false, false, false].map(Value::Bool)
    );
    assert_eq!(
        column("short"),
        [false, true, false, false].map(Value::Bool)
    );
}

#[test]
fn deadline_within_reports_strict_lateness_once() {
    let source = r#"
use experimental::{modules, functions, generics, local_streams, tagged_unions, pattern_matching, newtypes}
use std::option::{Option, Some, None}
use std::time::{Instant}
use std::timing::{self, Clock}
newtype TestTime = Unit
in open: Int
in close: Int
in seconds: Float
aux start: Option<Int> = if open < 0 then None else Some(open)
aux finish: Option<Int> = if close < 0 then None else Some(close)
aux instant: Instant<TestTime> = std::time::instant(seconds)
aux clock: Clock<TestTime> = { now: Some(instant), at: Some(instant) }
aux deadline = std::timing::deadline_within(start, finish, std::time::seconds(2.0), clock)
out overdue: Bool = deadline.overdue
out pending: Int = deadline.pending
out completed: Bool = std::option::is_some(deadline.completed)
"#;
    let ticks = [
        (1, -1, 0.0),
        (-1, 1, 2.0), // completion exactly at the budget
        (2, -1, 3.0),
        (-1, -1, 5.0), // pending exactly at the budget
        (-1, -1, 5.5), // first overdue report
        (-1, 2, 6.0),  // completion does not report it again
        (3, -1, 7.0),
        (-1, 3, 9.5), // late completion before any prior report
    ];
    let rows = timing_rows(
        source,
        &ticks.map(|(open, close, seconds)| {
            vec![
                ("open", Value::Int(open)),
                ("close", Value::Int(close)),
                ("seconds", Value::Float(seconds)),
            ]
        }),
    );
    for (row, (overdue, pending, completed)) in rows.iter().zip([
        (false, 1, false),
        (false, 0, true),
        (false, 1, false),
        (false, 1, false),
        (true, 1, false),
        (false, 0, true),
        (false, 1, false),
        (true, 0, true),
    ]) {
        assert_eq!(row["overdue"], Value::Bool(overdue));
        assert_eq!(row["pending"], Value::Int(pending));
        assert_eq!(row["completed"], Value::Bool(completed));
    }
}

fn timing_rows(
    source: &str,
    ticks: &[Vec<(&str, Value)>],
) -> Vec<std::collections::BTreeMap<String, Value>> {
    let checked = parse_str(source)
        .unwrap()
        .check_and_elaborate()
        .without_warnings()
        .unwrap();
    let mut monitor = DataflowMonitor::compile_checked(checked).unwrap();
    let inputs = monitor.input_vars().to_vec();
    let outputs = monitor.output_vars().to_vec();
    ticks
        .iter()
        .map(|tick| {
            let values = inputs
                .iter()
                .map(|name| {
                    tick.iter()
                        .find(|(key, _)| *key == name.name())
                        .unwrap()
                        .1
                        .clone()
                })
                .collect::<Vec<_>>();
            let mut row = vec![Value::NoVal; outputs.len()];
            monitor.evaluate(&values, &mut row).unwrap();
            outputs
                .iter()
                .map(|name| name.name())
                .zip(row.into_iter().map(|value| match value {
                    Value::Newtype(v) => v.value().clone(),
                    value => value,
                }))
                .collect()
        })
        .collect()
}

#[test]
fn stream_recurrences_keep_history_and_reset_on_the_current_tick() {
    let source = r#"
use experimental::{modules, functions, generics, local_streams, tagged_unions, pattern_matching}
use std::option::{Option, Some, None}
use std::stream
use std::list
in sample: Int
in reset: Bool
in increment: Bool
aux optional: Option<Int> = if sample < 0 then None else Some(sample)
aux latest = std::stream::latest(optional, reset)
aux count = std::stream::count_bounded(reset, increment, 2)
aux appended = std::stream::append_when(increment, sample)
out before: Int = std::option::unwrap_or(latest.before, -1)
out after: Int = std::option::unwrap_or(latest.after, -1)
out count_before: Int = count.before
out count_after: Int = count.after
out first: Int = std::option::unwrap_or(std::list::first(appended.after), -1)
out length: Int = List.len(appended.after)
"#;
    let ticks = [
        (-1, false, false),
        (4, false, true),
        (-1, false, true),
        (8, false, true),
        (9, true, true),
        (-1, false, false),
    ];
    let rows = timing_rows(
        source,
        &ticks.map(|(sample, reset, increment)| {
            vec![
                ("sample", Value::Int(sample)),
                ("reset", Value::Bool(reset)),
                ("increment", Value::Bool(increment)),
            ]
        }),
    );
    for (row, expected) in rows.iter().zip([
        [-1, -1, 0, 0, -1, 0],
        [-1, 4, 0, 1, 4, 1],
        [4, 4, 1, 2, 4, 2],
        [4, 8, 2, 2, 4, 3],
        [8, -1, 2, 0, 4, 4],
        [-1, -1, 0, 0, 4, 4],
    ]) {
        for (name, value) in [
            "before",
            "after",
            "count_before",
            "count_after",
            "first",
            "length",
        ]
        .into_iter()
        .zip(expected)
        {
            assert_eq!(row[name], Value::Int(value), "{name}");
        }
    }
}

/// One tick of `deadline`: the keys to open, close and cancel, the record
/// instant `clock.at` and the current instant `clock.now`.
type DeadlineTick = (
    Option<i64>,
    Option<i64>,
    Option<i64>,
    Option<f64>,
    Option<f64>,
);

/// A tick whose record instant and current instant are both `seconds`.
fn at_time(
    open: Option<i64>,
    close: Option<i64>,
    cancel: Option<i64>,
    seconds: f64,
) -> DeadlineTick {
    (open, close, cancel, Some(seconds), Some(seconds))
}

/// Run `deadline` and return each tick's `overdue`, `pending` and completed
/// duration. Keys and instants are non-negative; the spec reads -1 as absent.
fn deadline_results(budget: Option<f64>, ticks: &[DeadlineTick]) -> Vec<(bool, i64, Option<f64>)> {
    let source = r#"
use experimental::{modules, functions, generics, local_streams, tagged_unions, pattern_matching, newtypes}
use std::option::{Option, Some, None}
use std::time::{Instant, Duration}
use std::timing::{self, Clock}
newtype TestTime = Unit
in open: Int
in close: Int
in cancel: Int
in at: Float
in now: Float
in budget: Float
aux opening: Option<Int> = if open < 0 then None else Some(open)
aux closing: Option<Int> = if close < 0 then None else Some(close)
aux cancelling: Option<Int> = if cancel < 0 then None else Some(cancel)
aux recorded: Option<Instant<TestTime>> = if at < 0.0 then None else Some(std::time::instant(at))
aux current: Option<Instant<TestTime>> = if now < 0.0 then None else Some(std::time::instant(now))
aux clock: Clock<TestTime> = { now: current, at: recorded }
aux limit: Option<Duration<TestTime>> = if budget < 0.0 then None else Some(std::time::seconds(budget))
aux deadline = std::timing::deadline(opening, closing, cancelling, limit, clock)
out overdue: Bool = deadline.overdue
out pending: Int = deadline.pending
out waited: Duration<TestTime> = match(deadline.completed) { Some(span) -> std::time::duration(span), _ -> std::time::seconds(-1.0) }
"#;
    let ticks = ticks
        .iter()
        .map(|&(open, close, cancel, at, now)| {
            vec![
                ("open", Value::Int(open.unwrap_or(-1))),
                ("close", Value::Int(close.unwrap_or(-1))),
                ("cancel", Value::Int(cancel.unwrap_or(-1))),
                ("at", Value::Float(at.unwrap_or(-1.0))),
                ("now", Value::Float(now.unwrap_or(-1.0))),
                ("budget", Value::Float(budget.unwrap_or(-1.0))),
            ]
        })
        .collect::<Vec<_>>();
    timing_rows(source, &ticks)
        .iter()
        .map(
            |row| match (&row["overdue"], &row["pending"], &row["waited"]) {
                (Value::Bool(overdue), Value::Int(pending), Value::Float(waited)) => {
                    (*overdue, *pending, (*waited >= 0.0).then_some(*waited))
                }
                other => panic!("unexpected outputs {other:?}"),
            },
        )
        .collect()
}

/// Cancelling removes a wait with no completion and no report, even past the
/// budget. A duplicate open keeps the original start, while closing and
/// reopening a key on one tick completes the old wait and starts a new one.
#[test]
fn deadline_cancels_without_judgement_and_restarts_only_after_a_close() {
    let results = deadline_results(
        Some(2.0),
        &[
            at_time(Some(1), None, None, 0.0),
            at_time(None, None, Some(1), 5.0), // cancelled well past the budget
            at_time(None, Some(1), None, 6.0), // nothing left to close
            at_time(Some(2), None, None, 7.0),
            at_time(Some(2), None, None, 8.5), // duplicate open
            at_time(None, None, None, 9.5),    // 2.5 since the first open
            at_time(None, None, Some(2), 10.0),
            at_time(Some(3), None, None, 11.0),
            at_time(Some(3), Some(3), None, 12.0), // close, then reopen
            at_time(None, None, None, 13.5),       // 1.5 since the reopen
            at_time(None, None, None, 14.5),
        ],
    );
    assert_eq!(
        results,
        [
            (false, 1, None),
            (false, 0, None),
            (false, 0, None),
            (false, 1, None),
            (false, 1, None),
            (true, 1, None),
            (false, 0, None),
            (false, 1, None),
            (false, 1, Some(1.0)),
            (false, 1, None),
            (true, 1, None),
        ]
    );
}

/// Opening and closing need `clock.at`; ageing needs `clock.now`. The limit is
/// strict, a breach is reported once, and a wait opened with an old record
/// instant can be overdue on its opening tick.
#[test]
fn deadline_opens_and_closes_on_the_record_instant_and_ages_on_now() {
    let results = deadline_results(
        Some(2.0),
        &[
            (Some(1), None, None, None, Some(0.0)), // no record instant: not opened
            (Some(1), None, None, Some(0.0), None),
            (None, None, None, None, None),
            (None, Some(1), None, None, Some(1.0)), // no record instant: not closed
            (None, None, None, None, Some(2.0)),    // exactly at the budget
            (None, None, None, None, Some(3.0)),    // first overdue report
            (None, None, None, None, Some(4.0)),    // not reported again
            (None, Some(1), None, Some(5.0), None), // nor on its late close
            (Some(2), None, None, Some(1.0), Some(10.0)),
        ],
    );
    assert_eq!(
        results,
        [
            (false, 0, None),
            (false, 1, None),
            (false, 1, None),
            (false, 1, None),
            (false, 1, None),
            (true, 1, None),
            (false, 1, None),
            (false, 0, Some(5.0)),
            (true, 1, None),
        ]
    );
}

/// Each key has its own one-shot report: an earlier breach does not suppress a
/// later key's.
#[test]
fn deadline_reports_each_overlapping_key_once() {
    let results = deadline_results(
        Some(2.0),
        &[
            at_time(Some(1), None, None, 0.0),
            at_time(Some(2), None, None, 1.0),
            at_time(None, None, None, 2.5), // key 1 is late
            at_time(None, None, None, 3.0), // key 2 is exactly at the budget
            at_time(None, None, None, 3.5), // key 2 is late
            at_time(None, None, None, 4.0),
        ],
    );
    assert_eq!(
        results,
        [
            (false, 1, None),
            (false, 2, None),
            (true, 2, None),
            (false, 2, None),
            (true, 2, None),
            (false, 2, None),
        ]
    );
}

/// Without a budget a wait is never overdue, but its interval is still
/// delivered on completion for a later verdict.
#[test]
fn deadline_without_a_budget_completes_but_never_reports() {
    let results = deadline_results(
        None,
        &[
            at_time(Some(1), None, None, 0.0),
            at_time(None, None, None, 100.0),
            at_time(None, Some(1), None, 200.0),
        ],
    );
    assert_eq!(
        results,
        [(false, 1, None), (false, 1, None), (false, 0, Some(200.0))]
    );
}

/// A straightforward reading of `deadline` with a record instant equal to
/// `now` on every tick: close, then cancel, then open, then age.
fn deadline_model(budget: f64, ticks: &[DeadlineTick]) -> Vec<(bool, i64, Option<f64>)> {
    struct Wait {
        key: i64,
        since: f64,
        reported: bool,
    }
    let mut waits: Vec<Wait> = Vec::new();
    ticks
        .iter()
        .map(|&(open, close, cancel, at, _)| {
            let now = at.expect("the model's ticks are timed");
            let mut overdue = false;
            let mut completed = None;
            if let Some(index) = waits.iter().position(|w| Some(w.key) == close) {
                let wait = waits.remove(index);
                completed = Some(now - wait.since);
                overdue = !wait.reported && now - wait.since > budget;
            }
            waits.retain(|w| Some(w.key) != cancel);
            if let Some(key) = open
                && waits.iter().all(|w| w.key != key)
            {
                waits.push(Wait {
                    key,
                    since: now,
                    reported: false,
                });
            }
            for wait in &mut waits {
                if !wait.reported && now - wait.since > budget {
                    wait.reported = true;
                    overdue = true;
                }
            }
            (overdue, waits.len() as i64, completed)
        })
        .collect()
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]

    /// Over arbitrary interleavings of three keys, `deadline` agrees with the
    /// reference model. Instants are multiples of a half second, so ages
    /// often land exactly on the budget.
    #[test]
    fn deadline_matches_a_reference_model(
        actions in prop::collection::vec(
            (
                prop::option::of(0_i64..3),
                prop::option::of(0_i64..3),
                prop::option::weighted(0.2, 0_i64..3),
                0_u8..=5,
            ),
            1..=20,
        ),
    ) {
        let mut half_seconds = 0_u32;
        let ticks = actions
            .into_iter()
            .map(|(open, close, cancel, step)| {
                half_seconds += u32::from(step);
                at_time(open, close, cancel, f64::from(half_seconds) / 2.0)
            })
            .collect::<Vec<_>>();
        prop_assert_eq!(
            deadline_results(Some(2.0), &ticks),
            deadline_model(2.0, &ticks)
        );
    }
}

/// `any_overdue` is true on exactly the ticks where some member reports, and
/// `total_pending` sums the members' open waits. An empty list has neither.
#[test]
fn any_overdue_and_total_pending_combine_a_list_of_deadlines() {
    let source = r#"
use experimental::{modules, functions, generics, local_streams, tagged_unions, pattern_matching, newtypes}
use std::option::{Option, Some, None}
use std::time::{Instant}
use std::timing::{self, Clock, Deadline}
newtype TestTime = Unit
in open_a: Int
in open_b: Int
in close_a: Int
in seconds: Float
aux start_a: Option<Int> = if open_a < 0 then None else Some(open_a)
aux start_b: Option<Int> = if open_b < 0 then None else Some(open_b)
aux finish_a: Option<Int> = if close_a < 0 then None else Some(close_a)
aux never: Option<Int> = None
aux instant: Instant<TestTime> = std::time::instant(seconds)
aux clock: Clock<TestTime> = { now: Some(instant), at: Some(instant) }
aux a = std::timing::deadline_within(start_a, finish_a, std::time::seconds(2.0), clock)
aux b = std::timing::deadline_within(start_b, never, std::time::seconds(2.0), clock)
aux both: List<Deadline<TestTime>> = [a, b]
aux neither: List<Deadline<TestTime>> = []
out any: Bool = std::timing::any_overdue(both)
out total: Int = std::timing::total_pending(both)
out empty_any: Bool = std::timing::any_overdue(neither)
out empty_total: Int = std::timing::total_pending(neither)
"#;
    let ticks = [
        (1, -1, -1, 0.0),
        (-1, 1, -1, 1.0),
        (2, -1, -1, 1.5),
        (-1, -1, -1, 2.5), // only a's first wait is late
        (-1, -1, -1, 3.0), // b's wait is exactly at the budget
        (-1, -1, -1, 3.5), // only b is late
        (-1, -1, -1, 4.0), // only a's second wait is late
        (-1, -1, 1, 5.0),
    ];
    let rows = timing_rows(
        source,
        &ticks.map(|(open_a, open_b, close_a, seconds)| {
            vec![
                ("open_a", Value::Int(open_a)),
                ("open_b", Value::Int(open_b)),
                ("close_a", Value::Int(close_a)),
                ("seconds", Value::Float(seconds)),
            ]
        }),
    );
    for (row, (any, total)) in rows.iter().zip([
        (false, 1),
        (false, 2),
        (false, 3),
        (true, 3),
        (false, 3),
        (true, 3),
        (true, 3),
        (false, 2),
    ]) {
        assert_eq!(row["any"], Value::Bool(any));
        assert_eq!(row["total"], Value::Int(total));
        assert_eq!(row["empty_any"], Value::Bool(false));
        assert_eq!(row["empty_total"], Value::Int(0));
    }
}

/// `held_longer_than` is a level, true on every tick past the strict limit and
/// once more on the clearing tick. The next run is measured afresh. A tick
/// without `now` is false but keeps the run, and a record instant sets where a
/// run starts or ends.
#[test]
fn held_longer_than_is_strict_includes_the_clearing_tick_and_restarts() {
    let source = r#"
use experimental::{modules, functions, generics, local_streams, tagged_unions, pattern_matching, newtypes}
use std::option::{Option, Some, None}
use std::time::{Instant}
use std::timing::{self, Clock}
newtype TestTime = Unit
in active: Bool
in now: Float
in at: Float
aux current: Option<Instant<TestTime>> = if now < 0.0 then None else Some(std::time::instant(now))
aux recorded: Option<Instant<TestTime>> = if at < 0.0 then None else Some(std::time::instant(at))
aux clock: Clock<TestTime> = { now: current, at: recorded }
out held: Bool = std::timing::held_longer_than(active, std::time::seconds(2.0), clock)
"#;
    // (active, now, record instant, expected); -1.0 is an absent instant.
    let ticks = [
        (true, 0.0, -1.0, false),
        (true, 2.0, -1.0, false), // exactly at the limit
        (true, 2.5, -1.0, true),
        (true, 4.0, -1.0, true),
        (false, 5.0, -1.0, true), // the clearing tick reports the old run
        (false, 6.0, -1.0, false),
        (true, 7.0, -1.0, false),
        (false, 8.0, -1.0, false),
        (true, 9.0, -1.0, false),
        (true, 10.0, -1.0, false),
        (true, -1.0, -1.0, false),  // no current instant
        (true, 11.5, -1.0, true),   // still measured from 9.0
        (false, 20.0, 10.5, false), // ended at the record instant, after 1.5
        (true, 30.0, 25.0, false),
        (true, 30.0, -1.0, true), // started at the record instant
    ];
    let rows = timing_rows(
        source,
        &ticks.map(|(active, now, at, _)| {
            vec![
                ("active", Value::Bool(active)),
                ("now", Value::Float(now)),
                ("at", Value::Float(at)),
            ]
        }),
    );
    assert_eq!(
        rows.iter()
            .map(|row| row["held"].clone())
            .collect::<Vec<_>>(),
        ticks.map(|(_, _, _, held)| Value::Bool(held))
    );
}

/// Run `repeated_within` with a ten second window over ticks of
/// `(occurred, reset, instant)`.
fn repeated_results(count: i64, ticks: &[(bool, bool, Option<f64>)]) -> Vec<Value> {
    let source = r#"
use experimental::{modules, functions, generics, local_streams, tagged_unions, pattern_matching, newtypes}
use std::option::{Option, Some, None}
use std::time::{Instant}
use std::timing
newtype TestTime = Unit
in occurred: Bool
in reset: Bool
in count: Int
in seconds: Float
aux at: Option<Instant<TestTime>> = if seconds < 0.0 then None else Some(std::time::instant(seconds))
out repeated: Bool = std::timing::repeated_within(occurred, reset, count, std::time::seconds(10.0), at)
"#;
    let ticks = ticks
        .iter()
        .map(|&(occurred, reset, seconds)| {
            vec![
                ("occurred", Value::Bool(occurred)),
                ("reset", Value::Bool(reset)),
                ("count", Value::Int(count)),
                ("seconds", Value::Float(seconds.unwrap_or(-1.0))),
            ]
        })
        .collect::<Vec<_>>();
    timing_rows(source, &ticks)
        .iter()
        .map(|row| row["repeated"].clone())
        .collect()
}

/// The third occurrence reports when it is strictly less than the window after
/// the first of the three, over a sliding history. Ticks without an occurrence
/// or an instant report nothing and record nothing.
#[test]
fn repeated_within_counts_occurrences_in_a_strict_sliding_window() {
    let results = repeated_results(
        3,
        &[
            (true, false, Some(0.0)),
            (true, false, Some(1.0)),
            (false, false, Some(2.0)),
            (true, false, Some(9.0)),  // third since 0.0, 9 apart
            (true, false, Some(11.0)), // exactly 10 after 1.0
            (true, false, Some(12.0)), // third since 9.0
            (false, false, Some(13.0)),
            (true, false, None),
            (true, false, Some(14.0)), // third since 11.0
        ],
    );
    assert_eq!(
        results,
        [false, false, false, true, false, true, false, false, true].map(Value::Bool)
    );
}

/// A reset does not suppress its own tick: an occurrence there is judged
/// against the history from before the reset. That occurrence is then
/// discarded with the history, so the next one starts a fresh count.
#[test]
fn repeated_within_judges_a_reset_tick_occurrence_against_pre_reset_history() {
    let results = repeated_results(
        2,
        &[
            (true, false, Some(0.0)),
            (true, true, Some(1.0)),  // reports against 0.0 despite the reset
            (true, false, Some(2.0)), // 1.0 was not retained
            (true, false, Some(3.0)),
            (false, true, Some(4.0)),
            (true, false, Some(5.0)),
        ],
    );
    assert_eq!(
        results,
        [false, true, false, true, false, false].map(Value::Bool)
    );
}
