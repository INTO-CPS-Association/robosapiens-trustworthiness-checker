//! Behaviour of the `std::stream` recurrences over successive input ticks.

use super::support::{column, dataflow_rows};
use crate::core::Value;

const HEADER: &str = "use experimental::{modules, functions, generics, local_streams, tagged_unions, pattern_matching}\n\
                      use std::option::{Option, Some, None}\nuse std::stream\n";

fn ints(values: &[i64]) -> Value {
    Value::List(
        values
            .iter()
            .copied()
            .map(Value::Int)
            .collect::<Vec<_>>()
            .into(),
    )
}

/// `ever` latches on the first tick its condition holds and stays true;
/// `first_time` is true on that tick only, not on later ticks where the
/// condition holds again.
#[test]
fn ever_latches_while_first_time_fires_once() {
    let source = format!(
        "{HEADER}in condition: Bool\n\
         out ever: Bool = std::stream::ever(condition)\n\
         out first: Bool = std::stream::first_time(condition)\n"
    );
    let rows = dataflow_rows(
        &source,
        &[false, false, true, true, false, true]
            .map(|condition| vec![("condition", Value::Bool(condition))]),
    );
    assert_eq!(
        column(&rows, "ever"),
        [false, false, true, true, true, true].map(Value::Bool)
    );
    assert_eq!(
        column(&rows, "first"),
        [false, false, true, false, false, false].map(Value::Bool)
    );
}

/// `count_when` starts at zero, holds on ticks without an increment, and a
/// reset gives zero even when the same tick increments.
#[test]
fn count_when_holds_between_increments_and_reset_wins() {
    let source = format!(
        "{HEADER}in reset: Bool\nin increment: Bool\n\
         out count: Int = std::stream::count_when(reset, increment)\n"
    );
    let ticks = [
        (false, false),
        (false, true),
        (false, true),
        (false, false),
        (true, true),
        (false, true),
    ];
    let rows = dataflow_rows(
        &source,
        &ticks.map(|(reset, increment)| {
            vec![
                ("reset", Value::Bool(reset)),
                ("increment", Value::Bool(increment)),
            ]
        }),
    );
    assert_eq!(column(&rows, "count"), [0, 1, 2, 2, 0, 1].map(Value::Int));
}

/// `bounded_increment` stops exactly at the limit, and brings a count that is
/// already above it down to the limit.
#[test]
fn bounded_increment_saturates_at_the_limit() {
    let source = format!(
        "{HEADER}in count: Int\nin limit: Int\n\
         out next: Int = std::stream::bounded_increment(count, limit)\n"
    );
    let ticks = [(0, 2), (1, 2), (2, 2), (5, 2), (0, 0)];
    let rows = dataflow_rows(
        &source,
        &ticks
            .map(|(count, limit)| vec![("count", Value::Int(count)), ("limit", Value::Int(limit))]),
    );
    assert_eq!(column(&rows, "next"), [1, 2, 2, 2, 0].map(Value::Int));
}

/// `take` keeps the first `capacity` entries in order, leaves a list within
/// capacity unchanged, and keeps nothing for a capacity of zero or less.
#[test]
fn take_keeps_a_prefix_no_longer_than_the_capacity() {
    let source = format!(
        "{HEADER}in entries: List<Int>\nin capacity: Int\n\
         out kept: List<Int> = std::stream::take(entries, capacity)\n"
    );
    let ticks: [(&[i64], i64); 7] = [
        (&[], 2),
        (&[1], 2),
        (&[1, 2], 2),
        (&[1, 2, 3], 2),
        (&[1, 2, 3], 0),
        (&[1, 2, 3], -1),
        (&[], -1),
    ];
    let rows = dataflow_rows(
        &source,
        &ticks.map(|(entries, capacity)| {
            vec![
                ("entries", ints(entries)),
                ("capacity", Value::Int(capacity)),
            ]
        }),
    );
    let expected: [&[i64]; 7] = [&[], &[1], &[1, 2], &[1, 2], &[], &[], &[]];
    assert_eq!(column(&rows, "kept"), expected.map(ints));
}

/// `append_when` keeps entries oldest first; `before` excludes this tick's
/// entry and `after` includes it. A tick without `include` changes neither.
#[test]
fn append_when_exposes_the_list_before_and_after_the_tick() {
    let source = format!(
        "{HEADER}in include: Bool\nin entry: Int\n\
         aux appended = std::stream::append_when(include, entry)\n\
         out before: List<Int> = appended.before\n\
         out after: List<Int> = appended.after\n"
    );
    let ticks = [(false, 9), (true, 1), (true, 2), (false, 3)];
    let rows = dataflow_rows(
        &source,
        &ticks.map(|(include, entry)| {
            vec![
                ("include", Value::Bool(include)),
                ("entry", Value::Int(entry)),
            ]
        }),
    );
    let before: [&[i64]; 4] = [&[], &[], &[1], &[1, 2]];
    let after: [&[i64]; 4] = [&[], &[1], &[1, 2], &[1, 2]];
    assert_eq!(column(&rows, "before"), before.map(ints));
    assert_eq!(column(&rows, "after"), after.map(ints));
}

/// `recent` is newest first and bounded by its capacity, counts equal samples
/// separately, retains history without a sample, and a reset empties it even
/// when the same tick carries a sample. A capacity of zero retains nothing.
#[test]
fn recent_is_newest_first_bounded_and_reset_wins() {
    let source = format!(
        "{HEADER}in sample: Int\nin reset: Bool\n\
         aux optional: Option<Int> = if sample < 0 then None else Some(sample)\n\
         aux two = std::stream::recent::<2>(optional, reset)\n\
         aux nothing = std::stream::recent::<0>(optional, reset)\n\
         out before: List<Int> = two.before\n\
         out after: List<Int> = two.after\n\
         out empty: List<Int> = nothing.after\n"
    );
    // A negative sample stands for no sample.
    let ticks = [
        (-1, false),
        (1, false),
        (1, false),
        (2, false),
        (-1, false),
        (3, true),
        (4, false),
    ];
    let rows = dataflow_rows(
        &source,
        &ticks.map(|(sample, reset)| {
            vec![
                ("sample", Value::Int(sample)),
                ("reset", Value::Bool(reset)),
            ]
        }),
    );
    let before: [&[i64]; 7] = [&[], &[], &[1], &[1, 1], &[2, 1], &[2, 1], &[]];
    let after: [&[i64]; 7] = [&[], &[1], &[1, 1], &[2, 1], &[2, 1], &[], &[4]];
    assert_eq!(column(&rows, "before"), before.map(ints));
    assert_eq!(column(&rows, "after"), after.map(ints));
    assert_eq!(
        column(&rows, "empty"),
        [[]; 7].map(|none: [i64; 0]| ints(&none))
    );
}
