use crate::dsrv_fixtures::WithoutWarnings;
use crate::lang::dsrv::parser::parse_str;
use crate::{Value, dataflow::DataflowMonitor};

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
