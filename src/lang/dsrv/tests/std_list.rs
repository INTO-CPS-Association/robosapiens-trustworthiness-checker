//! Behaviour of the `std::list` queries over successive input ticks.

use super::support::{column, dataflow_rows};
use crate::core::{UnionValue, Value};

const HEADER: &str = "use experimental::{modules, functions, generics, tagged_unions, pattern_matching}\n\
                      use std::option::{Option}\nuse std::list\n";

fn some(value: i64) -> Value {
    Value::Union(UnionValue::new("Some", Some(Value::Int(value))).into())
}

fn none() -> Value {
    Value::Union(UnionValue::new("None", None).into())
}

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

/// `first` and `find` pick the earliest element in list order, and are `None`
/// for an empty list or when nothing satisfies the strict predicate.
#[test]
fn first_and_find_return_the_earliest_element_or_none() {
    let source = format!(
        "{HEADER}in xs: List<Int>\n\
         out head: Option<Int> = std::list::first(xs)\n\
         out large: Option<Int> = std::list::find(xs, \\x -> x > 10)\n"
    );
    let rows = dataflow_rows(
        &source,
        &[
            vec![("xs", ints(&[]))],
            vec![("xs", ints(&[10]))],
            vec![("xs", ints(&[11]))],
            vec![("xs", ints(&[5, 30, 12]))],
        ],
    );
    assert_eq!(column(&rows, "head"), [none(), some(10), some(11), some(5)]);
    assert_eq!(column(&rows, "large"), [none(), none(), some(11), some(30)]);
}

/// On an empty list `any` and `contains` are false while `all` is vacuously
/// true. A single failing element is enough to falsify `all`.
#[test]
fn any_all_and_contains_agree_on_empty_single_and_mixed_lists() {
    let source = format!(
        "{HEADER}in xs: List<Int>\n\
         out some_large: Bool = std::list::any(xs, \\x -> x > 10)\n\
         out all_large: Bool = std::list::all(xs, \\x -> x > 10)\n\
         out has_twelve: Bool = std::list::contains(xs, 12)\n"
    );
    let rows = dataflow_rows(
        &source,
        &[
            vec![("xs", ints(&[]))],
            vec![("xs", ints(&[10]))],
            vec![("xs", ints(&[12]))],
            vec![("xs", ints(&[11, 13]))],
            vec![("xs", ints(&[5, 12]))],
        ],
    );
    assert_eq!(
        column(&rows, "some_large"),
        [false, false, true, true, true].map(Value::Bool)
    );
    assert_eq!(
        column(&rows, "all_large"),
        [true, false, true, true, false].map(Value::Bool)
    );
    assert_eq!(
        column(&rows, "has_twelve"),
        [false, false, true, false, true].map(Value::Bool)
    );
}

/// `nth` is zero-based and total: a negative index, the length itself, and any
/// index into an empty list give `None` instead of failing.
#[test]
fn nth_is_zero_based_and_none_outside_the_bounds() {
    let source = format!(
        "{HEADER}in xs: List<Int>\nin index: Int\n\
         out item: Option<Int> = std::list::nth(xs, index)\n"
    );
    let ticks: [(&[i64], i64); 6] = [
        (&[], 0),
        (&[7], 0),
        (&[7], 1),
        (&[7], -1),
        (&[7, 8, 9], 2),
        (&[7, 8, 9], 3),
    ];
    let rows = dataflow_rows(
        &source,
        &ticks.map(|(xs, index)| vec![("xs", ints(xs)), ("index", Value::Int(index))]),
    );
    assert_eq!(
        column(&rows, "item"),
        [none(), some(7), none(), none(), some(9), none()]
    );
}

/// `mean` is `None` for an empty list rather than a division by zero, and
/// otherwise the sum divided by the number of elements.
#[test]
fn mean_is_none_when_empty_and_the_arithmetic_mean_otherwise() {
    let source = format!(
        "{HEADER}in xs: List<Float>\n\
         out present: Bool = match(std::list::mean(xs)) {{ Some(_) -> true, None -> false }}\n\
         out value: Float = match(std::list::mean(xs)) {{ Some(m) -> m, None -> -1.0 }}\n"
    );
    let floats = |values: &[f64]| {
        Value::List(
            values
                .iter()
                .copied()
                .map(Value::Float)
                .collect::<Vec<_>>()
                .into(),
        )
    };
    let rows = dataflow_rows(
        &source,
        &[
            vec![("xs", floats(&[]))],
            vec![("xs", floats(&[2.5]))],
            vec![("xs", floats(&[1.0, 2.0, 6.0]))],
        ],
    );
    assert_eq!(
        column(&rows, "present"),
        [false, true, true].map(Value::Bool)
    );
    assert_eq!(column(&rows, "value"), [-1.0, 2.5, 3.0].map(Value::Float));
}
