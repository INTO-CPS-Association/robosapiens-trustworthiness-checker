use approx::assert_abs_diff_eq;
use futures::stream::StreamExt;
use macro_rules_attribute::apply;
use proptest::strategy::Strategy;
use smol::LocalExecutor;
use std::collections::{BTreeMap, VecDeque};
use std::rc::Rc;
use tc_testutils::streams::with_timeout;
use trustworthiness_checker::ValueMap;
use trustworthiness_checker::core::{
    ExecutionPolicy, LocalStream, OutputInterface, OutputWriter, Runtime, RuntimeSpec, Semantics,
    StreamType,
};
use trustworthiness_checker::io::channel::{open_output, output};
use trustworthiness_checker::io::{file, map};
use trustworthiness_checker::lang::dsrv::diagnostics::SemanticErrors;
use trustworthiness_checker::lang::dsrv::type_checker::check_value_stream_type;
use trustworthiness_checker::lang::untimed_input::untimed_input_file;
use trustworthiness_checker::runtime::builder::GeneralRuntimeBuilder;
use trustworthiness_checker::{
    CheckedDsrvSpecification, DsrvSpecification, ElaboratedDsrvSpecification, dsrv_fixtures::*,
};
use trustworthiness_checker::{
    InputStream, Value,
    lang::dsrv::parser::{parse_expr, parse_str},
    parse_file,
};
use trustworthiness_checker::{VarName, async_test};
use winnow::Parser;

#[path = "support/panic_capture.rs"]
mod panic_capture;

async fn channel_output(
    variables: impl IntoIterator<Item = VarName>,
) -> (OutputWriter<Value>, LocalStream<BTreeMap<VarName, Value>>) {
    let (sender, receiver) = output(1024);
    let variables = variables
        .into_iter()
        .collect::<std::collections::BTreeSet<_>>();
    let interface = OutputInterface::outputs(variables.iter().cloned())
        .expect("test output interface is valid");
    let writer = open_output(sender, interface)
        .await
        .expect("test channel output opens");
    let queues = variables
        .iter()
        .cloned()
        .map(|variable| (variable, VecDeque::<Value>::new()))
        .collect::<BTreeMap<_, _>>();
    let outputs = Box::pin(futures::stream::unfold(
        (receiver, queues),
        |(mut receiver, mut queues)| async move {
            loop {
                if queues.values().all(|queue| !queue.is_empty()) {
                    let row = queues
                        .iter_mut()
                        .map(|(variable, queue)| {
                            (
                                variable.clone(),
                                queue.pop_front().expect("queue was checked above"),
                            )
                        })
                        .collect();
                    return Some((row, (receiver, queues)));
                }
                let map = receiver.recv().await?;

                for (variable, value) in map {
                    if let Some(queue) = queues.get_mut(&variable) {
                        queue.push_back(value);
                    }
                }
            }
        },
    ));
    (writer, outputs)
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum TestConfiguration {
    AsyncUntimed,
    AsyncTypedUntimed,
    SemiSyncUntimed,
    SemiSyncTypedUntimed,
}

fn type_check(spec: DsrvSpecification) -> Result<CheckedDsrvSpecification, SemanticErrors> {
    spec.check().without_warnings()
}

impl TestConfiguration {
    fn all() -> Vec<Self> {
        vec![
            TestConfiguration::AsyncUntimed,
            TestConfiguration::AsyncTypedUntimed,
            TestConfiguration::SemiSyncUntimed,
            TestConfiguration::SemiSyncTypedUntimed,
        ]
    }

    fn async_configurations() -> Vec<Self> {
        vec![
            TestConfiguration::AsyncUntimed,
            TestConfiguration::AsyncTypedUntimed,
            TestConfiguration::SemiSyncUntimed,
            TestConfiguration::SemiSyncTypedUntimed,
        ]
    }

    fn untyped_configurations() -> Vec<Self> {
        vec![
            TestConfiguration::AsyncUntimed,
            TestConfiguration::SemiSyncUntimed,
        ]
    }
}

fn create_builder_from_config(
    builder: GeneralRuntimeBuilder<ElaboratedDsrvSpecification, Value>,
    config: TestConfiguration,
) -> GeneralRuntimeBuilder<ElaboratedDsrvSpecification, Value> {
    match config {
        TestConfiguration::AsyncUntimed => {
            let builder = builder.runtime(RuntimeSpec::Async);
            builder.semantics(Semantics::Untimed)
        }
        TestConfiguration::AsyncTypedUntimed => {
            let builder = builder.runtime(RuntimeSpec::Async);
            builder.semantics(Semantics::TypedUntimed)
        }
        TestConfiguration::SemiSyncUntimed => builder
            .runtime(RuntimeSpec::SemiSync)
            .semantics(Semantics::Untimed),
        TestConfiguration::SemiSyncTypedUntimed => builder
            .runtime(RuntimeSpec::SemiSync)
            .semantics(Semantics::TypedUntimed),
    }
}

async fn run_typed_runtime_with_spec(
    executor: Rc<LocalExecutor<'static>>,
    runtime: RuntimeSpec,
    spec_str: &str,
    input_stream: BTreeMap<VarName, Vec<Value>>,
    timeout_label: &'static str,
) -> anyhow::Result<Vec<(usize, BTreeMap<VarName, Value>)>> {
    let spec = (spec_str)
        .parse::<DsrvSpecification>()
        .expect("test DSRV specification should parse");
    let input_stream = map::input_stream(input_stream);
    let (output_writer, outputs) = channel_output(spec.output_vars().clone()).await;

    let monitor = GeneralRuntimeBuilder::new()
        .executor(executor.clone())
        .model(elaborate(spec))
        .input(input_stream)
        .output_writer(output_writer)
        .runtime(runtime)
        .semantics(Semantics::TypedUntimed)
        .build()
        .await
        .expect("general runtime builder should succeed");

    executor.spawn(monitor.run()).detach();
    with_timeout(outputs.enumerate().collect(), 5, timeout_label).await
}

async fn run_typed_lalr_runtime_with_spec(
    executor: Rc<LocalExecutor<'static>>,
    runtime: RuntimeSpec,
    spec_str: &str,
    input_stream: BTreeMap<VarName, Vec<Value>>,
    timeout_label: &'static str,
) -> anyhow::Result<Vec<(usize, BTreeMap<VarName, Value>)>> {
    let spec_input = spec_str;
    let spec = parse_str(spec_input)?;
    let input_stream = map::input_stream(input_stream);
    let (output_writer, outputs) = channel_output(spec.output_vars().clone()).await;

    let monitor = GeneralRuntimeBuilder::new()
        .executor(executor.clone())
        .model(elaborate(spec))
        .input(input_stream)
        .output_writer(output_writer)
        .runtime(runtime)
        .semantics(Semantics::TypedUntimed)
        .build()
        .await
        .expect("general runtime builder should succeed");

    executor.spawn(monitor.run()).detach();
    with_timeout(outputs.enumerate().collect(), 5, timeout_label).await
}

async fn run_untyped_lalr_runtime_with_spec(
    executor: Rc<LocalExecutor<'static>>,
    runtime: RuntimeSpec,
    spec_str: &str,
    input_stream: BTreeMap<VarName, Vec<Value>>,
    timeout_label: &'static str,
) -> anyhow::Result<Vec<(usize, BTreeMap<VarName, Value>)>> {
    let spec_input = spec_str;
    let spec = parse_str(spec_input)?;
    let input_stream = map::input_stream(input_stream);
    let (output_writer, outputs) = channel_output(spec.output_vars().clone()).await;

    let monitor = GeneralRuntimeBuilder::new()
        .executor(executor.clone())
        .model(elaborate(spec))
        .input(input_stream)
        .output_writer(output_writer)
        .runtime(runtime)
        .semantics(Semantics::Untimed)
        .build()
        .await
        .expect("general runtime builder should succeed");

    executor.spawn(monitor.run()).detach();
    with_timeout(outputs.enumerate().collect(), 5, timeout_label).await
}

async fn run_typed_runtime(
    executor: Rc<LocalExecutor<'static>>,
    spec_str: &str,
    input_stream: BTreeMap<VarName, Vec<Value>>,
) -> anyhow::Result<Vec<(usize, BTreeMap<VarName, Value>)>> {
    run_typed_runtime_with_spec(
        executor,
        RuntimeSpec::Async,
        spec_str,
        input_stream,
        "typed runtime outputs.collect()",
    )
    .await
}

async fn run_typed_semisync_runtime(
    executor: Rc<LocalExecutor<'static>>,
    spec_str: &str,
    input_stream: BTreeMap<VarName, Vec<Value>>,
) -> anyhow::Result<Vec<(usize, BTreeMap<VarName, Value>)>> {
    run_typed_runtime_with_spec(
        executor,
        RuntimeSpec::SemiSync,
        spec_str,
        input_stream,
        "typed semisync runtime outputs.collect()",
    )
    .await
}

async fn run_checked_runtime_with_spec(
    executor: Rc<LocalExecutor<'static>>,
    runtime: RuntimeSpec,
    spec_str: &str,
    input_stream: BTreeMap<VarName, Vec<Value>>,
    timeout_label: &'static str,
) -> anyhow::Result<Vec<(usize, BTreeMap<VarName, Value>)>> {
    let spec = (spec_str)
        .parse::<DsrvSpecification>()
        .expect("test DSRV specification should parse");
    let input_stream = map::input_stream(input_stream);
    let (output_writer, outputs) = channel_output(spec.output_vars().clone()).await;

    let monitor = GeneralRuntimeBuilder::new()
        .executor(executor.clone())
        .model(elaborate(spec))
        .input(input_stream)
        .output_writer(output_writer)
        .runtime(runtime)
        .semantics(Semantics::TypedUntimed)
        .build()
        .await
        .expect("general runtime builder should succeed");

    executor.spawn(monitor.run()).detach();
    with_timeout(outputs.enumerate().collect(), 5, timeout_label).await
}

// Alternatives that bind names to swapped positions of a tuple of literals
// run as the checker typed them: the alternative that matched decides each
// name's value, and the arm's expected type is that of every literal bound.
#[apply(async_test)]
async fn or_pattern_alternatives_bind_literals_at_the_type_the_arm_decides(
    executor: Rc<LocalExecutor<'static>>,
) -> anyhow::Result<()> {
    for (output, expected) in [
        ("Int", vec![Value::Int(10), Value::Int(100)]),
        ("Float", vec![Value::Float(10.0), Value::Float(100.0)]),
    ] {
        let (first, second) = if output == "Float" {
            ("10.0", "100.0")
        } else {
            ("10", "100")
        };
        let specification = format!(
            "use experimental::{{pattern_matching}}\n\
             in choice: Int\n\
             out y: {output}\n\
             y = match(Tuple(choice, {first}, {second})) {{ (0, a, b) | (1, b, a) -> a, _ -> 0, }}\n"
        );
        let input = BTreeMap::from([(VarName::new("choice"), vec![Value::Int(0), Value::Int(1)])]);
        for runtime in [RuntimeSpec::Async, RuntimeSpec::SemiSync] {
            let outputs = run_checked_runtime_with_spec(
                executor.clone(),
                runtime,
                &specification,
                input.clone(),
                "or-pattern outputs",
            )
            .await?;
            let values = outputs
                .into_iter()
                .map(|(_, row)| row[&VarName::new("y")].clone())
                .collect::<Vec<_>>();
            assert_eq!(values, expected, "{output} on {runtime:?}");
        }
    }
    Ok(())
}

#[apply(async_test)]
async fn list_callbacks_follow_the_current_function_stream(
    executor: Rc<LocalExecutor<'static>>,
) -> anyhow::Result<()> {
    let specification = r#"
in choose_first: Bool
out mapped: List<Int>
out filtered: List<Int>
out total: Int
mapped = List.map(
    if choose_first then (\x: Int -> x + 1) else (\x: Int -> x + 10),
    List(1)
)
filtered = List.filter(
    if choose_first then (\x: Int -> x > 0) else (\x: Int -> x < 0),
    List(1, -1)
)
total = List.fold(
    if choose_first then (\acc: Int, x: Int -> acc + x) else (\acc: Int, x: Int -> acc - x),
    0,
    List(1, 2)
)
"#;
    let input = BTreeMap::from([(
        VarName::new("choose_first"),
        vec![Value::Bool(true), Value::Bool(false), Value::Bool(true)],
    )]);

    for runtime in [RuntimeSpec::Async, RuntimeSpec::SemiSync] {
        let outputs = run_typed_runtime_with_spec(
            executor.clone(),
            runtime,
            specification,
            input.clone(),
            "changing list callback outputs",
        )
        .await?;
        let selected = outputs
            .into_iter()
            .map(|(_, row)| {
                (
                    row[&VarName::new("mapped")].clone(),
                    row[&VarName::new("filtered")].clone(),
                    row[&VarName::new("total")].clone(),
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(
            selected,
            vec![
                (
                    Value::List(vec![Value::Int(2)].into()),
                    Value::List(vec![Value::Int(1)].into()),
                    Value::Int(3),
                ),
                (
                    Value::List(vec![Value::Int(11)].into()),
                    Value::List(vec![Value::Int(-1)].into()),
                    Value::Int(-3),
                ),
                (
                    Value::List(vec![Value::Int(2)].into()),
                    Value::List(vec![Value::Int(1)].into()),
                    Value::Int(3),
                ),
            ],
            "{runtime:?}"
        );
    }
    Ok(())
}

#[apply(async_test)]
async fn list_callbacks_freeze_captures_for_each_collection_tick(
    executor: Rc<LocalExecutor<'static>>,
) -> anyhow::Result<()> {
    let specification = r#"
in tick: Int
in bias: Int
out nested: List<Int>
out lexical: List<Int>
nested = List.map(\x: Int -> (\v: Int -> v + bias)(x), List(tick, tick + 1))
lexical = (\b: Int -> List.map(\x: Int -> (\v: Int -> v + b)(x), List(tick, tick + 1)))(bias)
"#;
    let input = BTreeMap::from([
        (
            VarName::new("tick"),
            vec![Value::Int(1), Value::Int(2), Value::Int(3)],
        ),
        (
            VarName::new("bias"),
            vec![Value::Int(10), Value::Int(20), Value::Int(30)],
        ),
    ]);

    for runtime in [RuntimeSpec::Async, RuntimeSpec::SemiSync] {
        let outputs = run_typed_runtime_with_spec(
            executor.clone(),
            runtime,
            specification,
            input.clone(),
            "captured collection callback outputs",
        )
        .await?;
        let selected = outputs
            .into_iter()
            .map(|(_, row)| {
                (
                    row[&VarName::new("nested")].clone(),
                    row[&VarName::new("lexical")].clone(),
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(
            selected,
            vec![
                (
                    Value::List(vec![Value::Int(11), Value::Int(12)].into()),
                    Value::List(vec![Value::Int(11), Value::Int(12)].into()),
                ),
                (
                    Value::List(vec![Value::Int(22), Value::Int(23)].into()),
                    Value::List(vec![Value::Int(22), Value::Int(23)].into()),
                ),
                (
                    Value::List(vec![Value::Int(33), Value::Int(34)].into()),
                    Value::List(vec![Value::Int(33), Value::Int(34)].into()),
                ),
            ],
            "{runtime:?}"
        );
    }
    Ok(())
}

#[apply(async_test)]
async fn list_callbacks_advance_captures_when_the_list_is_absent(
    executor: Rc<LocalExecutor<'static>>,
) -> anyhow::Result<()> {
    let specification = r#"
in tick: Int
in bias: Int
aux original: List<Int> = List(tick)
aux delayed: List<Int> = original[1]
out captured: List<Int>
captured = List.map(\x: Int -> x + bias, delayed)
"#;
    let input = BTreeMap::from([
        (
            VarName::new("tick"),
            vec![Value::Int(1), Value::Int(2), Value::Int(3)],
        ),
        (
            VarName::new("bias"),
            vec![Value::Int(10), Value::Int(20), Value::Int(30)],
        ),
    ]);

    for runtime in [RuntimeSpec::Async, RuntimeSpec::SemiSync] {
        let outputs = run_typed_runtime_with_spec(
            executor.clone(),
            runtime,
            specification,
            input.clone(),
            "delayed collection callback outputs",
        )
        .await?;
        let selected = outputs
            .into_iter()
            .map(|(_, row)| row[&VarName::new("captured")].clone())
            .collect::<Vec<_>>();
        assert_eq!(
            selected,
            vec![
                Value::Deferred,
                Value::List(vec![Value::Int(21)].into()),
                Value::List(vec![Value::Int(32)].into()),
                Value::List(vec![Value::NoVal].into()),
            ],
            "{runtime:?}"
        );
    }
    Ok(())
}

fn expected_dsrv_future_window_outputs(size: usize) -> Vec<(usize, BTreeMap<VarName, Value>)> {
    (0..size)
        .map(|idx| {
            let value = if idx < 2 {
                Value::Deferred
            } else {
                let current_window_is_above_threshold =
                    (idx - 2..=idx).all(|window_idx| window_idx % 8 != 3);
                Value::Bool(current_window_is_above_threshold)
            };
            (idx, BTreeMap::from([(VarName::new("always_x"), value)]))
        })
        .collect()
}

#[apply(async_test)]
async fn test_checked_runtime_output_can_reference_aux_variable(
    executor: Rc<LocalExecutor<'static>>,
) -> anyhow::Result<()> {
    let spec = r#"
in x: Float
out always_x: Bool
aux above: Bool
above = x > 3.0
always_x = above && default(above[1], true) && default(above[2], true)
"#;
    let size = 16usize;
    let input = || {
        BTreeMap::from([(
            VarName::new("x"),
            (0..size)
                .map(|idx| Value::Float(if idx % 8 == 3 { 2.0 } else { 5.0 }))
                .collect::<Vec<_>>(),
        )])
    };
    let expected = (0..size)
        .map(|idx| {
            let value = (idx.saturating_sub(2)..=idx).all(|window_idx| window_idx % 8 != 3);
            (
                idx,
                BTreeMap::from([(VarName::new("always_x"), Value::Bool(value))]),
            )
        })
        .collect::<Vec<_>>();

    for runtime in [RuntimeSpec::Async, RuntimeSpec::SemiSync] {
        let outputs = run_checked_runtime_with_spec(
            executor.clone(),
            runtime,
            spec,
            input(),
            "checked aux output runtime outputs.collect()",
        )
        .await?;

        assert_eq!(
            outputs, expected,
            "unexpected aux-referencing output values for runtime {runtime:?}",
        );
    }

    Ok(())
}

#[apply(async_test)]
async fn test_checked_runtime_future_window_matches_benchmark(
    executor: Rc<LocalExecutor<'static>>,
) -> anyhow::Result<()> {
    let spec = r#"
in x: Float
out always_x: Bool
always_x = (x > 3.0) && (x[1] > 3.0) && (x[2] > 3.0)
"#;
    let size = 16;
    let input = || {
        BTreeMap::from([(
            VarName::new("x"),
            (0..size)
                .map(|idx| Value::Float(if idx % 8 == 3 { 2.0 } else { 5.0 }))
                .collect::<Vec<_>>(),
        )])
    };
    let expected = expected_dsrv_future_window_outputs(size);

    for runtime in [RuntimeSpec::Async, RuntimeSpec::SemiSync] {
        let outputs = run_checked_runtime_with_spec(
            executor.clone(),
            runtime,
            spec,
            input(),
            "checked future window benchmark outputs.collect()",
        )
        .await?;

        assert_eq!(
            outputs, expected,
            "unexpected future-window benchmark outputs for runtime {runtime:?}",
        );
    }

    Ok(())
}

/// Struct equality compares values field by field, extra fields of a
/// permissive struct type included, in every first-class runtime.
#[apply(async_test)]
async fn test_struct_equality_compares_whole_values_in_every_runtime(
    executor: Rc<LocalExecutor<'static>>,
) -> anyhow::Result<()> {
    let spec = "in a: Struct<x: Int, ...>\nin b: Struct<x: Int, ...>\nout same: Bool = a == b";
    let value = |x: i64, extra: i64| {
        Value::Map(ValueMap::from([
            ("x".into(), Value::Int(x)),
            ("extra".into(), Value::Int(extra)),
        ]))
    };
    let input = BTreeMap::from([
        ("a".into(), vec![value(1, 0), value(1, 0), value(1, 0)]),
        ("b".into(), vec![value(1, 0), value(2, 0), value(1, 9)]),
    ]);
    for runtime in [
        RuntimeSpec::Async,
        RuntimeSpec::SemiSync,
        RuntimeSpec::Dataflow(ExecutionPolicy::Buffered),
    ] {
        let outputs = run_typed_runtime_with_spec(
            executor.clone(),
            runtime,
            spec,
            input.clone(),
            "struct equality outputs.collect()",
        )
        .await?;
        let same: Vec<_> = outputs
            .into_iter()
            .map(|(_, row)| row[&VarName::new("same")].clone())
            .collect();
        assert_eq!(
            same,
            vec![Value::Bool(true), Value::Bool(false), Value::Bool(false)],
            "unexpected struct equality for runtime {runtime:?}",
        );
    }
    Ok(())
}

proptest::proptest! {
    #![proptest_config(proptest::prelude::ProptestConfig::with_cases(32))]

    /// An `Int` becomes a `Float` only by an explicit cast, which converts
    /// the value as it is when the cast runs: `x / y` truncates before it
    /// widens. An integer literal is flexible and is a `Float` where a
    /// `Float` is expected, including in one branch of an `if`.
    #[test]
    fn test_explicit_int_to_float_conversion_in_every_runtime(
        rows in proptest::collection::vec((-100i64..100, 1i64..100, small_float()), 1..12),
    ) {
        let spec = "\
in x: Int
in y: Int
in f: Float
out ratio: Float
out shifted: Float
out scaled: Float
ratio = if x > 0 then 0 else (x / y) as Float
shifted = (x as Float) + 0.5
scaled = f * 2";
        let input = BTreeMap::from([
            ("x".into(), rows.iter().map(|&(x, _, _)| Value::Int(x)).collect::<Vec<_>>()),
            ("y".into(), rows.iter().map(|&(_, y, _)| Value::Int(y)).collect::<Vec<_>>()),
            ("f".into(), rows.iter().map(|&(_, _, f)| Value::Float(f)).collect::<Vec<_>>()),
        ]);
        let expected: Vec<_> = rows
            .iter()
            .map(|&(x, y, f)| {
                let ratio = if x > 0 { 0.0 } else { (x / y) as f64 };
                (
                    Value::Float(ratio),
                    Value::Float(x as f64 + 0.5),
                    Value::Float(f * 2.0),
                )
            })
            .collect();
        for runtime in [
            RuntimeSpec::Async,
            RuntimeSpec::SemiSync,
            RuntimeSpec::Dataflow(ExecutionPolicy::Buffered),
        ] {
            let executor = Rc::new(LocalExecutor::new());
            let outputs = smol::block_on(executor.run(run_typed_runtime_with_spec(
                executor.clone(),
                runtime,
                spec,
                input.clone(),
                "explicit conversion outputs.collect()",
            )))
            .expect("conversion outputs are collected");
            let actual: Vec<_> = outputs
                .into_iter()
                .map(|(_, row)| {
                    (
                        row[&VarName::new("ratio")].clone(),
                        row[&VarName::new("shifted")].clone(),
                        row[&VarName::new("scaled")].clone(),
                    )
                })
                .collect();
            proptest::prop_assert_eq!(
                actual,
                expected.clone(),
                "unexpected conversion for runtime {:?}",
                runtime,
            );
        }
    }
}

/// Runs `x <op> y` for each comparison operator over `rows` in every runtime
/// and compares it with the `Ordering` the reference model gives each row.
fn check_comparison_operators(
    x_type: &str,
    y_type: &str,
    rows: &[(Value, Value, std::cmp::Ordering)],
) -> Result<(), proptest::test_runner::TestCaseError> {
    use std::cmp::Ordering::{Equal, Greater, Less};
    const OPERATORS: [(&str, fn(std::cmp::Ordering) -> bool); 6] = [
        ("==", |ordering| ordering == Equal),
        ("!=", |ordering| ordering != Equal),
        ("<", |ordering| ordering == Less),
        ("<=", |ordering| ordering != Greater),
        (">", |ordering| ordering == Greater),
        (">=", |ordering| ordering != Less),
    ];
    let input = BTreeMap::from([
        (
            "x".into(),
            rows.iter().map(|(x, _, _)| x.clone()).collect::<Vec<_>>(),
        ),
        (
            "y".into(),
            rows.iter().map(|(_, y, _)| y.clone()).collect::<Vec<_>>(),
        ),
    ]);
    for (symbol, holds) in OPERATORS {
        let spec =
            format!("in x: {x_type}\nin y: {y_type}\nout result: Bool\nresult = x {symbol} y");
        let expected: Vec<_> = rows
            .iter()
            .map(|&(_, _, ordering)| Value::Bool(holds(ordering)))
            .collect();
        for runtime in [
            RuntimeSpec::Async,
            RuntimeSpec::SemiSync,
            RuntimeSpec::Dataflow(ExecutionPolicy::Buffered),
        ] {
            let executor = Rc::new(LocalExecutor::new());
            let outputs = smol::block_on(executor.run(run_typed_runtime_with_spec(
                executor.clone(),
                runtime,
                &spec,
                input.clone(),
                "comparison outputs.collect()",
            )))
            .expect("comparison outputs are collected");
            let actual: Vec<_> = outputs
                .into_iter()
                .map(|(_, row)| row[&VarName::new("result")].clone())
                .collect();
            proptest::prop_assert_eq!(
                actual,
                expected.clone(),
                "unexpected `x {} y` on {} and {} for runtime {:?}",
                symbol,
                x_type,
                y_type,
                runtime,
            );
        }
    }
    Ok(())
}

/// Floats in halves from -3.0 to 3.0, so equal operands are common.
fn small_float() -> impl proptest::strategy::Strategy<Value = f64> {
    (-6i64..7).prop_map(|half| half as f64 / 2.0)
}

proptest::proptest! {
    #![proptest_config(proptest::prelude::ProptestConfig::with_cases(32))]

    /// Every comparison operator agrees with Rust's on each operand type, so
    /// no operator is missing from a runtime's typed evaluation. The small
    /// ranges make equal operands common, where `==` and `!=` differ.
    #[test]
    fn test_int_comparison_operators_in_every_runtime(
        rows in proptest::collection::vec((-3i64..4, -3i64..4), 1..12),
    ) {
        let rows: Vec<_> = rows
            .into_iter()
            .map(|(x, y)| (Value::Int(x), Value::Int(y), x.cmp(&y)))
            .collect();
        check_comparison_operators("Int", "Int", &rows)?;
    }

    #[test]
    fn test_float_comparison_operators_in_every_runtime(
        rows in proptest::collection::vec((small_float(), small_float()), 1..12),
    ) {
        let rows: Vec<_> = rows
            .into_iter()
            .map(|(x, y)| (Value::Float(x), Value::Float(y), x.total_cmp(&y)))
            .collect();
        check_comparison_operators("Float", "Float", &rows)?;
    }

    #[test]
    fn test_bool_comparison_operators_in_every_runtime(
        rows in proptest::collection::vec((proptest::bool::ANY, proptest::bool::ANY), 1..12),
    ) {
        let rows: Vec<_> = rows
            .into_iter()
            .map(|(x, y)| (Value::Bool(x), Value::Bool(y), x.cmp(&y)))
            .collect();
        check_comparison_operators("Bool", "Bool", &rows)?;
    }

    #[test]
    fn test_string_comparison_operators_in_every_runtime(
        rows in proptest::collection::vec(("[a-c]{0,2}", "[a-c]{0,2}"), 1..12),
    ) {
        let rows: Vec<_> = rows
            .into_iter()
            .map(|(x, y)| {
                let ordering = x.cmp(&y);
                (Value::Str(x.into()), Value::Str(y.into()), ordering)
            })
            .collect();
        check_comparison_operators("Str", "Str", &rows)?;
    }
}

/// There is no implicit conversion between `Int` and `Float` values: mixing
/// them is a type error under both checking policies, whatever the operator,
/// and the message points at the cast. (An integer literal is the exception,
/// as it takes the type its context expects.)
#[test]
fn test_mixed_int_and_float_operands_need_an_explicit_cast() {
    let symbols = [
        "+", "-", "*", "/", "%", "**", "==", "!=", "<", "<=", ">", ">=",
    ];
    for symbol in symbols {
        for (x_type, y_type) in [("Int", "Float"), ("Float", "Int")] {
            let spec = format!("in x: {x_type}\nin y: {y_type}\nout result\nresult = x {symbol} y");
            for _ in [()] {
                let parsed = spec.parse::<DsrvSpecification>().expect("spec parses");
                let (checked, _warnings) = parsed.check().into_parts();
                let errors = checked
                    .err()
                    .unwrap_or_else(|| panic!("`x {symbol} y` on {x_type} and {y_type} checked"));
                assert!(
                    format!("{errors:?}").contains("as Float"),
                    "`x {symbol} y` on {x_type} and {y_type} should point at the cast: {errors:?}"
                );
            }
        }
    }
}

/// An integer literal takes the type its context expects, in either operand
/// position and in one branch of an `if`, but a variable never does.
#[test]
fn test_integer_literals_take_the_type_their_context_expects() {
    for spec in [
        "in f: Float\nout z: Float\nz = f * 2",
        "in f: Float\nout z: Float\nz = 2 * f",
        "in f: Float\nout z: Float\nz = -2 + f",
        "in f: Float\nin c: Bool\nout z: Float\nz = if c then 0 else f",
        "in f: Float\nin c: Bool\nout z: Float\nz = if c then f else 0",
        "in f: Float\nout z: Float\nz = default(f[1], 0)",
        "in f: Float\nout b: Bool\nb = f < 1",
        "out z: Float\nz = 4 ** 0.5",
    ] {
        let parsed = spec.parse::<DsrvSpecification>().expect("spec parses");
        assert!(type_check(parsed).is_ok(), "{spec} should check");
    }
    for spec in [
        "in n: Int\nout z: Float\nz = n * 2",
        "in n: Int\nin f: Float\nout z: Float\nz = n + f",
        "in n: Int\nout z: Float\nz = (n + 1) * 2.5",
    ] {
        let parsed = spec.parse::<DsrvSpecification>().expect("spec parses");
        assert!(type_check(parsed).is_err(), "{spec} should not check");
    }
}

/// An integer literal that a `Float` cannot hold exactly is an error where it
/// is used as a `Float`, not a silently rounded value.
#[test]
fn test_integer_literal_too_large_for_a_float_is_rejected() {
    let exact = "in f: Float\nout z: Float\nz = f * 9007199254740992";
    assert!(type_check(exact.parse().expect("spec parses")).is_ok());
    // The largest `Int` rounds up to 2^63, which no `Int` is.
    for literal in ["9007199254740993", "9223372036854775807"] {
        let rounded = format!("in f: Float\nout z: Float\nz = f * {literal}");
        let errors = type_check(rounded.parse().expect("spec parses"))
            .err()
            .expect("an integer literal a Float cannot hold exactly is rejected");
        assert!(
            format!("{errors:?}").contains("cannot be represented exactly"),
            "{errors:?}"
        );
    }
}

/// Integer literals adopt `Float` through `+`, `-`, `*`, unary minus, `abs` and
/// `if`, so a `Float` operand can meet arithmetic on literals, but not through
/// division, which stays integer division.
#[test]
fn test_literal_arithmetic_adopts_float_in_every_runtime() {
    let rows = [-2.5, 0.0, 1.5, 4.0];
    let cases: [(&str, fn(f64) -> f64); 5] = [
        ("x + 2 * 3", |x| x + 6.0),
        ("x + (2 + 3)", |x| x + 5.0),
        ("x + abs(-1)", |x| x + 1.0),
        ("x * -2", |x| x * -2.0),
        ("if x > 0 then x else (if x < -1 then 1 else 2)", |x| {
            if x > 0.0 {
                x
            } else if x < -1.0 {
                1.0
            } else {
                2.0
            }
        }),
    ];
    let input = BTreeMap::from([(
        "x".into(),
        rows.iter().map(|&x| Value::Float(x)).collect::<Vec<_>>(),
    )]);
    for (expression, model) in cases {
        let spec = format!("in x: Float\nout z: Float\nz = {expression}");
        let parsed = spec.parse::<DsrvSpecification>().expect("spec parses");
        if let Err(errors) = type_check(parsed) {
            panic!("{spec} should check: {errors:?}");
        }
        for runtime in [
            RuntimeSpec::Async,
            RuntimeSpec::SemiSync,
            RuntimeSpec::Dataflow(ExecutionPolicy::Buffered),
        ] {
            let executor = Rc::new(LocalExecutor::new());
            let outputs = smol::block_on(executor.run(run_typed_runtime_with_spec(
                executor.clone(),
                runtime,
                &spec,
                input.clone(),
                "literal arithmetic outputs.collect()",
            )))
            .expect("outputs are collected");
            let actual: Vec<_> = outputs
                .into_iter()
                .map(|(_, row)| row[&VarName::new("z")].clone())
                .collect();
            let expected: Vec<_> = rows.iter().map(|&x| Value::Float(model(x))).collect();
            assert_eq!(actual, expected, "`{expression}` in runtime {runtime:?}");
        }
    }
}

/// An `if` between integer literals is flexible too, including when nothing
/// expects a type of it.
#[test]
fn test_nested_literal_if_uses_an_immediate_float_context() {
    let body = "if x > 0 then x else (if x < -1 then 1 else 2)";
    let spec = format!("in x: Float\naux selected: Float = {body}\nout b: Bool = selected < 0.5");
    assert!(type_check(spec.parse().expect("spec parses")).is_ok());
    let unresolved = format!("in x: Float\nout b: Bool = ({body}) < 0.5");
    assert!(type_check(unresolved.parse().expect("spec parses")).is_err());
}

/// A literal compared with a value it cannot become is reported by the
/// operator, not by a second check of the literal.
#[test]
fn test_literal_compared_with_another_type_reports_the_operator() {
    let spec = "out b: Bool\nb = 1 == \"a\"";
    let errors = type_check(spec.parse().expect("spec parses"))
        .err()
        .expect("comparing an Int literal with a Str is rejected");
    assert!(format!("{errors:?}").contains("operator"), "{errors:?}");
}

/// Division of integer literals is integer division, so it never adopts
/// `Float`, and arithmetic on an `Int` variable does not either. Remainder
/// and power of literals mean the same value either way, so they do.
#[test]
fn test_integer_division_of_literals_does_not_adopt_float() {
    for spec in [
        "in x: Float\nout z: Float\nz = x + 7 % 2",
        "in x: Float\nout z: Float\nz = x + 2 ** 3",
    ] {
        let parsed = spec.parse::<DsrvSpecification>().expect("spec parses");
        if let Err(errors) = type_check(parsed) {
            panic!("{spec} should check: {errors:?}");
        }
    }
    for spec in [
        "in x: Float\nout z: Float\nz = x + 7 / 2",
        "in x: Float\nin n: Int\nout z: Float\nz = x + (n + 1)",
        "in x: Float\nout b: Bool\nb = x < 7 / 2",
    ] {
        let parsed = spec.parse::<DsrvSpecification>().expect("spec parses");
        let errors = type_check(parsed)
            .err()
            .unwrap_or_else(|| panic!("{spec} should not check"));
        assert!(
            format!("{errors:?}").contains("as Float"),
            "{spec} should point at the cast: {errors:?}"
        );
    }
}

/// The values of `output` when the checked specification `spec` runs on
/// `input`, in each runtime. The output must depend on an input.
fn outputs_in_every_runtime(
    spec: &str,
    input: &BTreeMap<VarName, Vec<Value>>,
    output: &str,
) -> Vec<(RuntimeSpec, Vec<Value>)> {
    [
        RuntimeSpec::Async,
        RuntimeSpec::SemiSync,
        RuntimeSpec::Dataflow(ExecutionPolicy::Buffered),
    ]
    .into_iter()
    .map(|runtime| {
        let executor = Rc::new(LocalExecutor::new());
        let rows = smol::block_on(executor.run(run_typed_runtime_with_spec(
            executor.clone(),
            runtime,
            spec,
            input.clone(),
            "type variable outputs.collect()",
        )))
        .expect("outputs are collected");
        let values = rows
            .into_iter()
            .map(|(_, row)| row[&VarName::new(output)].clone())
            .collect();
        (runtime, values)
    })
    .collect()
}

fn floats(values: &[f64]) -> Value {
    Value::List(values.iter().map(|&x| Value::Float(x)).collect())
}

/// An integer literal is an `Int` or a `Float`, decided by whatever it
/// meets: a `Float` in a list it is compared with, appended to, or taken
/// from, the parameter of a function it is passed to, or the result of a
/// generic `def` it is an argument of.
#[test]
fn test_integer_literals_meet_a_float_through_lists_lambdas_and_generic_calls() {
    let rows = [1.5, -2.0];
    let generic = "use experimental::{functions, generics}\n\
                   def first<T>(xs: List<T>) -> T = List.head(xs)\n";
    let cases: [(&str, &str, fn(f64) -> Value); 5] = [
        ("", "out z: Bool\nz = [x] == [1, 2]", |_| Value::Bool(false)),
        (
            "",
            "out z: Float\nz = x + (\\numbers: List<Float> -> List.head(numbers))(List(1, 2))",
            |x| Value::Float(x + 1.0),
        ),
        (
            "",
            "out z: List<Float>\nz = List.append(List(1, 2), x)",
            |x| floats(&[1.0, 2.0, x]),
        ),
        // The stream is appended to so that it depends on an input.
        (
            "",
            "out z: List<Float>\nz = List.append(List.map(\\a: Float -> a * 2.0, List(1, 2)), x)",
            |x| floats(&[2.0, 4.0, x]),
        ),
        (generic, "out z: Float\nz = x + first(List(1, 2))", |x| {
            Value::Float(x + 1.0)
        }),
    ];
    let input = BTreeMap::from([(
        VarName::new("x"),
        rows.iter().map(|&x| Value::Float(x)).collect::<Vec<_>>(),
    )]);
    for (header, body, model) in cases {
        let spec = format!("{header}in x: Float\n{body}");
        let parsed = spec.parse::<DsrvSpecification>().expect("spec parses");
        if let Err(errors) = type_check(parsed) {
            panic!("{spec} should check: {errors:?}");
        }
        let expected: Vec<_> = rows.iter().map(|&x| model(x)).collect();
        for (runtime, actual) in outputs_in_every_runtime(&spec, &input, "z") {
            assert_eq!(actual, expected, "`{body}` in runtime {runtime:?}");
        }
    }
}

/// A lambda's parameters and an empty list's elements take their types from
/// immediate context. An unresolved interior still requests an annotation.
#[test]
fn test_context_types_callback_parameters_and_empty_list_elements() {
    for spec in ["out s: Int\ns = List.fold(\\acc: Int, a: Int -> acc + a, 0, List())"] {
        let parsed = spec.parse::<DsrvSpecification>().expect("spec parses");
        if let Err(errors) = type_check(parsed) {
            panic!("{spec} should check: {errors:?}");
        }
    }
    for source in [
        "out n: Int\nn = List.len(List())",
        "out n: Int\nn = List.fold(\\acc, a -> acc + a, 0, List())",
    ] {
        let errors = type_check(source.parse().unwrap())
            .expect_err("the result and accumulator do not constrain an unknown list element");
        assert!(
            format!("{errors:?}").to_lowercase().contains("annotat"),
            "{errors:?}"
        );
    }
}

/// `/` of two integer literals divides as `Int` whatever its context; the
/// exactness of a literal and the sign of an `Int` exponent are checked once
/// the literal's type is decided.
#[test]
fn test_literal_division_exactness_and_exponent_sign_once_decided() {
    let input = BTreeMap::from([(VarName::new("x"), vec![Value::Float(0.5)])]);
    let spec = "in x: Float\nout z: Int\nz = if x > 0.0 then 7 / 2 else 0";
    for (runtime, actual) in outputs_in_every_runtime(spec, &input, "z") {
        assert_eq!(actual, vec![Value::Int(3)], "{runtime:?}");
    }
    let inferred =
        type_check("out z\nz = 7 / 2".parse().expect("spec parses")).expect("7 / 2 checks");
    assert_eq!(
        inferred.type_annotations().get(&VarName::new("z")),
        Some(&StreamType::Int)
    );
    for (spec, message) in [
        ("out y: Float\ny = 7 / 2", "as Float"),
        (
            "in x: Float\nout z: Float\nz = x + 9007199254740993",
            "cannot be represented exactly",
        ),
        (
            "out z: Int\nz = 2 ** -1",
            "integer exponent must be non-negative",
        ),
    ] {
        let errors = type_check(spec.parse().expect("spec parses"))
            .err()
            .unwrap_or_else(|| panic!("{spec} should not check"));
        assert!(
            format!("{errors:?}").contains(message),
            "{spec}: {errors:?}"
        );
    }
    let spec = "out z: Float\nz = 2 ** -1";
    if let Err(errors) = type_check(spec.parse().expect("spec parses")) {
        panic!("{spec} should check: {errors:?}");
    }
}

/// A failed root reports its concrete inner error independently of another root.
#[test]
fn test_a_failing_root_keeps_its_concrete_inner_diagnostic() {
    for source in [
        "in x: Float\nout y\ny = List(x, if 1 then 1.0 else 2.0)\nout ok: Int = 1",
        "out a: List<Int> = List(if 1 then 1 else 2, 0)\nout ok: Int = 1",
    ] {
        let errors = type_check(source.parse().expect("spec parses"))
            .expect_err("the condition is not a Bool");
        assert_eq!(errors.len(), 1, "{errors:?}");
        assert!(
            format!("{errors:?}").contains("expected Bool"),
            "{errors:?}"
        );
    }
}

/// A lambda's parameter has the type it was given before its body is
/// checked, so the operators in the body are checked at that type.
#[test]
fn test_lambda_parameters_are_checked_at_the_types_they_take() {
    for (spec, message) in [
        (
            "in xs: List<Str>\nout ys: List<Str>\nys = List.map(\\a -> a + a, xs)",
            "cannot combine Str and Str",
        ),
        (
            "in xs: List<List<Int>>\nout ys: List<List<Int>>\nys = List.filter(\\a -> a < a, xs)",
            "cannot combine List<Int> and List<Int>",
        ),
    ] {
        let errors = type_check(spec.parse().expect("spec parses"))
            .err()
            .unwrap_or_else(|| panic!("{spec} should not check"));
        assert!(
            format!("{errors:?}").contains(message),
            "{spec}: {errors:?}"
        );
    }
}

/// A generic call whose arguments disagree about a type parameter is
/// rejected, and its failed unification binds nothing: the parameter is still
/// the integer literal's type when the error is reported, and a sibling
/// stream checked after it is unaffected.
#[test]
fn test_a_generic_call_whose_arguments_disagree_binds_nothing() {
    let header = "use experimental::{functions, generics}\ndef same<T>(a: T, b: T) -> T = a\n";
    for declaration in ["out y", "out y: Int"] {
        let spec = format!("{header}{declaration} = same(2, \"s\")\nout ok: Int = 1");
        let errors = type_check(spec.parse().expect("spec parses"))
            .expect_err("repeated generic parameters must agree");
        let text = format!("{errors:?}");
        assert!(text.contains("Int") && text.contains("Str"), "{text}");
    }
    let spec = format!("{header}out y = same(2, 3.5)");
    assert!(
        type_check(spec.parse().expect("spec parses")).is_err(),
        "earlier Int is concrete"
    );
}

/// The type a generic parameter takes from structs of which at least one is
/// open is their common fields, whichever order the arguments come in: each
/// call is accepted, what it gives can be read at those fields and no others.
#[test]
fn test_a_generic_parameter_requires_an_explicit_common_struct_type() {
    let header = "use experimental::{functions, generics}\n\
                  type B = Struct<a: Int, ...>\n\
                  def same<T>(x: T, y: T) -> T = x\n\
                  in closed: Struct<a: Int, b: Int>\n\
                  in wider: Struct<a: Int, c: Int, ...>\n";
    let closed = Value::Map(ValueMap::from([
        ("a".into(), Value::Int(1)),
        ("b".into(), Value::Int(2)),
    ]));
    let wider = Value::Map(ValueMap::from([
        ("a".into(), Value::Int(1)),
        ("c".into(), Value::Int(3)),
    ]));
    let inputs = [("closed", closed.clone()), ("wider", wider)];
    for expression in ["same(closed, wider)", "if true then closed else wider"] {
        let spec = format!("{header}out y: B = {expression}");
        for (runtime, result) in run_one_tick_everywhere(&spec, &inputs, "y") {
            assert_eq!(result, Ok(vec![closed.clone()]), "{runtime}: {spec}");
        }
        let unannotated = format!("{header}out y = {expression}");
        let errors = type_check(unannotated.parse().expect("spec parses"))
            .expect_err("different concrete shapes need a common target");
        assert!(!errors.is_empty(), "{unannotated}");
    }
}

/// What a generic parameter does not take common fields from stays refused:
/// two closed structs saying they have different fields, a struct beside
/// something else, and open structs whose common field disagrees.
#[test]
fn test_a_generic_parameter_keeps_refusing_what_is_not_open_structs() {
    let header = "use experimental::{functions, generics}\n\
                  def same<T>(x: T, y: T) -> T = x\n\
                  in one: Struct<a: Int>\n\
                  in two: Struct<a: Int, b: Int>\n\
                  in open: Struct<a: Int, ...>\n\
                  in text: Struct<a: Str, b: Int>\n\
                  in n: Int\n";
    for call in [
        "same(one, two)",
        "same(two, one)",
        "same(open, n)",
        "same(n, open)",
        "same(open, text)",
        "same(text, open)",
    ] {
        let source = format!("{header}out y\ny = {call}");
        assert!(
            type_check(source.parse().expect("spec parses")).is_err(),
            "`{call}` should be refused"
        );
    }
}

/// Runs `spec_str` under `semantics`, turning a panic or an error into `Err`
/// so that a matrix of programs can report every failure at once.
fn run_catching_panics(
    runtime: RuntimeSpec,
    semantics: Semantics,
    spec_str: &str,
    input: &BTreeMap<VarName, Vec<Value>>,
    output: &str,
) -> Result<Vec<Value>, String> {
    let spec = spec_str
        .parse::<DsrvSpecification>()
        .expect("matrix specification should parse");
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let executor = Rc::new(LocalExecutor::new());
        smol::block_on(executor.run(async {
            let (output_writer, outputs) = channel_output(spec.output_vars().clone()).await;
            let monitor = GeneralRuntimeBuilder::new()
                .executor(executor.clone())
                .model(
                    // Admitted programs may warn, for example of a redundant cast.
                    spec.clone()
                        .check_and_elaborate()
                        .into_parts()
                        .0
                        .map_err(|errors| format!("elaboration failed: {errors:?}"))?,
                )
                .input(map::input_stream(input.clone()))
                .output_writer(output_writer)
                .runtime(runtime)
                .semantics(semantics)
                .build()
                .await
                .map_err(|error| format!("build failed: {error}"))?;
            // Keep the handle: awaiting a task that panicked resumes the
            // panic here, where it is caught with its message, instead of
            // surfacing as an output stream that ends early.
            let task = executor.spawn(monitor.run());
            let rows = with_timeout(outputs.enumerate().collect(), 5, "matrix outputs.collect()")
                .await
                .map_err(|error| format!("collect failed: {error}"))?;
            let rows: Vec<(usize, BTreeMap<VarName, Value>)> = rows;
            task.await.map_err(|error| format!("run failed: {error}"))?;
            Ok::<_, String>(
                rows.into_iter()
                    .map(|(_, row)| row[&VarName::new(output)].clone())
                    .collect(),
            )
        }))
    }));
    match outcome {
        Ok(result) => result,
        Err(payload) => Err(format!(
            "panicked: {}",
            payload
                .downcast_ref::<String>()
                .map(String::as_str)
                .or_else(|| payload.downcast_ref::<&str>().copied())
                .unwrap_or("<non-string payload>")
        )),
    }
}

/// The three runtime backends that execute checked concrete specifications.
fn runtime_backends() -> [RuntimeSpec; 3] {
    [
        RuntimeSpec::Dataflow(ExecutionPolicy::Buffered),
        RuntimeSpec::SemiSync,
        RuntimeSpec::Async,
    ]
}

/// A run with every input given one value at tick 0, in each runtime and
/// checked runtime backend.
fn run_one_tick_everywhere(
    spec: &str,
    inputs: &[(&str, Value)],
    output: &str,
) -> Vec<(String, Result<Vec<Value>, String>)> {
    run_one_tick_everywhere_with(spec, inputs, output, |result| result)
}

/// [`run_one_tick_everywhere`], passing each run's result through `finish` as
/// soon as that run ends.
fn run_one_tick_everywhere_with(
    spec: &str,
    inputs: &[(&str, Value)],
    output: &str,
    finish: impl Fn(Result<Vec<Value>, String>) -> Result<Vec<Value>, String>,
) -> Vec<(String, Result<Vec<Value>, String>)> {
    let input: BTreeMap<VarName, Vec<Value>> = inputs
        .iter()
        .map(|(name, value)| (VarName::new(name), vec![value.clone()]))
        .collect();
    let runs: Vec<_> = runtime_backends()
        .into_iter()
        .map(|runtime| (runtime, Semantics::TypedUntimed))
        .collect();
    runs.into_iter()
        .map(|(runtime, semantics)| {
            (
                format!("{runtime:?} {semantics:?}"),
                finish(run_catching_panics(
                    runtime, semantics, spec, &input, output,
                )),
            )
        })
        .collect()
}

/// A fixed point goes where `self` is needed, so a `self` that needs less of a
/// fixed point than it gives runs on every runtime.
#[test]
fn test_a_fixed_point_flows_into_its_self_parameter_on_every_runtime() {
    let record = Value::Map(ValueMap::from([
        ("a".into(), Value::Int(1)),
        ("b".into(), Value::Int(2)),
    ]));
    for (spec, input) in [
        (
            "in x: Struct<a: Int, b: Int>\nout y: Int = \
             fix(\\self: (Struct<a: Int, b: Int> -> Int), s: Struct<a: Int, ...> -> s.a)(x)",
            record,
        ),
        (
            "in x: Int\nout y: Int = fix(\\self: (Int -> Int), n: Int -> n)(x)",
            Value::Int(1),
        ),
    ] {
        for (run, result) in run_one_tick_everywhere(spec, &[("x", input.clone())], "y") {
            assert_eq!(result, Ok(vec![Value::Int(1)]), "{run} on `{spec}`");
        }
    }
}

/// An eager `if` is strict in both branches, so an else-branch input that never
/// arrives keeps the result absent even on the ticks that select the defined
/// then-branch.
#[test]
fn test_an_eager_if_whose_unselected_input_never_arrives_is_absent_on_every_runtime() {
    let spec = "in x: Bool\nin y: Int\nin z: Int\nout w: Int\nw = if x then y else z";
    let input = BTreeMap::from([
        (
            VarName::new("x"),
            vec![Value::Bool(true), Value::Bool(false), Value::Bool(true)],
        ),
        (
            VarName::new("y"),
            vec![Value::Int(42), Value::NoVal, Value::NoVal],
        ),
        (VarName::new("z"), vec![Value::NoVal; 3]),
    ]);
    for runtime in runtime_backends() {
        for semantics in [Semantics::TypedUntimed, Semantics::Untimed] {
            assert_eq!(
                run_catching_panics(runtime, semantics, spec, &input, "w"),
                Ok(vec![Value::NoVal; 3]),
                "{runtime:?} {semantics:?}"
            );
        }
    }
}

fn assert_runtime_trace_everywhere(
    spec: &str,
    inputs: &[(&str, Vec<Value>)],
    output: &str,
    expected: &[Value],
) {
    let input = inputs
        .iter()
        .map(|(name, values)| (VarName::new(name), values.clone()))
        .collect::<BTreeMap<_, _>>();
    let mut failures = Vec::new();
    for runtime in runtime_backends() {
        for semantics in [Semantics::TypedUntimed, Semantics::Untimed] {
            let actual = run_catching_panics(runtime, semantics, spec, &input, output);
            if actual.as_deref() != Ok(expected) {
                failures.push(format!("{runtime:?}/{semantics:?}: {actual:?}"));
            }
        }
    }
    assert!(
        failures.is_empty(),
        "{spec}\ninputs: {input:?}\nexpected: {expected:?}\n{}",
        failures.join("\n")
    );
}

#[test]
fn test_an_eager_if_waits_for_both_branches_before_selecting_the_current_value() {
    use Value::{Bool, Int, NoVal};

    for (condition, expression) in [(true, "if c then a else b"), (false, "if c then b else a")] {
        let spec = format!("in c: Bool\nin a: Int\nin b: Int\nout w: Int = {expression}");
        assert_runtime_trace_everywhere(
            &spec,
            &[
                ("c", vec![Bool(condition), NoVal, NoVal, NoVal]),
                ("a", vec![Int(1), Int(2), Int(3), Int(4)]),
                ("b", vec![NoVal, NoVal, Int(9), NoVal]),
            ],
            "w",
            &[NoVal, NoVal, Int(3), Int(4)],
        );
    }
}

#[test]
fn test_an_eager_if_retains_each_operand_independently() {
    use Value::{Bool, Int, NoVal};

    assert_runtime_trace_everywhere(
        "in c: Bool\nin a: Int\nin b: Int\nout w: Int = if c then a else b",
        &[
            (
                "c",
                vec![NoVal, NoVal, Bool(true), NoVal, Bool(false), NoVal],
            ),
            ("a", vec![Int(10), NoVal, NoVal, Int(11), NoVal, NoVal]),
            ("b", vec![Int(20), Int(21), NoVal, NoVal, NoVal, Int(22)]),
        ],
        "w",
        &[NoVal, NoVal, Int(10), Int(11), Int(21), Int(22)],
    );
}

#[test]
fn test_an_eager_if_propagates_an_unselected_history_delay() {
    use Value::{Bool, Deferred, Int, NoVal};

    for (condition, expression) in [
        (true, "if c then a else delayed"),
        (false, "if c then delayed else a"),
    ] {
        let spec = format!(
            "in c: Bool\nin a: Int\nin b: Int\n\
             aux delayed: Int = b[1]\nout w: Int = {expression}"
        );
        assert_runtime_trace_everywhere(
            &spec,
            &[
                ("c", vec![Bool(condition), NoVal, Bool(!condition), NoVal]),
                ("a", vec![Int(10), Int(11), Int(12), NoVal]),
                ("b", vec![Int(20), Int(21), NoVal, Int(22)]),
            ],
            "w",
            &[Deferred, Int(11), Int(21), Int(21)],
        );
    }
}

#[test]
fn test_an_eager_if_retains_an_unselected_deferred_until_a_concrete_update() {
    use Value::{Bool, Deferred, Int, NoVal};

    for (condition, expression) in [(true, "if c then a else b"), (false, "if c then b else a")] {
        let spec = format!("in c: Bool\nin a: Int\nin b: Int\nout w: Int = {expression}");
        assert_runtime_trace_everywhere(
            &spec,
            &[
                ("c", vec![Bool(condition), NoVal, NoVal, NoVal, NoVal]),
                ("a", vec![Int(10), NoVal, Int(11), NoVal, NoVal]),
                ("b", vec![Int(20), Deferred, NoVal, Int(21), NoVal]),
            ],
            "w",
            &[Int(10), Deferred, Deferred, Int(11), Int(11)],
        );
    }
}

#[test]
fn test_an_eager_if_gives_missing_values_precedence_over_deferred_in_every_operand() {
    use Value::{Bool, Deferred, Int, NoVal};

    for (condition, then_value, else_value) in [
        (Deferred, NoVal, Int(20)),
        (Deferred, Int(10), NoVal),
        (NoVal, Deferred, Int(20)),
        (Bool(true), Deferred, NoVal),
        (NoVal, Int(10), Deferred),
        (Bool(false), NoVal, Deferred),
    ] {
        assert_runtime_trace_everywhere(
            "in c: Bool\nin a: Int\nin b: Int\nout w: Int = if c then a else b",
            &[
                ("c", vec![condition]),
                ("a", vec![then_value]),
                ("b", vec![else_value]),
            ],
            "w",
            &[NoVal],
        );
    }
}

#[test]
fn test_an_eager_if_uses_marker_consuming_operand_results() {
    use Value::{Bool, Int, NoVal};

    assert_runtime_trace_everywhere(
        "in c: Bool\nin a: Int\nin b: Int\naux delayed: Int = a[1]\n\
         out w: Int = if c then default(delayed, 42) else b",
        &[
            ("c", vec![Bool(true), NoVal, Bool(false), Bool(true)]),
            ("a", vec![NoVal, Int(5), NoVal, Int(7)]),
            ("b", vec![Int(9), NoVal, Int(8), NoVal]),
        ],
        "w",
        &[Int(42), Int(42), Int(8), Int(5)],
    );
}

#[test]
fn test_atemporal_boolean_operations_in_matches_propagate_initial_absence() {
    use Value::{Bool, NoVal};

    for (operator, expected) in [
        ("&&", [NoVal, Bool(false), Bool(false)]),
        ("||", [NoVal, Bool(true), Bool(true)]),
        ("=>", [NoVal, Bool(false), Bool(true)]),
    ] {
        for expression in [
            format!("match(a {operator} b) {{ true -> true, false -> false }}"),
            format!("match(a) {{ v if (v {operator} b) -> true, _ -> false }}"),
            format!("match(a) {{ _ -> (a {operator} b) }}"),
            format!("matches(a, v if (v {operator} b))"),
        ] {
            let spec = format!(
                "use experimental::pattern_matching\n\
                 in a: Bool\nin b: Bool\nout w: Bool = {expression}"
            );
            assert_runtime_trace_everywhere(
                &spec,
                &[
                    ("a", vec![Bool(false), Bool(true), Bool(false)]),
                    ("b", vec![NoVal, Bool(false), Bool(true)]),
                ],
                "w",
                &expected,
            );
        }
    }
}

/// As [`run_one_tick_everywhere`], where a panic is what stopped the run wherever
/// it happened.
fn run_one_tick_everywhere_with_panic_text(
    spec: &str,
    inputs: &[(&str, Value)],
    output: &str,
) -> Vec<(String, Result<Vec<Value>, String>)> {
    panic_capture::start();
    let runs = run_one_tick_everywhere_with(spec, inputs, output, |result| {
        match panic_capture::take().into_iter().next() {
            Some(text) => Err(format!("panicked: {text}")),
            None => result,
        }
    });
    panic_capture::stop();
    runs
}

/// The whole text of each error checking gives `spec`.
fn type_errors(spec: &str) -> Vec<String> {
    type_check(spec.parse().expect("spec parses"))
        .err()
        .unwrap_or_else(|| panic!("`{spec}` should not check"))
        .iter()
        .map(ToString::to_string)
        .collect()
}

/// A message says one thing about the program, where in it, in a sentence.
#[test]
fn test_type_error_messages_say_what_is_wrong_and_where() {
    // A hint follows the sentence it belongs to.
    assert_eq!(
        type_errors("in x: Int\nout y: Struct<a: Float>\ny = {a: x}"),
        [
            "field a has type Int, expected Float; convert the Int explicitly with `as Float` \
          at <string>:3:5 (bytes 38..44): `{a: x}`"
        ]
    );
    // An unannotated input is declared, and missing its annotation there.
    assert_eq!(
        type_errors("in v\nout y: Int\ny = v"),
        ["Variable v is missing a type annotation at <string>:1:1 (bytes 0..4): `in v`"]
    );
    let inferred = type_check(
        "in x: Int\nout z\nout w: Int\nz = x\nw = z"
            .parse()
            .unwrap(),
    )
    .expect("acyclic output inference");
    assert_eq!(
        inferred.type_annotation(&VarName::new("z")),
        Some(&StreamType::Int)
    );
    // Anything truly undeclared still is.
    assert_eq!(
        type_errors("out w: Int\nw = z"),
        ["undeclared variable z at <string>:2:5 (bytes 15..16): `z`"]
    );
    // A tuple has numbered fields.
    assert_eq!(
        type_errors("in p: (Int, Int)\nout y: Int\ny = p.foo"),
        ["tuple has no field foo at <string>:3:5 (bytes 32..37): `p.foo`"]
    );
    assert_eq!(
        type_errors("in p: (Int, Int)\nout y: Int\ny = p.2"),
        ["tuple index out of bounds at <string>:3:5 (bytes 32..35): `p.2`"]
    );
}

/// A constant has the type it has, so one of another type is refused where it is
/// used, whatever type is expected of it.
#[test]
fn test_a_constant_is_compared_with_what_is_expected_of_it() {
    let inputs = [("x", Value::Int(1))];
    for spec in [
        "use experimental::{constants}\nin x: Int\nconst xs: List<Int> = [1, 2]\n\
         out y: List<Str> = if x == 1 then xs else [\"\"]",
        "use experimental::{constants}\nin x: Int\nconst xs: List<Int> = [1, 2]\n\
         out y: List<Float> = if x == 1 then xs else [1.5]",
        "use experimental::{constants}\nin x: Int\nconst m: Map<Int> = Map(\"a\": 1)\n\
         out y: Int = if x == 1 then m else 1",
        "use experimental::{constants}\nin x: Int\nconst m: Map<Int> = Map(\"a\": 1)\n\
         out y: Map<Str> = if x == 1 then m else Map(\"b\": \"s\")",
    ] {
        for (run, result) in run_one_tick_everywhere_with_panic_text(spec, &inputs, "y") {
            let error = result.expect_err(&format!("{run} should refuse: {spec}"));
            assert!(error.contains("expected"), "{run}: {spec}: {error}");
        }
    }
}

/// What the result holds is still what a place holds it to: a literal takes the
/// type expected of the result, whatever form the operand has.
#[test]
fn test_a_hint_still_gives_a_literal_its_type_at_any_depth() {
    let spec = "in c: Bool\nout y: List<Float> = List.tail(if c then [1, 2] else [3, 4])";
    for (run, result) in
        run_one_tick_everywhere_with_panic_text(spec, &[("c", Value::Bool(true))], "y")
    {
        assert_eq!(
            result,
            Ok(vec![Value::List(vec![Value::Float(2.0)].into())]),
            "{run}"
        );
    }
}

/// A fold's annotated accumulator holds what it says: the initial value is checked
/// at it where the value is written, and the callback's result is compared with it.
#[test]
fn test_a_fold_accumulator_holds_what_its_annotation_says() {
    for expression in [
        "List.fold(\\a: Int, e: Int -> a + e, x, [1])",
        "List.fold(\\a: Int, e: Int -> a + e, x, [])",
    ] {
        let spec = format!("in x: Int\nout y: Int = {expression}");
        let expected = if expression.ends_with("[])") { 2 } else { 3 };
        for (runtime, result) in run_one_tick_everywhere(&spec, &[("x", Value::Int(2))], "y") {
            assert_eq!(result, Ok(vec![Value::Int(expected)]), "{runtime}: {spec}");
        }
    }
    for expression in [
        "List.fold(\\a: Int, e: Int -> a == e, x, [1])",
        "List.fold(\\a: Int, e: Int -> \"s\", x, [1])",
    ] {
        let spec = format!("in x: Int\nout y: Int = {expression}");
        let errors = type_check(spec.parse().unwrap())
            .expect_err("fold result must retain accumulator type");
        assert!(format!("{errors:?}").contains("Int"));
    }
}

/// An integer literal put into a concrete Float collection takes its context,
/// so a spec that can succeed does.
#[test]
fn test_a_literal_added_to_a_collection_takes_the_type_expected_of_the_result() {
    let floats = |values: &[f64]| {
        Value::List(
            values
                .iter()
                .map(|value| Value::Float(*value))
                .collect::<Vec<_>>()
                .into(),
        )
    };
    let map = |entries: Vec<(&str, f64)>| {
        Value::Map(ValueMap::from_iter(
            entries
                .into_iter()
                .map(|(key, value)| (key.into(), Value::Float(value))),
        ))
    };
    for (spec, input, expected) in [
        (
            "in xs: List<Float>\nout y: List<Float> = List.append(xs, 1)",
            floats(&[1.5]),
            floats(&[1.5, 1.0]),
        ),
        (
            "in xs: List<Float>\nout y: List<Float> = List.tail(List.append(xs, 1))",
            floats(&[1.5]),
            floats(&[1.0]),
        ),
        (
            "in xs: Map<Float>\nout y: Map<Float> = Map.insert(xs, \"b\", 1)",
            map(vec![("a", 1.5)]),
            map(vec![("a", 1.5), ("b", 1.0)]),
        ),
    ] {
        for (run, result) in run_one_tick_everywhere_with_panic_text(spec, &[("xs", input)], "y") {
            assert_eq!(result, Ok(vec![expected.clone()]), "{run}: {spec}");
        }
    }
    // Nested collection literals receive the known inner Float type.
    let spec = "in xs: List<List<Float>>\nout y: List<List<Float>> = List.append(xs, [1])";
    let input = Value::List(vec![floats(&[1.5])].into());
    let expected = Value::List(vec![floats(&[1.5]), floats(&[1.0])].into());
    for (run, result) in run_one_tick_everywhere_with_panic_text(spec, &[("xs", input)], "y") {
        assert_eq!(result, Ok(vec![expected.clone()]), "{run}");
    }
    // A collection that says what it holds keeps saying it.
    let spec = "in xs: List<Int>\nout y: List<Int> = List.append(xs, 1.5)";
    let input = Value::List(vec![Value::Int(1)].into());
    for (run, result) in run_one_tick_everywhere_with_panic_text(spec, &[("xs", input)], "y") {
        let error = result.expect_err(&format!("{run} should refuse"));
        assert!(error.contains("expected Int, got Float"), "{run}: {error}");
    }
}

/// The order of what merges does not change a value: a literal beside a `Float` is a
/// `Float` only where everything merged is a number.
#[test]
fn test_the_order_of_a_merge_does_not_change_its_values() {
    for (elements, expected) in [
        (
            "1, x, 2",
            vec![Value::Float(1.0), Value::Float(2.5), Value::Float(2.0)],
        ),
        (
            "2, x, 1",
            vec![Value::Float(2.0), Value::Float(2.5), Value::Float(1.0)],
        ),
    ] {
        let spec = format!("in x: Float\nout y: List<Float> = [{elements}]");
        for (runtime, result) in
            run_one_tick_everywhere_with_panic_text(&spec, &[("x", Value::Float(2.5))], "y")
        {
            assert_eq!(
                result,
                Ok(vec![Value::List(expected.clone().into())]),
                "{runtime}: {elements}"
            );
        }
    }
}

/// A merge of functions taking different open structs is a function of a struct
/// with the fields of both, so a stream of that type holds whichever was selected.
#[test]
fn test_a_merge_of_functions_runs_the_one_selected_on_every_runtime() {
    let spec = "in c: Bool\n\
                in x: Struct<a: Int, b: Int>\n\
                aux f1: (Struct<a: Int, ...> -> Int) = \\s: Struct<a: Int, ...> -> s.a\n\
                aux f2: (Struct<b: Int, ...> -> Int) = \\s: Struct<b: Int, ...> -> s.b\n\
                aux g: (Struct<a: Int, b: Int> -> Int) = if c then f1 else f2\n\
                out y: Int = g(x)";
    let record = Value::Map(ValueMap::from([
        ("a".into(), Value::Int(1)),
        ("b".into(), Value::Int(2)),
    ]));
    for (selected, expected) in [(true, 1), (false, 2)] {
        let inputs = [("c", Value::Bool(selected)), ("x", record.clone())];
        for (run, result) in run_one_tick_everywhere_with_panic_text(spec, &inputs, "y") {
            assert_eq!(
                result,
                Ok(vec![Value::Int(expected)]),
                "{run} at c = {selected}"
            );
        }
    }
}

/// Live waypoint data carries more about a pose than the example reads, which
/// does not stop it.
#[test]
fn test_the_waypoint_example_runs_on_poses_with_extra_fields() {
    let spec = include_str!("../examples/pal_human_waypoint_safety.dsrv");
    let pose = |x: f64, y: f64| {
        Value::Map(ValueMap::from([
            ("x".into(), Value::Float(x)),
            ("y".into(), Value::Float(y)),
            ("z".into(), Value::Float(0.5)),
        ]))
    };
    let inputs = [
        (
            "new_data",
            Value::Map(ValueMap::from([
                ("event".into(), Value::Str("human".into())),
                ("uid".into(), Value::Str("a".into())),
            ])),
        ),
        (
            "robot_1_waypoints",
            Value::Map(ValueMap::from([
                ("robot_id".into(), Value::Int(1)),
                (
                    "poses".into(),
                    Value::List(vec![pose(1.0, 2.0), pose(3.0, 11.0)].into()),
                ),
            ])),
        ),
    ];
    for (output, expected) in [
        ("first_waypoint_in_limits", true),
        ("all_waypoints_in_limits", false),
    ] {
        for (run, result) in run_one_tick_everywhere(spec, &inputs, output) {
            let values = result.unwrap_or_else(|error| panic!("{run}: {error}"));
            assert_eq!(
                values.first(),
                Some(&Value::Bool(expected)),
                "{run}: {output}"
            );
        }
    }
}

/// A checked run of `spec` on every runtime backend,
/// with every input given one value at tick 0.
fn run_one_tick_checked(
    spec: &str,
    inputs: &[(&str, Value)],
    output: &str,
) -> Vec<(String, Result<Vec<Value>, String>)> {
    let input: BTreeMap<VarName, Vec<Value>> = inputs
        .iter()
        .map(|(name, value)| (VarName::new(name), vec![value.clone()]))
        .collect();
    runtime_backends()
        .into_iter()
        .map(|runtime| {
            (
                format!("{runtime:?}"),
                run_catching_panics(runtime, Semantics::TypedUntimed, spec, &input, output),
            )
        })
        .collect()
}

/// A stream with no annotation whose expression can never succeed is refused
/// before it runs, as it is with an annotation, instead of being widened to
/// another type and failing on its first value.
#[test]
fn test_an_unannotated_stream_with_a_contradiction_is_refused_on_every_runtime() {
    let int = || Value::Int(1);
    let text = || Value::Str("s".into());
    for (spec, input, message) in [
        (
            "in x: Int\nout z\nz = !1\n",
            int(),
            "expected Bool, got Int",
        ),
        (
            "in x: Int\nout z\nz = !x\n",
            int(),
            "expected Bool, got Int",
        ),
        (
            "in x: Int\nout z\nz = if x then 1 else 2\n",
            int(),
            "expected Bool, got Int",
        ),
        (
            "in x: Str\nout z\nz = sin(x)\n",
            text(),
            "expected Float, got Str",
        ),
        (
            "in x: Str\nout z\nz = trunc(x)\n",
            text(),
            "expected Float, got Str",
        ),
        (
            "in x: Str\nout z\nz = List.get([1], x)\n",
            text(),
            "expected Int, got Str",
        ),
        (
            "in x: Str\nout z\nz = (\\n: Int -> n)(x)\n",
            text(),
            "expected Int, got Str",
        ),
        (
            "in x: Int\nout z\nout w: Int\nz = !1\nw = z + 1\n",
            int(),
            "expected Bool, got Int",
        ),
    ] {
        for (run, result) in run_one_tick_checked(spec, &[("x", input.clone())], "z") {
            let error = result.expect_err(&format!("{run} should refuse `{spec}`"));
            assert!(
                error.starts_with("elaboration failed: ") && error.contains(message),
                "{run} on `{spec}`: {error}"
            );
        }
    }
}

/// Dependency ordering infers acyclic outputs; recursive roots need annotations.
#[test]
fn test_acyclic_output_inference_and_annotated_recursion_run() {
    for (spec, expected) in [
        ("in x: Int\nout a\nout b\na = b + 1\nb = x * 2", 3),
        (
            "in x: Int\nout a: Int\nout b: Int\na = default(b[1], 0) + x\nb = a",
            1,
        ),
    ] {
        for (runtime, result) in run_one_tick_checked(spec, &[("x", Value::Int(1))], "a") {
            assert_eq!(result, Ok(vec![Value::Int(expected)]), "{runtime}: {spec}");
        }
    }
    for source in [
        "in x\nout y = x",
        "in x: Int\nout a\nout b\na = default(b[1], 0) + x\nb = a",
    ] {
        assert!(type_check(source.parse().unwrap()).is_err(), "{source}");
    }
}

/// A permissive struct holds the fields it was built with, so a literal's
/// extra fields are compared, tested for and output in every runtime.
#[test]
fn test_a_literal_at_a_permissive_struct_type_keeps_its_extra_fields() {
    let whole = |x: i64| {
        Value::Map(ValueMap::from([
            ("a".into(), Value::Int(x)),
            ("b".into(), Value::Int(x)),
        ]))
    };
    let declaration = "in x: Int\naux p: Struct<a: Int, ...>\np = {a: x, b: x}\n";
    for (output, expected) in [
        ("out t: Bool\nt = p == {a: x, b: x}", Value::Bool(true)),
        // The extra field makes `p` differ from a literal that lacks it.
        ("out t: Bool\nt = p != {a: x}", Value::Bool(true)),
        ("out t: Struct<a: Int, ...>\nt = {a: x, b: x}", whole(1)),
        (
            "out t: Struct<a: Int, ...>\nt = Struct(\"a\": x, \"b\": x)",
            whole(1),
        ),
        ("out t: Struct<a: Int, ...>\nt = p", whole(1)),
    ] {
        let spec = format!("{declaration}{output}\n");
        for (run, result) in run_one_tick_everywhere(&spec, &[("x", Value::Int(1))], "t") {
            assert_eq!(result, Ok(vec![expected.clone()]), "{run} on `{output}`");
        }
    }
}

/// Fields a struct type does not list are not readable, so `Map.has_key` of
/// one is refused as `Map.get` of it is, before any runtime starts; a listed
/// field is still found.
#[test]
fn test_has_key_of_a_field_a_struct_type_does_not_list_is_refused() {
    let value = Value::Map(ValueMap::from([
        ("a".into(), Value::Int(1)),
        ("b".into(), Value::Int(1)),
    ]));
    for struct_type in ["Struct<a: Int, ...>", "Struct<a: Int>"] {
        for (call, result_type) in [
            ("Map.get(p, \"b\")", "Int"),
            ("Map.has_key(p, \"b\")", "Bool"),
        ] {
            let spec = format!("in p: {struct_type}\nout t: {result_type}\nt = {call}\n");
            for (run, result) in run_one_tick_everywhere(&spec, &[("p", value.clone())], "t") {
                let error = result.expect_err(&format!("{run}: {call} at {struct_type}"));
                assert!(
                    error.contains("elaboration failed")
                        && error.contains("StructFieldAccess")
                        && error.contains("Struct has no field with this name"),
                    "{run}: {call} at {struct_type}: {error}"
                );
            }
        }
    }
    for (struct_type, value) in [
        ("Struct<a: Int, ...>", value),
        (
            "Struct<a: Int>",
            Value::Map(ValueMap::from([("a".into(), Value::Int(1))])),
        ),
    ] {
        let spec = format!("in p: {struct_type}\nout t: Bool\nt = Map.has_key(p, \"a\")\n");
        for (run, result) in run_one_tick_everywhere(&spec, &[("p", value.clone())], "t") {
            assert_eq!(result, Ok(vec![Value::Bool(true)]), "{run}: {struct_type}");
        }
    }
}

/// A closed struct type has exactly its own fields, so nothing changes there.
#[test]
fn test_a_literal_at_a_closed_struct_type_has_exactly_its_fields() {
    let spec = "in x: Int\nout t: Struct<a: Int, b: Int>\nt = {b: x, a: x}\n";
    let expected = Value::Map(ValueMap::from([
        ("a".into(), Value::Int(1)),
        ("b".into(), Value::Int(1)),
    ]));
    for (run, result) in run_one_tick_everywhere(spec, &[("x", Value::Int(1))], "t") {
        assert_eq!(result, Ok(vec![expected.clone()]), "{run}");
    }
}

/// An open struct is not a closed struct with more fields: the program is
/// refused before any runtime starts, rather than reading a missing field.
/// A closed struct is accepted at an open one, and runs as it is.
#[test]
fn test_an_open_struct_is_refused_at_a_closed_struct_needing_more_fields() {
    let open = Value::Map(ValueMap::from([("a".into(), Value::Int(1))]));
    let spec = "in s: Struct<a: Int, ...>\nout t: Struct<a: Int, b: Int>\nout z: Int\n\
                t = s\nz = t.b\n";
    for (run, result) in run_one_tick_everywhere(spec, &[("s", open.clone())], "z") {
        let error = result.expect_err(&format!("{run}: {{a: 1}} has no b"));
        assert!(
            error.contains("elaboration failed")
                && error.contains("expected Struct<a: Int, b: Int>, got Struct<a: Int, ...>"),
            "{run}: {error}"
        );
    }

    let closed = Value::Map(ValueMap::from([
        ("a".into(), Value::Int(1)),
        ("b".into(), Value::Int(2)),
    ]));
    let spec = "in s: Struct<a: Int, b: Int>\nout t: Struct<a: Int, ...>\nt = s\n";
    for (run, result) in run_one_tick_everywhere(spec, &[("s", closed.clone())], "t") {
        assert_eq!(result, Ok(vec![closed.clone()]), "{run}");
    }
}

/// Non-converting casts pass markers through on every runtime. Float/Str casts
/// and def-result ascriptions keep their existing operand retention.
#[test]
fn test_casts_and_ascriptions_match_dataflow_marker_semantics() {
    for (typ, first, last) in [
        ("Int", Value::Int(1), Value::Int(2)),
        ("Float", Value::Float(1.5), Value::Float(2.5)),
        ("Str", Value::Str("a".into()), Value::Str("b".into())),
        (
            "List<Int>",
            Value::List(vec![Value::Int(1)].into()),
            Value::List(vec![Value::Int(2)].into()),
        ),
    ] {
        let values = vec![
            Value::NoVal,
            first.clone(),
            Value::NoVal,
            Value::Deferred,
            Value::NoVal,
            last.clone(),
        ];
        let retained = vec![
            Value::NoVal,
            first.clone(),
            first,
            Value::Deferred,
            Value::Deferred,
            last,
        ];
        let input = BTreeMap::from([
            (VarName::new("x"), values.clone()),
            (
                VarName::new("clock"),
                (0..values.len())
                    .map(|tick| Value::Int(tick as i64))
                    .collect(),
            ),
        ]);
        for expression in [format!("x as {typ}"), "identity(x)".to_owned()] {
            let spec = format!(
                "use experimental::functions\nin x: {typ}\nin clock: Int\n\
                 def identity(v: {typ}) -> {typ} = v\n\
                 out tick: Int = clock\nout y: {typ} = {expression}"
            );
            for runtime in runtime_backends() {
                for semantics in [Semantics::Untimed, Semantics::TypedUntimed] {
                    let actual = run_catching_panics(runtime, semantics, &spec, &input, "y")
                        .unwrap_or_else(|error| {
                            panic!("{runtime:?} {semantics:?}: {spec}: {error}")
                        });
                    let expected =
                        if expression.starts_with("x as ") && !matches!(typ, "Float" | "Str") {
                            &values
                        } else {
                            &retained
                        };
                    assert_eq!(&actual, expected, "{runtime:?} {semantics:?}: {spec}");
                }
            }
        }
    }
}

/// An open struct cannot flow into a closed struct, even one listing the same
/// fields, since its value may have others: the closed value is built instead.
#[test]
fn test_an_open_struct_is_refused_at_a_closed_struct_listing_the_same_fields() {
    let value = Value::Map(ValueMap::from([
        ("a".into(), Value::Int(1)),
        ("b".into(), Value::Int(2)),
    ]));
    let spec = "in s: Struct<a: Int, ...>\nout t: Struct<a: Int>\nt = s\n";
    for (run, result) in run_one_tick_everywhere(spec, &[("s", value.clone())], "t") {
        let error = result.expect_err(&format!("{run}: an open struct at a closed one"));
        assert!(
            error.contains("elaboration failed")
                && error.contains("expected Struct<a: Int>, got Struct<a: Int, ...>"),
            "{run}: {error}"
        );
    }
    let spec = "in s: Struct<a: Int, ...>\nout t: Struct<a: Int>\nt = {a: s.a}\n";
    let built = Value::Map(ValueMap::from([("a".into(), Value::Int(1))]));
    for (run, result) in run_one_tick_everywhere(spec, &[("s", value.clone())], "t") {
        assert_eq!(result, Ok(vec![built.clone()]), "{run}");
    }
}

/// Merging an open struct with one that lists more fields keeps the fields
/// both list. The others may be absent, so reading one is refused before any
/// runtime starts, in either branch order; what the fields hold stays.
#[test]
fn test_merged_open_structs_use_the_explicit_common_target() {
    let declarations = "in c: Bool\nin s1: Struct<a: Int, b: Int, ...>\n\
                        in s2: Struct<a: Int, ...>\nin s3: Struct<a: Int, d: Int, ...>\n";
    let inputs = [
        ("c", Value::Bool(true)),
        (
            "s1",
            Value::Map(ValueMap::from([
                ("a".into(), Value::Int(1)),
                ("b".into(), Value::Int(2)),
            ])),
        ),
        (
            "s2",
            Value::Map(ValueMap::from([("a".into(), Value::Int(3))])),
        ),
        (
            "s3",
            Value::Map(ValueMap::from([
                ("a".into(), Value::Int(4)),
                ("d".into(), Value::Int(5)),
            ])),
        ),
    ];
    for branches in [
        "c then s1 else s2",
        "c then s2 else s1",
        "c then s1 else s3",
    ] {
        let spec = format!(
            "{declarations}aux common: Struct<a: Int, ...> = if {branches}\nout y: Int = common.b"
        );
        for (run, result) in run_one_tick_everywhere(&spec, &inputs, "y") {
            let error = result.expect_err(&format!("{run} on `{branches}`"));
            assert!(
                error.contains("elaboration failed")
                    && error.contains("Struct has no field with this name"),
                "{run} on `{branches}`: {error}"
            );
        }
    }
    let spec = format!(
        "{declarations}aux common: Struct<a: Int, ...> = if c then s1 else s3\nout y: Int = common.a"
    );
    for (run, result) in run_one_tick_everywhere(&spec, &inputs, "y") {
        assert_eq!(result, Ok(vec![Value::Int(1)]), "{run}");
    }
    // The value is the branch's, with its other fields carried along.
    let spec = format!("{declarations}out y: Struct<a: Int, ...>\ny = if c then s1 else s2");
    for (run, result) in run_one_tick_everywhere(&spec, &inputs, "y") {
        assert_eq!(result, Ok(vec![inputs[1].1.clone()]), "{run}");
    }
}

/// A pattern without `..` that leaves out a field of a closed struct would
/// fall through to the next arm for every value, so it is refused before any
/// runtime starts; `..` or naming every field keeps it valid.
#[test]
fn test_a_struct_pattern_omitting_fields_of_a_closed_struct_is_refused() {
    let both = Value::Map(ValueMap::from([
        ("a".into(), Value::Int(1)),
        ("b".into(), Value::Int(2)),
    ]));
    let spec = |ty: &str, arm: &str| {
        format!(
            "use experimental::pattern_matching\nin s: {ty}\nout y: Int\n\
             y = match(s) {{ {arm} -> v, _ -> -1, }}\n"
        )
    };
    let closed = "Struct<a: Int, b: Int>";
    for (run, result) in
        run_one_tick_everywhere(&spec(closed, "{ a: v }"), &[("s", both.clone())], "y")
    {
        let error = result.expect_err(&format!("{run}: {{ a: v }} omits b"));
        assert!(
            error.contains("elaboration failed")
                && error.contains("PatternTypeMismatch")
                && error.contains("leaves out `b` of Struct<a: Int, b: Int>"),
            "{run}: {error}"
        );
    }
    // An open struct type promises only the fields it lists, so without `..`
    // the pattern matches the values that have exactly those.
    let only_a = Value::Map(ValueMap::from([("a".into(), Value::Int(1))]));
    for (ty, arm, value, expected) in [
        (closed, "{ a: v, .. }", &both, 1),
        (closed, "{ a: v, b: _ }", &both, 1),
        ("Struct<a: Int, ...>", "{ a: v }", &only_a, 1),
        ("Struct<a: Int, ...>", "{ a: v }", &both, -1),
    ] {
        for (run, result) in run_one_tick_everywhere(&spec(ty, arm), &[("s", value.clone())], "y") {
            assert_eq!(
                result,
                Ok(vec![Value::Int(expected)]),
                "{run}: {arm} at {ty}"
            );
        }
    }
}

/// An input that is absent, deferred, of unknown type or a struct is not
/// checked when it arrives.
#[test]
fn test_markers_pass_the_typed_input_boundary() {
    let spec = "in x: Int\nin c: Int\nout y: Int = default(x, c)";
    for (inputs, expected) in [
        (vec![("c", Value::Int(7))], Value::NoVal),
        (
            vec![("x", Value::NoVal), ("c", Value::Int(7))],
            Value::NoVal,
        ),
        (
            vec![("x", Value::Deferred), ("c", Value::Int(7))],
            Value::Int(7),
        ),
    ] {
        for (runtime, result) in run_one_tick_everywhere(spec, &inputs, "y") {
            assert_eq!(result, Ok(vec![expected.clone()]), "{runtime}: {inputs:?}");
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum ScalarType {
    Int,
    Float,
    Bool,
    Str,
}

impl ScalarType {
    const ALL: [Self; 4] = [Self::Int, Self::Float, Self::Bool, Self::Str];

    fn name(self) -> &'static str {
        match self {
            Self::Int => "Int",
            Self::Float => "Float",
            Self::Bool => "Bool",
            Self::Str => "Str",
        }
    }

    /// Values for an operand. Only the leading operand may be zero or
    /// negative: the others are positive, so there is no division by zero and
    /// no negative exponent, which a well-typed program may still fail on at
    /// run time. A failure on these values is then an unsupported operation.
    fn values(self, leading: bool) -> proptest::strategy::BoxedStrategy<Value> {
        let floor: i64 = if leading { -6 } else { 1 };
        match self {
            Self::Int => (floor..=5).prop_map(Value::Int).boxed(),
            Self::Float => (floor..=6)
                .prop_map(|halves| Value::Float(halves as f64 / 2.0))
                .boxed(),
            Self::Bool => proptest::bool::ANY.prop_map(Value::Bool).boxed(),
            Self::Str => "[a-c]{0,2}"
                .prop_map(|text| Value::Str(text.into()))
                .boxed(),
        }
    }
}

/// A program over the operands `x`, `y`, ..., one `ScalarType` each, whose
/// output `result` is annotated with the type the checker inferred for it.
#[derive(Clone, Debug)]
struct Program {
    spec: String,
    operands: Vec<ScalarType>,
    output: StreamType,
}

const OPERAND_NAMES: [&str; 2] = ["x", "y"];

/// The programs `result = <expression>` over every assignment of types to
/// the first `arity` operands that the checker admits. The checker decides
/// what must run, and the type it infers for `result` what it must produce;
/// warnings do not make a program inadmissible.
fn admitted_programs(expressions: Vec<String>, arity: usize, minimum: usize) -> Vec<Program> {
    let assignments = (0..arity).fold(vec![vec![]], |prefixes, _| {
        prefixes
            .iter()
            .flat_map(|prefix: &Vec<ScalarType>| {
                ScalarType::ALL.map(|operand| [prefix.as_slice(), &[operand]].concat())
            })
            .collect()
    });
    let mut admitted = Vec::new();
    for expression in &expressions {
        for operands in &assignments {
            let inputs: String = operands
                .iter()
                .zip(OPERAND_NAMES)
                .map(|(operand, name)| format!("in {name}: {}\n", operand.name()))
                .collect();
            let spec = |output: &str| format!("{inputs}out result{output}\nresult = {expression}");
            let parse = |spec: &str| {
                spec.parse::<DsrvSpecification>()
                    .unwrap_or_else(|error| panic!("matrix spec {spec:?} parses: {error:?}"))
            };
            // Infer once, then recheck the exported concrete annotation as a user would write it.
            let Ok(inferred) = parse(&spec("")).check().into_parts().0 else {
                continue;
            };
            let Some(output) = inferred.type_annotation(&VarName::new("result")).cloned() else {
                continue;
            };
            let spec = spec(&format!(": {output}"));
            if parse(&spec).check().into_parts().0.is_ok() {
                admitted.push(Program {
                    spec,
                    operands: operands.clone(),
                    output,
                });
            }
        }
    }
    assert!(
        admitted.len() >= minimum,
        "expected the checker to admit at least {minimum} programs, found {}",
        admitted.len()
    );
    admitted
}

/// An admitted program, its output type, and several ticks of input for its
/// operands.
fn admitted_runs(
    programs: Vec<Program>,
) -> impl Strategy<Value = (String, StreamType, BTreeMap<VarName, Vec<Value>>)> {
    const TICKS: usize = 5;
    proptest::sample::select(programs).prop_flat_map(|program| {
        let columns: Vec<_> = (program.operands.iter().enumerate())
            .map(|(index, operand)| proptest::collection::vec(operand.values(index == 0), TICKS))
            .collect();
        columns.prop_map(move |columns| {
            let input = (OPERAND_NAMES.into_iter().zip(columns))
                .map(|(name, column)| (VarName::new(name), column))
                .collect();
            (program.spec.clone(), program.output.clone(), input)
        })
    })
}

/// Checks that `spec` runs on `input` in every configuration: it builds,
/// runs without panicking or failing, and yields one value of the `output`
/// type per tick. Reports every configuration that does not.
fn assert_runs_in_every_configuration(
    spec: &str,
    output: &StreamType,
    input: BTreeMap<VarName, Vec<Value>>,
) -> Result<(), proptest::test_runner::TestCaseError> {
    let ticks = input.values().next().map_or(0, Vec::len);
    let configurations = [
        (RuntimeSpec::Async, Semantics::TypedUntimed),
        (RuntimeSpec::SemiSync, Semantics::TypedUntimed),
        (
            RuntimeSpec::Dataflow(ExecutionPolicy::Buffered),
            Semantics::TypedUntimed,
        ),
        (RuntimeSpec::Async, Semantics::Untimed),
        (RuntimeSpec::SemiSync, Semantics::Untimed),
    ];
    let failures: Vec<_> = configurations
        .into_iter()
        .filter_map(|(runtime, semantics)| {
            let problem = match run_catching_panics(runtime, semantics, spec, &input, "result") {
                Err(error) => error,
                Ok(rows) if rows.len() != ticks => {
                    format!("{} outputs for {ticks} inputs", rows.len())
                }
                Ok(rows) => match rows.iter().find_map(|value| {
                    check_value_stream_type(output, value)
                        .err()
                        .map(|e| (value, e))
                }) {
                    Some((value, error)) => {
                        format!("output {value:?} does not conform to {output}: {error}")
                    }
                    None => return None,
                },
            };
            Some(format!("{runtime:?} with {semantics:?}: {problem}"))
        })
        .collect();
    proptest::prop_assert!(
        failures.is_empty(),
        "the checker admits\n{spec}\nbut it does not run:\n{}",
        failures.join("\n")
    );
    Ok(())
}

fn binary_expressions() -> Vec<String> {
    use trustworthiness_checker::core::BinaryOperator::{self, *};
    // Adding an operator without a symbol here should fail to compile.
    let _exhaustive = |operator: BinaryOperator| match operator {
        Add | Subtract | Multiply | Divide | Modulo | Power | Or | And | Implication
        | Concatenate | Equal | NotEqual | Less | LessEqual | Greater | GreaterEqual => (),
    };
    [
        "+", "-", "*", "/", "%", "**", "||", "&&", "=>", "++", "==", "!=", "<", "<=", ">", ">=",
    ]
    .map(|symbol| format!("x {symbol} y"))
    .to_vec()
}

fn unary_expressions() -> Vec<String> {
    use trustworthiness_checker::core::UnaryOperator::{self, *};
    // Adding an operator without an expression here should fail to compile.
    let _exhaustive = |operator: UnaryOperator| match operator {
        Not | Negate | Sin | Cos | Tan | Absolute | Truncate | Floor | Ceiling | Round
        | CastFloat | CastStr => (),
    };
    [
        "!x",
        "-x",
        "sin(x)",
        "cos(x)",
        "tan(x)",
        "abs(x)",
        "trunc(x)",
        "floor(x)",
        "ceil(x)",
        "round(x)",
        "x as Float",
        "x as Str",
    ]
    .map(String::from)
    .to_vec()
}

proptest::proptest! {
    #![proptest_config(proptest::prelude::ProptestConfig::with_cases(512))]

    /// A binary operator on operand types the type checker admits runs in
    /// every runtime. No reference semantics is involved.
    #[test]
    fn test_checker_admitted_binary_operators_run_in_every_runtime(
        (spec, output, input) in admitted_runs(admitted_programs(binary_expressions(), 2, 30)),
    ) {
        assert_runs_in_every_configuration(&spec, &output, input)?;
    }
}

proptest::proptest! {
    #![proptest_config(proptest::prelude::ProptestConfig::with_cases(256))]

    /// A unary operator, built-in function or cast on an operand type the
    /// type checker admits runs in every runtime.
    #[test]
    fn test_checker_admitted_unary_operators_run_in_every_runtime(
        (spec, output, input) in admitted_runs(admitted_programs(unary_expressions(), 1, 12)),
    ) {
        assert_runs_in_every_configuration(&spec, &output, input)?;
    }
}

/// Two operands merged into one stream: with the same type the merge keeps it,
/// differing concrete types need a common explicit target.
fn merge_expressions() -> Vec<String> {
    ["default(x, y)", "[x, y]", "if true then x else y"]
        .map(String::from)
        .to_vec()
}

proptest::proptest! {
    #![proptest_config(proptest::prelude::ProptestConfig::with_cases(256))]

    /// A merge of operands of any two types the type checker admits runs in
    /// every runtime, and yields values of the type it inferred for it.
    #[test]
    fn test_checker_admitted_merges_run_in_every_runtime(
        (spec, output, input) in admitted_runs(admitted_programs(merge_expressions(), 2, ScalarType::ALL.len() * 3)),
    ) {
        assert_runs_in_every_configuration(&spec, &output, input)?;
    }
}

#[apply(async_test)]
async fn test_checked_runtime_infers_unannotated_output(
    executor: Rc<LocalExecutor<'static>>,
) -> anyhow::Result<()> {
    // A concrete input determines the unannotated output's Int type.
    let spec = "in x: Int\nout z\nz = x + 1";

    for runtime in [RuntimeSpec::Async, RuntimeSpec::SemiSync] {
        let outputs = run_checked_runtime_with_spec(
            executor.clone(),
            runtime,
            spec,
            BTreeMap::from([("x".into(), vec![0.into(), 1.into(), 2.into()])]),
            "checked runtime outputs.collect()",
        )
        .await?;

        assert_eq!(
            outputs,
            vec![
                (0, BTreeMap::from([("z".into(), Value::Int(1))])),
                (1, BTreeMap::from([("z".into(), Value::Int(2))])),
                (2, BTreeMap::from([("z".into(), Value::Int(3))])),
            ],
            "unexpected checked outputs for runtime {runtime:?}",
        );
    }
    Ok(())
}

#[apply(async_test)]
async fn test_checked_runtime_respects_explicit_annotations(
    executor: Rc<LocalExecutor<'static>>,
) -> anyhow::Result<()> {
    // Concrete output annotations are checked before the runtime starts.
    let outputs = run_checked_runtime_with_spec(
        executor.clone(),
        RuntimeSpec::Async,
        spec_simple_add_monitor_typed(),
        BTreeMap::from([
            ("x".into(), vec![0.into(), 1.into(), 2.into()]),
            ("y".into(), vec![3.into(), 4.into(), 5.into()]),
        ]),
        "checked annotated outputs.collect()",
    )
    .await?;

    assert_eq!(
        outputs,
        vec![
            (0, BTreeMap::from([("z".into(), Value::Int(3))])),
            (1, BTreeMap::from([("z".into(), Value::Int(5))])),
            (2, BTreeMap::from([("z".into(), Value::Int(7))])),
        ]
    );
    Ok(())
}

#[test]
fn test_type_check_rejects_annotated_mismatch() {
    // A concrete static mismatch is a checking error.
    let spec = ("out gbz: Bool\ngbz = 1 + 1")
        .parse::<DsrvSpecification>()
        .expect("test DSRV specification should parse");
    assert!(type_check(spec).is_err());
}

#[apply(async_test)]
async fn test_checked_runtime_inference_chain_out_of_order(
    executor: Rc<LocalExecutor<'static>>,
) -> anyhow::Result<()> {
    // `gzb` is declared (and therefore visited) before `gza`, but depends on
    // it; dependency ordering resolves the concrete acyclic chain.
    let spec = "in gx: Int\nout gzb\nout gza\ngzb = gza + 1\ngza = gx + 1";
    let outputs = run_checked_runtime_with_spec(
        executor.clone(),
        RuntimeSpec::Async,
        spec,
        BTreeMap::from([("gx".into(), vec![0.into(), 1.into(), 2.into()])]),
        "checked chain outputs.collect()",
    )
    .await?;

    assert_eq!(
        outputs,
        vec![
            (
                0,
                BTreeMap::from([("gza".into(), Value::Int(1)), ("gzb".into(), Value::Int(2)),])
            ),
            (
                1,
                BTreeMap::from([("gza".into(), Value::Int(2)), ("gzb".into(), Value::Int(3)),])
            ),
            (
                2,
                BTreeMap::from([("gza".into(), Value::Int(3)), ("gzb".into(), Value::Int(4)),])
            ),
        ]
    );
    Ok(())
}

#[apply(async_test)]
async fn test_checked_runtime_if_expression_inference(
    executor: Rc<LocalExecutor<'static>>,
) -> anyhow::Result<()> {
    // The unannotated output is inferred as Int from both branches of the
    // conditional expression.
    let spec = "in gc: Bool\nout gz\ngz = if gc then 1 else 2";
    let outputs = run_checked_runtime_with_spec(
        executor.clone(),
        RuntimeSpec::Async,
        spec,
        BTreeMap::from([("gc".into(), vec![true.into(), false.into()])]),
        "checked if inference outputs.collect()",
    )
    .await?;

    assert_eq!(
        outputs,
        vec![
            (0, BTreeMap::from([("gz".into(), Value::Int(1))])),
            (1, BTreeMap::from([("gz".into(), Value::Int(2))])),
        ]
    );
    Ok(())
}

#[apply(async_test)]
async fn test_typed_semisync_runtime_simple_add(
    executor: Rc<LocalExecutor<'static>>,
) -> anyhow::Result<()> {
    let outputs = run_typed_semisync_runtime(
        executor,
        spec_simple_add_monitor_typed(),
        BTreeMap::from([
            ("x".into(), vec![0.into(), 1.into(), 2.into()]),
            ("y".into(), vec![3.into(), 4.into(), 5.into()]),
        ]),
    )
    .await?;

    assert_eq!(
        outputs,
        vec![
            (0, BTreeMap::from([("z".into(), Value::Int(3))])),
            (1, BTreeMap::from([("z".into(), Value::Int(5))])),
            (2, BTreeMap::from([("z".into(), Value::Int(7))])),
        ]
    );
    Ok(())
}

#[apply(async_test)]
async fn test_typed_semisync_runtime_struct_and_list_access(
    executor: Rc<LocalExecutor<'static>>,
) -> anyhow::Result<()> {
    let spec = r#"
in tick: Int
out robot: Struct<id: Int, flags: List<Bool>>
out id: Int
out active: Bool
robot = Struct("id": tick + 10, "flags": List(tick > 0, tick == 2))
id = robot.id
active = List.get(robot.flags, 0)
"#;

    let outputs = run_typed_semisync_runtime(
        executor,
        spec,
        BTreeMap::from([("tick".into(), vec![1.into(), 2.into()])]),
    )
    .await?;

    assert_eq!(
        outputs,
        vec![
            (
                0,
                BTreeMap::from([
                    ("active".into(), Value::Bool(true)),
                    ("id".into(), Value::Int(11)),
                    (
                        "robot".into(),
                        Value::Map(ValueMap::from([
                            (
                                "flags".into(),
                                Value::List(vec![Value::Bool(true), Value::Bool(false)].into()),
                            ),
                            ("id".into(), Value::Int(11)),
                        ])),
                    ),
                ]),
            ),
            (
                1,
                BTreeMap::from([
                    ("active".into(), Value::Bool(true)),
                    ("id".into(), Value::Int(12)),
                    (
                        "robot".into(),
                        Value::Map(ValueMap::from([
                            (
                                "flags".into(),
                                Value::List(vec![Value::Bool(true), Value::Bool(true)].into()),
                            ),
                            ("id".into(), Value::Int(12)),
                        ])),
                    ),
                ]),
            ),
        ]
    );
    Ok(())
}

/// A list callback that reads a stream from around it, over a run longer
/// than the channels between streams are deep.
///
/// The callback is invoked once per element per tick, and a name it did not
/// bind has to come from the stream the specification declares. Reading that
/// stream must not depend on anything advancing inside the call, because
/// nothing does.
#[apply(async_test)]
async fn list_callbacks_reading_an_outer_stream_run_past_the_channel_bounds(
    executor: Rc<LocalExecutor<'static>>,
) -> anyhow::Result<()> {
    let spec = r#"
in tick: Int
in bias: Int
out mapped: List<Int>
aux xs: List<Int>
xs = List(tick, tick + 1)
mapped = List.map(\x: Int -> x + bias, xs)
"#;
    const TICKS: i64 = 32;

    let outputs = run_typed_runtime(
        executor,
        spec,
        BTreeMap::from([
            (
                "tick".into(),
                (0..TICKS).map(Value::Int).collect::<Vec<_>>(),
            ),
            (
                "bias".into(),
                (0..TICKS).map(|tick| Value::Int(100 * tick)).collect(),
            ),
        ]),
    )
    .await?;

    assert_eq!(outputs.len(), TICKS as usize);
    for (row_number, row) in &outputs {
        let tick = *row_number as i64;
        assert_eq!(
            row[&VarName::from("mapped")],
            Value::List(
                vec![
                    Value::Int(tick + 100 * tick),
                    Value::Int(tick + 1 + 100 * tick)
                ]
                .into()
            ),
            "tick {tick}"
        );
    }
    Ok(())
}

#[apply(async_test)]
async fn test_typed_runtime_object_literals_assign_to_maps_and_structs(
    executor: Rc<LocalExecutor<'static>>,
) -> anyhow::Result<()> {
    let spec = r#"
in tick: Int
out objmap: Map<Int>
out objstruct: Struct<id: Int, label: Str, ...>
out mapvalue: Int
out structid: Int
objmap = {"x": tick, "y": tick + 1}
objstruct = {"id": tick + 10, "label": "robot", "model": "extra"}
mapvalue = Map.get(objmap, "y")
structid = objstruct.id
"#;

    let outputs = run_typed_runtime(
        executor,
        spec,
        BTreeMap::from([("tick".into(), vec![1.into(), 2.into()])]),
    )
    .await?;

    assert_eq!(
        outputs,
        vec![
            (
                0,
                BTreeMap::from([
                    ("mapvalue".into(), Value::Int(2)),
                    (
                        "objmap".into(),
                        Value::Map(ValueMap::from([
                            ("x".into(), Value::Int(1)),
                            ("y".into(), Value::Int(2)),
                        ])),
                    ),
                    (
                        "objstruct".into(),
                        Value::Map(ValueMap::from([
                            ("id".into(), Value::Int(11)),
                            ("label".into(), Value::Str("robot".into())),
                            ("model".into(), Value::Str("extra".into())),
                        ])),
                    ),
                    ("structid".into(), Value::Int(11)),
                ]),
            ),
            (
                1,
                BTreeMap::from([
                    ("mapvalue".into(), Value::Int(3)),
                    (
                        "objmap".into(),
                        Value::Map(ValueMap::from([
                            ("x".into(), Value::Int(2)),
                            ("y".into(), Value::Int(3)),
                        ])),
                    ),
                    (
                        "objstruct".into(),
                        Value::Map(ValueMap::from([
                            ("id".into(), Value::Int(12)),
                            ("label".into(), Value::Str("robot".into())),
                            ("model".into(), Value::Str("extra".into())),
                        ])),
                    ),
                    ("structid".into(), Value::Int(12)),
                ]),
            ),
        ]
    );
    Ok(())
}

#[apply(async_test)]
async fn test_typed_runtime_function_bodies_use_all_container_types(
    executor: Rc<LocalExecutor<'static>>,
) -> anyhow::Result<()> {
    let spec = r#"
in tick: Int
out pair: (Int, Int)
out mapped: List<Int>
out filtered: List<Int>
out total: Int
out list_pick: Int
out selected: Int
aux xs: List<Int>
aux scores: Map<Int>
aux robot: Struct<id: Int>
aux direct: Int
xs = List(tick, tick + 1, tick + 2)
pair = Tuple(tick, tick + 1)
scores = Map("a": tick, "b": tick + 10)
robot = Struct("id": tick + 100)
direct = (\t: (Int, Int) -> t.0 + t.1)(pair)
mapped = List.map(\x: Int -> x + 1, xs)
filtered = List.filter(\x: Int -> x > 1, xs)
total = List.fold(\acc: Int, x: Int -> acc + x, 0, xs)
list_pick = (\ys: List<Int> -> List.get(ys, 1))(xs)
selected = (\m: Map<Int>, s: Struct<id: Int>, t: (Int, Int) -> Map.get(m, "b") + s.id + t.1)(scores, robot, pair)
"#;

    let expected = vec![
        (
            0,
            BTreeMap::from([
                (
                    "filtered".into(),
                    Value::List(vec![Value::Int(2), Value::Int(3)].into()),
                ),
                ("list_pick".into(), Value::Int(2)),
                (
                    "mapped".into(),
                    Value::List(vec![Value::Int(2), Value::Int(3), Value::Int(4)].into()),
                ),
                (
                    "pair".into(),
                    Value::Tuple(vec![Value::Int(1), Value::Int(2)].into()),
                ),
                ("selected".into(), Value::Int(114)),
                ("total".into(), Value::Int(6)),
            ]),
        ),
        (
            1,
            BTreeMap::from([
                (
                    "filtered".into(),
                    Value::List(vec![Value::Int(2), Value::Int(3), Value::Int(4)].into()),
                ),
                ("list_pick".into(), Value::Int(3)),
                (
                    "mapped".into(),
                    Value::List(vec![Value::Int(3), Value::Int(4), Value::Int(5)].into()),
                ),
                (
                    "pair".into(),
                    Value::Tuple(vec![Value::Int(2), Value::Int(3)].into()),
                ),
                ("selected".into(), Value::Int(117)),
                ("total".into(), Value::Int(9)),
            ]),
        ),
    ];

    let input = || BTreeMap::from([("tick".into(), vec![Value::Int(1), Value::Int(2)])]);

    for runtime in [RuntimeSpec::Async, RuntimeSpec::SemiSync] {
        let outputs = run_typed_lalr_runtime_with_spec(
            executor.clone(),
            runtime,
            spec,
            input(),
            "typed function container body runtime outputs.collect()",
        )
        .await?;

        assert_eq!(
            outputs, expected,
            "unexpected function container body outputs for runtime {runtime:?}",
        );
    }

    Ok(())
}

#[apply(async_test)]
async fn test_untyped_runtime_lambdas_partials_and_folds(
    executor: Rc<LocalExecutor<'static>>,
) -> anyhow::Result<()> {
    let spec = r#"
in xs: List<Int>
in bias: Int
out direct
out mapped
out filtered
out sum
out partialResult
aux addBias

direct = (\x: Int -> x + bias)(List.get(xs, 0))
mapped = List.map(\x: Int -> x * 2, xs)
filtered = List.filter(\x: Int -> x > 0, xs)
sum = List.fold(\acc: Int, x: Int -> acc + x, 0, xs)
addBias = partial(\x: Int, y: Int -> x + y, bias)
partialResult = addBias(3)
"#;

    let expected = vec![
        (
            0,
            BTreeMap::from([
                ("direct".into(), Value::Int(11)),
                (
                    "filtered".into(),
                    Value::List(vec![Value::Int(1), Value::Int(2), Value::Int(3)].into()),
                ),
                (
                    "mapped".into(),
                    Value::List(vec![Value::Int(2), Value::Int(4), Value::Int(6)].into()),
                ),
                ("partialResult".into(), Value::Int(13)),
                ("sum".into(), Value::Int(6)),
            ]),
        ),
        (
            1,
            BTreeMap::from([
                ("direct".into(), Value::Int(19)),
                (
                    "filtered".into(),
                    Value::List(vec![Value::Int(4), Value::Int(5)].into()),
                ),
                (
                    "mapped".into(),
                    Value::List(vec![Value::Int(-2), Value::Int(8), Value::Int(10)].into()),
                ),
                ("partialResult".into(), Value::Int(23)),
                ("sum".into(), Value::Int(8)),
            ]),
        ),
    ];

    let input = || {
        BTreeMap::from([
            (
                "xs".into(),
                vec![
                    Value::List(vec![Value::Int(1), Value::Int(2), Value::Int(3)].into()),
                    Value::List(vec![Value::Int(-1), Value::Int(4), Value::Int(5)].into()),
                ],
            ),
            ("bias".into(), vec![Value::Int(10), Value::Int(20)]),
        ])
    };

    for runtime in [RuntimeSpec::Async, RuntimeSpec::SemiSync] {
        let outputs = run_untyped_lalr_runtime_with_spec(
            executor.clone(),
            runtime,
            spec,
            input(),
            "untyped function runtime outputs.collect()",
        )
        .await?;

        assert_eq!(
            outputs, expected,
            "unexpected untyped function outputs for runtime {runtime:?}",
        );
    }

    Ok(())
}

#[apply(async_test)]
async fn test_file_input_json_object_with_extra_fields_assigns_to_permissive_typed_struct(
    executor: Rc<LocalExecutor<'static>>,
) -> anyhow::Result<()> {
    let spec = r#"
in payload: Struct<x: Int, y: Int, ...>
out selected: Int
out echoed: Struct<x: Int, y: Int, ...>
selected = Map.get(payload, "x")
echoed = payload
"#;
    let spec = (spec)
        .parse::<DsrvSpecification>()
        .expect("test DSRV specification should parse");
    let input_data = parse_file(
        |contents| {
            untimed_input_file
                .parse(contents)
                .map_err(|error| error.to_string())
        },
        "fixtures/object_literal_extra.input",
    )
    .await?;
    let input_stream = file::input_stream(input_data, spec.input_vars().clone());
    let (output_writer, outputs) = channel_output(spec.output_vars().clone()).await;

    let monitor = GeneralRuntimeBuilder::new()
        .executor(executor.clone())
        .model(elaborate(spec))
        .input(input_stream)
        .output_writer(output_writer)
        .runtime(RuntimeSpec::Async)
        .semantics(Semantics::TypedUntimed)
        .build()
        .await
        .expect("general runtime builder should succeed");

    executor.spawn(monitor.run()).detach();
    let outputs: Vec<(usize, BTreeMap<VarName, Value>)> = with_timeout(
        outputs.enumerate().collect(),
        5,
        "typed file input object literal outputs.collect()",
    )
    .await?;

    assert_eq!(
        outputs,
        vec![
            (
                0,
                BTreeMap::from([
                    (
                        "echoed".into(),
                        Value::Map(ValueMap::from([
                            ("extra".into(), Value::Int(99)),
                            ("x".into(), Value::Int(10)),
                            ("y".into(), Value::Int(20)),
                        ])),
                    ),
                    ("selected".into(), Value::Int(10)),
                ]),
            ),
            (
                1,
                BTreeMap::from([
                    (
                        "echoed".into(),
                        Value::Map(ValueMap::from([
                            ("extra".into(), Value::Int(100)),
                            ("x".into(), Value::Int(30)),
                            ("y".into(), Value::Int(40)),
                        ])),
                    ),
                    ("selected".into(), Value::Int(30)),
                ]),
            ),
        ]
    );
    Ok(())
}

#[test]
fn test_typed_object_literal_struct_fields_are_checked() {
    checked(
        r#"
out robot: Struct<id: Int, ...>
robot = {"id": 1, "label": "robot"}
"#,
    );

    let cases = [
        (
            r#"
out robot: Struct<id: Int>
robot = {"id": 1, "label": "robot"}
"#,
            "unknown fields",
        ),
        (
            r#"
out robot: Struct<id: Int, label: Str>
robot = {"id": 1}
"#,
            "missing required field",
        ),
        (
            r#"
out robot: Struct<id: Int, label: Str>
robot = {"id": "not an int", "label": "robot"}
"#,
            "has type Str, expected Int",
        ),
        (
            r#"
out robot: Struct<id: Int, ...>
robot = {"id": 1, "label": unknown}
"#,
            "undeclared variable",
        ),
        (
            r#"
out robot: Struct<id: Int>
robot = Struct("id": 1, "label": "robot")
"#,
            "unknown fields",
        ),
        (
            r#"
out robot: Struct<id: Int>
out label: Str
robot = Struct("id": 1)
label = robot.label
"#,
            "Struct has no field",
        ),
        (
            r#"
out values: Map<Int>
out x: Int
values = Map("x": 1)
x = values.x
"#,
            "Dot field access requires a Struct",
        ),
    ];

    for (spec_src, expected_error) in cases {
        let spec = (spec_src)
            .parse::<DsrvSpecification>()
            .expect("test DSRV specification should parse");
        let errors = type_check(spec).expect_err("object literal should not type-check");
        assert!(
            errors
                .iter()
                .any(|err| format!("{err:?}").contains(expected_error)),
            "Expected error containing {expected_error:?}, got {errors:?}",
        );
    }
}

#[test]
fn test_typed_container_and_struct_operations_type_check() {
    let cases = [
        r#"
out structs: List<Struct<id: Int>>
out first: Struct<id: Int>
out first_id: Int
structs = List(Struct("id": 1))
first = List.head(structs)
first_id = first.id
"#,
        r#"
out nested: Struct<pose: Struct<x: Int>>
out x: Int
nested = Struct("pose": Struct("x": 1))
x = nested.pose.x
"#,
        r#"
out records: Map<Struct<id: Int>>
out record: Struct<id: Int>
out id: Int
records = Map("a": Struct("id": 1))
record = Map.get(records, "a")
id = record.id
"#,
        r#"
out s: Struct<id: Int>
s = default(Struct("id": 1), Struct("id": 2))
"#,
        r#"
out s: Struct<id: Int>
s = if true then Struct("id": 1) else Struct("id": 2)
"#,
        r#"
out s: Struct<id: Int>
s = init(Struct("id": 1), Struct("id": 2))
"#,
        r#"
out s: Struct<id: Int>
s = update(Struct("id": 1), Struct("id": 2))
"#,
        r#"
out s: Struct<id: Int>
s = latch(Struct("id": 1), Struct("id": 2))
"#,
    ];

    for spec_src in cases {
        checked(spec_src);
    }

    let ctx = BTreeMap::new();
    for (source, expected) in [
        (
            r#"dynamic("Map(\"x\": 1)": Map<Int>)"#,
            StreamType::Map(Box::new(StreamType::Int)),
        ),
        (
            r#"dynamic("Struct(\"id\": 1)": Struct<id: Int>)"#,
            StreamType::Struct(vec![("id".into(), StreamType::Int)].into(), false),
        ),
        (
            r#"defer("Map(\"x\": 1)": Map<Int>)"#,
            StreamType::Map(Box::new(StreamType::Int)),
        ),
        (
            r#"defer("Struct(\"id\": 1)": Struct<id: Int>)"#,
            StreamType::Struct(vec![("id".into(), StreamType::Int)].into(), false),
        ),
    ] {
        let expr = parse_expr(source).expect("dynamic/defer fixture should parse");
        trustworthiness_checker::lang::dsrv::type_checker::type_check_expression(
            &expr, &expected, &ctx,
        )
        .without_warnings()
        .unwrap_or_else(|errors| {
            panic!("expected dynamic/defer expression to type-check, got {errors:?}")
        });
    }
}

#[apply(async_test)]
async fn test_typed_runtime_struct_literal_get_and_update(
    executor: Rc<LocalExecutor<'static>>,
) -> anyhow::Result<()> {
    let spec = r#"
in tick: Int
out robot: Struct<id: Int, sensor_value: Int, name: Str, flags: List<Bool>>
out id: Int
out sensor_value: Int
out active: Bool
out updated: Struct<id: Int, sensor_value: Int, name: Str, flags: List<Bool>>
robot = Struct("id": tick, "sensor_value": tick + 100, "name": "r2d2", "flags": List(tick > 0, tick == 2))
id = robot.id
sensor_value = robot.sensor_value
active = List.get(robot.flags, 0)
updated = Map.insert(robot, "id", tick + 10)
"#;

    let outputs = run_typed_runtime(
        executor,
        spec,
        BTreeMap::from([("tick".into(), vec![1.into(), 2.into()])]),
    )
    .await?;

    assert_eq!(
        outputs,
        vec![
            (
                0,
                BTreeMap::from([
                    ("active".into(), Value::Bool(true)),
                    ("id".into(), Value::Int(1)),
                    (
                        "robot".into(),
                        Value::Map(ValueMap::from([
                            (
                                "flags".into(),
                                Value::List(vec![Value::Bool(true), Value::Bool(false)].into()),
                            ),
                            ("id".into(), Value::Int(1)),
                            ("name".into(), Value::Str("r2d2".into())),
                            ("sensor_value".into(), Value::Int(101)),
                        ])),
                    ),
                    ("sensor_value".into(), Value::Int(101)),
                    (
                        "updated".into(),
                        Value::Map(ValueMap::from([
                            (
                                "flags".into(),
                                Value::List(vec![Value::Bool(true), Value::Bool(false)].into()),
                            ),
                            ("id".into(), Value::Int(11)),
                            ("name".into(), Value::Str("r2d2".into())),
                            ("sensor_value".into(), Value::Int(101)),
                        ])),
                    ),
                ]),
            ),
            (
                1,
                BTreeMap::from([
                    ("active".into(), Value::Bool(true)),
                    ("id".into(), Value::Int(2)),
                    (
                        "robot".into(),
                        Value::Map(ValueMap::from([
                            (
                                "flags".into(),
                                Value::List(vec![Value::Bool(true), Value::Bool(true)].into()),
                            ),
                            ("id".into(), Value::Int(2)),
                            ("name".into(), Value::Str("r2d2".into())),
                            ("sensor_value".into(), Value::Int(102)),
                        ])),
                    ),
                    ("sensor_value".into(), Value::Int(102)),
                    (
                        "updated".into(),
                        Value::Map(ValueMap::from([
                            (
                                "flags".into(),
                                Value::List(vec![Value::Bool(true), Value::Bool(true)].into()),
                            ),
                            ("id".into(), Value::Int(12)),
                            ("name".into(), Value::Str("r2d2".into())),
                            ("sensor_value".into(), Value::Int(102)),
                        ])),
                    ),
                ]),
            ),
        ]
    );
    Ok(())
}

#[test]
fn test_typed_semantics_reject_struct_constructor_assigned_to_map() {
    let spec = (r#"
out robot: Map<Int>
robot = Struct("id": 7)
"#)
    .parse::<DsrvSpecification>()
    .expect("test DSRV specification should parse");

    let errors = type_check(spec).expect_err("Struct constructor should not type-check as a Map");
    assert!(
        errors
            .iter()
            .any(|err| format!("{err:?}").contains("expected Map<Int>, got Struct<id: Int>")),
        "Expected a struct-constructor/map-assignment type error, got {errors:?}",
    );
}

#[apply(async_test)]
async fn test_untyped_runtime_struct_constructor_can_be_assigned_to_map(
    executor: Rc<LocalExecutor<'static>>,
) -> anyhow::Result<()> {
    for config in TestConfiguration::untyped_configurations() {
        let spec_untyped = (r#"
in tick: Int
out robot
out id
robot = Struct("id": tick + 7, "active": true)
id = robot.id
"#)
        .parse::<DsrvSpecification>()
        .expect("test DSRV specification should parse");
        let input_stream = map::input_stream(BTreeMap::from([("tick".into(), vec![0.into()])]));
        let (output_writer, outputs) = channel_output(spec_untyped.output_vars().clone()).await;

        let builder = GeneralRuntimeBuilder::new()
            .executor(executor.clone())
            .model(elaborate(spec_untyped.clone()))
            .input(input_stream)
            .output_writer(output_writer);
        let monitor = create_builder_from_config(builder, config)
            .build()
            .await
            .expect("general runtime builder should succeed");

        executor.spawn(monitor.run()).detach();
        let outputs: Vec<(usize, BTreeMap<VarName, Value>)> = with_timeout(
            outputs.enumerate().collect(),
            5,
            "untyped struct constructor runtime outputs.collect()",
        )
        .await?;

        assert_eq!(
            outputs,
            vec![(
                0,
                BTreeMap::from([
                    ("id".into(), Value::Int(7)),
                    (
                        "robot".into(),
                        Value::Map(ValueMap::from([
                            ("active".into(), Value::Bool(true)),
                            ("id".into(), Value::Int(7)),
                        ])),
                    ),
                ]),
            )],
            "Untyped struct constructor output mismatch for config {:?}",
            config,
        );
    }
    Ok(())
}

#[apply(async_test)]
async fn test_untyped_runtime_struct_like_map_input_and_update(
    executor: Rc<LocalExecutor<'static>>,
) -> anyhow::Result<()> {
    for config in TestConfiguration::untyped_configurations() {
        let spec_untyped = (r#"
in robot: Struct<id: Int, active: Bool, name: Str>
out id
out active
out renamed
id = robot.id
active = robot.active
renamed = {id: robot.id, active: robot.active, name: "bb8"}
"#)
        .parse::<DsrvSpecification>()
        .expect("test DSRV specification should parse");
        let input_stream = map::input_stream(BTreeMap::from([(
            "robot".into(),
            vec![
                Value::Map(ValueMap::from([
                    ("active".into(), Value::Bool(true)),
                    ("id".into(), Value::Int(7)),
                    ("name".into(), Value::Str("r2d2".into())),
                ])),
                Value::Map(ValueMap::from([
                    ("active".into(), Value::Bool(false)),
                    ("id".into(), Value::Int(8)),
                    ("name".into(), Value::Str("c3po".into())),
                ])),
            ],
        )]));
        let (output_writer, outputs) = channel_output(spec_untyped.output_vars().clone()).await;

        let builder = GeneralRuntimeBuilder::new()
            .executor(executor.clone())
            .model(elaborate(spec_untyped.clone()))
            .input(input_stream)
            .output_writer(output_writer);
        let monitor = create_builder_from_config(builder, config)
            .build()
            .await
            .expect("general runtime builder should succeed");

        executor.spawn(monitor.run()).detach();
        let outputs: Vec<(usize, BTreeMap<VarName, Value>)> = with_timeout(
            outputs.enumerate().collect(),
            5,
            "untyped struct-like runtime outputs.collect()",
        )
        .await?;

        assert_eq!(
            outputs,
            vec![
                (
                    0,
                    BTreeMap::from([
                        ("active".into(), Value::Bool(true)),
                        ("id".into(), Value::Int(7)),
                        (
                            "renamed".into(),
                            Value::Map(ValueMap::from([
                                ("active".into(), Value::Bool(true)),
                                ("id".into(), Value::Int(7)),
                                ("name".into(), Value::Str("bb8".into())),
                            ])),
                        ),
                    ]),
                ),
                (
                    1,
                    BTreeMap::from([
                        ("active".into(), Value::Bool(false)),
                        ("id".into(), Value::Int(8)),
                        (
                            "renamed".into(),
                            Value::Map(ValueMap::from([
                                ("active".into(), Value::Bool(false)),
                                ("id".into(), Value::Int(8)),
                                ("name".into(), Value::Str("bb8".into())),
                            ])),
                        ),
                    ]),
                ),
            ],
            "Untyped struct-like output mismatch for config {:?}",
            config,
        );
    }
    Ok(())
}

#[apply(async_test)]
async fn test_typed_runtime_nested_list_operations(
    executor: Rc<LocalExecutor<'static>>,
) -> anyhow::Result<()> {
    let spec = r#"
in tick: Int
out head: List<Int>
out elt: Int
head = List.head(List(List(tick, tick + 1), List(tick + 2, tick + 3)))
elt = List.get(List.head(List(List(tick, tick + 1), List(tick + 2, tick + 3))), 1)
"#;

    let outputs = run_typed_runtime(
        executor,
        spec,
        BTreeMap::from([("tick".into(), vec![10.into(), 20.into()])]),
    )
    .await?;

    assert_eq!(
        outputs,
        vec![
            (
                0,
                BTreeMap::from([
                    (
                        "head".into(),
                        Value::List(vec![Value::Int(10), Value::Int(11)].into()),
                    ),
                    ("elt".into(), Value::Int(11)),
                ]),
            ),
            (
                1,
                BTreeMap::from([
                    (
                        "head".into(),
                        Value::List(vec![Value::Int(20), Value::Int(21)].into()),
                    ),
                    ("elt".into(), Value::Int(21)),
                ]),
            ),
        ]
    );
    Ok(())
}

#[apply(async_test)]
async fn test_typed_runtime_map_get_nested_list_value(
    executor: Rc<LocalExecutor<'static>>,
) -> anyhow::Result<()> {
    let spec = r#"
in tick: Int
out selected: List<Bool>
out hasflags: Bool
selected = Map.get(Map("flags": List(tick == 1, tick == 2)), "flags")
hasflags = Map.has_key(Map("flags": List(tick == 1)), "flags")
"#;

    let outputs = run_typed_runtime(
        executor,
        spec,
        BTreeMap::from([("tick".into(), vec![1.into(), 2.into()])]),
    )
    .await?;

    assert_eq!(
        outputs,
        vec![
            (
                0,
                BTreeMap::from([
                    (
                        "selected".into(),
                        Value::List(vec![Value::Bool(true), Value::Bool(false)].into()),
                    ),
                    ("hasflags".into(), Value::Bool(true)),
                ]),
            ),
            (
                1,
                BTreeMap::from([
                    (
                        "selected".into(),
                        Value::List(vec![Value::Bool(false), Value::Bool(true)].into()),
                    ),
                    ("hasflags".into(), Value::Bool(true)),
                ]),
            ),
        ]
    );
    Ok(())
}

#[apply(async_test)]
async fn test_typed_runtime_map_of_nested_list_output(
    executor: Rc<LocalExecutor<'static>>,
) -> anyhow::Result<()> {
    let spec = r#"
in tick: Int
out nested: Map<List<Int>>
nested = Map.insert(Map(), "xs", List(tick, tick + 1))
"#;

    let outputs = run_typed_runtime(
        executor,
        spec,
        BTreeMap::from([("tick".into(), vec![3.into(), 4.into()])]),
    )
    .await?;

    assert_eq!(
        outputs,
        vec![
            (
                0,
                BTreeMap::from([(
                    "nested".into(),
                    Value::Map(ValueMap::from([(
                        "xs".into(),
                        Value::List(vec![Value::Int(3), Value::Int(4)].into()),
                    )])),
                )]),
            ),
            (
                1,
                BTreeMap::from([(
                    "nested".into(),
                    Value::Map(ValueMap::from([(
                        "xs".into(),
                        Value::List(vec![Value::Int(4), Value::Int(5)].into()),
                    )])),
                )]),
            ),
        ]
    );
    Ok(())
}

#[apply(async_test)]
async fn test_defer(executor: Rc<LocalExecutor<'static>>) -> anyhow::Result<()> {
    for config in TestConfiguration::all() {
        if matches!(
            config,
            TestConfiguration::SemiSyncUntimed | TestConfiguration::SemiSyncTypedUntimed
        ) {
            // Bugs in defer that this runtime does not like
            continue;
        }
        let spec_untyped = ("in x: Int\nin e: Str\nout z: Int\nz = defer(e : Int)")
            .parse::<DsrvSpecification>()
            .expect("test DSRV specification should parse");

        let x = vec![0.into(), 1.into(), 2.into()];
        let e = vec!["x + 1".into(), "x + 2".into(), "x + 3".into()];
        let input_stream = map::input_stream(BTreeMap::from([("x".into(), x), ("e".into(), e)]));
        let (output_writer, outputs) = channel_output(spec_untyped.output_vars().clone()).await;

        let builder = GeneralRuntimeBuilder::new()
            .executor(executor.clone())
            .model(elaborate(spec_untyped.clone()))
            .input(input_stream)
            .output_writer(output_writer);

        let builder = create_builder_from_config(builder, config);

        let monitor = builder
            .build()
            .await
            .expect("general runtime builder should succeed");

        executor.spawn(monitor.run()).detach();
        let outputs: Vec<(usize, BTreeMap<VarName, Value>)> =
            with_timeout(outputs.enumerate().collect(), 5, "outputs.collect()").await?;
        assert_eq!(
            outputs.len(),
            3,
            "Defer test failed for config {:?}",
            config,
        );
        assert_eq!(
            outputs,
            vec![
                (0, BTreeMap::from([("z".into(), 1.into())])),
                (1, BTreeMap::from([("z".into(), 2.into())])),
                (2, BTreeMap::from([("z".into(), 3.into())])),
            ],
            "Defer output mismatch for config {:?}",
            config,
        );
    }
    Ok(())
}

#[apply(async_test)]
async fn test_defer_x_squared(executor: Rc<LocalExecutor<'static>>) -> anyhow::Result<()> {
    for config in TestConfiguration::all() {
        if matches!(
            config,
            TestConfiguration::SemiSyncUntimed | TestConfiguration::SemiSyncTypedUntimed
        ) {
            // Bugs in defer that this runtime does not like
            continue;
        }
        let spec_untyped = ("in x: Int\nin e: Str\nout z: Int\nz = defer(e : Int)")
            .parse::<DsrvSpecification>()
            .expect("test DSRV specification should parse");

        let x = vec![1.into(), 2.into(), 3.into()];
        let e = vec!["x * x".into(), "x * x + 1".into(), "x * x + 2".into()];
        let input_stream = map::input_stream(BTreeMap::from([("x".into(), x), ("e".into(), e)]));
        let (output_writer, outputs) = channel_output(spec_untyped.output_vars().clone()).await;

        let builder = GeneralRuntimeBuilder::new()
            .executor(executor.clone())
            .model(elaborate(spec_untyped.clone()))
            .input(input_stream)
            .output_writer(output_writer);

        let builder = create_builder_from_config(builder, config);

        let monitor = builder
            .build()
            .await
            .expect("general runtime builder should succeed");

        executor.spawn(monitor.run()).detach();
        let outputs: Vec<(usize, BTreeMap<VarName, Value>)> =
            with_timeout(outputs.enumerate().collect(), 5, "outputs.collect()").await?;
        assert_eq!(
            outputs.len(),
            3,
            "Defer x squared test failed for config {:?}",
            config,
        );
        assert_eq!(
            outputs,
            vec![
                (0, BTreeMap::from([("z".into(), 1.into())])),
                (1, BTreeMap::from([("z".into(), 4.into())])),
                (2, BTreeMap::from([("z".into(), 9.into())])),
            ],
            "Defer x squared output mismatch for config {:?}",
            config,
        );
    }
    Ok(())
}

#[apply(async_test)]
async fn test_defer_deferred(executor: Rc<LocalExecutor<'static>>) -> anyhow::Result<()> {
    for config in TestConfiguration::all() {
        if matches!(
            config,
            TestConfiguration::SemiSyncUntimed | TestConfiguration::SemiSyncTypedUntimed
        ) {
            // Bugs in defer that this runtime does not like
            continue;
        }
        let spec_untyped = ("in x: Int\nin e: Str\nout z: Int\nz = defer(e : Int)")
            .parse::<DsrvSpecification>()
            .expect("test DSRV specification should parse");

        let x = vec![1.into(), 2.into(), 3.into()];
        let e = vec![Value::Deferred, "x + 1".into(), "x + 2".into()];
        let input_stream = map::input_stream(BTreeMap::from([("x".into(), x), ("e".into(), e)]));
        let (output_writer, outputs) = channel_output(spec_untyped.output_vars().clone()).await;

        let builder = GeneralRuntimeBuilder::new()
            .executor(executor.clone())
            .model(elaborate(spec_untyped.clone()))
            .input(input_stream)
            .output_writer(output_writer);

        let builder = create_builder_from_config(builder, config);

        let monitor = builder
            .build()
            .await
            .expect("general runtime builder should succeed");

        executor.spawn(monitor.run()).detach();
        let outputs: Vec<(usize, BTreeMap<VarName, Value>)> =
            with_timeout(outputs.enumerate().collect(), 5, "outputs.collect()").await?;
        assert_eq!(
            outputs.len(),
            3,
            "Defer deferred test failed for config {:?}",
            config,
        );
        assert_eq!(
            outputs,
            vec![
                (0, BTreeMap::from([("z".into(), Value::Deferred)])),
                (1, BTreeMap::from([("z".into(), 3.into())])),
                (2, BTreeMap::from([("z".into(), 4.into())])),
            ],
            "Defer deferred output mismatch for config {:?}",
            config,
        );
    }
    Ok(())
}

#[apply(async_test)]
async fn test_defer_deferred2(executor: Rc<LocalExecutor<'static>>) -> anyhow::Result<()> {
    for config in TestConfiguration::all() {
        if matches!(
            config,
            TestConfiguration::SemiSyncUntimed | TestConfiguration::SemiSyncTypedUntimed
        ) {
            // Bugs in defer that this runtime does not like
            continue;
        }
        let spec_untyped = ("in x: Int\nin e: Str\nout z: Int\nz = defer(e : Int)")
            .parse::<DsrvSpecification>()
            .expect("test DSRV specification should parse");

        let x = vec![0.into(), 1.into(), 2.into()];
        let e = vec![Value::Deferred, "x + 1".into(), Value::Deferred];
        let input_stream = map::input_stream(BTreeMap::from([("x".into(), x), ("e".into(), e)]));
        let (output_writer, outputs) = channel_output(spec_untyped.output_vars().clone()).await;

        let builder = GeneralRuntimeBuilder::new()
            .executor(executor.clone())
            .model(elaborate(spec_untyped.clone()))
            .input(input_stream)
            .output_writer(output_writer);

        let builder = create_builder_from_config(builder, config);

        let monitor = builder
            .build()
            .await
            .expect("general runtime builder should succeed");

        executor.spawn(monitor.run()).detach();
        let outputs: Vec<(usize, BTreeMap<VarName, Value>)> =
            with_timeout(outputs.enumerate().collect(), 5, "outputs.collect()").await?;
        assert_eq!(
            outputs.len(),
            3,
            "Defer deferred2 test failed for config {:?}",
            config,
        );
        assert_eq!(
            outputs,
            vec![
                (0, BTreeMap::from([("z".into(), Value::Deferred)])),
                (1, BTreeMap::from([("z".into(), 2.into())])),
                (2, BTreeMap::from([("z".into(), 3.into())])),
            ],
            "Defer deferred2 output mismatch for config {:?}",
            config,
        );
    }
    Ok(())
}

#[apply(async_test)]
async fn test_defer_dependency(executor: Rc<LocalExecutor<'static>>) -> anyhow::Result<()> {
    for config in TestConfiguration::all() {
        if matches!(
            config,
            TestConfiguration::SemiSyncUntimed | TestConfiguration::SemiSyncTypedUntimed
        ) {
            // Bugs in defer that this runtime does not like
            continue;
        }
        let spec_untyped = ("in x: Int\nin y: Int\nin e: Str\nout z1: Int\nout z2: Int\nz1 = defer(e : Int)\nz2 = x + y").parse::<DsrvSpecification>().expect("test DSRV specification should parse");

        let x = vec![1.into(), 2.into(), 3.into(), 4.into()];
        let y = vec![10.into(), 20.into(), 30.into(), 40.into()];
        let e = vec![
            Value::Deferred,
            "x + y".into(),
            "x + y".into(),
            "x + y".into(),
        ];
        let input_stream = map::input_stream(BTreeMap::from([
            ("x".into(), x),
            ("y".into(), y),
            ("e".into(), e),
        ]));
        let (output_writer, outputs) = channel_output(spec_untyped.output_vars().clone()).await;

        let builder = GeneralRuntimeBuilder::new()
            .executor(executor.clone())
            .model(elaborate(spec_untyped.clone()))
            .input(input_stream)
            .output_writer(output_writer);

        let builder = create_builder_from_config(builder, config);

        let monitor = builder
            .build()
            .await
            .expect("general runtime builder should succeed");

        executor.spawn(monitor.run()).detach();
        let outputs: Vec<(usize, BTreeMap<VarName, Value>)> =
            with_timeout(outputs.enumerate().collect(), 5, "outputs.collect()").await?;
        assert_eq!(
            outputs.len(),
            4,
            "Defer dependency test failed for config {:?}",
            config,
        );
        assert_eq!(
            outputs,
            vec![
                (
                    0,
                    BTreeMap::from([("z1".into(), Value::Deferred), ("z2".into(), 11.into())])
                ),
                (
                    1,
                    BTreeMap::from([("z1".into(), 22.into()), ("z2".into(), 22.into())])
                ),
                (
                    2,
                    BTreeMap::from([("z1".into(), 33.into()), ("z2".into(), 33.into())])
                ),
                (
                    3,
                    BTreeMap::from([("z1".into(), 44.into()), ("z2".into(), 44.into())])
                ),
            ],
            "Defer dependency output mismatch for config {:?}",
            config,
        );
    }
    Ok(())
}

#[apply(async_test)]
async fn test_update_both_init(executor: Rc<LocalExecutor<'static>>) -> anyhow::Result<()> {
    // TODO: This test only runs on untyped configurations due to update functionality limitations
    for config in TestConfiguration::untyped_configurations() {
        let spec_untyped = ("in x: Str\nin y: Str\nout z: Str\nz = update(x, y)")
            .parse::<DsrvSpecification>()
            .expect("test DSRV specification should parse");

        let x = vec!["x0".into(), "x1".into(), "x2".into()];
        let y = vec!["y0".into(), "y1".into(), "y2".into()];
        let input_stream = map::input_stream(BTreeMap::from([("x".into(), x), ("y".into(), y)]));
        let (output_writer, outputs) = channel_output(spec_untyped.output_vars().clone()).await;

        let builder = GeneralRuntimeBuilder::new()
            .executor(executor.clone())
            .model(elaborate(spec_untyped.clone()))
            .input(input_stream)
            .output_writer(output_writer);

        let builder = create_builder_from_config(builder, config);

        let monitor = builder
            .build()
            .await
            .expect("general runtime builder should succeed");

        executor.spawn(monitor.run()).detach();
        let outputs: Vec<(usize, BTreeMap<VarName, Value>)> =
            with_timeout(outputs.enumerate().collect(), 5, "outputs.collect()").await?;
        assert_eq!(
            outputs.len(),
            3,
            "Update both init test failed for config {:?}",
            config,
        );
        assert_eq!(
            outputs,
            vec![
                (0, BTreeMap::from([("z".into(), "y0".into())])),
                (1, BTreeMap::from([("z".into(), "y1".into())])),
                (2, BTreeMap::from([("z".into(), "y2".into())])),
            ],
            "Update both init output mismatch for config {:?}",
            config,
        );
    }
    Ok(())
}

#[apply(async_test)]
async fn test_update_first_x_then_y(executor: Rc<LocalExecutor<'static>>) -> anyhow::Result<()> {
    // TODO: This test only runs on untyped configurations due to update functionality limitations
    for config in TestConfiguration::untyped_configurations() {
        let spec_untyped = ("in x: Str\nin y: Str\nout z: Str\nz = update(x, y)")
            .parse::<DsrvSpecification>()
            .expect("test DSRV specification should parse");

        let x = vec!["x0".into(), "x1".into(), "x2".into(), "x3".into()];
        let y = vec![Value::Deferred, "y1".into(), Value::Deferred, "y3".into()];
        let input_stream = map::input_stream(BTreeMap::from([("x".into(), x), ("y".into(), y)]));
        let (output_writer, outputs) = channel_output(spec_untyped.output_vars().clone()).await;

        let builder = GeneralRuntimeBuilder::new()
            .executor(executor.clone())
            .model(elaborate(spec_untyped.clone()))
            .input(input_stream)
            .output_writer(output_writer);

        let builder = create_builder_from_config(builder, config);

        let monitor = builder
            .build()
            .await
            .expect("general runtime builder should succeed");

        executor.spawn(monitor.run()).detach();
        let outputs: Vec<(usize, BTreeMap<VarName, Value>)> =
            with_timeout(outputs.enumerate().collect(), 5, "outputs.collect()").await?;
        assert_eq!(
            outputs.len(),
            4,
            "Update first x then y test failed for config {:?}",
            config
        );
        assert_eq!(
            outputs,
            vec![
                (0, BTreeMap::from([("z".into(), "x0".into())])),
                (1, BTreeMap::from([("z".into(), "y1".into())])),
                (2, BTreeMap::from([("z".into(), Value::Deferred)])),
                (3, BTreeMap::from([("z".into(), "y3".into())])),
            ],
            "Update first x then y output mismatch for config {:?}",
            config,
        );
    }
    Ok(())
}

#[apply(async_test)]
async fn test_update_defer(executor: Rc<LocalExecutor<'static>>) -> anyhow::Result<()> {
    // TODO: This test only works on untyped_configurations
    for config in TestConfiguration::untyped_configurations() {
        if matches!(
            config,
            TestConfiguration::SemiSyncUntimed | TestConfiguration::SemiSyncTypedUntimed
        ) {
            // Bugs in defer that this runtime does not like
            continue;
        }
        let spec_untyped =
            ("in x: Str\nin e: Expr<Str>\nout z: Str\nz = update(\"def\", defer(e))")
                .parse::<DsrvSpecification>()
                .expect("test DSRV specification should parse");

        let x = vec!["x0".into(), "x1".into(), "x2".into(), "x3".into()];
        let e = vec![Value::Deferred, "x".into(), "x".into(), "x".into()];
        let input_stream = map::input_stream(BTreeMap::from([("x".into(), x), ("e".into(), e)]));
        let (output_writer, outputs) = channel_output(spec_untyped.output_vars().clone()).await;

        let builder = GeneralRuntimeBuilder::new()
            .executor(executor.clone())
            .model(elaborate(spec_untyped.clone()))
            .input(input_stream)
            .output_writer(output_writer);

        let builder = create_builder_from_config(builder, config);

        let monitor = builder
            .build()
            .await
            .expect("general runtime builder should succeed");

        executor.spawn(monitor.run()).detach();
        let outputs: Vec<(usize, BTreeMap<VarName, Value>)> =
            with_timeout(outputs.enumerate().collect(), 5, "outputs.collect()").await?;
        assert_eq!(
            outputs.len(),
            4,
            "Update defer test failed for config {:?}",
            config,
        );
        assert_eq!(
            outputs,
            vec![
                (0, BTreeMap::from([("z".into(), "def".into())])),
                (1, BTreeMap::from([("z".into(), "x1".into())])),
                (2, BTreeMap::from([("z".into(), "x2".into())])),
                (3, BTreeMap::from([("z".into(), "x3".into())])),
            ],
            "Update defer output mismatch for config {:?}",
            config,
        );
    }
    Ok(())
}

#[apply(async_test)]
async fn test_defer_update(executor: Rc<LocalExecutor<'static>>) -> anyhow::Result<()> {
    // TODO: This test only runs on constraints due to defer/update functionality limitations
    for config in TestConfiguration::untyped_configurations() {
        if matches!(
            config,
            TestConfiguration::SemiSyncUntimed | TestConfiguration::SemiSyncTypedUntimed
        ) {
            // Bugs in defer that this runtime does not like
            continue;
        }
        let spec_untyped = ("in x: Str\nin y: Str\nout z: Str\nz = defer(update(x, y))")
            .parse::<DsrvSpecification>()
            .expect("test DSRV specification should parse");

        let x = vec![Value::Deferred, "x".into(), "x_lost".into(), "x_sad".into()];
        let y = vec![
            Value::Deferred,
            "y".into(),
            "y_won!".into(),
            "y_happy".into(),
        ];
        let input_stream = map::input_stream(BTreeMap::from([("x".into(), x), ("y".into(), y)]));
        let (output_writer, outputs) = channel_output(spec_untyped.output_vars().clone()).await;

        let builder = GeneralRuntimeBuilder::new()
            .executor(executor.clone())
            .model(elaborate(spec_untyped.clone()))
            .input(input_stream)
            .output_writer(output_writer);

        let builder = create_builder_from_config(builder, config);

        let monitor = builder
            .build()
            .await
            .expect("general runtime builder should succeed");

        executor.spawn(monitor.run()).detach();
        let outputs: Vec<(usize, BTreeMap<VarName, Value>)> =
            with_timeout(outputs.enumerate().collect(), 5, "outputs.collect()").await?;
        assert_eq!(
            outputs.len(),
            4,
            "Defer update test failed for config {:?}",
            config,
        );
        assert_eq!(
            outputs,
            vec![
                (0, BTreeMap::from([("z".into(), Value::Deferred)])),
                (1, BTreeMap::from([("z".into(), "y".into())])),
                (2, BTreeMap::from([("z".into(), "y_won!".into())])),
                (3, BTreeMap::from([("z".into(), "y_happy".into())])),
            ],
            "Defer update output mismatch for config {:?}",
            config,
        );
    }
    Ok(())
}

// NOTE: While this test is interesting, it cannot work due to how defer is handled.
// When defer receives a prop stream it changes state from being a defer expression into
// the received prop stream. Thus, it cannot be used recursively.
// This is the reason why we also need dynamic for the constraint based runtime.

pub fn constraint_input_stream(vars: impl IntoIterator<Item = VarName>) -> InputStream<Value> {
    let mut input_stream = BTreeMap::new();
    input_stream.insert(
        "x".into(),
        vec![Value::Int(1), Value::Int(3), Value::Int(5)],
    );
    input_stream.insert(
        "y".into(),
        vec![Value::Int(2), Value::Int(4), Value::Int(6)],
    );
    let vars = vars.into_iter().collect::<std::collections::BTreeSet<_>>();
    assert!(vars.iter().all(|var| input_stream.contains_key(var)));
    input_stream.retain(|var, _| vars.contains(var));
    map::input_stream(input_stream)
}

#[ignore = "Cannot have empty spec or inputs"]
#[apply(async_test)]
async fn test_runtime_initialization(executor: Rc<LocalExecutor<'static>>) -> anyhow::Result<()> {
    for config in TestConfiguration::all() {
        let spec_untyped = ("")
            .parse::<DsrvSpecification>()
            .expect("test DSRV specification should parse");

        let input_stream = empty_input_stream();
        let (output_writer, outputs) = channel_output(spec_untyped.output_vars().clone()).await;

        let builder = GeneralRuntimeBuilder::new()
            .executor(executor.clone())
            .model(elaborate(spec_untyped.clone()))
            .input(input_stream)
            .output_writer(output_writer);

        let builder = create_builder_from_config(builder, config);

        let monitor = builder
            .build()
            .await
            .expect("general runtime builder should succeed");

        executor.spawn(monitor.run()).detach();
        let outputs: Vec<(usize, BTreeMap<VarName, Value>)> =
            with_timeout(outputs.enumerate().collect(), 5, "outputs.collect()").await?;
        assert_eq!(
            outputs.len(),
            0,
            "Runtime initialization failed for config {:?}",
            config,
        );
    }
    Ok(())
}

#[apply(async_test)]
async fn test_var(executor: Rc<LocalExecutor<'static>>) -> anyhow::Result<()> {
    for config in TestConfiguration::all() {
        let spec_untyped = ("in x: Int\nout z: Int\nz = x")
            .parse::<DsrvSpecification>()
            .expect("test DSRV specification should parse");

        let input_stream = constraint_input_stream(spec_untyped.input_vars().clone());
        let (output_writer, outputs) = channel_output(spec_untyped.output_vars().clone()).await;

        let builder = GeneralRuntimeBuilder::new()
            .executor(executor.clone())
            .model(elaborate(spec_untyped.clone()))
            .input(input_stream)
            .output_writer(output_writer);

        let builder = create_builder_from_config(builder, config);

        let monitor = builder
            .build()
            .await
            .expect("general runtime builder should succeed");

        executor.spawn(monitor.run()).detach();
        let outputs: Vec<(usize, BTreeMap<VarName, Value>)> =
            with_timeout(outputs.enumerate().collect(), 5, "outputs.collect()").await?;
        assert_eq!(
            outputs.len(),
            3,
            "Variable test failed for config {:?}",
            config,
        );
        assert_eq!(
            outputs,
            vec![
                (0, BTreeMap::from([("z".into(), 1.into())])),
                (1, BTreeMap::from([("z".into(), 3.into())])),
                (2, BTreeMap::from([("z".into(), 5.into())])),
            ],
            "Variable test output mismatch for config {:?}",
            config,
        );
    }
    Ok(())
}

#[apply(async_test)]
async fn test_literal_expression(executor: Rc<LocalExecutor<'static>>) -> anyhow::Result<()> {
    for config in TestConfiguration::all() {
        let spec_untyped = ("out z: Int\nz = 42")
            .parse::<DsrvSpecification>()
            .expect("test DSRV specification should parse");

        let input_stream = constraint_input_stream(spec_untyped.input_vars().clone());
        let (output_writer, outputs) = channel_output(spec_untyped.output_vars().clone()).await;

        let builder = GeneralRuntimeBuilder::new()
            .executor(executor.clone())
            .model(elaborate(spec_untyped.clone()))
            .input(input_stream)
            .output_writer(output_writer);

        let builder = create_builder_from_config(builder, config);

        let monitor = builder
            .build()
            .await
            .expect("general runtime builder should succeed");

        executor.spawn(monitor.run()).detach();
        let outputs: Vec<(usize, BTreeMap<VarName, Value>)> = with_timeout(
            outputs.take(3).enumerate().collect(),
            5,
            "outputs.collect()",
        )
        .await?;
        assert_eq!(
            outputs.len(),
            3,
            "Literal expression test failed for config {:?}",
            config,
        );
        assert_eq!(
            outputs,
            vec![
                (0, BTreeMap::from([("z".into(), 42.into())])),
                (1, BTreeMap::from([("z".into(), 42.into())])),
                (2, BTreeMap::from([("z".into(), 42.into())])),
            ],
            "Literal expression output mismatch for config {:?}",
            config,
        );
    }
    Ok(())
}

#[apply(async_test)]
async fn test_addition(executor: Rc<LocalExecutor<'static>>) -> anyhow::Result<()> {
    for config in TestConfiguration::all() {
        let spec_untyped = ("in x: Int\nout z: Int\nz = x + 1")
            .parse::<DsrvSpecification>()
            .expect("test DSRV specification should parse");

        let input_stream = constraint_input_stream(spec_untyped.input_vars().clone());
        let (output_writer, outputs) = channel_output(spec_untyped.output_vars().clone()).await;

        let builder = GeneralRuntimeBuilder::new()
            .executor(executor.clone())
            .model(elaborate(spec_untyped.clone()))
            .input(input_stream)
            .output_writer(output_writer);

        let builder = create_builder_from_config(builder, config);

        let monitor = builder
            .build()
            .await
            .expect("general runtime builder should succeed");

        executor.spawn(monitor.run()).detach();
        let outputs: Vec<(usize, BTreeMap<VarName, Value>)> =
            with_timeout(outputs.enumerate().collect(), 5, "outputs.collect()").await?;
        assert_eq!(
            outputs.len(),
            3,
            "Addition test failed for config {:?}",
            config,
        );
        assert_eq!(
            outputs,
            vec![
                (0, BTreeMap::from([("z".into(), 2.into())])),
                (1, BTreeMap::from([("z".into(), 4.into())])),
                (2, BTreeMap::from([("z".into(), 6.into())])),
            ],
            "Addition output mismatch for config {:?}",
            config,
        );
    }
    Ok(())
}

#[apply(async_test)]
async fn test_subtraction(executor: Rc<LocalExecutor<'static>>) -> anyhow::Result<()> {
    for config in TestConfiguration::all() {
        let spec_untyped = ("in x: Int\nout z: Int\nz = x - 10")
            .parse::<DsrvSpecification>()
            .expect("test DSRV specification should parse");

        let input_stream = constraint_input_stream(spec_untyped.input_vars().clone());
        let (output_writer, outputs) = channel_output(spec_untyped.output_vars().clone()).await;

        let builder = GeneralRuntimeBuilder::new()
            .executor(executor.clone())
            .model(elaborate(spec_untyped.clone()))
            .input(input_stream)
            .output_writer(output_writer);

        let builder = create_builder_from_config(builder, config);

        let monitor = builder
            .build()
            .await
            .expect("general runtime builder should succeed");

        executor.spawn(monitor.run()).detach();
        let outputs: Vec<(usize, BTreeMap<VarName, Value>)> =
            with_timeout(outputs.enumerate().collect(), 5, "outputs.collect()").await?;
        assert_eq!(
            outputs.len(),
            3,
            "Subtraction test failed for config {:?}",
            config
        );
        assert_eq!(
            outputs,
            vec![
                (0, BTreeMap::from([("z".into(), Value::Int(-9))])),
                (1, BTreeMap::from([("z".into(), Value::Int(-7))])),
                (2, BTreeMap::from([("z".into(), Value::Int(-5))])),
            ],
            "Subtraction output mismatch for config {:?}",
            config
        );
    }
    Ok(())
}

#[apply(async_test)]
async fn test_index_past_mult_dependencies(
    executor: Rc<LocalExecutor<'static>>,
) -> anyhow::Result<()> {
    for config in TestConfiguration::all() {
        let spec_untyped = ("in x: Int\nout z1: Int\nout z2: Int\nz2 = x[2]\nz1 = x[1]")
            .parse::<DsrvSpecification>()
            .expect("test DSRV specification should parse");

        let input_stream = constraint_input_stream(spec_untyped.input_vars().clone());
        let (output_writer, outputs) = channel_output(spec_untyped.output_vars().clone()).await;

        let builder = GeneralRuntimeBuilder::new()
            .executor(executor.clone())
            .model(elaborate(spec_untyped.clone()))
            .input(input_stream)
            .output_writer(output_writer);

        let builder = create_builder_from_config(builder, config);

        let monitor = builder
            .build()
            .await
            .expect("general runtime builder should succeed");

        executor.spawn(monitor.run()).detach();
        let outputs: Vec<(usize, BTreeMap<VarName, Value>)> =
            with_timeout(outputs.enumerate().collect(), 5, "outputs.collect()").await?;
        assert_eq!(
            outputs.len(),
            4,
            "Index past mult dependencies test failed for config {:?}",
            config
        );
        assert_eq!(
            &outputs[0..3],
            vec![
                (
                    0,
                    BTreeMap::from([
                        ("z1".into(), Value::Deferred),
                        ("z2".into(), Value::Deferred)
                    ])
                ),
                (
                    1,
                    BTreeMap::from([("z1".into(), 1.into()), ("z2".into(), Value::Deferred)])
                ),
                (
                    2,
                    BTreeMap::from([("z1".into(), 3.into()), ("z2".into(), 1.into())])
                ),
            ],
            "Index past mult dependencies output mismatch for config {:?}",
            config
        );
    }
    Ok(())
}

#[apply(async_test)]
async fn test_if_else_expression(executor: Rc<LocalExecutor<'static>>) -> anyhow::Result<()> {
    for config in TestConfiguration::all() {
        let spec_untyped = ("in x: Bool\nin y: Bool\nout z: Bool\nz = if(x) then y else false")
            .parse::<DsrvSpecification>()
            .expect("test DSRV specification should parse");

        let input_stream = boolean_pair_input_stream();
        let (output_writer, outputs) = channel_output(spec_untyped.output_vars().clone()).await;

        let builder = GeneralRuntimeBuilder::new()
            .executor(executor.clone())
            .model(elaborate(spec_untyped.clone()))
            .input(input_stream)
            .output_writer(output_writer);

        let builder = create_builder_from_config(builder, config);

        let monitor = builder
            .build()
            .await
            .expect("general runtime builder should succeed");

        executor.spawn(monitor.run()).detach();
        let outputs: Vec<(usize, BTreeMap<VarName, Value>)> =
            with_timeout(outputs.enumerate().collect(), 5, "outputs.collect()").await?;
        assert_eq!(
            outputs.len(),
            3,
            "If-else expression test failed for config {:?}",
            config
        );
        assert_eq!(
            outputs,
            vec![
                (0, BTreeMap::from([("z".into(), true.into())])),
                (1, BTreeMap::from([("z".into(), false.into())])),
                (2, BTreeMap::from([("z".into(), false.into())])),
            ],
            "If-else expression output mismatch for config {:?}",
            config
        );
    }
    Ok(())
}

#[apply(async_test)]
async fn test_string_append(executor: Rc<LocalExecutor<'static>>) -> anyhow::Result<()> {
    for config in TestConfiguration::all() {
        let spec_untyped = ("in x: Str\nin y: Str\nout z: Str\nz = x ++ y")
            .parse::<DsrvSpecification>()
            .expect("test DSRV specification should parse");

        let input_stream = string_pair_input_stream();
        let (output_writer, outputs) = channel_output(spec_untyped.output_vars().clone()).await;

        let builder = GeneralRuntimeBuilder::new()
            .executor(executor.clone())
            .model(elaborate(spec_untyped.clone()))
            .input(input_stream)
            .output_writer(output_writer);

        let builder = create_builder_from_config(builder, config);

        let monitor = builder
            .build()
            .await
            .expect("general runtime builder should succeed");

        executor.spawn(monitor.run()).detach();
        let outputs: Vec<(usize, BTreeMap<VarName, Value>)> =
            with_timeout(outputs.enumerate().collect(), 5, "outputs.collect()").await?;
        assert_eq!(
            outputs.len(),
            2,
            "String append test failed for config {:?}",
            config
        );
        assert_eq!(
            outputs,
            vec![
                (0, BTreeMap::from([("z".into(), "ab".into())])),
                (1, BTreeMap::from([("z".into(), "cd".into())])),
            ],
            "String append output mismatch for config {:?}",
            config
        );
    }
    Ok(())
}

#[apply(async_test)]
async fn test_default_no_deferred(executor: Rc<LocalExecutor<'static>>) -> anyhow::Result<()> {
    for config in TestConfiguration::all() {
        let spec_untyped = ("in x: Int\nout z: Int\nz = default(x, 42)")
            .parse::<DsrvSpecification>()
            .expect("test DSRV specification should parse");

        let input_stream = constraint_input_stream(spec_untyped.input_vars().clone());
        let (output_writer, outputs) = channel_output(spec_untyped.output_vars().clone()).await;

        let builder = GeneralRuntimeBuilder::new()
            .executor(executor.clone())
            .model(elaborate(spec_untyped.clone()))
            .input(input_stream)
            .output_writer(output_writer);

        let builder = create_builder_from_config(builder, config);

        let monitor = builder
            .build()
            .await
            .expect("general runtime builder should succeed");

        executor.spawn(monitor.run()).detach();
        let outputs: Vec<(usize, BTreeMap<VarName, Value>)> =
            with_timeout(outputs.enumerate().collect(), 5, "outputs.collect()").await?;
        assert_eq!(
            outputs.len(),
            3,
            "Default no deferred test failed for config {:?}",
            config
        );
        assert_eq!(
            outputs,
            vec![
                (0, BTreeMap::from([("z".into(), 1.into())])),
                (1, BTreeMap::from([("z".into(), 3.into())])),
                (2, BTreeMap::from([("z".into(), 5.into())])),
            ],
            "Default no deferred output mismatch for config {:?}",
            config
        );
    }
    Ok(())
}

#[apply(async_test)]
async fn test_default_all_deferred(executor: Rc<LocalExecutor<'static>>) -> anyhow::Result<()> {
    for config in TestConfiguration::all() {
        let spec_untyped = ("in x: Int\nout z: Int\nz = default(x, 42)")
            .parse::<DsrvSpecification>()
            .expect("test DSRV specification should parse");

        let input_stream = map::input_stream(BTreeMap::from([(
            "x".into(),
            vec![Value::Deferred, Value::Deferred, Value::Deferred],
        )]));
        let (output_writer, outputs) = channel_output(spec_untyped.output_vars().clone()).await;

        let builder = GeneralRuntimeBuilder::new()
            .executor(executor.clone())
            .model(elaborate(spec_untyped.clone()))
            .input(input_stream)
            .output_writer(output_writer);

        let builder = create_builder_from_config(builder, config);

        let monitor = builder
            .build()
            .await
            .expect("general runtime builder should succeed");

        executor.spawn(monitor.run()).detach();
        let outputs: Vec<(usize, BTreeMap<VarName, Value>)> =
            with_timeout(outputs.enumerate().collect(), 5, "outputs.collect()").await?;
        assert_eq!(
            outputs.len(),
            3,
            "Default all deferred test failed for config {:?}",
            config
        );
        assert_eq!(
            outputs,
            vec![
                (0, BTreeMap::from([("z".into(), 42.into())])),
                (1, BTreeMap::from([("z".into(), 42.into())])),
                (2, BTreeMap::from([("z".into(), 42.into())])),
            ],
            "Default all deferred output mismatch for config {:?}",
            config
        );
    }
    Ok(())
}

#[apply(async_test)]
async fn test_default_one_deferred(executor: Rc<LocalExecutor<'static>>) -> anyhow::Result<()> {
    for config in TestConfiguration::all() {
        let spec_untyped = ("in x: Int\nout z: Int\nz = default(x, 42)")
            .parse::<DsrvSpecification>()
            .expect("test DSRV specification should parse");

        let input_stream = map::input_stream(BTreeMap::from([(
            "x".into(),
            vec![1.into(), Value::Deferred, 5.into()],
        )]));
        let (output_writer, outputs) = channel_output(spec_untyped.output_vars().clone()).await;

        let builder = GeneralRuntimeBuilder::new()
            .executor(executor.clone())
            .model(elaborate(spec_untyped.clone()))
            .input(input_stream)
            .output_writer(output_writer);

        let builder = create_builder_from_config(builder, config);

        let monitor = builder
            .build()
            .await
            .expect("general runtime builder should succeed");

        executor.spawn(monitor.run()).detach();
        let outputs: Vec<(usize, BTreeMap<VarName, Value>)> =
            with_timeout(outputs.enumerate().collect(), 5, "outputs.collect()").await?;
        assert_eq!(
            outputs.len(),
            3,
            "Default one deferred test failed for config {:?}",
            config
        );
        assert_eq!(
            outputs,
            vec![
                (0, BTreeMap::from([("z".into(), 1.into())])),
                (1, BTreeMap::from([("z".into(), 42.into())])),
                (2, BTreeMap::from([("z".into(), 5.into())])),
            ],
            "Default one deferred output mismatch for config {:?}",
            config
        );
    }
    Ok(())
}

#[apply(async_test)]
async fn test_counter(executor: Rc<LocalExecutor<'static>>) -> anyhow::Result<()> {
    for config in TestConfiguration::all() {
        let spec_untyped = ("out x: Int\nx = 1 + default(x[1], 0)")
            .parse::<DsrvSpecification>()
            .expect("test DSRV specification should parse");

        let input_stream = empty_input_stream();
        let (output_writer, outputs) = channel_output(spec_untyped.output_vars().clone()).await;

        let builder = GeneralRuntimeBuilder::new()
            .executor(executor.clone())
            .model(elaborate(spec_untyped.clone()))
            .input(input_stream)
            .output_writer(output_writer);

        let builder = create_builder_from_config(builder, config);

        let monitor = builder
            .build()
            .await
            .expect("general runtime builder should succeed");

        executor.spawn(monitor.run()).detach();
        let outputs: Vec<(usize, BTreeMap<VarName, Value>)> = with_timeout(
            outputs.take(4).enumerate().collect(),
            5,
            "outputs.collect()",
        )
        .await?;
        assert_eq!(
            outputs.len(),
            4,
            "Counter test failed for config {:?}",
            config
        );
        assert_eq!(
            outputs,
            vec![
                (0, BTreeMap::from([("x".into(), 1.into())])),
                (1, BTreeMap::from([("x".into(), 2.into())])),
                (2, BTreeMap::from([("x".into(), 3.into())])),
                (3, BTreeMap::from([("x".into(), 4.into())])),
            ],
            "Counter output mismatch for config {:?}",
            config
        );
    }
    Ok(())
}

#[apply(async_test)]
async fn test_simple_add_monitor_does_not_go_away(
    executor: Rc<LocalExecutor<'static>>,
) -> anyhow::Result<()> {
    for config in TestConfiguration::all() {
        // Common specification for all configurations
        let spec_untyped = (spec_simple_add_monitor_typed())
            .parse::<DsrvSpecification>()
            .expect("test DSRV specification should parse");

        // Create fresh input streams for each test iteration
        let input_stream = integer_pair_input_stream();

        // Test that monitor continues to work even after output handler goes out of scope
        let outputs = {
            // Create output handler based on configuration
            let (output_writer, outputs) = channel_output(spec_untyped.output_vars().clone()).await;

            // Build base monitor with common settings
            let builder = GeneralRuntimeBuilder::new()
                .executor(executor.clone())
                .model(elaborate(spec_untyped.clone()))
                .input(input_stream)
                .output_writer(output_writer);

            // Apply configuration-specific settings
            let builder = create_builder_from_config(builder, config);
            let monitor = builder
                .build()
                .await
                .expect("general runtime builder should succeed");

            // Start monitor and return outputs stream
            executor.spawn(monitor.run()).detach();
            outputs
            // output_writer goes out of scope here, but monitor should continue
        };

        // Collect results after output handler has been dropped
        let result: Vec<(usize, BTreeMap<VarName, Value>)> =
            with_timeout(outputs.enumerate().collect(), 5, "outputs.collect").await?;

        // Assert expected results - monitor should persist and produce correct outputs
        assert_eq!(
            result,
            vec![
                (0, BTreeMap::from([("z".into(), Value::Int(3))])),
                (1, BTreeMap::from([("z".into(), Value::Int(7))])),
            ],
            "Monitor persistence failed for config {:?}",
            config
        );
    }
    Ok(())
}

#[apply(async_test)]
async fn test_simple_add_monitor_large_input(
    executor: Rc<LocalExecutor<'static>>,
) -> anyhow::Result<()> {
    for config in TestConfiguration::all() {
        // Common specification for all configurations
        let spec_untyped = (spec_simple_add_monitor_typed())
            .parse::<DsrvSpecification>()
            .expect("test DSRV specification should parse");

        // Create fresh input streams for each test iteration (100 elements)
        let input_stream = trustworthiness_checker::dsrv_fixtures::simple_add_input_stream(100);

        // Create output handler based on configuration
        let (output_writer, outputs) = channel_output(spec_untyped.output_vars().clone()).await;

        // Build base monitor with common settings
        let builder = GeneralRuntimeBuilder::new()
            .executor(executor.clone())
            .model(elaborate(spec_untyped.clone()))
            .input(input_stream)
            .output_writer(output_writer);

        // Apply configuration-specific settings
        let builder = create_builder_from_config(builder, config);

        let monitor = builder
            .build()
            .await
            .expect("general runtime builder should succeed");

        // Run monitor and collect results
        executor.spawn(monitor.run()).detach();
        let result: Vec<(usize, BTreeMap<VarName, Value>)> =
            with_timeout(outputs.enumerate().collect(), 5, "outputs.collect").await?;

        // Assert that large input produces expected number of outputs
        assert_eq!(
            result.len(),
            100,
            "Expected 100 outputs for large input, got {} for config {:?}",
            result.len(),
            config
        );

        // Verify outputs are correct (z = x + y where x=2*i, y=2*i+1, so z=4*i+1)
        for (i, (time, values)) in result.iter().enumerate() {
            assert_eq!(*time, i, "Output time should match index");
            assert_eq!(values.len(), 1, "Should have exactly one output value");
            let expected = BTreeMap::from([("z".into(), Value::Int(4 * (i as i64) + 1))]);
            assert_eq!(
                *values, expected,
                "Output at time {} should be {:?}, got {:?} for config {:?}",
                i, expected, values, config
            );
        }
    }
    Ok(())
}

pub fn simple_add_input_stream() -> InputStream<Value> {
    let mut input_stream = BTreeMap::new();
    input_stream.insert("x".into(), vec![Value::Int(1), 3.into()]);
    input_stream.insert("y".into(), vec![Value::Int(2), 4.into()]);
    map::input_stream(input_stream)
}

pub fn constraint_style_input_stream() -> InputStream<Value> {
    let mut input_stream = BTreeMap::new();
    input_stream.insert("x".into(), vec![Value::Int(1), 3.into(), 5.into()]);
    input_stream.insert("y".into(), vec![Value::Int(2), 4.into(), 6.into()]);
    map::input_stream(input_stream)
}

#[apply(async_test)]
async fn test_simple_add_monitor(executor: Rc<LocalExecutor<'static>>) -> anyhow::Result<()> {
    for config in TestConfiguration::all() {
        let spec_untyped = (spec_simple_add_monitor_typed())
            .parse::<DsrvSpecification>()
            .expect("test DSRV specification should parse");

        let input_stream = integer_pair_input_stream();

        let (output_writer, outputs) = channel_output(spec_untyped.output_vars().clone()).await;

        let builder = GeneralRuntimeBuilder::new()
            .executor(executor.clone())
            .model(elaborate(spec_untyped.clone()))
            .input(input_stream)
            .output_writer(output_writer);

        let builder = create_builder_from_config(builder, config);

        let monitor = builder
            .build()
            .await
            .expect("general runtime builder should succeed");

        executor.spawn(monitor.run()).detach();
        let result: Vec<(usize, BTreeMap<VarName, Value>)> =
            with_timeout(outputs.enumerate().collect(), 5, "outputs.collect").await?;

        assert_eq!(
            result,
            vec![
                (0, BTreeMap::from([("z".into(), Value::Int(3))])),
                (1, BTreeMap::from([("z".into(), Value::Int(7))])),
            ]
        );
    }
    Ok(())
}

/// Verify that the untyped semantics (AsyncUntimed, SemiSyncUntimed) works with
/// specifications that have no type annotations (since type annotations are used
/// for most tests)
#[apply(async_test)]
async fn test_simple_add_monitor_untyped_spec(
    executor: Rc<LocalExecutor<'static>>,
) -> anyhow::Result<()> {
    for config in TestConfiguration::untyped_configurations() {
        let spec = (spec_simple_add_monitor())
            .parse::<DsrvSpecification>()
            .expect("test DSRV specification should parse");

        let input_stream = integer_pair_input_stream();

        let (output_writer, outputs) = channel_output(spec.output_vars().clone()).await;

        let builder = GeneralRuntimeBuilder::new()
            .executor(executor.clone())
            .model(elaborate(spec.clone()))
            .input(input_stream)
            .output_writer(output_writer);

        let builder = create_builder_from_config(builder, config);

        let monitor = builder
            .build()
            .await
            .expect("general runtime builder should succeed");

        executor.spawn(monitor.run()).detach();
        let result: Vec<(usize, BTreeMap<VarName, Value>)> =
            with_timeout(outputs.enumerate().collect(), 5, "outputs.collect").await?;

        assert_eq!(
            result,
            vec![
                (0, BTreeMap::from([("z".into(), Value::Int(3))])),
                (1, BTreeMap::from([("z".into(), Value::Int(7))])),
            ],
            "Untyped spec failed for config {:?}",
            config,
        );
    }
    Ok(())
}

/// Verify that the untyped semantics (AsyncUntimed, SemiSyncUntimed) works with
/// specifications that have no type annotations and which involve defer
/// for most tests)
#[apply(async_test)]
async fn test_defer_untyped_spec(executor: Rc<LocalExecutor<'static>>) -> anyhow::Result<()> {
    for config in TestConfiguration::untyped_configurations() {
        if config == TestConfiguration::SemiSyncUntimed {
            continue;
        }
        let spec = ("in x: Int\nin e: Expr<Int>\nout z: Int\nz = defer(e)")
            .parse::<DsrvSpecification>()
            .expect("test DSRV specification should parse");

        let x = vec![0.into(), 1.into(), 2.into()];
        let e = vec!["x + 1".into(), "x + 2".into(), "x + 3".into()];
        let input_stream = map::input_stream(BTreeMap::from([("x".into(), x), ("e".into(), e)]));
        let (output_writer, outputs) = channel_output(spec.output_vars().clone()).await;

        let builder = GeneralRuntimeBuilder::new()
            .executor(executor.clone())
            .model(elaborate(spec.clone()))
            .input(input_stream)
            .output_writer(output_writer);

        let builder = create_builder_from_config(builder, config);

        let monitor = builder
            .build()
            .await
            .expect("general runtime builder should succeed");

        executor.spawn(monitor.run()).detach();
        let result: Vec<(usize, BTreeMap<VarName, Value>)> =
            with_timeout(outputs.enumerate().collect(), 5, "outputs.collect").await?;

        assert_eq!(
            result,
            vec![
                (0, BTreeMap::from([("z".into(), 1.into())])),
                (1, BTreeMap::from([("z".into(), 2.into())])),
                (2, BTreeMap::from([("z".into(), 3.into())])),
            ],
            "Untyped defer spec failed for config {:?}",
            config,
        );
    }
    Ok(())
}

/// Verify that the untyped semantics works with an annotation-free spec with dynamic
#[apply(async_test)]
async fn test_dynamic_untyped_spec(executor: Rc<LocalExecutor<'static>>) -> anyhow::Result<()> {
    for config in TestConfiguration::untyped_configurations() {
        let spec = ("in x: Int
             in y: Int
             in s: Expr<Int>
             out z: Int
             out w: Int
             z = x + y
             w = dynamic(s)")
            .parse::<DsrvSpecification>()
            .expect("test DSRV specification should parse");

        let input_stream = dynamic_expression_input_stream();
        let (output_writer, outputs) = channel_output(spec.output_vars().clone()).await;

        let builder = GeneralRuntimeBuilder::new()
            .executor(executor.clone())
            .model(elaborate(spec.clone()))
            .input(input_stream)
            .output_writer(output_writer);

        let builder = create_builder_from_config(builder, config);

        let monitor = builder
            .build()
            .await
            .expect("general runtime builder should succeed");

        executor.spawn(monitor.run()).detach();
        let result: Vec<(usize, BTreeMap<VarName, Value>)> =
            with_timeout(outputs.enumerate().collect(), 5, "outputs.collect").await?;

        assert_eq!(
            result,
            vec![
                (
                    0,
                    BTreeMap::from([("z".into(), Value::Int(3)), ("w".into(), Value::Int(3))])
                ),
                (
                    1,
                    BTreeMap::from([("z".into(), Value::Int(7)), ("w".into(), Value::Int(7))])
                ),
            ],
            "Untyped dynamic spec failed for config {:?}",
            config,
        );
    }
    Ok(())
}

#[apply(async_test)]
async fn test_simple_modulo_monitor(executor: Rc<LocalExecutor<'static>>) -> anyhow::Result<()> {
    for config in TestConfiguration::all() {
        let spec_untyped = ("in x: Int
             in y: Int
             out z: Int
             z = y % x")
            .parse::<DsrvSpecification>()
            .expect("test DSRV specification should parse");

        let input_stream = integer_pair_input_stream();

        let (output_writer, outputs) = channel_output(spec_untyped.output_vars().clone()).await;

        let builder = GeneralRuntimeBuilder::new()
            .executor(executor.clone())
            .model(elaborate(spec_untyped.clone()))
            .input(input_stream)
            .output_writer(output_writer);

        let builder = create_builder_from_config(builder, config);

        let monitor = builder
            .build()
            .await
            .expect("general runtime builder should succeed");

        executor.spawn(monitor.run()).detach();
        let result: Vec<(usize, BTreeMap<VarName, Value>)> =
            with_timeout(outputs.enumerate().collect(), 5, "outputs.collect").await?;

        // Assert based on configuration expectations
        match config {
            TestConfiguration::AsyncUntimed
            | TestConfiguration::AsyncTypedUntimed
            | TestConfiguration::SemiSyncUntimed
            | TestConfiguration::SemiSyncTypedUntimed => {
                assert_eq!(
                    result,
                    vec![
                        (0, BTreeMap::from([("z".into(), Value::Int(0))])),
                        (1, BTreeMap::from([("z".into(), Value::Int(1))])),
                    ]
                );
            }
        }
    }
    Ok(())
}

#[apply(async_test)]
async fn test_simple_add_monitor_float(executor: Rc<LocalExecutor<'static>>) -> anyhow::Result<()> {
    for config in TestConfiguration::async_configurations() {
        let spec_untyped = (spec_simple_add_monitor_typed_float())
            .parse::<DsrvSpecification>()
            .expect("test DSRV specification should parse");

        let input_stream = float_pair_input_stream();

        let (output_writer, outputs) = channel_output(spec_untyped.output_vars().clone()).await;

        let builder = GeneralRuntimeBuilder::new()
            .executor(executor.clone())
            .model(elaborate(spec_untyped.clone()))
            .input(input_stream)
            .output_writer(output_writer);

        let builder = create_builder_from_config(builder, config);

        let monitor = builder
            .build()
            .await
            .expect("general runtime builder should succeed");

        executor.spawn(monitor.run()).detach();
        let result: Vec<(usize, BTreeMap<VarName, Value>)> =
            with_timeout(outputs.enumerate().collect(), 5, "outputs.collect").await?;

        assert_eq!(result.len(), 2);
        match *result[0].1.get(&VarName::new("z")).unwrap() {
            Value::Float(f) => assert_abs_diff_eq!(f, 3.7, epsilon = 1e-4),
            _ => panic!("Expected float"),
        }
        match *result[1].1.get(&VarName::new("z")).unwrap() {
            Value::Float(f) => assert_abs_diff_eq!(f, 7.7, epsilon = 1e-4),
            _ => panic!("Expected float"),
        }
    }
    Ok(())
}

#[apply(async_test)]
async fn test_count_monitor_sequential_dataflow_runs(
    executor: Rc<LocalExecutor<'static>>,
) -> anyhow::Result<()> {
    // Test running default Dataflow monitors sequentially to clean completion.
    for semantics in [Semantics::Untimed, Semantics::TypedUntimed] {
        // First run
        {
            let input_stream = map::input_stream(BTreeMap::from([(
                "tick".into(),
                vec![0.into(), 1.into(), 2.into(), 3.into()],
            )]));
            let spec_untyped = ("in tick: Int\nout x: Int\nx = 1 + default(x[1], 0)")
                .parse::<DsrvSpecification>()
                .expect("test DSRV specification should parse");

            let (output_writer, outputs) = channel_output(spec_untyped.output_vars().clone()).await;

            let monitor = GeneralRuntimeBuilder::new()
                .executor(executor.clone())
                .model(elaborate(spec_untyped.clone()))
                .input(input_stream)
                .output_writer(output_writer)
                .semantics(semantics)
                .build()
                .await
                .expect("general runtime builder should succeed");

            let monitor_task = executor.spawn(monitor.run());
            let result: Vec<(usize, BTreeMap<VarName, Value>)> =
                with_timeout(outputs.take(4).enumerate().collect(), 5, "outputs.collect").await?;

            monitor_task
                .await
                .expect("first Dataflow monitor should complete cleanly");

            assert_eq!(
                result,
                vec![
                    (0, BTreeMap::from([("x".into(), Value::Int(1))])),
                    (1, BTreeMap::from([("x".into(), Value::Int(2))])),
                    (2, BTreeMap::from([("x".into(), Value::Int(3))])),
                    (3, BTreeMap::from([("x".into(), Value::Int(4))])),
                ],
                "First run failed for semantics {:?}",
                semantics,
            );
        }

        // Second run on the same executor should also complete cleanly.
        {
            let input_stream = map::input_stream(BTreeMap::from([(
                "tick".into(),
                vec![0.into(), 1.into(), 2.into(), 3.into()],
            )]));
            let spec_untyped = ("in tick: Int\nout x: Int\nx = 1 + default(x[1], 0)")
                .parse::<DsrvSpecification>()
                .expect("test DSRV specification should parse");

            let (output_writer, outputs) = channel_output(spec_untyped.output_vars().clone()).await;

            let monitor = GeneralRuntimeBuilder::new()
                .executor(executor.clone())
                .model(elaborate(spec_untyped.clone()))
                .input(input_stream)
                .output_writer(output_writer)
                .semantics(semantics)
                .build()
                .await
                .expect("general runtime builder should succeed");

            let monitor_task = executor.spawn(monitor.run());
            let result: Vec<(usize, BTreeMap<VarName, Value>)> =
                with_timeout(outputs.take(4).enumerate().collect(), 5, "outputs.collect").await?;

            monitor_task
                .await
                .expect("second Dataflow monitor should complete cleanly");

            assert_eq!(
                result,
                vec![
                    (0, BTreeMap::from([("x".into(), Value::Int(1))])),
                    (1, BTreeMap::from([("x".into(), Value::Int(2))])),
                    (2, BTreeMap::from([("x".into(), Value::Int(3))])),
                    (3, BTreeMap::from([("x".into(), Value::Int(4))])),
                ],
                "Second run failed for semantics {:?}",
                semantics,
            );
        }
    }
    Ok(())
}

#[apply(async_test)]
async fn test_direct_varmanager_cancellation(
    executor: Rc<LocalExecutor<'static>>,
) -> anyhow::Result<()> {
    use async_stream::stream;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use trustworthiness_checker::utils::cancellation_token::CancellationToken;

    // Create a cancellation token and an infinite input stream
    let cancellation_token = CancellationToken::new();
    let running = Arc::new(AtomicBool::new(true));
    let running_clone = running.clone();

    let input_stream = Box::pin(stream! {
        let mut counter = 0;
        while running_clone.load(Ordering::Relaxed) {
            yield Value::Int(counter);
            counter += 1;
            smol::Timer::after(std::time::Duration::from_millis(10)).await;
        }
    });

    // Create VarManager directly with cancellation token
    let mut var_manager = trustworthiness_checker::runtime::asynchronous::VarManager::new(
        executor.clone(),
        "test_var".into(),
        input_stream,
        cancellation_token.clone(),
    );

    // Subscribe to get some output
    let output_stream = var_manager.subscribe();

    // Start the var manager
    let var_manager_task = executor.spawn(var_manager.run());

    // Collect a few values
    let mut values = Vec::new();
    let mut output_stream = output_stream;
    for _ in 0..3 {
        if let Some(value) = output_stream.next().await {
            values.push(value);
        }
    }

    // Verify we got some values
    assert_eq!(values.len(), 3);

    // Now cancel the token
    cancellation_token.cancel();
    running.store(false, Ordering::Relaxed);

    // The var manager task should complete soon due to cancellation
    // Use select to race the task completion against a timeout
    use futures::{FutureExt, select};
    let timeout_fut = smol::Timer::after(std::time::Duration::from_millis(500));

    let completed = select! {
        _ = FutureExt::fuse(var_manager_task) => true,
        _ = FutureExt::fuse(timeout_fut) => false,
    };

    // The task should have completed due to cancellation
    assert!(
        completed,
        "VarManager should have stopped due to cancellation"
    );
    Ok(())
}

#[apply(async_test)]
async fn test_dataflow_early_output_receiver_close(
    executor: Rc<LocalExecutor<'static>>,
) -> anyhow::Result<()> {
    // Closing the output receiver early intentionally stops the Dataflow monitor.
    for semantics in [Semantics::Untimed, Semantics::TypedUntimed] {
        let input_stream = map::input_stream(BTreeMap::from([(
            "tick".into(),
            vec![0.into(), 1.into(), 2.into(), 3.into()],
        )]));
        let spec_untyped = ("in tick: Int\nout x: Int\nx = 1 + default(x[1], 0)")
            .parse::<DsrvSpecification>()
            .expect("test DSRV specification should parse");

        let (output_writer, outputs) = channel_output(spec_untyped.output_vars().clone()).await;

        let monitor = GeneralRuntimeBuilder::new()
            .executor(executor.clone())
            .model(elaborate(spec_untyped.clone()))
            .input(input_stream)
            .output_writer(output_writer)
            .semantics(semantics)
            .build()
            .await
            .expect("general runtime builder should succeed");

        let monitor_task = executor.spawn(monitor.run());

        // Take only two values, then close the output receiver.
        let result: Vec<(usize, BTreeMap<VarName, Value>)> =
            with_timeout(outputs.take(2).enumerate().collect(), 5, "outputs.collect").await?;

        assert_eq!(
            result,
            vec![
                (0, BTreeMap::from([("x".into(), Value::Int(1))])),
                (1, BTreeMap::from([("x".into(), Value::Int(2))])),
            ],
            "Early output close failed for semantics {:?}",
            semantics,
        );

        monitor_task
            .await
            .expect("Dataflow monitor should stop cleanly when its output receiver closes");
    }
    Ok(())
}

#[apply(async_test)]
async fn test_count_monitor(executor: Rc<LocalExecutor<'static>>) -> anyhow::Result<()> {
    for config in TestConfiguration::all() {
        // Use different specifications based on configuration to ensure type compatibility
        let spec_untyped = ("out x: Int\nx = 1 + default(x[1], 0)")
            .parse::<DsrvSpecification>()
            .expect("test DSRV specification should parse");

        // Create fresh input streams for each test iteration (empty for count monitor)
        let input_stream = map::input_stream(BTreeMap::new());

        // Create output handler based on configuration
        let (output_writer, outputs) = channel_output(spec_untyped.output_vars().clone()).await;

        // Build base monitor with common settings
        let builder = GeneralRuntimeBuilder::new()
            .executor(executor.clone())
            .model(elaborate(spec_untyped.clone()))
            .input(input_stream)
            .output_writer(output_writer);

        // Apply configuration-specific settings
        let builder = create_builder_from_config(builder, config);

        let monitor = builder
            .build()
            .await
            .expect("general runtime builder should succeed");

        // Run monitor and collect results
        executor.spawn(monitor.run()).detach();
        let result: Vec<(usize, BTreeMap<VarName, Value>)> =
            with_timeout(outputs.take(4).enumerate().collect(), 5, "outputs.collect").await?;

        // Assert expected results - count functionality should work across configurations
        assert_eq!(
            result,
            vec![
                (0, BTreeMap::from([("x".into(), Value::Int(1))])),
                (1, BTreeMap::from([("x".into(), Value::Int(2))])),
                (2, BTreeMap::from([("x".into(), Value::Int(3))])),
                (3, BTreeMap::from([("x".into(), Value::Int(4))])),
            ],
            "Count monitor failed for config {:?}",
            config
        );
    }
    Ok(())
}

#[apply(async_test)]
async fn test_multiple_parameters(executor: Rc<LocalExecutor<'static>>) -> anyhow::Result<()> {
    for config in TestConfiguration::async_configurations() {
        let spec_untyped =
            ("in x : Int\nin y : Int\nout r1 : Int\nout r2 : Int\nr1 =x+y\nr2 = x * y")
                .parse::<DsrvSpecification>()
                .expect("test DSRV specification should parse");

        let input_stream = integer_pair_input_stream();

        let (output_writer, outputs) = channel_output(spec_untyped.output_vars().clone()).await;

        let builder = GeneralRuntimeBuilder::new()
            .executor(executor.clone())
            .model(elaborate(spec_untyped.clone()))
            .input(input_stream)
            .output_writer(output_writer);

        let builder = create_builder_from_config(builder, config);

        let monitor = builder
            .build()
            .await
            .expect("general runtime builder should succeed");

        executor.spawn(monitor.run()).detach();
        let result: Vec<(usize, BTreeMap<VarName, Value>)> =
            with_timeout(outputs.enumerate().collect(), 5, "outputs.collect").await?;

        assert_eq!(result.len(), 2);
        assert_eq!(
            result,
            vec![
                (
                    0,
                    BTreeMap::from([("r1".into(), Value::Int(3)), ("r2".into(), Value::Int(2))])
                ),
                (
                    1,
                    BTreeMap::from([("r1".into(), Value::Int(7)), ("r2".into(), Value::Int(12))])
                ),
            ]
        );
    }
    Ok(())
}

#[apply(async_test)]
async fn test_dynamic_monitor_untimed(executor: Rc<LocalExecutor<'static>>) -> anyhow::Result<()> {
    for config in TestConfiguration::all() {
        let spec_str = "in x: Int\nin y: Int\nin s: Str\nout z: Int\nout w: Int\nz = x + y\nw = dynamic(s : Int)";
        let input_stream = dynamic_expression_input_stream();
        let spec = (spec_str)
            .parse::<DsrvSpecification>()
            .expect("test DSRV specification should parse");
        let (output_writer, outputs) = channel_output(spec.output_vars().clone()).await;

        let builder = GeneralRuntimeBuilder::new()
            .executor(executor.clone())
            .model(elaborate(spec.clone()))
            .input(input_stream)
            .output_writer(output_writer);

        let builder = create_builder_from_config(builder, config);

        let monitor = builder
            .build()
            .await
            .expect("general runtime builder should succeed");

        executor.spawn(monitor.run()).detach();
        let result: Vec<(usize, BTreeMap<VarName, Value>)> =
            with_timeout(outputs.enumerate().collect(), 5, "outputs.collect").await?;
        assert_eq!(
            result,
            vec![
                (
                    0,
                    BTreeMap::from([("z".into(), Value::Int(3)), ("w".into(), Value::Int(3))])
                ),
                (
                    1,
                    BTreeMap::from([("z".into(), Value::Int(7)), ("w".into(), Value::Int(7))])
                ),
            ],
            "Dynamic monitor untimed failed for config {:?}",
            config,
        );
    }
    Ok(())
}

// One public runtime replacement test covers revised source
// syntax without repeating the arithmetic matrix in every transport fixture.
#[apply(async_test)]
async fn test_revised_dynamic_source_replacement(
    executor: Rc<LocalExecutor<'static>>,
) -> anyhow::Result<()> {
    let spec_source = "in x: Int\n\
                       in exponent: Int\n\
                       in source: Str\n\
                       out result: Int\n\
                       result = dynamic(source: Int, {x, exponent, source},)";
    for config in TestConfiguration::all() {
        let spec = spec_source
            .parse::<DsrvSpecification>()
            .expect("revised dynamic specification should parse");
        let input = map::input_stream(BTreeMap::from([
            (
                VarName::new("x"),
                vec![Value::Int(2), Value::Int(3), Value::Int(4)],
            ),
            (
                VarName::new("exponent"),
                vec![Value::Int(3), Value::Int(2), Value::Int(1)],
            ),
            (
                VarName::new("source"),
                vec![
                    Value::Str("x ** exponent".into()),
                    Value::Str("x ** 2".into()),
                    Value::Str("if x != exponent and x > 0 then x else 0".into()),
                ],
            ),
        ]));
        let (output_writer, outputs) = channel_output(spec.output_vars().clone()).await;
        let builder = GeneralRuntimeBuilder::new()
            .executor(executor.clone())
            .model(elaborate(spec))
            .input(input)
            .output_writer(output_writer);
        let monitor = create_builder_from_config(builder, config)
            .build()
            .await
            .expect("revised dynamic runtime should build");
        executor.spawn(monitor.run()).detach();
        let result: Vec<_> =
            with_timeout(outputs.take(3).collect(), 5, "revised dynamic outputs").await?;
        assert_eq!(
            result,
            vec![
                BTreeMap::from([(VarName::new("result"), Value::Int(8))]),
                BTreeMap::from([(VarName::new("result"), Value::Int(9))]),
                BTreeMap::from([(VarName::new("result"), Value::Int(4))]),
            ],
            "revised dynamic replacement failed for {config:?}"
        );
    }
    Ok(())
}

#[apply(async_test)]
async fn test_string_concatenation(executor: Rc<LocalExecutor<'static>>) -> anyhow::Result<()> {
    for config in TestConfiguration::all() {
        let spec_untyped = ("in x: Str
             in y: Str
             out z: Str
             z = x ++ y")
            .parse::<DsrvSpecification>()
            .expect("test DSRV specification should parse");

        let input_stream = string_pair_input_stream();

        let (output_writer, outputs) = channel_output(spec_untyped.output_vars().clone()).await;

        let builder = GeneralRuntimeBuilder::new()
            .executor(executor.clone())
            .model(elaborate(spec_untyped.clone()))
            .input(input_stream)
            .output_writer(output_writer);

        let builder = create_builder_from_config(builder, config);

        let monitor = builder
            .build()
            .await
            .expect("general runtime builder should succeed");

        executor.spawn(monitor.run()).detach();
        let result: Vec<(usize, BTreeMap<VarName, Value>)> =
            with_timeout(outputs.enumerate().collect(), 5, "outputs.collect").await?;

        assert_eq!(
            result,
            vec![
                (0, BTreeMap::from([("z".into(), Value::Str("ab".into()))])),
                (1, BTreeMap::from([("z".into(), Value::Str("cd".into()))])),
            ]
        );
    }
    Ok(())
}

#[apply(async_test)]
async fn test_past_indexing(executor: Rc<LocalExecutor<'static>>) -> anyhow::Result<()> {
    for config in TestConfiguration::all() {
        let spec_untyped = ("in x: Int\nin y: Int\nout z: Int\nz = x[1]")
            .parse::<DsrvSpecification>()
            .expect("test DSRV specification should parse");

        let input_stream = constraint_style_input_stream();

        let (output_writer, outputs) = channel_output(spec_untyped.output_vars().clone()).await;

        let builder = GeneralRuntimeBuilder::new()
            .executor(executor.clone())
            .model(elaborate(spec_untyped.clone()))
            .input(input_stream)
            .output_writer(output_writer);

        let builder = create_builder_from_config(builder, config);

        let monitor = builder
            .build()
            .await
            .expect("general runtime builder should succeed");

        executor.spawn(monitor.run()).detach();
        let result: Vec<(usize, BTreeMap<VarName, Value>)> =
            with_timeout(outputs.enumerate().collect(), 5, "outputs.collect").await?;

        let expected_results = vec![
            (0, BTreeMap::from([("z".into(), Value::Deferred)])), // Default value for x[1] at time 0
            (1, BTreeMap::from([("z".into(), Value::Int(1))])),   // x[0] = 1 at time 1
            (2, BTreeMap::from([("z".into(), Value::Int(3))])),   // x[1] = 3 at time 2
            (3, BTreeMap::from([("z".into(), Value::Int(5))])),   // x[2] = 3 at time 3
        ];
        assert_eq!(
            result, expected_results,
            "Temporal access failed for config {:?}",
            config
        );
    }
    Ok(())
}

#[apply(async_test)]
async fn test_maple_sequence(executor: Rc<LocalExecutor<'static>>) -> anyhow::Result<()> {
    for config in TestConfiguration::all() {
        let spec_untyped = (spec_maple_sequence())
            .parse::<DsrvSpecification>()
            .expect("test DSRV specification should parse");

        let input_stream = maple_valid_input_stream(10);

        let (output_writer, outputs) = channel_output(spec_untyped.output_vars().clone()).await;

        // Build base monitor with common settings
        let builder = GeneralRuntimeBuilder::new()
            .executor(executor.clone())
            .model(elaborate(spec_untyped.clone()))
            .input(input_stream)
            .output_writer(output_writer);

        let builder = create_builder_from_config(builder, config);
        let monitor = builder
            .build()
            .await
            .expect("general runtime builder should succeed");

        executor.spawn(monitor.run()).detach();
        let result: Vec<(usize, BTreeMap<VarName, Value>)> =
            with_timeout(outputs.enumerate().collect(), 5, "outputs.collect").await?;

        // TODO: Different runtimes may handle temporal dependencies differently for complex patterns
        // Expected: maple sequence should detect complete "maple" patterns in the input stream
        // The exact number and content of outputs may vary between runtimes due to different
        // handling of temporal access patterns and default values
        assert!(
            result.len() >= 5 && result.len() <= 15,
            "Maple sequence produced {} outputs for config {:?}",
            result.len(),
            config
        );

        // Verify that we get boolean outputs (the specification outputs are all Bool type)
        for (time, values) in &result {
            assert!(
                values
                    .iter()
                    .map(|(_, v)| v)
                    .all(|v| matches!(v, Value::Bool(_))),
                "Expected all boolean outputs at time {}, got {:?} for config {:?}",
                time,
                values,
                config
            );
        }
    }
    Ok(())
}

#[apply(async_test)]
async fn test_restricted_dynamic_monitor(
    executor: Rc<LocalExecutor<'static>>,
) -> anyhow::Result<()> {
    for config in TestConfiguration::all() {
        if config == TestConfiguration::SemiSyncUntimed {
            // dynamic evaluation not yet verified on SemiSync
            continue;
        }
        let spec_untyped = ("in x: Int\nin y: Int\nin s: Str\nout z: Int\nout w: Int\nz = x + y\nw = dynamic(s : Int, {x,y})").parse::<DsrvSpecification>().expect("test DSRV specification should parse");

        // Create fresh input streams for each test iteration
        let input_stream = dynamic_expression_input_stream();

        // Create output handler based on configuration
        let (output_writer, outputs) = channel_output(spec_untyped.output_vars().clone()).await;

        // Build base monitor with common settings
        let builder = GeneralRuntimeBuilder::new()
            .executor(executor.clone())
            .model(elaborate(spec_untyped.clone()))
            .input(input_stream)
            .output_writer(output_writer);

        // Apply configuration-specific settings
        let builder = create_builder_from_config(builder, config);

        let monitor = builder
            .build()
            .await
            .expect("general runtime builder should succeed");

        // Run monitor and collect results
        executor.spawn(monitor.run()).detach();
        let result: Vec<(usize, BTreeMap<VarName, Value>)> =
            with_timeout(outputs.enumerate().collect(), 5, "outputs.collect").await?;

        // Assert expected results - dynamic monitor should work across configurations
        assert!(
            result.len() >= 2,
            "Expected at least 2 outputs for restricted dynamic monitor, got {} for config {:?}",
            result.len(),
            config
        );

        // Verify that we get outputs with expected structure
        for (time, values) in &result {
            assert_eq!(
                values.len(),
                2,
                "Expected 2 output values (z and w) at time {}, got {} for config {:?}",
                time,
                values.len(),
                config
            );
        }
    }
    Ok(())
}

#[apply(async_test)]
async fn test_defer_stream_1(executor: Rc<LocalExecutor<'static>>) -> anyhow::Result<()> {
    for config in TestConfiguration::all() {
        if matches!(
            config,
            TestConfiguration::SemiSyncUntimed | TestConfiguration::SemiSyncTypedUntimed
        ) {
            // Bugs in defer that this runtime does not like
            continue;
        }
        let spec_untyped = ("in x: Int\nin e: Str\nout z: Int\nz = defer(e : Int)")
            .parse::<DsrvSpecification>()
            .expect("test DSRV specification should parse");

        // Create fresh input streams for each test iteration
        let input_stream = defer_input_stream_1();

        // Create output handler based on configuration
        let (output_writer, outputs) = channel_output(spec_untyped.output_vars().clone()).await;

        // Build base monitor with common settings
        let builder = GeneralRuntimeBuilder::new()
            .executor(executor.clone())
            .model(elaborate(spec_untyped.clone()))
            .input(input_stream)
            .output_writer(output_writer);

        // Apply configuration-specific settings
        let builder = create_builder_from_config(builder, config);

        let monitor = builder
            .build()
            .await
            .expect("general runtime builder should succeed");

        // Run monitor and collect results
        executor.spawn(monitor.run()).detach();
        let result: Vec<(usize, BTreeMap<VarName, Value>)> =
            with_timeout(outputs.enumerate().collect(), 5, "outputs.collect").await?;

        // Assert expected results - defer functionality should work across configurations
        assert!(
            result.len() >= 2,
            "Expected at least 2 outputs for defer stream 1, got {} for config {:?}",
            result.len(),
            config
        );

        let expected_outputs = vec![
            (0, BTreeMap::from([("z".into(), Value::Deferred)])),
            (1, BTreeMap::from([("z".into(), Value::Int(2))])),
            (2, BTreeMap::from([("z".into(), Value::Int(3))])),
            (3, BTreeMap::from([("z".into(), Value::Int(4))])),
            (4, BTreeMap::from([("z".into(), Value::Int(5))])),
            (5, BTreeMap::from([("z".into(), Value::Int(6))])),
            (6, BTreeMap::from([("z".into(), Value::Int(7))])),
            (7, BTreeMap::from([("z".into(), Value::Int(8))])),
            (8, BTreeMap::from([("z".into(), Value::Int(9))])),
            (9, BTreeMap::from([("z".into(), Value::Int(10))])),
            (10, BTreeMap::from([("z".into(), Value::Int(11))])),
            (11, BTreeMap::from([("z".into(), Value::Int(12))])),
            (12, BTreeMap::from([("z".into(), Value::Int(13))])),
            (13, BTreeMap::from([("z".into(), Value::Int(14))])),
            (14, BTreeMap::from([("z".into(), Value::Int(15))])),
        ];
        assert_eq!(
            result, expected_outputs,
            "Did not get expected output for config {:?}",
            config
        )
    }
    Ok(())
}

#[apply(async_test)]
async fn test_defer_stream_2(executor: Rc<LocalExecutor<'static>>) -> anyhow::Result<()> {
    for config in TestConfiguration::all() {
        if matches!(
            config,
            TestConfiguration::SemiSyncUntimed | TestConfiguration::SemiSyncTypedUntimed
        ) {
            // Bugs in defer that this runtime does not like
            continue;
        }
        let spec_untyped = ("in x: Int\nin e: Str\nout z: Int\nz = defer(e : Int)")
            .parse::<DsrvSpecification>()
            .expect("test DSRV specification should parse");

        // Create fresh input streams for each test iteration
        let input_stream = defer_input_stream_2();

        // Create output handler based on configuration
        let (output_writer, outputs) = channel_output(spec_untyped.output_vars().clone()).await;

        // Build base monitor with common settings
        let builder = GeneralRuntimeBuilder::new()
            .executor(executor.clone())
            .model(elaborate(spec_untyped.clone()))
            .input(input_stream)
            .output_writer(output_writer);

        // Apply configuration-specific settings
        let builder = create_builder_from_config(builder, config);

        let monitor = builder
            .build()
            .await
            .expect("general runtime builder should succeed");

        // Run monitor and collect results
        executor.spawn(monitor.run()).detach();
        let result: Vec<(usize, BTreeMap<VarName, Value>)> =
            with_timeout(outputs.enumerate().collect(), 5, "outputs.collect").await?;

        // Assert expected results - defer functionality should work across configurations
        assert!(
            result.len() >= 2,
            "Expected at least 2 outputs for defer stream 2, got {} for config {:?}",
            result.len(),
            config
        );

        let expected_outputs = vec![
            (0, BTreeMap::from([("z".into(), Value::Deferred)])),
            (1, BTreeMap::from([("z".into(), Value::Deferred)])),
            (2, BTreeMap::from([("z".into(), Value::Deferred)])),
            (3, BTreeMap::from([("z".into(), Value::Int(4))])),
            (4, BTreeMap::from([("z".into(), Value::Int(5))])),
            (5, BTreeMap::from([("z".into(), Value::Int(6))])),
            (6, BTreeMap::from([("z".into(), Value::Int(7))])),
            (7, BTreeMap::from([("z".into(), Value::Int(8))])),
            (8, BTreeMap::from([("z".into(), Value::Int(9))])),
            (9, BTreeMap::from([("z".into(), Value::Int(10))])),
            (10, BTreeMap::from([("z".into(), Value::Int(11))])),
            (11, BTreeMap::from([("z".into(), Value::Int(12))])),
            (12, BTreeMap::from([("z".into(), Value::Int(13))])),
            (13, BTreeMap::from([("z".into(), Value::Int(14))])),
            (14, BTreeMap::from([("z".into(), Value::Int(15))])),
        ];
        assert_eq!(
            result, expected_outputs,
            "Did not get expected output for config {:?}",
            config
        )
    }
    Ok(())
}

#[apply(async_test)]
async fn test_defer_stream_3(executor: Rc<LocalExecutor<'static>>) -> anyhow::Result<()> {
    for config in TestConfiguration::all() {
        if matches!(
            config,
            TestConfiguration::SemiSyncUntimed | TestConfiguration::SemiSyncTypedUntimed
        ) {
            // Bugs in defer that this runtime does not like
            continue;
        }
        let spec_untyped = ("in x: Int\nin e: Str\nout z: Int\nz = defer(e : Int)")
            .parse::<DsrvSpecification>()
            .expect("test DSRV specification should parse");

        // Create fresh input streams for each test iteration
        let input_stream = defer_input_stream_3();

        // Create output handler based on configuration
        let (output_writer, outputs) = channel_output(spec_untyped.output_vars().clone()).await;

        // Build base monitor with common settings
        let builder = GeneralRuntimeBuilder::new()
            .executor(executor.clone())
            .model(elaborate(spec_untyped.clone()))
            .input(input_stream)
            .output_writer(output_writer);

        // Apply configuration-specific settings
        let builder = create_builder_from_config(builder, config);

        let monitor = builder
            .build()
            .await
            .expect("general runtime builder should succeed");

        // Run monitor and collect results
        executor.spawn(monitor.run()).detach();
        let result: Vec<(usize, BTreeMap<VarName, Value>)> =
            with_timeout(outputs.enumerate().collect(), 5, "outputs.collect").await?;

        // Assert expected results - defer functionality should work across configurations
        assert!(
            result.len() >= 2,
            "Expected at least 2 outputs for defer stream 3, got {} for config {:?}",
            result.len(),
            config
        );

        let expected_outputs = vec![
            (0, BTreeMap::from([("z".into(), Value::Deferred)])),
            (1, BTreeMap::from([("z".into(), Value::Deferred)])),
            (2, BTreeMap::from([("z".into(), Value::Deferred)])),
            (3, BTreeMap::from([("z".into(), Value::Deferred)])),
            (4, BTreeMap::from([("z".into(), Value::Deferred)])),
            (5, BTreeMap::from([("z".into(), Value::Deferred)])),
            (6, BTreeMap::from([("z".into(), Value::Deferred)])),
            (7, BTreeMap::from([("z".into(), Value::Deferred)])),
            (8, BTreeMap::from([("z".into(), Value::Deferred)])),
            (9, BTreeMap::from([("z".into(), Value::Deferred)])),
            (10, BTreeMap::from([("z".into(), Value::Deferred)])),
            (11, BTreeMap::from([("z".into(), Value::Deferred)])),
            (12, BTreeMap::from([("z".into(), Value::Int(13))])),
            (13, BTreeMap::from([("z".into(), Value::Int(14))])),
            (14, BTreeMap::from([("z".into(), Value::Int(15))])),
        ];
        assert_eq!(
            result, expected_outputs,
            "Did not get expected output for config {:?}",
            config
        )
    }
    Ok(())
}

#[apply(async_test)]
async fn test_defer_stream_4(executor: Rc<LocalExecutor<'static>>) -> anyhow::Result<()> {
    for config in TestConfiguration::all() {
        if matches!(
            config,
            TestConfiguration::SemiSyncUntimed | TestConfiguration::SemiSyncTypedUntimed
        ) {
            // Bugs in defer that this runtime does not like
            continue;
        }
        let spec_untyped = ("in x: Int\nin e: Str\nout z: Int\nz = defer(e : Int)")
            .parse::<DsrvSpecification>()
            .expect("test DSRV specification should parse");

        // Create fresh input streams for each test iteration
        let input_stream = defer_input_stream_4();

        // Create output handler based on configuration
        let (output_writer, outputs) = channel_output(spec_untyped.output_vars().clone()).await;

        // Build base monitor with common settings
        let builder = GeneralRuntimeBuilder::new()
            .executor(executor.clone())
            .model(elaborate(spec_untyped.clone()))
            .input(input_stream)
            .output_writer(output_writer);

        // Apply configuration-specific settings
        let builder = create_builder_from_config(builder, config);

        let monitor = builder
            .build()
            .await
            .expect("general runtime builder should succeed");

        // Run monitor and collect results
        executor.spawn(monitor.run()).detach();
        let result: Vec<(usize, BTreeMap<VarName, Value>)> =
            with_timeout(outputs.enumerate().collect(), 5, "outputs.collect").await?;

        // Assert expected results - defer functionality should work across configurations
        assert!(
            result.len() >= 2,
            "Expected at least 2 outputs for defer stream 4, got {} for config {:?}",
            result.len(),
            config
        );

        // Notice one output "too many". This is expected behaviour (at least with a global default
        // history_length = 10 for defer) since once e = x[1] has arrived
        // the stream for z = defer(e) will continue as long as x[1] keeps
        // producing values (making use of its history) which can continue beyond
        // the lifetime of the stream for e (since it does not depend on e any more
        // once a value has been received). This differs from the behaviour of
        // defer(e) which stops if e stops.
        //
        // See also: Comment on sindex combinator.

        let expected_outputs = vec![
            (0, BTreeMap::from([("z".into(), Value::Deferred)])),
            (1, BTreeMap::from([("z".into(), Value::Deferred)])),
            (2, BTreeMap::from([("z".into(), Value::Deferred)])),
            (3, BTreeMap::from([("z".into(), Value::Int(2))])),
            (4, BTreeMap::from([("z".into(), Value::Int(3))])),
        ];
        assert_eq!(
            result, expected_outputs,
            "Did not get expected output for config {:?}",
            config
        );
    }
    Ok(())
}

#[apply(async_test)]
async fn test_defer_comp_dynamic(executor: Rc<LocalExecutor<'static>>) -> anyhow::Result<()> {
    for config in TestConfiguration::all() {
        let spec_untyped = ("in x: Int\nin e: Str\nout z1: Int\nout z2: Int\nz1 = defer(e : Int)\nz2 = dynamic(e : Int)").parse::<DsrvSpecification>().expect("test DSRV specification should parse");

        // Create fresh input streams for each test iteration
        let input_stream = dynamic_defer_composition_input_stream();

        // Create output handler based on configuration
        let (output_writer, outputs) = channel_output(spec_untyped.output_vars().clone()).await;

        // Build base monitor with common settings
        let builder = GeneralRuntimeBuilder::new()
            .executor(executor.clone())
            .model(elaborate(spec_untyped.clone()))
            .input(input_stream)
            .output_writer(output_writer);

        // Apply configuration-specific settings
        let builder = create_builder_from_config(builder, config);

        let monitor = builder
            .build()
            .await
            .expect("general runtime builder should succeed");

        // Run monitor and collect results
        executor.spawn(monitor.run()).detach();
        let result: Vec<(usize, BTreeMap<VarName, Value>)> = with_timeout(
            outputs.enumerate().collect(),
            1,
            format!("outputs.collect with config: {:?}", config).as_str(),
        )
        .await?;

        let expected_outputs = vec![
            (
                0,
                BTreeMap::from([
                    ("z1".into(), Value::Deferred),
                    ("z2".into(), Value::Deferred),
                ]),
            ),
            (
                1,
                BTreeMap::from([
                    ("z1".into(), Value::Deferred),
                    ("z2".into(), Value::Deferred),
                ]),
            ),
            (
                2,
                BTreeMap::from([
                    ("z1".into(), Value::Deferred),
                    ("z2".into(), Value::Deferred),
                ]),
            ),
            (
                3,
                BTreeMap::from([("z1".into(), Value::Int(1)), ("z2".into(), Value::Deferred)]),
            ),
            (
                4,
                BTreeMap::from([("z1".into(), Value::Int(2)), ("z2".into(), Value::Deferred)]),
            ),
        ];
        assert_eq!(
            result, expected_outputs,
            "Unexpected output for config {:?}",
            config
        );
    }
    Ok(())
}

// TODO: TW there is a bug here with the typed async configuration - hence why I used the
// untyped only
#[apply(async_test)]
async fn test_benchmark_regression_long_add_defer(
    executor: Rc<LocalExecutor<'static>>,
) -> anyhow::Result<()> {
    // Specifically we used to fail with size >= 2007
    const SIZE: usize = 3000;

    // Hack to force log into being INFO for this test.
    // Needed to make CI perform better
    use tracing_subscriber::{filter::LevelFilter, fmt, prelude::*, util::SubscriberInitExt};
    let subscriber = tracing_subscriber::registry()
        .with(LevelFilter::INFO)
        .with(fmt::layer().with_test_writer());
    let _guard = subscriber.set_default(); // active only in this scope

    for config in TestConfiguration::untyped_configurations() {
        let spec = (spec_add_defer())
            .parse::<DsrvSpecification>()
            .expect("test DSRV specification should parse");

        let input_stream = add_defer_input_stream(SIZE);

        // Create output handler based on configuration
        let (output_writer, outputs) = channel_output(spec.output_vars().clone()).await;

        // Build base monitor with common settings
        let builder = GeneralRuntimeBuilder::new()
            .executor(executor.clone())
            .model(elaborate(spec.clone()))
            .input(input_stream)
            .output_writer(output_writer);

        // Apply configuration-specific settings
        let builder = create_builder_from_config(builder, config);

        let monitor = builder
            .build()
            .await
            .expect("general runtime builder should succeed");

        // Run monitor and collect results
        executor.spawn(monitor.run()).detach();
        let result: Vec<(usize, BTreeMap<VarName, Value>)> = with_timeout(
            outputs.take(SIZE).enumerate().collect(),
            10,
            format!("outputs.collect with config: {:?}", config).as_str(),
        )
        .await?;

        // This test is just about not hanging
        assert_eq!(result.len(), SIZE);
    }
    Ok(())
}

// Map operations with deferred values use untyped configurations only:
// StreamType has no Map variant, so map specs must remain annotation-free.

#[apply(async_test)]
async fn test_map_get_deferred_propagates(
    executor: Rc<LocalExecutor<'static>>,
) -> anyhow::Result<()> {
    for config in TestConfiguration::untyped_configurations() {
        // Map.get should propagate Deferred rather than panicking when the map
        // input stream carries a Deferred tick.
        let spec = ("in m: Map<Int>\nout z: Int\nz = Map.get(m, \"x\")")
            .parse::<DsrvSpecification>()
            .expect("test DSRV specification should parse");

        let input_stream = map::input_stream(BTreeMap::from([(
            "m".into(),
            vec![
                Value::Map(ValueMap::from([("x".into(), 1.into())])),
                Value::Deferred,
                Value::Map(ValueMap::from([("x".into(), 3.into())])),
            ],
        )]));

        let (output_writer, outputs) = channel_output(spec.output_vars().clone()).await;

        let builder = GeneralRuntimeBuilder::new()
            .executor(executor.clone())
            .model(elaborate(spec))
            .input(input_stream)
            .output_writer(output_writer);
        let builder = create_builder_from_config(builder, config);
        let monitor = builder
            .build()
            .await
            .expect("general runtime builder should succeed");
        executor.spawn(monitor.run()).detach();

        let outputs: Vec<(usize, BTreeMap<VarName, Value>)> =
            with_timeout(outputs.enumerate().collect(), 5, "outputs.collect()").await?;

        assert_eq!(
            outputs,
            vec![
                (0, BTreeMap::from([("z".into(), 1.into())])),
                (1, BTreeMap::from([("z".into(), Value::Deferred)])),
                (2, BTreeMap::from([("z".into(), 3.into())])),
            ],
            "Map.get deferred propagation failed for config {:?}",
            config,
        );
    }
    Ok(())
}

#[cfg(test)]
mod reconf_tests {
    use super::*;
    use async_unsync::bounded;
    use futures::future;

    use tc_testutils::streams::with_timeout;
    use tracing::info;
    use trustworthiness_checker::io::{
        InputPipeline, InputSource, OutputBackendConfig, OutputPipeline,
    };
    use trustworthiness_checker::runtime::RuntimeBuilder;
    use trustworthiness_checker::runtime::builder::SemiSyncValueConfig;
    use trustworthiness_checker::runtime::reconfigurable_semi_sync::ReconfSemiSyncRuntimeBuilder;
    use trustworthiness_checker::semantics::UntimedDsrvSemantics;
    use trustworthiness_checker::stream_utils::{Fanout, FanoutSender};

    type TestRuntimeBuilder =
        ReconfSemiSyncRuntimeBuilder<SemiSyncValueConfig, UntimedDsrvSemantics>;

    const RECONF_TOPIC: &str = "RECONF_ME";

    fn channel_input_source(
        variables: impl IntoIterator<Item = &'static str>,
    ) -> (InputSource, BTreeMap<VarName, FanoutSender<Value>>) {
        let mut senders = BTreeMap::new();
        let mut fanouts = BTreeMap::new();
        for variable in variables {
            let (sender, fanout) = Fanout::new();
            let variable = VarName::new(variable);
            senders.insert(variable.clone(), sender);
            fanouts.insert(variable, fanout);
        }
        let (control_sender, control) = Fanout::new();
        senders.insert(RECONF_TOPIC.into(), control_sender);
        (
            trustworthiness_checker::io::testing::input_source_with_control(fanouts, control),
            senders,
        )
    }

    async fn send_value(tx: &FanoutSender<Value>, val: Value, var: VarName) {
        let _ = with_timeout(
            tx.send(val),
            1,
            format!("tx.send for var {:?}", var).as_str(),
        )
        .await;
    }

    async fn send_value_noval_others(
        var_val: (&str, Value),
        tx_fans: &mut BTreeMap<VarName, FanoutSender<Value>>,
    ) {
        if var_val.0 == RECONF_TOPIC {
            if let Some(fan) = tx_fans.get(&VarName::new(RECONF_TOPIC)) {
                send_value(fan, var_val.1, VarName::new(RECONF_TOPIC)).await;
            }
            return;
        }
        for (var, fan) in tx_fans.iter() {
            let val = if var.name() == var_val.0 {
                var_val.1.clone()
            } else {
                Value::NoVal
            };
            send_value(fan, val, var.clone()).await;
        }
    }

    #[apply(async_test)]
    async fn test_typed_reconf_no_change_of_streams(ex: Rc<LocalExecutor<'static>>) {
        let spec = (spec_simple_add_monitor_typed())
            .parse::<DsrvSpecification>()
            .expect("test DSRV specification should parse");
        let xs = vec![Value::Int(1), Value::Int(3), Value::Int(5), Value::Int(7)];
        let ys = vec![Value::Int(2), Value::Int(4), Value::Int(6), Value::Int(8)];
        let expected = vec![
            Value::NoVal,
            Value::Int(3),
            Value::Int(5),
            Value::Int(7),
            Value::NoVal,
            Value::Int(12),
            Value::Int(14),
            Value::Int(16),
        ];
        let (input_factory, mut tx_fans) = channel_input_source(["x", "y"]);
        let in_len = xs.len();

        let (out_tx, mut out_rx) = bounded::channel::<BTreeMap<VarName, Value>>(4).into_split();
        let output_pipeline = OutputPipeline::from_backend(OutputBackendConfig::channel(out_tx));

        let monitor = GeneralRuntimeBuilder::new()
            .executor(ex.clone())
            .model(elaborate(spec.clone()))
            .input_pipeline(InputPipeline::new(input_factory))
            .expect("channel input factory should support reconfiguration")
            .output_pipeline(output_pipeline)
            .runtime(RuntimeSpec::ReconfSemiSync)
            .semantics(Semantics::TypedUntimed)
            .prepare_replacement(trustworthiness_checker::dsrv_fixtures::replacement_preparation())
            .reconf_topic(RECONF_TOPIC.into())
            .build()
            .await
            .expect("general runtime builder should succeed");
        ex.spawn(monitor.run()).detach();

        let x_iter1 = xs.clone().into_iter().take(in_len / 2);
        let x_iter2 = xs.into_iter().skip(in_len / 2);
        let y_iter1 = ys.clone().into_iter().take(in_len / 2);
        let y_iter2 = ys.into_iter().skip(in_len / 2);
        let mut z_iter = expected.into_iter();

        for (x_exp, y_exp) in x_iter1.zip(y_iter1) {
            send_value_noval_others(("x", x_exp), &mut tx_fans).await;
            let mut out_res = with_timeout(out_rx.recv(), 3, "typed out_rx.x")
                .await
                .expect("failed to get result")
                .expect("output channel closed");
            assert_eq!(out_res.remove(&"z".into()).unwrap(), z_iter.next().unwrap());

            send_value_noval_others(("y", y_exp), &mut tx_fans).await;
            let mut out_res = with_timeout(out_rx.recv(), 3, "typed out_rx.y")
                .await
                .expect("failed to get result")
                .expect("output channel closed");
            assert_eq!(out_res.remove(&"z".into()).unwrap(), z_iter.next().unwrap());
        }

        let typed_plus_one_spec = "in x: Int\nin y: Int\nout z: Int\nz = x + y + 1";
        let reconf_json = serde_json::json!({
            "specification": typed_plus_one_spec
        })
        .to_string();

        let sub_event_futs: Vec<_> = tx_fans
            .iter()
            .map(|(var, fan_tx)| {
                let fan_rc = fan_tx.fanout();
                let label = format!("typed sub event on {}", var);
                let wait_fut = async move {
                    let fan = fan_rc.as_ref();
                    let seen = fan.sub_events();
                    with_timeout(fan.wait_for_sub_event(seen), 3, label.as_str()).await
                };
                Box::pin(wait_fut)
            })
            .collect();

        send_value_noval_others((RECONF_TOPIC, Value::Str(reconf_json.into())), &mut tx_fans).await;
        future::join_all(sub_event_futs).await;

        for (x_exp, y_exp) in x_iter2.zip(y_iter2) {
            send_value_noval_others(("x", x_exp), &mut tx_fans).await;
            let mut out_res = with_timeout(out_rx.recv(), 3, "typed out_rx.x_post")
                .await
                .expect("failed to get result")
                .expect("output channel closed");
            assert_eq!(out_res.remove(&"z".into()).unwrap(), z_iter.next().unwrap());

            send_value_noval_others(("y", y_exp), &mut tx_fans).await;
            let mut out_res = with_timeout(out_rx.recv(), 3, "typed out_rx.y_post")
                .await
                .expect("failed to get result")
                .expect("output channel closed");
            assert_eq!(out_res.remove(&"z".into()).unwrap(), z_iter.next().unwrap());
        }
    }

    #[apply(async_test)]
    async fn test_typed_reconf_type_error_is_reported(ex: Rc<LocalExecutor<'static>>) {
        let spec = (spec_simple_add_monitor_typed())
            .parse::<DsrvSpecification>()
            .expect("test DSRV specification should parse");
        let (input_factory, mut tx_fans) = channel_input_source(["x", "y"]);

        let (out_tx, _out_rx) = bounded::channel::<BTreeMap<VarName, Value>>(4).into_split();
        let output_pipeline = OutputPipeline::from_backend(OutputBackendConfig::channel(out_tx));

        let monitor = GeneralRuntimeBuilder::new()
            .executor(ex.clone())
            .model(elaborate(spec.clone()))
            .input_pipeline(InputPipeline::new(input_factory))
            .expect("channel input factory should support reconfiguration")
            .output_pipeline(output_pipeline)
            .runtime(RuntimeSpec::ReconfSemiSync)
            .semantics(Semantics::TypedUntimed)
            .prepare_replacement(trustworthiness_checker::dsrv_fixtures::replacement_preparation())
            .reconf_topic(RECONF_TOPIC.into())
            .build()
            .await
            .expect("general runtime builder should succeed");

        let (run_tx, mut run_rx) = bounded::channel::<Result<(), String>>(1).into_split();
        ex.spawn(async move {
            let result = monitor.run().await.map_err(|err| err.to_string());
            let _ = run_tx.send(result).await;
        })
        .detach();

        let invalid_reconf_spec = "in x: Int\nin y: Int\nout z: Int\nz = x + \"not an int\"";
        let reconf_json = serde_json::json!({
            "specification": invalid_reconf_spec
        })
        .to_string();

        send_value_noval_others((RECONF_TOPIC, Value::Str(reconf_json.into())), &mut tx_fans).await;

        let run_result = with_timeout(run_rx.recv(), 3, "typed reconf runtime error")
            .await
            .expect("runtime did not report the type error")
            .expect("runtime result channel closed");
        let err = run_result.expect_err("invalid typed reconfiguration should fail the runtime");
        assert!(
            err.contains("Reconfigured spec failed type checking"),
            "expected type-checking error, got: {err}"
        );
    }

    #[apply(async_test)]
    async fn test_general_builder_constructs_reconf_dataflow_for_supported_semantics(
        ex: Rc<LocalExecutor<'static>>,
    ) {
        let source_text = "in x: Int\nout z: Int\nz = x + 1";

        for semantics in [Semantics::Untimed, Semantics::TypedUntimed] {
            let spec = source_text
                .parse::<DsrvSpecification>()
                .expect("test DSRV specification should parse");
            let (input_source, mut tx_fans) = channel_input_source(["x"]);
            let input_source = input_source
                .with_reconfiguration_route("configured-control")
                .expect("configured control route should be accepted");
            let (out_tx, mut out_rx) = bounded::channel::<BTreeMap<VarName, Value>>(2).into_split();
            let output_pipeline =
                OutputPipeline::from_backend(OutputBackendConfig::channel(out_tx));
            let (ack_tx, mut ack_rx) = bounded::channel::<
                trustworthiness_checker::runtime::dataflow::ReconfigurationAck,
            >(2)
            .into_split();

            let monitor = GeneralRuntimeBuilder::new()
                .executor(ex.clone())
                .model(elaborate(spec))
                .input_pipeline(InputPipeline::new(input_source))
                .expect("channel input source should support reconfiguration")
                .output_pipeline(output_pipeline)
                .runtime(RuntimeSpec::ReconfDataflow(ExecutionPolicy::Synchronous))
                .semantics(semantics)
                .prepare_replacement(
                    trustworthiness_checker::dsrv_fixtures::replacement_preparation(),
                )
                .acknowledgements(ack_tx)
                // No CLI/topic override: the configured source route must be retained.
                .build()
                .await
                .expect("general runtime builder should succeed");
            let task = ex.spawn(monitor.run());

            send_value_noval_others(("x", Value::Int(1)), &mut tx_fans).await;
            let mut first = with_timeout(out_rx.recv(), 3, "reconf dataflow initial output")
                .await
                .expect("failed to receive initial output")
                .expect("reconf dataflow output channel closed");
            assert_eq!(first.remove(&"z".into()), Some(Value::Int(2)));

            let request = serde_json::json!({ "specification": source_text }).to_string();
            send_value_noval_others((RECONF_TOPIC, Value::Str(request.into())), &mut tx_fans).await;
            let acknowledgement = with_timeout(ack_rx.recv(), 3, "reconf dataflow ack")
                .await
                .expect("reconf dataflow did not acknowledge the command")
                .expect("reconf dataflow acknowledgement channel closed");
            assert!(!acknowledgement.monitor_changed);
            assert!(!acknowledgement.interface_changed);

            send_value_noval_others(("x", Value::Int(3)), &mut tx_fans).await;
            let mut second = with_timeout(out_rx.recv(), 3, "reconf dataflow replacement output")
                .await
                .expect("failed to receive replacement output")
                .expect("reconf dataflow output channel closed");
            assert_eq!(second.remove(&"z".into()), Some(Value::Int(4)));

            drop(tx_fans);
            with_timeout(task, 3, "reconf dataflow shutdown")
                .await
                .expect("reconf dataflow did not shut down")
                .expect("reconf dataflow returned an error");
        }
    }

    #[apply(async_test)]
    async fn test_general_builder_propagates_reconf_dataflow_execution_policy(
        ex: Rc<LocalExecutor<'static>>,
    ) {
        let spec = "in x: Int\nout z\nz = x"
            .parse::<DsrvSpecification>()
            .expect("test DSRV specification should parse");
        let (input_source, mut tx_fans) = channel_input_source(["x"]);
        let (out_tx, mut out_rx) = bounded::channel::<BTreeMap<VarName, Value>>(2).into_split();
        let output_pipeline = OutputPipeline::from_backend(OutputBackendConfig::channel(out_tx));
        let monitor = GeneralRuntimeBuilder::new()
            .executor(ex.clone())
            .model(elaborate(spec))
            .input_pipeline(InputPipeline::new(input_source))
            .expect("channel input source should support reconfiguration")
            .output_pipeline(output_pipeline)
            .runtime(RuntimeSpec::ReconfDataflow(ExecutionPolicy::Buffered))
            .semantics(Semantics::Untimed)
            .prepare_replacement(trustworthiness_checker::dsrv_fixtures::replacement_preparation())
            .build()
            .await
            .expect("general runtime builder should succeed");
        let task = ex.spawn(monitor.run());

        let subscription_waits: Vec<_> = tx_fans
            .values()
            .map(|sender| {
                let fanout = sender.fanout();
                let seen = fanout.sub_events();
                Box::pin(async move {
                    with_timeout(fanout.wait_for_sub_event(seen), 3, "dataflow subscription").await
                })
            })
            .collect();
        future::join_all(subscription_waits).await;

        for value in 0..255 {
            send_value_noval_others(("x", Value::Int(value)), &mut tx_fans).await;
        }
        smol::Timer::after(std::time::Duration::from_millis(10)).await;
        let mut partial_output = Box::pin(out_rx.recv());
        assert!(
            futures::poll!(partial_output.as_mut()).is_pending(),
            "buffered reconfigurable dataflow flushed before its 256-tick threshold"
        );
        drop(partial_output);

        send_value_noval_others(("x", Value::Int(255)), &mut tx_fans).await;
        for expected in 0..256 {
            let mut output = with_timeout(out_rx.recv(), 3, "buffered dataflow output")
                .await
                .expect("buffered dataflow output did not arrive")
                .expect("buffered dataflow output channel closed");
            assert_eq!(output.remove(&"z".into()), Some(Value::Int(expected)));
        }

        drop(tx_fans);
        with_timeout(task, 3, "buffered reconfigurable dataflow shutdown")
            .await
            .expect("buffered reconfigurable dataflow did not shut down")
            .expect("buffered reconfigurable dataflow returned an error");
    }

    #[apply(async_test)]
    async fn test_general_builder_reports_in_memory_reconfiguration_error(
        ex: Rc<LocalExecutor<'static>>,
    ) {
        let spec = "in x: Int\nout z\nz = x"
            .parse::<DsrvSpecification>()
            .expect("test DSRV specification should parse");
        let input =
            InputSource::in_memory_rows(BTreeMap::from([(VarName::new("x"), vec![Value::Int(1)])]));
        let (out_tx, _out_rx) = bounded::channel::<BTreeMap<VarName, Value>>(1).into_split();
        let output_pipeline = OutputPipeline::from_backend(OutputBackendConfig::channel(out_tx));

        let monitor = GeneralRuntimeBuilder::new()
            .executor(ex)
            .model(elaborate(spec))
            .input_pipeline(InputPipeline::new(input))
            .expect("input pipeline should be accepted by the public builder")
            .output_pipeline(output_pipeline)
            .runtime(RuntimeSpec::ReconfDataflow(ExecutionPolicy::Buffered))
            .semantics(Semantics::Untimed)
            .prepare_replacement(trustworthiness_checker::dsrv_fixtures::replacement_preparation())
            .build()
            .await
            .expect("general runtime builder should succeed");
        let error = monitor
            .run()
            .await
            .expect_err("in-memory input must not panic or start a reconfigurable runtime");
        assert!(
            error
                .to_string()
                .contains("does not support reconfiguration")
        );
    }

    #[apply(async_test)]
    async fn test_general_builder_propagates_disabled_context_transfer(
        ex: Rc<LocalExecutor<'static>>,
    ) {
        let source = "in x: Int\nout z: Int\nz = x[1]";

        for semantics in [Semantics::Untimed, Semantics::TypedUntimed] {
            let spec = source
                .parse::<DsrvSpecification>()
                .expect("test DSRV specification should parse");
            let (input_source, mut tx_fans) = channel_input_source(["x"]);
            let (out_tx, mut out_rx) = bounded::channel::<BTreeMap<VarName, Value>>(2).into_split();
            let output_pipeline =
                OutputPipeline::from_backend(OutputBackendConfig::channel(out_tx));

            let monitor = GeneralRuntimeBuilder::new()
                .executor(ex.clone())
                .model(elaborate(spec))
                .input_pipeline(InputPipeline::new(input_source))
                .expect("channel input source should support reconfiguration")
                .output_pipeline(output_pipeline)
                .runtime(RuntimeSpec::ReconfSemiSync)
                .semantics(semantics)
                .prepare_replacement(
                    trustworthiness_checker::dsrv_fixtures::replacement_preparation(),
                )
                .reconf_topic(RECONF_TOPIC.into())
                .use_context_transfer(false)
                .build()
                .await
                .expect("general runtime builder should succeed");
            ex.spawn(monitor.run()).detach();

            send_value_noval_others(("x", Value::Int(7)), &mut tx_fans).await;
            let mut first = with_timeout(out_rx.recv(), 3, "initial context-transfer output")
                .await
                .expect("failed to get initial output")
                .expect("output channel closed");
            assert_eq!(first.remove(&"z".into()), Some(Value::Deferred));

            let sub_event_futs: Vec<_> = tx_fans
                .iter()
                .map(|(variable, sender)| {
                    let fanout = sender.fanout();
                    let seen = fanout.sub_events();
                    let label = format!("replacement subscription on {variable}");
                    Box::pin(async move {
                        with_timeout(fanout.wait_for_sub_event(seen), 3, label.as_str()).await
                    })
                })
                .collect();
            let request = serde_json::json!({ "specification": source }).to_string();
            send_value_noval_others((RECONF_TOPIC, Value::Str(request.into())), &mut tx_fans).await;
            future::join_all(sub_event_futs).await;

            send_value_noval_others(("x", Value::Int(11)), &mut tx_fans).await;
            let mut replacement =
                with_timeout(out_rx.recv(), 3, "replacement context-transfer output")
                    .await
                    .expect("failed to get replacement output")
                    .expect("output channel closed");
            assert_eq!(
                replacement.remove(&"z".into()),
                Some(Value::Deferred),
                "context transfer was not disabled for {semantics:?}",
            );
        }
    }

    #[apply(async_test)]
    async fn test_reconf_no_change_of_streams(ex: Rc<LocalExecutor<'static>>) {
        // Tests the ReconfSemiSyncRuntime with the simple add monitor, where we reconfigure but do
        // not introduce/remove any streams
        let spec = elaborated(spec_simple_add_monitor());
        let xs = vec![Value::Int(1), Value::Int(3), Value::Int(5), Value::Int(7)];
        let ys = vec![Value::Int(2), Value::Int(4), Value::Int(6), Value::Int(8)];
        let expected = vec![
            Value::NoVal,
            Value::Int(3),
            Value::Int(5),
            Value::Int(7),
            // Here we reconf:
            Value::NoVal,
            Value::Int(12),
            Value::Int(14),
            Value::Int(16),
        ];
        let (input_factory, mut tx_fans) = channel_input_source(["x", "y"]);
        let in_len = xs.len();

        let (out_tx, mut out_rx) = bounded::channel::<BTreeMap<VarName, Value>>(4).into_split();
        let output_pipeline = OutputPipeline::from_backend(OutputBackendConfig::channel(out_tx));
        let monitor_builder = Box::new(
            TestRuntimeBuilder::new()
                .prepare_replacement(replacement_preparation())
                .executor(ex.clone())
                .model(spec.clone())
                .input_pipeline(InputPipeline::new(input_factory))
                .output_pipeline(output_pipeline)
                .reconf_topic(RECONF_TOPIC.into()),
        );
        let monitor = monitor_builder.build().await;
        ex.spawn(monitor.run()).detach();

        let x_iter1 = xs.clone().into_iter().take(in_len / 2);
        let x_iter2 = xs.into_iter().skip(in_len / 2);
        let y_iter1 = ys.clone().into_iter().take(in_len / 2);
        let y_iter2 = ys.into_iter().skip(in_len / 2);
        let mut z_iter = expected.into_iter();

        // Pre-reconf: interleave x and y with NoVal for the others
        for (x_exp, y_exp) in x_iter1.zip(y_iter1) {
            send_value_noval_others(("x", x_exp), &mut tx_fans).await;

            let mut out_res = with_timeout(out_rx.recv(), 3, "out_rx.x")
                .await
                .expect("failed to get result")
                .expect("output channel closed");
            let z_res = out_res
                .remove(&"z".into())
                .expect("output did not contain z");
            let z_exp = z_iter.next().unwrap();
            assert_eq!(z_res, z_exp);

            send_value_noval_others(("y", y_exp), &mut tx_fans).await;

            let mut out_res = with_timeout(out_rx.recv(), 3, "out_rx.y")
                .await
                .expect("failed to get result")
                .expect("output channel closed");
            let z_res = out_res
                .remove(&"z".into())
                .expect("output did not contain z");
            let z_exp = z_iter.next().unwrap();
            assert_eq!(z_res, z_exp);
        }

        info!("Finished pre-reconf phase, now sending reconf");
        // Reconfigure: send the new spec via RECONF_TOPIC
        let reconf_json = serde_json::json!({
            "specification": spec_simple_add_monitor_plus_one()
        })
        .to_string();

        // Wait for sub events to be triggered, i.e., new input stream has subscribed
        let sub_event_futs: Vec<_> = tx_fans
            .iter()
            .map(|(var, fan_tx)| {
                let fan_rc = fan_tx.fanout();
                let label = format!("sub event on {}", var);
                let wait_fut = async move {
                    let fan = fan_rc.as_ref();
                    let seen = fan.sub_events();
                    with_timeout(fan.wait_for_sub_event(seen), 3, label.as_str()).await
                };
                Box::pin(wait_fut)
            })
            .collect();

        send_value_noval_others((RECONF_TOPIC, Value::Str(reconf_json.into())), &mut tx_fans).await;

        future::join_all(sub_event_futs).await;
        info!("Finished reconf, now sending post-reconf values");

        // Post-reconf: same interleave pattern
        for (x_exp, y_exp) in x_iter2.zip(y_iter2) {
            send_value_noval_others(("x", x_exp), &mut tx_fans).await;

            let mut out_res = with_timeout(out_rx.recv(), 3, "out_rx.x_post")
                .await
                .expect("failed to get result")
                .expect("output channel closed");
            let z_res = out_res
                .remove(&"z".into())
                .expect("output did not contain z");
            let z_exp = z_iter.next().unwrap();
            assert_eq!(z_res, z_exp);

            send_value_noval_others(("y", y_exp), &mut tx_fans).await;

            let mut out_res = with_timeout(out_rx.recv(), 3, "out_rx.y_post")
                .await
                .expect("failed to get result")
                .expect("output channel closed");
            let z_res = out_res
                .remove(&"z".into())
                .expect("output did not contain z");
            let z_exp = z_iter.next().unwrap();
            assert_eq!(z_res, z_exp);
        }
    }

    #[apply(async_test)]
    async fn test_reconf_delete_input_stream(ex: Rc<LocalExecutor<'static>>) {
        // Tests the ReconfSemiSyncRuntime with the simple add monitor, where we reconfigure to a
        // spec that does not require a y stream

        let spec = elaborated(spec_simple_add_monitor());
        let xs = vec![Value::Int(1), Value::Int(3), Value::Int(5), Value::Int(7)];
        let ys = vec![Value::Int(2), Value::Int(4)];
        let y_len = ys.len();
        let expected = vec![
            Value::NoVal,
            Value::Int(3),
            Value::Int(5),
            Value::Int(7),
            // Here we reconf:
            Value::Int(5),
            Value::Int(12),
        ];

        let (input_factory, mut tx_fans) = channel_input_source(["x", "y"]);

        let (out_tx, mut out_rx) = bounded::channel::<BTreeMap<VarName, Value>>(4).into_split();
        let output_pipeline = OutputPipeline::from_backend(OutputBackendConfig::channel(out_tx));
        let monitor_builder = Box::new(
            TestRuntimeBuilder::new()
                .prepare_replacement(replacement_preparation())
                .executor(ex.clone())
                .model(spec.clone())
                .input_pipeline(InputPipeline::new(input_factory))
                .output_pipeline(output_pipeline)
                .reconf_topic(RECONF_TOPIC.into()),
        );
        let monitor = monitor_builder.build().await;
        ex.spawn(monitor.run()).detach();

        let x_iter1 = xs.clone().into_iter().take(y_len);
        let x_iter2 = xs.into_iter().skip(y_len);
        let y_iter = ys.into_iter();
        let mut z_iter = expected.into_iter();

        // Pre-reconf: interleave x and y with NoVal for the others
        for (x_exp, y_exp) in x_iter1.zip(y_iter) {
            send_value_noval_others(("x", x_exp), &mut tx_fans).await;

            let mut out_res = with_timeout(out_rx.recv(), 3, "out_rx.x")
                .await
                .expect("failed to get result")
                .expect("output channel closed");
            let z_res = out_res
                .remove(&"z".into())
                .expect("output did not contain z");
            let z_exp = z_iter.next().unwrap();
            assert_eq!(z_res, z_exp);

            send_value_noval_others(("y", y_exp), &mut tx_fans).await;

            let mut out_res = with_timeout(out_rx.recv(), 3, "out_rx.y")
                .await
                .expect("failed to get result")
                .expect("output channel closed");
            let z_res = out_res
                .remove(&"z".into())
                .expect("output did not contain z");
            let z_exp = z_iter.next().unwrap();
            assert_eq!(z_res, z_exp);
        }

        info!("Finished pre-reconf phase, now sending reconf");
        // Reconfigure: send the new spec via RECONF_TOPIC
        let reconf_json = serde_json::json!({
            "specification": spec_acc_monitor()
        })
        .to_string();

        // Removing y leaves x subscribed. Sending a missing value to y
        // lets Fanout observe and prune the retired receiver.
        let y_fanout = tx_fans.get(&VarName::new("y")).unwrap().fanout();
        let seen = y_fanout.prune_events();
        let x_fanout = tx_fans.get(&VarName::new("x")).unwrap().fanout();
        let x_subscriptions = x_fanout.sub_events();
        send_value_noval_others((RECONF_TOPIC, Value::Str(reconf_json.into())), &mut tx_fans).await;
        with_timeout(
            async {
                while y_fanout.prune_events() == seen {
                    tx_fans
                        .get(&VarName::new("y"))
                        .unwrap()
                        .send(Value::NoVal)
                        .await;
                    smol::future::yield_now().await;
                }
            },
            3,
            "removed y subscription",
        )
        .await
        .expect("removed input stayed subscribed");
        assert_eq!(x_fanout.sub_events(), x_subscriptions);
        info!("Finished reconf, now sending post-reconf values");

        // Post-reconf: Only x
        for x_exp in x_iter2 {
            send_value_noval_others(("x", x_exp), &mut tx_fans).await;

            let mut out_res = with_timeout(out_rx.recv(), 3, "out_rx.x_post")
                .await
                .expect("failed to get result")
                .expect("output channel closed");
            let z_res = out_res
                .remove(&"z".into())
                .expect("output did not contain z");
            let z_exp = z_iter.next().unwrap();
            assert_eq!(z_res, z_exp);
        }
    }

    #[apply(async_test)]
    async fn test_reconf_add_input_stream(ex: Rc<LocalExecutor<'static>>) {
        // Tests the ReconfSemiSyncRuntime with the acc spec, where we reconfigure to
        // run the simple_add spec, which includes an extra input stream

        let spec = elaborated(spec_acc_monitor());
        let xs = vec![Value::Int(1), Value::Int(3), Value::Int(5), Value::Int(7)];
        let ys = vec![Value::Int(2), Value::Int(4)];
        let y_len = ys.len();
        let expected = vec![
            Value::Int(1),
            Value::Int(4),
            // Here we reconf:
            Value::NoVal,
            Value::Int(7),
            Value::Int(9),
            Value::Int(11),
        ];

        // Note: Defines Fanout for y initially but is not used until after reconf.
        // Needed because we cannot modify the InputStreamFactory after giving it to Runtime
        let (input_factory, mut tx_fans) = channel_input_source(["x", "y"]);

        let (out_tx, mut out_rx) = bounded::channel::<BTreeMap<VarName, Value>>(4).into_split();
        let output_pipeline = OutputPipeline::from_backend(OutputBackendConfig::channel(out_tx));
        let monitor_builder = Box::new(
            TestRuntimeBuilder::new()
                .prepare_replacement(replacement_preparation())
                .executor(ex.clone())
                .model(spec.clone())
                .input_pipeline(InputPipeline::new(input_factory))
                .output_pipeline(output_pipeline)
                .reconf_topic(RECONF_TOPIC.into()),
        );
        let monitor = monitor_builder.build().await;
        ex.spawn(monitor.run()).detach();
        let x_iter1 = xs.clone().into_iter().take(y_len);
        let x_iter2 = xs.into_iter().skip(y_len);
        let y_iter = ys.into_iter();
        let mut z_iter = expected.into_iter();

        // Pre-reconf: Only x
        for x_exp in x_iter1 {
            send_value_noval_others(("x", x_exp), &mut tx_fans).await;

            let mut out_res = with_timeout(out_rx.recv(), 3, "out_rx.x")
                .await
                .expect("failed to get result")
                .expect("output channel closed");
            let z_res = out_res
                .remove(&"z".into())
                .expect("output did not contain z");
            let z_exp = z_iter.next().unwrap();
            assert_eq!(z_res, z_exp);
        }

        info!("Finished pre-reconf phase, now sending reconf");
        let reconf_json = serde_json::json!({
            "specification": spec_simple_add_monitor()
        })
        .to_string();

        // Only the added variable obtains a new subscription. Existing x and
        // control receivers remain attached to the same source owner.
        let y_fanout = tx_fans.get(&VarName::new("y")).unwrap().fanout();
        let seen = y_fanout.sub_events();
        let x_fanout = tx_fans.get(&VarName::new("x")).unwrap().fanout();
        let x_subscriptions = x_fanout.sub_events();
        send_value_noval_others((RECONF_TOPIC, Value::Str(reconf_json.into())), &mut tx_fans).await;
        with_timeout(y_fanout.wait_for_sub_event(seen), 3, "added y subscription")
            .await
            .expect("new input was not subscribed");
        assert_eq!(x_fanout.sub_events(), x_subscriptions);
        info!("Finished reconf, now sending post-reconf values");

        // Post-reconf: interleave x and y with NoVal for the others
        for (x_exp, y_exp) in x_iter2.zip(y_iter) {
            send_value_noval_others(("x", x_exp), &mut tx_fans).await;

            let mut out_res = with_timeout(out_rx.recv(), 3, "out_rx.x")
                .await
                .expect("failed to get result")
                .expect("output channel closed");
            let z_res = out_res
                .remove(&"z".into())
                .expect("output did not contain z");
            let z_exp = z_iter.next().unwrap();
            assert_eq!(z_res, z_exp);

            send_value_noval_others(("y", y_exp), &mut tx_fans).await;

            let mut out_res = with_timeout(out_rx.recv(), 3, "out_rx.y")
                .await
                .expect("failed to get result")
                .expect("output channel closed");
            let z_res = out_res
                .remove(&"z".into())
                .expect("output did not contain z");
            let z_exp = z_iter.next().unwrap();
            assert_eq!(z_res, z_exp);
        }
    }

    #[apply(async_test)]
    async fn test_reconf_delete_output_stream(ex: Rc<LocalExecutor<'static>>) {
        // Tests the ReconfSemiSyncRuntime with the where we initally have two output streams,
        // and reconfigure into having one

        let spec = elaborated(spec_assignment2_monitor());
        let xs = vec![Value::Int(1), Value::Int(2), Value::Int(3), Value::Int(4)];
        let vs = xs.clone();
        let ws = vec![Value::Int(2), Value::Int(3)];
        let ws_len = ws.len();

        let (input_factory, mut tx_fans) = channel_input_source(["x"]);

        let (out_tx, mut out_rx) = bounded::channel::<BTreeMap<VarName, Value>>(4).into_split();
        let output_pipeline = OutputPipeline::from_backend(OutputBackendConfig::channel(out_tx));
        let monitor_builder = Box::new(
            TestRuntimeBuilder::new()
                .prepare_replacement(replacement_preparation())
                .executor(ex.clone())
                .model(spec.clone())
                .input_pipeline(InputPipeline::new(input_factory))
                .output_pipeline(output_pipeline)
                .reconf_topic(RECONF_TOPIC.into()),
        );
        let monitor = monitor_builder.build().await;
        ex.spawn(monitor.run()).detach();

        let x_iter1 = xs.clone().into_iter().take(ws_len);
        let x_iter2 = xs.into_iter().skip(ws_len);
        let mut v_iter = vs.into_iter();
        let mut w_iter = ws.into_iter();

        // Pre-reconf: Both v and w outputs
        for x_exp in x_iter1 {
            send_value_noval_others(("x", x_exp), &mut tx_fans).await;

            let mut out_res = with_timeout(out_rx.recv(), 3, "out_rx.x")
                .await
                .expect("failed to get result")
                .expect("output channel closed");
            let v_res = out_res
                .remove(&"v".into())
                .expect("output did not contain v");
            let v_exp = v_iter.next().unwrap();
            assert_eq!(v_res, v_exp);
            let w_res = out_res
                .remove(&"w".into())
                .expect("output did not contain w");
            let w_exp = w_iter.next().unwrap();
            assert_eq!(w_res, w_exp);
        }

        info!("Finished pre-reconf phase, now sending reconf");
        let reconf_json = serde_json::json!({
            "specification": spec_assignment_monitor()
        })
        .to_string();

        // Wait for sub events to be triggered, i.e., new input stream has subscribed
        let sub_event_futs: Vec<_> = tx_fans
            .iter()
            .map(|(var, fan_tx)| {
                let fan_rc = fan_tx.fanout();
                let label = format!("sub event on {}", var);
                let wait_fut = async move {
                    let fan = fan_rc.as_ref();
                    let seen = fan.sub_events();
                    with_timeout(fan.wait_for_sub_event(seen), 3, label.as_str()).await
                };
                Box::pin(wait_fut)
            })
            .collect();

        send_value_noval_others((RECONF_TOPIC, Value::Str(reconf_json.into())), &mut tx_fans).await;

        future::join_all(sub_event_futs).await;
        info!("Finished reconf, now sending post-reconf values");

        // Post-reconf: Only v
        for x_exp in x_iter2 {
            send_value_noval_others(("x", x_exp), &mut tx_fans).await;

            let mut out_res = with_timeout(out_rx.recv(), 3, "out_rx.x")
                .await
                .expect("failed to get result")
                .expect("output channel closed");
            let v_res = out_res
                .remove(&"v".into())
                .expect("output did not contain v");
            let v_exp = v_iter.next().unwrap();
            assert_eq!(v_res, v_exp);
            assert!(
                !out_res.contains_key(&"w".into()),
                "Output should not contain w after reconf, but got {:?}",
                out_res
            );
        }
    }

    #[apply(async_test)]
    async fn test_reconf_add_output_stream(ex: Rc<LocalExecutor<'static>>) {
        // Tests the ReconfSemiSyncRuntime with the where we initally have one output streams,
        // and reconfigure into having two

        let spec = elaborated(spec_assignment_monitor());
        let xs = vec![Value::Int(1), Value::Int(2), Value::Int(3), Value::Int(4)];
        let vs = xs.clone();
        let ws = vec![Value::Int(4), Value::Int(5)];
        let ws_len = ws.len();

        let (input_factory, mut tx_fans) = channel_input_source(["x"]);

        let (out_tx, mut out_rx) = bounded::channel::<BTreeMap<VarName, Value>>(4).into_split();
        let output_pipeline = OutputPipeline::from_backend(OutputBackendConfig::channel(out_tx));
        let monitor_builder = Box::new(
            TestRuntimeBuilder::new()
                .prepare_replacement(replacement_preparation())
                .executor(ex.clone())
                .model(spec.clone())
                .input_pipeline(InputPipeline::new(input_factory))
                .output_pipeline(output_pipeline)
                .reconf_topic(RECONF_TOPIC.into()),
        );
        let monitor = monitor_builder.build().await;
        ex.spawn(monitor.run()).detach();

        let x_iter1 = xs.clone().into_iter().take(ws_len);
        let x_iter2 = xs.into_iter().skip(ws_len);
        let mut v_iter = vs.into_iter();
        let mut w_iter = ws.into_iter();

        // Pre-reconf: Only v
        for x_exp in x_iter1 {
            send_value_noval_others(("x", x_exp), &mut tx_fans).await;

            let mut out_res = with_timeout(out_rx.recv(), 3, "out_rx.x")
                .await
                .expect("failed to get result")
                .expect("output channel closed");
            let v_res = out_res
                .remove(&"v".into())
                .expect("output did not contain v");
            let v_exp = v_iter.next().unwrap();
            assert_eq!(v_res, v_exp);
            assert!(
                !out_res.contains_key(&"w".into()),
                "Output should not contain w after reconf, but got {:?}",
                out_res
            );
        }

        info!("Finished pre-reconf phase, now sending reconf");
        let reconf_json = serde_json::json!({
            "specification": spec_assignment2_monitor()
        })
        .to_string();

        // Wait for sub events to be triggered, i.e., new input stream has subscribed
        let sub_event_futs: Vec<_> = tx_fans
            .iter()
            .map(|(var, fan_tx)| {
                let fan_rc = fan_tx.fanout();
                let label = format!("sub event on {}", var);
                let wait_fut = async move {
                    let fan = fan_rc.as_ref();
                    let seen = fan.sub_events();
                    with_timeout(fan.wait_for_sub_event(seen), 3, label.as_str()).await
                };
                Box::pin(wait_fut)
            })
            .collect();

        send_value_noval_others((RECONF_TOPIC, Value::Str(reconf_json.into())), &mut tx_fans).await;

        future::join_all(sub_event_futs).await;
        info!("Finished reconf, now sending post-reconf values");

        // Post-reconf: Both v and w outputs
        for x_exp in x_iter2 {
            send_value_noval_others(("x", x_exp), &mut tx_fans).await;

            let mut out_res = with_timeout(out_rx.recv(), 3, "out_rx.x")
                .await
                .expect("failed to get result")
                .expect("output channel closed");
            let v_res = out_res
                .remove(&"v".into())
                .expect("output did not contain v");
            let v_exp = v_iter.next().unwrap();
            assert_eq!(v_res, v_exp);
            let w_res = out_res
                .remove(&"w".into())
                .expect("output did not contain w");
            let w_exp = w_iter.next().unwrap();
            assert_eq!(w_res, w_exp);
        }
    }

    #[apply(async_test)]
    async fn test_reconf_sindex_context_transfer_simple(ex: Rc<LocalExecutor<'static>>) {
        // Tests the ReconfSemiSyncRuntime correctly transfers the context from the old spec to the
        // new one.

        let spec = elaborated(spec_sindex());
        let xs = vec![Value::Int(1), Value::Int(2), Value::Int(3), Value::Int(4)];
        let in_len = xs.len();
        let expected = vec![
            Value::Deferred,
            Value::Int(1),
            // Notice no new deferred
            Value::Int(3),
            Value::Int(4),
        ];

        let (input_factory, mut tx_fans) = channel_input_source(["x"]);

        let (out_tx, mut out_rx) = bounded::channel::<BTreeMap<VarName, Value>>(4).into_split();
        let output_pipeline = OutputPipeline::from_backend(OutputBackendConfig::channel(out_tx));
        let monitor_builder = Box::new(
            TestRuntimeBuilder::new()
                .prepare_replacement(replacement_preparation())
                .executor(ex.clone())
                .model(spec.clone())
                .input_pipeline(InputPipeline::new(input_factory))
                .output_pipeline(output_pipeline)
                .reconf_topic(RECONF_TOPIC.into()),
        );
        let monitor = monitor_builder.build().await;
        ex.spawn(monitor.run()).detach();

        let x_iter1 = xs.clone().into_iter().take(in_len / 2);
        let x_iter2 = xs.into_iter().skip(in_len / 2);
        let mut z_iter = expected.into_iter();

        for x_exp in x_iter1 {
            send_value_noval_others(("x", x_exp), &mut tx_fans).await;

            let mut out_res = with_timeout(out_rx.recv(), 3, "out_rx.x")
                .await
                .expect("failed to get result")
                .expect("output channel closed");
            let z_res = out_res
                .remove(&"z".into())
                .expect("output did not contain z");
            let z_exp = z_iter.next().unwrap();
            assert_eq!(z_res, z_exp);
        }

        info!("Finished pre-reconf phase, now sending reconf");
        let reconf_json = serde_json::json!({
            "specification": "in x: Int\nout z\nz = x[1] + 1"
        })
        .to_string();

        // Wait for sub events to be triggered, i.e., new input stream has subscribed
        let sub_event_futs: Vec<_> = tx_fans
            .iter()
            .map(|(var, fan_tx)| {
                let fan_rc = fan_tx.fanout();
                let label = format!("sub event on {}", var);
                let wait_fut = async move {
                    let fan = fan_rc.as_ref();
                    let seen = fan.sub_events();
                    with_timeout(fan.wait_for_sub_event(seen), 3, label.as_str()).await
                };
                Box::pin(wait_fut)
            })
            .collect();

        send_value_noval_others((RECONF_TOPIC, Value::Str(reconf_json.into())), &mut tx_fans).await;

        future::join_all(sub_event_futs).await;
        info!("Finished reconf, now sending post-reconf values");

        for x_exp in x_iter2 {
            send_value_noval_others(("x", x_exp), &mut tx_fans).await;

            let mut out_res = with_timeout(out_rx.recv(), 3, "out_rx.x")
                .await
                .expect("failed to get result")
                .expect("output channel closed");
            let z_res = out_res
                .remove(&"z".into())
                .expect("output did not contain z");
            let z_exp = z_iter.next().unwrap();
            assert_eq!(z_res, z_exp);
        }
    }

    #[apply(async_test)]
    async fn test_reconf_sindex_context_transfer_simple_output(ex: Rc<LocalExecutor<'static>>) {
        // Tests the ReconfSemiSyncRuntime correctly transfers the context from the old spec to the
        // new one, when the context to transfer from is an output stream.
        // Runs twice: once with context transfer, once without.

        for use_context_transfer in [true, false] {
            let first_spec = "in x: Int\n\
            out y\n\
            out z\n\
            y = x\n\
            z = y[1]";
            let second_spec = "in x: Int\n\
            out y\n\
            out z\n\
            y = x\n\
            z = y[1] + 1";
            let spec = elaborated(first_spec);
            let xs = vec![Value::Int(1), Value::Int(2), Value::Int(3), Value::Int(4)];
            let in_len = xs.len();
            let expected = if use_context_transfer {
                vec![
                    Value::Deferred,
                    Value::Int(1),
                    // Notice no new deferred
                    Value::Int(3),
                    Value::Int(4),
                ]
            } else {
                vec![
                    Value::Deferred,
                    Value::Int(1),
                    // Notice the extra deferred
                    Value::Deferred,
                    Value::Int(4),
                ]
            };

            let (input_factory, mut tx_fans) = channel_input_source(["x"]);

            let (out_tx, mut out_rx) = bounded::channel::<BTreeMap<VarName, Value>>(4).into_split();
            let output_pipeline =
                OutputPipeline::from_backend(OutputBackendConfig::channel(out_tx));
            let monitor_builder = Box::new(
                TestRuntimeBuilder::new()
                    .prepare_replacement(replacement_preparation())
                    .executor(ex.clone())
                    .model(spec.clone())
                    .input_pipeline(InputPipeline::new(input_factory))
                    .output_pipeline(output_pipeline)
                    .reconf_topic(RECONF_TOPIC.into())
                    .use_context_transfer(use_context_transfer),
            );
            let monitor = monitor_builder.build().await;
            ex.spawn(monitor.run()).detach();

            let x_iter1 = xs.clone().into_iter().take(in_len / 2);
            let x_iter2 = xs.into_iter().skip(in_len / 2);
            let mut z_iter = expected.into_iter();

            for x_exp in x_iter1 {
                send_value_noval_others(("x", x_exp.clone()), &mut tx_fans).await;

                let mut out_res = with_timeout(out_rx.recv(), 3, "out_rx.x")
                    .await
                    .expect("failed to get result")
                    .expect("output channel closed");
                let y_res = out_res
                    .remove(&"y".into())
                    .expect("output did not contain y");
                let y_exp = x_exp.clone();
                assert_eq!(y_res, y_exp);
                let z_res = out_res
                    .remove(&"z".into())
                    .expect("output did not contain z");
                let z_exp = z_iter.next().unwrap();
                assert_eq!(z_res, z_exp);
            }

            info!("Finished pre-reconf phase, now sending reconf");
            let reconf_json = serde_json::json!({
                "specification": second_spec
            })
            .to_string();

            // Wait for sub events to be triggered, i.e., new input stream has subscribed
            let sub_event_futs: Vec<_> = tx_fans
                .iter()
                .map(|(var, fan_tx)| {
                    let fan_rc = fan_tx.fanout();
                    let label = format!("sub event on {}", var);
                    let wait_fut = async move {
                        let fan = fan_rc.as_ref();
                        let seen = fan.sub_events();
                        with_timeout(fan.wait_for_sub_event(seen), 3, label.as_str()).await
                    };
                    Box::pin(wait_fut)
                })
                .collect();

            send_value_noval_others((RECONF_TOPIC, Value::Str(reconf_json.into())), &mut tx_fans)
                .await;

            future::join_all(sub_event_futs).await;
            info!("Finished reconf, now sending post-reconf values");

            for x_exp in x_iter2 {
                send_value_noval_others(("x", x_exp.clone()), &mut tx_fans).await;

                let mut out_res = with_timeout(out_rx.recv(), 3, "out_rx.x")
                    .await
                    .expect("failed to get result")
                    .expect("output channel closed");
                let y_res = out_res
                    .remove(&"y".into())
                    .expect("output did not contain y");
                let y_exp = x_exp.clone();
                assert_eq!(y_res, y_exp);
                let z_res = out_res
                    .remove(&"z".into())
                    .expect("output did not contain z");
                let z_exp = z_iter.next().unwrap();
                assert_eq!(z_res, z_exp);
            }
        }
    }

    #[apply(async_test)]
    async fn test_reconf_sindex_context_transfer_self_reference(ex: Rc<LocalExecutor<'static>>) {
        // Tests the ReconfSemiSyncRuntime correctly transfers the context from the old spec to the
        // new one, when an expression is self-referential and the context transfer is from that expression.
        // Runs twice: once with context transfer, once without.

        for use_context_transfer in [true, false] {
            let spec = elaborated(spec_acc_monitor());
            let xs = vec![Value::Int(1), Value::Int(2), Value::Int(3), Value::Int(4)];
            let in_len = xs.len();
            let expected = if use_context_transfer {
                vec![
                    Value::Int(1),
                    Value::Int(3),
                    // Here we reconf - since context transfer we continue counting
                    Value::Int(4),
                    Value::Int(5),
                ]
            } else {
                vec![
                    Value::Int(1),
                    Value::Int(3),
                    // Here we reconf - since no context transfer we count from 1:
                    Value::Int(1),
                    Value::Int(2),
                ]
            };

            let (input_factory, mut tx_fans) = channel_input_source(["x"]);

            let (out_tx, mut out_rx) = bounded::channel::<BTreeMap<VarName, Value>>(4).into_split();
            let output_pipeline =
                OutputPipeline::from_backend(OutputBackendConfig::channel(out_tx));
            let monitor_builder = Box::new(
                TestRuntimeBuilder::new()
                    .prepare_replacement(replacement_preparation())
                    .executor(ex.clone())
                    .model(spec.clone())
                    .input_pipeline(InputPipeline::new(input_factory))
                    .output_pipeline(output_pipeline)
                    .reconf_topic(RECONF_TOPIC.into())
                    .use_context_transfer(use_context_transfer),
            );
            let monitor = monitor_builder.build().await;
            ex.spawn(monitor.run()).detach();

            let x_iter1 = xs.clone().into_iter().take(in_len / 2);
            let x_iter2 = xs.into_iter().skip(in_len / 2);
            let mut z_iter = expected.into_iter();

            for x_exp in x_iter1 {
                send_value_noval_others(("x", x_exp), &mut tx_fans).await;

                let mut out_res = with_timeout(out_rx.recv(), 3, "out_rx.x")
                    .await
                    .expect("failed to get result")
                    .expect("output channel closed");
                let z_res = out_res
                    .remove(&"z".into())
                    .expect("output did not contain z");
                let z_exp = z_iter.next().unwrap();
                assert_eq!(z_res, z_exp);
            }

            info!("Finished pre-reconf phase, now sending reconf");
            let reconf_json = serde_json::json!({
                "specification": "in x: Int\nout z: Int\nz = default(z[1], 0) + 1 + x - x"
            })
            .to_string();

            // Wait for sub events to be triggered, i.e., new input stream has subscribed
            let sub_event_futs: Vec<_> = tx_fans
                .iter()
                .map(|(var, fan_tx)| {
                    let fan_rc = fan_tx.fanout();
                    let label = format!("sub event on {}", var);
                    let wait_fut = async move {
                        let fan = fan_rc.as_ref();
                        let seen = fan.sub_events();
                        with_timeout(fan.wait_for_sub_event(seen), 3, label.as_str()).await
                    };
                    Box::pin(wait_fut)
                })
                .collect();

            send_value_noval_others((RECONF_TOPIC, Value::Str(reconf_json.into())), &mut tx_fans)
                .await;

            future::join_all(sub_event_futs).await;
            info!("Finished reconf, now sending post-reconf values");

            for x_exp in x_iter2 {
                send_value_noval_others(("x", x_exp), &mut tx_fans).await;

                let mut out_res = with_timeout(out_rx.recv(), 3, "out_rx.x")
                    .await
                    .expect("failed to get result")
                    .expect("output channel closed");
                let z_res = out_res
                    .remove(&"z".into())
                    .expect("output did not contain z");
                let z_exp = z_iter.next().unwrap();
                assert_eq!(z_res, z_exp);
            }
        }
    }

    #[apply(async_test)]
    async fn test_reconf_sindex_context_transfer_aux_self_reference(
        ex: Rc<LocalExecutor<'static>>,
    ) {
        // Tests the ReconfSemiSyncRuntime correctly transfers the context from the old spec to the
        // new one, when a self-referential expression is an auxiliary stream rather than an
        // output. Runs twice: once with context transfer, once without.

        for use_context_transfer in [true, false] {
            let first_spec = "in x: Int\n\
            aux w: Int\n\
            out z\n\
            w = default(w[1], 0) + 1\n\
            z = w + x - x";
            let second_spec = "in x: Int\n\
            aux w: Int\n\
            out z\n\
            w = default(w[1], 0) + 2\n\
            z = w + x - x";
            let spec = elaborated(first_spec);
            let xs = vec![Value::Int(1), Value::Int(2), Value::Int(3), Value::Int(4)];
            let in_len = xs.len();
            let expected = if use_context_transfer {
                vec![
                    Value::Int(1),
                    Value::Int(2),
                    // Here we reconf - since context transfer we continue counting in steps of 2
                    Value::Int(4),
                    Value::Int(6),
                ]
            } else {
                vec![
                    Value::Int(1),
                    Value::Int(2),
                    // Here we reconf - since no context transfer we count from 2:
                    Value::Int(2),
                    Value::Int(4),
                ]
            };

            let (input_factory, mut tx_fans) = channel_input_source(["x"]);

            let (out_tx, mut out_rx) = bounded::channel::<BTreeMap<VarName, Value>>(4).into_split();
            let output_pipeline =
                OutputPipeline::from_backend(OutputBackendConfig::channel(out_tx));
            let monitor_builder = Box::new(
                TestRuntimeBuilder::new()
                    .prepare_replacement(replacement_preparation())
                    .executor(ex.clone())
                    .model(spec.clone())
                    .input_pipeline(InputPipeline::new(input_factory))
                    .output_pipeline(output_pipeline)
                    .reconf_topic(RECONF_TOPIC.into())
                    .use_context_transfer(use_context_transfer),
            );
            let monitor = monitor_builder.build().await;
            ex.spawn(monitor.run()).detach();

            let x_iter1 = xs.clone().into_iter().take(in_len / 2);
            let x_iter2 = xs.into_iter().skip(in_len / 2);
            let mut z_iter = expected.into_iter();

            for x_exp in x_iter1 {
                send_value_noval_others(("x", x_exp), &mut tx_fans).await;

                let mut out_res = with_timeout(out_rx.recv(), 3, "out_rx.x")
                    .await
                    .expect("failed to get result")
                    .expect("output channel closed");
                let z_res = out_res
                    .remove(&"z".into())
                    .expect("output did not contain z");
                let z_exp = z_iter.next().unwrap();
                assert_eq!(z_res, z_exp);
            }

            info!("Finished pre-reconf phase, now sending reconf");
            let reconf_json = serde_json::json!({
                "specification": second_spec
            })
            .to_string();

            // Wait for sub events to be triggered, i.e., new input stream has subscribed
            let sub_event_futs: Vec<_> = tx_fans
                .iter()
                .map(|(var, fan_tx)| {
                    let fan_rc = fan_tx.fanout();
                    let label = format!("sub event on {}", var);
                    let wait_fut = async move {
                        let fan = fan_rc.as_ref();
                        let seen = fan.sub_events();
                        with_timeout(fan.wait_for_sub_event(seen), 3, label.as_str()).await
                    };
                    Box::pin(wait_fut)
                })
                .collect();

            send_value_noval_others((RECONF_TOPIC, Value::Str(reconf_json.into())), &mut tx_fans)
                .await;

            future::join_all(sub_event_futs).await;
            info!("Finished reconf, now sending post-reconf values");

            for x_exp in x_iter2 {
                send_value_noval_others(("x", x_exp), &mut tx_fans).await;

                let mut out_res = with_timeout(out_rx.recv(), 3, "out_rx.x")
                    .await
                    .expect("failed to get result")
                    .expect("output channel closed");
                let z_res = out_res
                    .remove(&"z".into())
                    .expect("output did not contain z");
                let z_exp = z_iter.next().unwrap();
                assert_eq!(z_res, z_exp);
            }
        }
    }

    #[apply(async_test)]
    async fn test_reconf_sindex_context_transfer_aux_history(ex: Rc<LocalExecutor<'static>>) {
        // Tests the ReconfSemiSyncRuntime correctly transfers the context from the old spec to the
        // new one, when an output depends on the history of an auxiliary stream. The history
        // access sits in an aux expression, so only the aux stream's retained history can provide
        // it after reconfiguration. Runs twice: once with context transfer, once without.

        for use_context_transfer in [true, false] {
            let first_spec = "in x: Int\n\
            aux scaled\n\
            aux prev\n\
            out z\n\
            scaled = x * 10\n\
            prev = scaled[1]\n\
            z = prev";
            let second_spec = "in x: Int\n\
            aux scaled\n\
            aux prev\n\
            out z\n\
            scaled = x * 10\n\
            prev = scaled[1]\n\
            z = prev + 1";
            let spec = elaborated(first_spec);
            let xs = vec![Value::Int(1), Value::Int(2), Value::Int(3), Value::Int(4)];
            let in_len = xs.len();
            let expected = if use_context_transfer {
                vec![
                    Value::Deferred,
                    Value::Int(10),
                    // Notice no new deferred
                    Value::Int(21),
                    Value::Int(31),
                ]
            } else {
                vec![
                    Value::Deferred,
                    Value::Int(10),
                    // Notice the extra deferred
                    Value::Deferred,
                    Value::Int(31),
                ]
            };

            let (input_factory, mut tx_fans) = channel_input_source(["x"]);

            let (out_tx, mut out_rx) = bounded::channel::<BTreeMap<VarName, Value>>(4).into_split();
            let output_pipeline =
                OutputPipeline::from_backend(OutputBackendConfig::channel(out_tx));
            let monitor_builder = Box::new(
                TestRuntimeBuilder::new()
                    .prepare_replacement(replacement_preparation())
                    .executor(ex.clone())
                    .model(spec.clone())
                    .input_pipeline(InputPipeline::new(input_factory))
                    .output_pipeline(output_pipeline)
                    .reconf_topic(RECONF_TOPIC.into())
                    .use_context_transfer(use_context_transfer),
            );
            let monitor = monitor_builder.build().await;
            ex.spawn(monitor.run()).detach();

            let x_iter1 = xs.clone().into_iter().take(in_len / 2);
            let x_iter2 = xs.into_iter().skip(in_len / 2);
            let mut z_iter = expected.into_iter();

            for x_exp in x_iter1 {
                send_value_noval_others(("x", x_exp), &mut tx_fans).await;

                let mut out_res = with_timeout(out_rx.recv(), 3, "out_rx.x")
                    .await
                    .expect("failed to get result")
                    .expect("output channel closed");
                let z_res = out_res
                    .remove(&"z".into())
                    .expect("output did not contain z");
                let z_exp = z_iter.next().unwrap();
                assert_eq!(z_res, z_exp);
            }

            info!("Finished pre-reconf phase, now sending reconf");
            let reconf_json = serde_json::json!({
                "specification": second_spec
            })
            .to_string();

            // Wait for sub events to be triggered, i.e., new input stream has subscribed
            let sub_event_futs: Vec<_> = tx_fans
                .iter()
                .map(|(var, fan_tx)| {
                    let fan_rc = fan_tx.fanout();
                    let label = format!("sub event on {}", var);
                    let wait_fut = async move {
                        let fan = fan_rc.as_ref();
                        let seen = fan.sub_events();
                        with_timeout(fan.wait_for_sub_event(seen), 3, label.as_str()).await
                    };
                    Box::pin(wait_fut)
                })
                .collect();

            send_value_noval_others((RECONF_TOPIC, Value::Str(reconf_json.into())), &mut tx_fans)
                .await;

            future::join_all(sub_event_futs).await;
            info!("Finished reconf, now sending post-reconf values");

            for x_exp in x_iter2 {
                send_value_noval_others(("x", x_exp), &mut tx_fans).await;

                let mut out_res = with_timeout(out_rx.recv(), 3, "out_rx.x")
                    .await
                    .expect("failed to get result")
                    .expect("output channel closed");
                let z_res = out_res
                    .remove(&"z".into())
                    .expect("output did not contain z");
                let z_exp = z_iter.next().unwrap();
                assert_eq!(z_res, z_exp);
            }
        }
    }
}

#[test]
fn expression_source_annotations_run_literals_and_strings() {
    for (expression, expected) in [
        ("\"-42\" as Expr<Int>", Value::Int(-42)),
        ("source as Expr<Int>", Value::Int(3)),
    ] {
        let spec = format!("in x: Int\nin source: Str\nout y = eval({expression}) + x - x");
        let inputs = [("x", Value::Int(1)), ("source", Value::Str("x + 2".into()))];
        for (run, result) in run_one_tick_everywhere_with_panic_text(&spec, &inputs, "y") {
            assert_eq!(result, Ok(vec![expected.clone()]), "{run}: {expression}");
        }
    }
}

#[test]
fn inline_expression_fallback_matches_a_typed_auxiliary() {
    for (declaration, fallback) in [
        ("aux fallback: Expr<Int> = \"-42\"\n", "fallback"),
        ("", "\"-42\" as Expr<Int>"),
    ] {
        let spec = format!(
            "in x: Int\nin e: Expr<Int>\n{declaration}out y = eval(default(e, {fallback})) + x - x"
        );
        for (run, result) in run_one_tick_everywhere_with_panic_text(
            &spec,
            &[("x", Value::Int(1)), ("e", Value::Deferred)],
            "y",
        ) {
            if run.starts_with("Dataflow") {
                // Dataflow requires a named expression-source producer in both cases.
                assert!(
                    result
                        .unwrap_err()
                        .contains("expression sources must be constants or environment values")
                );
            } else {
                assert_eq!(result, Ok(vec![Value::Int(-42)]), "{run}: {fallback}");
            }
        }
    }
}

#[test]
fn expression_source_annotations_still_check_the_text_when_evaluated() {
    let source = "in source: Str\nout y = eval(source as Expr<Int>)";
    for (run, result) in run_one_tick_everywhere_with_panic_text(
        source,
        &[("source", Value::Str("true".into()))],
        "y",
    ) {
        let failure = result.expect_err("the annotation cannot admit a Bool result as Int");
        assert!(
            failure.contains("expected Int") && failure.contains("Bool"),
            "{run}: {failure}"
        );
    }
}

/// Equation-local auxiliaries advance on the same ticks in every runtime.
#[test]
fn test_equation_locals_agree_across_runtimes() {
    use Value::{Bool, Int};

    let spec = "use experimental::local_streams\nin x: Int\nin hit: Bool\nout total: Int = count where { count: Int = default(count[1], 0) + x }\nout double: Int = count where { count: Int = default(count[1], 0) + x + x }\nout conditional: Int = if hit then ticks else 0 where { ticks: Int = default(ticks[1], 0) + 1 }";
    let inputs = [
        ("x", vec![Int(2), Int(-1), Int(3)]),
        ("hit", vec![Bool(true), Bool(false), Bool(true)]),
    ];
    for (output, expected) in [
        ("total", [Int(2), Int(1), Int(4)]),
        ("double", [Int(4), Int(2), Int(8)]),
        ("conditional", [Int(1), Int(0), Int(3)]),
    ] {
        assert_runtime_trace_everywhere(spec, &inputs, output, &expected);
    }
}
