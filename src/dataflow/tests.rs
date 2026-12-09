use super::*;
use crate::core::BinaryOperator;
use crate::core::Semantics;
use crate::core::UnionValue;
use crate::dataflow::StreamProgramError;
use crate::dataflow::lifecycle_test_support::{
    LifecycleOperation, arb_lifecycle_case, arb_operation_schedule,
};
#[cfg(feature = "jit")]
use crate::dataflow::{JitConfig, JitPlan};
use crate::dsrv_fixtures::TestConfig;
use crate::dsrv_fixtures::WithoutWarnings;
use crate::dsrv_fixtures::elaborated;
use crate::io::map;
use crate::io::testing::channel_output;
use crate::lang::dsrv::ast::{Expr, SyntaxLiteral};
use crate::lang::dsrv::parser::parse_expr as parse_dsrv_expr;
use crate::lang::dsrv::test_support::{arb_boolean_dsrv_spec, arb_dsrv_spec};
use ::core::cfg_select;

use crate::core::ValueMap;
use crate::runtime::asynchronous::{AsyncRuntimeBuilder, Context};
use crate::runtime::builder::{RuntimeBuilder, SemiSyncValueConfig};
use crate::runtime::dataflow::DataflowRuntimeBuilder;
use crate::runtime::semi_sync::SemiSyncRuntimeBuilder;
use crate::semantics::UntimedDsrvSemantics;
use crate::{DsrvSpecification, ElaboratedDsrvSpecification, async_test};
use crate::{
    core::{InputUpdate, LocalStream, Runtime},
    semantics::{MonitoringSemantics, StreamContext},
};
use futures::{StreamExt, stream};
use macro_rules_attribute::apply;
use proptest::prelude::*;
use smol::LocalExecutor;
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;
use tc_testutils::streams::with_timeout;

fn sparse_int() -> impl Strategy<Value = Value> {
    prop_oneof![
        6 => any::<i16>().prop_map(|value| Value::Int(i64::from(value))),
        2 => Just(Value::NoVal),
        2 => Just(Value::Deferred),
    ]
}

fn sparse_bool() -> impl Strategy<Value = Value> {
    prop_oneof![
        6 => any::<bool>().prop_map(Value::Bool),
        2 => Just(Value::NoVal),
        2 => Just(Value::Deferred),
    ]
}

fn arb_valid_dataflow_program_and_inputs()
-> impl Strategy<Value = (DsrvSpecification, Vec<(Value, Value)>)> {
    (
        prop::collection::vec(any::<[u8; 3]>(), 1..16),
        prop::collection::vec((sparse_int(), sparse_bool()), 1..40),
    )
        .prop_map(|(recipes, rows)| {
            let mut exprs = BTreeMap::<VarName, Expr>::new();
            let mut annotations = BTreeMap::from([
                (VarName::new("x"), StreamType::Int),
                (VarName::new("flag"), StreamType::Bool),
            ]);

            for (index, [operator, first, second]) in recipes.into_iter().enumerate() {
                let name = VarName::from(format!("s{index}"));
                let dependency = |selector: u8| {
                    let selected = usize::from(selector) % (index + 1);
                    if selected == 0 {
                        VarName::new("x")
                    } else {
                        VarName::from(format!("s{}", selected - 1))
                    }
                };
                let lhs = dependency(first);
                let rhs = dependency(second);
                let offset = u64::from(second % 5);
                let var = |name: VarName| Expr::Var(name);
                let expression = match operator % 13 {
                    0 => Expr::BinOp(Box::new(var(lhs)), Box::new(var(rhs)), BinaryOperator::Add),
                    1 => Expr::If(
                        Box::new(var(VarName::new("flag"))),
                        Box::new(var(lhs)),
                        Box::new(var(rhs)),
                    ),
                    2 => Expr::SIndex(lhs, offset),
                    3 => Expr::Default(
                        Box::new(Expr::SIndex(lhs, offset)),
                        Box::new(var(VarName::new("x"))),
                    ),
                    4 => Expr::Update(Box::new(var(lhs)), Box::new(var(rhs))),
                    5 => Expr::Init(Box::new(var(lhs)), Box::new(var(rhs))),
                    6 => Expr::BinOp(
                        Box::new(Expr::Default(
                            Box::new(Expr::SIndex(name.clone(), u64::from(second % 4) + 1)),
                            Box::new(Expr::Val(0)),
                        )),
                        Box::new(var(VarName::new("x"))),
                        BinaryOperator::Add,
                    ),
                    7 => Expr::Abs(Box::new(var(lhs))),
                    8 => Expr::Latch(Box::new(var(lhs)), Box::new(var(rhs))),
                    9 => Expr::BinOp(
                        Box::new(var(lhs)),
                        Box::new(var(rhs)),
                        BinaryOperator::Subtract,
                    ),
                    10 => Expr::Default(Box::new(var(lhs)), Box::new(var(rhs))),
                    11 => Expr::BinOp(
                        Box::new(var(lhs)),
                        Box::new(Expr::Val(SyntaxLiteral::Int(1))),
                        BinaryOperator::Power,
                    ),
                    _ => Expr::Val(i64::from(first)),
                };
                exprs.insert(name.clone(), expression.into());
                annotations.insert(name, StreamType::Int);
            }

            // Guarantee that every generated case executes both the direct single-scalar path and
            // scalar publication between streams. The remaining recipes exercise mixed canonical
            // and specialized graphs.
            let specialized_unary = VarName::new("specialized_unary");
            exprs.insert(
                specialized_unary.clone(),
                Expr::Abs(Box::new(Expr::Var(VarName::new("x")))).into(),
            );
            annotations.insert(specialized_unary.clone(), StreamType::Int);
            let specialized_binary = VarName::new("specialized_binary");
            exprs.insert(
                specialized_binary.clone(),
                Expr::BinOp(
                    Box::new(Expr::Var(specialized_unary)),
                    Box::new(Expr::Var(VarName::new("x"))),
                    BinaryOperator::Add,
                )
                .into(),
            );
            annotations.insert(specialized_binary, StreamType::Int);
            let stream_vars = exprs.keys().cloned().collect::<BTreeSet<_>>();
            let spec = DsrvSpecification::new(
                BTreeSet::from([VarName::new("x"), VarName::new("flag")]),
                stream_vars,
                exprs,
                annotations,
                Vec::new(),
            );
            (spec, rows)
        })
}

fn arb_specialized_runtime_program_and_inputs()
-> impl Strategy<Value = (ElaboratedDsrvSpecification, Vec<(Value, Value)>)> {
    (
        prop::collection::vec(any::<[u8; 3]>(), 1..16),
        prop::collection::vec((sparse_int(), sparse_bool()), 1..40),
    )
        .prop_map(|(recipes, rows)| {
            let x = VarName::new("x");
            let flag = VarName::new("flag");
            let unary = VarName::new("unary");
            let binary = VarName::new("binary");
            let mut exprs = BTreeMap::from([
                (
                    unary.clone(),
                    Expr::Abs(Box::new(Expr::Var(x.clone()))).into(),
                ),
                (
                    binary.clone(),
                    Expr::BinOp(
                        Box::new(Expr::Var(unary.clone())),
                        Box::new(Expr::Var(x.clone())),
                        BinaryOperator::Add,
                    )
                    .into(),
                ),
            ]);
            let mut annotations = BTreeMap::from([
                (x.clone(), StreamType::Int),
                (flag.clone(), StreamType::Bool),
                (unary, StreamType::Int),
                (binary, StreamType::Int),
            ]);
            let mut available = vec![x.clone()];

            for (index, [operator, first, second]) in recipes.into_iter().enumerate() {
                let name = VarName::from(format!("generated_{index}"));
                let lhs = available[usize::from(first) % available.len()].clone();
                let rhs = available[usize::from(second) % available.len()].clone();
                let expression = match operator % 5 {
                    0 => Expr::BinOp(
                        Box::new(Expr::Var(lhs)),
                        Box::new(Expr::Var(rhs)),
                        BinaryOperator::Add,
                    ),
                    1 => Expr::BinOp(
                        Box::new(Expr::Var(lhs)),
                        Box::new(Expr::Var(rhs)),
                        BinaryOperator::Subtract,
                    ),
                    2 => Expr::Abs(Box::new(Expr::Var(lhs))),
                    3 => Expr::BinOp(
                        Box::new(Expr::Var(lhs)),
                        Box::new(Expr::Val(SyntaxLiteral::Int(1))),
                        BinaryOperator::Power,
                    ),
                    _ => Expr::If(
                        Box::new(Expr::Var(flag.clone())),
                        Box::new(Expr::Var(lhs)),
                        Box::new(Expr::Var(rhs)),
                    ),
                };
                exprs.insert(name.clone(), expression.into());
                annotations.insert(name.clone(), StreamType::Int);
                available.push(name);
            }

            let stream_vars = exprs.keys().cloned().collect();
            (
                DsrvSpecification::new(
                    BTreeSet::from([x, flag]),
                    stream_vars,
                    exprs,
                    annotations,
                    Vec::new(),
                )
                .check_and_elaborate()
                .without_warnings()
                .expect("generated specification must check"),
                rows,
            )
        })
}

type ReconfigurableInputRow = (Value, Value, Value);

fn arb_runtime_compiled_program(
    combinator: &'static str,
) -> impl Strategy<Value = (ElaboratedDsrvSpecification, Vec<ReconfigurableInputRow>)> {
    prop::collection::vec((sparse_int(), sparse_int(), any::<[u8; 2]>()), 1..40).prop_map(
        move |rows| {
            let property = if combinator == "dynamic" {
                "dynamic(source: Int, {x, y, source, sum})"
            } else {
                "defer(source: Int)"
            };
            let spec_source = format!(
                "in x: Int\nin y: Int\nin source: Str\n\
             out z: Int\naux sum: Int\n\
             z = {property}\n\
             sum = x + y"
            );
            let spec = elaborated(spec_source.as_str());
            let rows = rows
                .into_iter()
                .map(|(x, y, [action, expression])| {
                    let source = match action % 5 {
                        0 => Value::NoVal,
                        1 => Value::Deferred,
                        _ => {
                            let offset = expression % 5;
                            let source = match (combinator, expression % 12) {
                                ("defer", 2) => "x + y".to_owned(),
                                ("defer", 5) => format!("default(y[{offset}], x)"),
                                (_, 0) => "x".to_owned(),
                                (_, 1) => "y".to_owned(),
                                (_, 2) => "sum".to_owned(),
                                (_, 3) => "x + y".to_owned(),
                                (_, 4) => format!("default(x[{offset}], 0,) + y"),
                                (_, 5) => format!("default(sum[{offset}], x)"),
                                (_, 6) => "if x > y then x + y else x".to_owned(),
                                (_, 7) => "latch(x, x > y)".to_owned(),
                                (_, 8) => "update(x, y)".to_owned(),
                                (_, 9) => "x ** 2".to_owned(),
                                (_, 10) => "if x != y and x > y then 1 else 0".to_owned(),
                                _ => "if when(x) then 1 else 0".to_owned(),
                            };
                            Value::Str(source.into())
                        }
                    };
                    (x, y, source)
                })
                .collect();
            (spec, rows)
        },
    )
}

fn evaluate_runtime_compiled_property(
    spec: ElaboratedDsrvSpecification,
    rows: &[ReconfigurableInputRow],
) {
    let typed_spec = spec.clone();
    let mut monitors = [
        DataflowMonitor::compile_with_semantics(spec, Semantics::Untimed)
            .expect("generated untyped specification must compile"),
        DataflowMonitor::compile_checked(typed_spec)
            .expect("generated typed specification must compile"),
    ];

    let mut traces = Vec::new();
    for monitor in &mut monitors {
        let mut trace = Vec::new();
        let mut output = vec![Value::NoVal; monitor.output_vars().len()];
        for (x, y, source) in rows {
            let input = monitor
                .input_vars()
                .iter()
                .map(|name| {
                    if name == &VarName::new("x") {
                        x.clone()
                    } else if name == &VarName::new("y") {
                        y.clone()
                    } else if name == &VarName::new("source") {
                        source.clone()
                    } else {
                        unreachable!("generator declares only x, y, and source")
                    }
                })
                .collect::<Vec<_>>();
            let result = monitor.evaluate(&input, &mut output);
            trace.push((result.map_err(|error| error.to_string()), output.clone()));
            if trace.last().is_some_and(|(result, _)| result.is_err()) {
                break;
            }
        }
        traces.push(trace);
    }

    assert_eq!(traces[0], traces[1]);
}

const DATAFLOW_PROPTEST_CASES: u32 = cfg_select! {
    feature = "extended-proptests" => 10_000,
    _ => 256,
};

const RUNTIME_EQUIVALENCE_PROPTEST_CASES: u32 = cfg_select! {
    feature = "extended-proptests" => 1_000,
    _ => 64,
};

proptest! {
    #![proptest_config(ProptestConfig::with_cases(DATAFLOW_PROPTEST_CASES))]

    /// Checking and compilation must terminate without panicking for every generated DSRV AST.
    /// Generated specifications may be invalid; a structured checking or
    /// `DataflowCompilationError` is a valid result.
    #[test]
    fn dataflow_compilation_is_total(spec in arb_boolean_dsrv_spec()) {
        prop_assert!(!spec.output_vars.is_empty(), "concrete generator supplies compiler roots");
        let spec = spec.check_and_elaborate().without_warnings()
            .expect("every generated concrete Boolean specification must check");
        DataflowMonitor::compile_checked(spec)
            .expect("every generated acyclic Boolean specification must compile");
    }

    #[test]
    fn dataflow_compilation_without_types_is_total(spec in arb_dsrv_spec()) {
        if let Ok(spec) = spec.check_and_elaborate().into_parts().0 {
            let _ = DataflowMonitor::compile_with_semantics(spec, Semantics::Untimed);
        }
    }

    #[test]
    fn valid_dataflow_program_evaluation_is_total(
        (spec, rows) in arb_valid_dataflow_program_and_inputs()
    ) {
        let typed_spec = spec
            .clone()
            .check_and_elaborate()
.without_warnings()
            .expect("generated specification must type check");
        let mut augmented_spec = spec.clone();
        let unused = VarName::new("unused");
        augmented_spec.aux_vars.insert(unused.clone());
        augmented_spec.stream_vars.insert(unused.clone());
        let mut exprs = augmented_spec
            .exprs
            .keys()
            .map(|name| (name.clone(), augmented_spec.exprs.get_owned(name).unwrap()))
            .collect::<BTreeMap<_, _>>();
        exprs.insert(unused.clone(), Expr::Val(0).into());
        augmented_spec.type_annotations.insert(unused, StreamType::Int);
        augmented_spec = DsrvSpecification::new(
            augmented_spec.input_vars,
            augmented_spec.output_vars,
            exprs,
            augmented_spec.type_annotations,
            augmented_spec.aux_vars,
        );
        let spec = spec
            .check_and_elaborate()
.without_warnings()
            .expect("generated specification must check");
        let augmented_spec = augmented_spec
            .check_and_elaborate()
.without_warnings()
            .expect("augmented specification must check");
        let mut monitors = [
            DataflowMonitor::compile_with_semantics(spec.clone(), Semantics::Untimed)
                .expect("generator must produce an untyped dataflow plan"),
            DataflowMonitor::compile_checked(typed_spec)
                .expect("generator must produce a typed dataflow plan"),
            DataflowMonitor::compile_with_semantics(spec, Semantics::Untimed)
                .expect("recompilation must produce an equivalent dataflow plan"),
            DataflowMonitor::compile_with_semantics(augmented_spec, Semantics::Untimed)
                .expect("adding an unused stream must preserve a valid dataflow plan"),
        ];

        let mut traces = Vec::new();
        for monitor in &mut monitors {
            let mut correctly_sized_output = vec![Value::NoVal; monitor.output_vars().len()];
            let input_count_result =
                monitor.evaluate(&[Value::NoVal], &mut correctly_sized_output);
            prop_assert!(
                matches!(input_count_result, Err(DataflowEvaluationError::InputCountMismatch { .. })),
                "undersized input did not return InputCount"
            );
            let mut undersized_output = vec![Value::NoVal; monitor.output_vars().len() - 1];
            let output_count_result =
                monitor.evaluate(&[Value::NoVal, Value::NoVal], &mut undersized_output);
            prop_assert!(
                matches!(output_count_result, Err(DataflowEvaluationError::OutputCountMismatch { .. })),
                "undersized output did not return OutputCount"
            );

            let mut output = vec![Value::NoVal; monitor.output_vars().len()];
            let mut trace = Vec::new();
            for (integer, boolean) in &rows {
                let row = monitor
                    .input_vars()
                    .iter()
                    .map(|name| {
                        if name == &VarName::new("x") {
                            integer.clone()
                        } else if name == &VarName::new("flag") {
                            boolean.clone()
                        } else {
                            unreachable!("generator declares only x and flag")
                        }
                    })
                    .collect::<Vec<_>>();
                let result = monitor.evaluate(&row, &mut output);
                trace.push((result.is_ok(), output.clone()));
                if result.is_err() {
                    break;
                }
            }
            traces.push(trace);
        }
        prop_assert_eq!(&traces[0], &traces[1]);
        prop_assert_eq!(&traces[0], &traces[2]);
        prop_assert_eq!(&traces[0], &traces[3]);
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(RUNTIME_EQUIVALENCE_PROPTEST_CASES))]

    #[test]
    fn specialized_runtime_matches_both_reference_runtimes(
        (spec, rows) in arb_specialized_runtime_program_and_inputs()
    ) {
        let inputs = BTreeMap::from([
            (
                VarName::new("x"),
                rows.iter().map(|(x, _)| x.clone()).collect(),
            ),
            (
                VarName::new("flag"),
                rows.iter().map(|(_, flag)| flag.clone()).collect(),
            ),
        ]);
        assert_generated_runtime_parity(spec, inputs);
    }

    #[test]
    fn dynamic_specialized_runtime_matches_both_reference_runtimes(
        (spec, rows) in arb_runtime_compiled_program("dynamic")
    ) {
        evaluate_runtime_compiled_property(spec.clone(), &rows);
        assert_generated_runtime_parity(spec, dynamic_inputs(&rows));
    }

    #[test]
    fn defer_specialized_runtime_matches_both_reference_runtimes(
        (spec, rows) in arb_runtime_compiled_program("defer")
    ) {
        evaluate_runtime_compiled_property(spec.clone(), &rows);
        assert_generated_runtime_parity(spec, dynamic_inputs(&rows));
    }
}

fn evaluate(monitor: &mut DataflowMonitor, columns: &[Vec<Value>]) -> Vec<Vec<Value>> {
    let len = columns.first().map_or(0, Vec::len);
    assert!(columns.iter().all(|column| column.len() == len));
    let mut output = vec![Vec::new(); monitor.output_vars().len()];
    let mut input_row = vec![Value::NoVal; columns.len()];
    let mut output_row = vec![Value::NoVal; output.len()];
    for tick in 0..len {
        for (value, column) in input_row.iter_mut().zip(columns) {
            *value = column[tick].clone();
        }
        monitor.evaluate(&input_row, &mut output_row).unwrap();
        for (column, value) in output.iter_mut().zip(&output_row) {
            column.push(value.clone());
        }
    }
    output
}

fn evaluate_events(
    monitor: &mut DataflowMonitor,
    events: &[crate::core::InputUpdate<Value>],
) -> Vec<Vec<Value>> {
    let input_ids = monitor
        .input_vars()
        .iter()
        .enumerate()
        .map(|(index, var)| (var, index))
        .collect::<BTreeMap<_, _>>();
    let mut columns = (0..input_ids.len())
        .map(|_| vec![Value::NoVal; events.len()])
        .collect::<Vec<_>>();
    for (tick, event) in events.iter().enumerate() {
        columns[input_ids[&event.variable]][tick] = event.value.clone();
    }
    evaluate(monitor, &columns)
}

fn parse_expr(src: &str) -> Expr {
    parse_dsrv_expr(src).expect("expression should parse")
}

async fn eval_untimed(
    executor: Rc<LocalExecutor<'static>>,
    src: &str,
    vars: Vec<(&str, Vec<Value>)>,
) -> Vec<Value> {
    let var_names = vars
        .iter()
        .map(|(name, _)| VarName::new(*name))
        .collect::<Vec<_>>();
    let streams = vars
        .into_iter()
        .map(|(_, values)| Box::pin(stream::iter(values)) as LocalStream<Value>)
        .collect::<Vec<_>>();
    let mut ctx = Context::<TestConfig>::new(executor, var_names, streams, 8);
    let expr = parse_expr(src);
    let output = crate::semantics::untimed_dsrv::semantics::evaluate::<TestConfig>(expr, &ctx);
    ctx.run().await;
    output.collect().await
}

fn eval_dataflow_spec(
    spec: ElaboratedDsrvSpecification,
    inputs: BTreeMap<VarName, Vec<Value>>,
) -> Vec<BTreeMap<VarName, Value>> {
    let mut monitor = DataflowMonitor::compile_with_semantics(spec, Semantics::Untimed).unwrap();
    let input_len = inputs.values().next().map_or(0, Vec::len);
    assert!(inputs.values().all(|values| values.len() == input_len));
    let input_columns = monitor
        .input_vars()
        .iter()
        .map(|var| &inputs[var])
        .collect::<Vec<_>>();
    let output_vars = monitor.output_vars().to_vec();
    let mut rows = Vec::with_capacity(input_len);

    let columns = input_columns.into_iter().cloned().collect::<Vec<_>>();
    let output = evaluate(&mut monitor, &columns);
    for tick in 0..input_len {
        rows.push(
            output_vars
                .iter()
                .cloned()
                .zip(output.iter().map(|column| column[tick].clone()))
                .collect(),
        );
    }
    rows
}

fn eval_dataflow(input_declarations: &str, src: &str, vars: Vec<(&str, Vec<Value>)>) -> Vec<Value> {
    let spec_src = format!("{input_declarations}\nout result = {src}");
    let spec = elaborated(spec_src.as_str());
    let inputs = vars
        .into_iter()
        .map(|(name, values)| (VarName::new(name), values))
        .collect();
    eval_dataflow_spec(spec, inputs)
        .into_iter()
        .map(|mut row| row.remove(&VarName::new("result")).unwrap())
        .collect()
}

async fn assert_matches_current(
    executor: Rc<LocalExecutor<'static>>,
    input_declarations: &str,
    src: &str,
    vars: Vec<(&str, Vec<Value>)>,
) {
    let expected = eval_untimed(executor.clone(), src, vars.clone()).await;
    let actual = eval_dataflow(input_declarations, src, vars);
    assert_eq!(actual, expected, "dataflow differed for `{src}`");
}

async fn eval_runtime_with<S>(
    executor: Rc<LocalExecutor<'static>>,
    spec: ElaboratedDsrvSpecification,
    inputs: BTreeMap<VarName, Vec<Value>>,
    limit: usize,
) -> Vec<BTreeMap<VarName, Value>>
where
    S: MonitoringSemantics<TestConfig>,
{
    let (output_writer, outputs) = channel_output(spec.output_vars().clone()).await;
    let runtime = AsyncRuntimeBuilder::<TestConfig, S>::new()
        .executor(executor.clone())
        .model(spec)
        .input(map::input_stream(inputs).into())
        .output_writer(output_writer)
        .build()
        .await;

    executor.spawn(runtime.run()).detach();
    outputs.take(limit).collect().await
}

async fn eval_dataflow_runtime(
    executor: Rc<LocalExecutor<'static>>,
    spec: ElaboratedDsrvSpecification,
    inputs: BTreeMap<VarName, Vec<Value>>,
    limit: usize,
) -> Vec<BTreeMap<VarName, Value>> {
    let (output_writer, outputs) = channel_output(spec.output_vars().clone()).await;
    let runtime = DataflowRuntimeBuilder::new()
        .semantics(Semantics::Untimed)
        .executor(executor.clone())
        .model(spec)
        .input(map::input_stream(inputs).into())
        .output_writer(output_writer)
        .build()
        .await;

    executor.spawn(runtime.run()).detach();
    outputs.take(limit).collect().await
}

async fn eval_specialized_dataflow_runtime(
    executor: Rc<LocalExecutor<'static>>,
    spec: ElaboratedDsrvSpecification,
    inputs: BTreeMap<VarName, Vec<Value>>,
    limit: usize,
) -> Vec<BTreeMap<VarName, Value>> {
    let (output_writer, outputs) = channel_output(spec.output_vars().clone()).await;
    let runtime = DataflowRuntimeBuilder::new()
        .executor(executor.clone())
        .model(spec)
        .input(map::input_stream(inputs).into())
        .output_writer(output_writer)
        .build()
        .await;

    executor.spawn(runtime.run()).detach();
    outputs.take(limit).collect().await
}

async fn eval_semisync_runtime(
    executor: Rc<LocalExecutor<'static>>,
    spec: ElaboratedDsrvSpecification,
    inputs: BTreeMap<VarName, Vec<Value>>,
    limit: usize,
) -> Vec<BTreeMap<VarName, Value>> {
    let (output_writer, outputs) = channel_output(spec.output_vars().clone()).await;
    let runtime = SemiSyncRuntimeBuilder::<SemiSyncValueConfig, UntimedDsrvSemantics>::new()
        .executor(executor.clone())
        .model(spec)
        .input(map::input_stream(inputs).into())
        .output_writer(output_writer)
        .build()
        .await;

    executor.spawn(runtime.run()).detach();
    outputs.take(limit).collect().await
}

async fn assert_runtime_parity(
    executor: Rc<LocalExecutor<'static>>,
    spec: ElaboratedDsrvSpecification,
    inputs: BTreeMap<VarName, Vec<Value>>,
) -> Vec<BTreeMap<VarName, Value>> {
    let ticks = inputs.values().next().map_or(0, Vec::len);
    assert!(
        inputs.values().all(|values| values.len() == ticks),
        "parity test inputs must describe complete logical rows"
    );
    let checked_spec = spec.clone();
    let spec_trace = format!("{spec:#?}");
    let input_trace = format!("{inputs:#?}");
    let dataflow = with_timeout(
        eval_dataflow_runtime(executor.clone(), spec.clone(), inputs.clone(), ticks),
        10,
        "unspecialized dataflow parity runtime",
    )
    .await
    .expect("unspecialized dataflow parity runtime did not produce the expected outputs");
    let specialized = with_timeout(
        eval_specialized_dataflow_runtime(executor.clone(), checked_spec, inputs.clone(), ticks),
        10,
        "specialized dataflow parity runtime",
    )
    .await
    .expect("specialized dataflow parity runtime did not produce the expected outputs");
    let semisync = with_timeout(
        eval_semisync_runtime(executor.clone(), spec, inputs, ticks),
        10,
        "semi-sync parity runtime",
    )
    .await
    .unwrap_or_else(|error| {
        panic!(
            "semi-sync parity runtime did not produce the expected outputs: {error}\n\
             specification:\n{spec_trace}\ninputs:\n{input_trace}"
        )
    });
    assert_eq!(
        specialized, dataflow,
        "specialized and unspecialized dataflow differed for:\n{spec_trace}\ninputs:\n{input_trace}"
    );
    assert_eq!(
        specialized, semisync,
        "specialized dataflow and semi-sync differed for:\n{spec_trace}\ninputs:\n{input_trace}"
    );
    specialized
}

async fn assert_dataflow_semisync_runtime_parity(
    executor: Rc<LocalExecutor<'static>>,
    spec_src: &str,
    inputs: BTreeMap<VarName, Vec<Value>>,
) -> Vec<BTreeMap<VarName, Value>> {
    let ticks = inputs.values().next().map_or(0, Vec::len);
    assert!(
        inputs.values().all(|values| values.len() == ticks),
        "parity test inputs must describe complete logical rows"
    );
    let spec = elaborated(&spec_src);
    let input_trace = format!("{inputs:#?}");
    let dataflow = with_timeout(
        eval_dataflow_runtime(executor.clone(), spec.clone(), inputs.clone(), ticks),
        10,
        "dataflow parity runtime",
    )
    .await
    .expect("dataflow parity runtime did not produce the expected outputs");
    let semisync = with_timeout(
        eval_semisync_runtime(executor, spec, inputs, ticks),
        10,
        "semi-sync parity runtime",
    )
    .await
    .expect("semi-sync parity runtime did not produce the expected outputs");
    assert_eq!(
        dataflow, semisync,
        "dataflow and semi-sync differed for:\n{spec_src}\ninputs:\n{input_trace}"
    );
    dataflow
}

fn dynamic_inputs(rows: &[ReconfigurableInputRow]) -> BTreeMap<VarName, Vec<Value>> {
    BTreeMap::from([
        (
            VarName::new("x"),
            rows.iter().map(|(x, _, _)| x.clone()).collect(),
        ),
        (
            VarName::new("y"),
            rows.iter().map(|(_, y, _)| y.clone()).collect(),
        ),
        (
            VarName::new("source"),
            rows.iter().map(|(_, _, source)| source.clone()).collect(),
        ),
    ])
}

fn assert_generated_runtime_parity(
    spec: ElaboratedDsrvSpecification,
    inputs: BTreeMap<VarName, Vec<Value>>,
) {
    let executor: Rc<LocalExecutor<'static>> = Rc::new(LocalExecutor::new());
    smol::block_on(executor.run(assert_runtime_parity(executor.clone(), spec, inputs)));
}

fn output_trace(rows: &[BTreeMap<VarName, Value>], name: &str) -> Vec<Value> {
    let name = VarName::new(name);
    rows.iter().map(|row| row[&name].clone()).collect()
}

#[apply(async_test)]
async fn dataflow_semisync_mutually_delayed_streams_parity(executor: Rc<LocalExecutor<'static>>) {
    let inputs = BTreeMap::from([
        (VarName::new("x"), vec![1.into(), 2.into(), 3.into()]),
        (VarName::new("y"), vec![10.into(), 20.into(), 30.into()]),
    ]);

    let mutual = assert_dataflow_semisync_runtime_parity(
        executor.clone(),
        "in x: Int\nin y: Int\nout a: Int\nout b: Int\n\
         a = default(b[1], 0) + x\nb = default(a[1], 0) + y",
        inputs.clone(),
    )
    .await;
    assert_eq!(
        output_trace(&mutual, "a"),
        vec![1.into(), 12.into(), 24.into()]
    );
    assert_eq!(
        output_trace(&mutual, "b"),
        vec![10.into(), 21.into(), 42.into()]
    );

    let mixed = assert_dataflow_semisync_runtime_parity(
        executor.clone(),
        "in x: Int\nin y: Int\nout a: Int\nout b: Int\n\
         a = default(b[1], 0) + x\nb = a + y",
        inputs.clone(),
    )
    .await;
    assert_eq!(
        output_trace(&mixed, "a"),
        vec![1.into(), 13.into(), 36.into()]
    );
    assert_eq!(
        output_trace(&mixed, "b"),
        vec![11.into(), 33.into(), 66.into()]
    );

    let direct_function = assert_dataflow_semisync_runtime_parity(
        executor.clone(),
        "in x: Int\nin y: Int\nout a: Int\nout b: Int\n\
         a = (\\v: Int -> default(b[1], 0) + v)(x)\n\
         b = (\\v: Int -> default(a[1], 0) + v)(y)",
        inputs.clone(),
    )
    .await;
    assert_eq!(direct_function, mutual);
}

#[apply(async_test)]
async fn dataflow_semisync_delayed_cycle_offsets_and_branches_parity(
    executor: Rc<LocalExecutor<'static>>,
) {
    let offsets = assert_dataflow_semisync_runtime_parity(
        executor.clone(),
        "in x: Int\nin y: Int\nout a: Int\nout b: Int\n\
         a = default(b[2], 100) + x\nb = default(a[1], 200) + y",
        BTreeMap::from([
            (
                VarName::new("x"),
                vec![1.into(), 2.into(), 3.into(), 4.into()],
            ),
            (
                VarName::new("y"),
                vec![10.into(), 20.into(), 30.into(), 40.into()],
            ),
        ]),
    )
    .await;
    assert_eq!(
        output_trace(&offsets, "a"),
        vec![101.into(), 102.into(), 213.into(), 125.into()]
    );
    assert_eq!(
        output_trace(&offsets, "b"),
        vec![210.into(), 121.into(), 132.into(), 253.into()]
    );

    let branches = assert_dataflow_semisync_runtime_parity(
        executor,
        "in flag: Bool\nin x: Int\nin y: Int\nout a: Int\nout b: Int\n\
         a = if flag then default(b[1], 0) + x else x\nb = a + y",
        BTreeMap::from([
            (
                VarName::new("flag"),
                vec![true.into(), false.into(), true.into()],
            ),
            (VarName::new("x"), vec![1.into(), 2.into(), 3.into()]),
            (VarName::new("y"), vec![10.into(), 20.into(), 30.into()]),
        ]),
    )
    .await;
    assert_eq!(
        output_trace(&branches, "a"),
        vec![1.into(), 2.into(), 25.into()]
    );
    assert_eq!(
        output_trace(&branches, "b"),
        vec![11.into(), 22.into(), 55.into()]
    );
}

#[apply(async_test)]
async fn dataflow_semisync_maple_sequence_parity(executor: Rc<LocalExecutor<'static>>) {
    let stages = ["m", "a", "p", "l", "e", "m", "a", "p", "l", "e"]
        .into_iter()
        .map(|stage| Value::Str(stage.into()))
        .collect::<Vec<_>>();
    let rows = assert_dataflow_semisync_runtime_parity(
        executor,
        crate::dsrv_fixtures::spec_maple_sequence(),
        BTreeMap::from([(VarName::new("stage"), stages)]),
    )
    .await;
    assert_eq!(output_trace(&rows, "maple"), vec![Value::Bool(true); 10]);
}

#[test]
fn dataflow_delayed_cycles_compile_typed_and_untyped() {
    let spec = elaborated(
        "in x: Int\nin y: Int\nout a: Int\nout b: Int\n\
         a = default(b[1], 0) + x\nb = default(a[1], 0) + y",
    );
    let typed = spec.clone();

    for mut monitor in [
        DataflowMonitor::compile_with_semantics(spec, Semantics::Untimed).unwrap(),
        DataflowMonitor::compile_checked(typed).unwrap(),
    ] {
        assert_eq!(
            evaluate(
                &mut monitor,
                &[
                    vec![1.into(), 2.into(), 3.into()],
                    vec![10.into(), 20.into(), 30.into()]
                ],
            ),
            vec![
                vec![1.into(), 12.into(), 24.into()],
                vec![10.into(), 21.into(), 42.into()],
            ]
        );
    }
}

#[test]
fn dataflow_runtime_compiled_mutual_delays_commit_once_per_tick() {
    let spec = elaborated(
        "in x: Int\nin y: Int\nin a_source: Str\nin b_source: Str\n\
         out a: Int\nout b: Int\na = dynamic(a_source: Int)\nb = dynamic(b_source: Int)",
    );
    let typed = spec.clone();

    for mut monitor in [
        DataflowMonitor::compile_with_semantics(spec, Semantics::Untimed).unwrap(),
        DataflowMonitor::compile_checked(typed).unwrap(),
    ] {
        let mut output = vec![Value::NoVal; monitor.output_vars().len()];
        for (x, y, expected_a, expected_b) in [(1, 10, 1, 10), (2, 20, 12, 21), (3, 30, 24, 42)] {
            let input = runtime_input_row(
                &monitor,
                &[
                    ("x", x.into()),
                    ("y", y.into()),
                    ("a_source", Value::Str("default(b[1], 0) + x".into())),
                    ("b_source", Value::Str("default(a[1], 0) + y".into())),
                ],
            );
            monitor.evaluate(&input, &mut output).unwrap();
            assert_eq!(runtime_output(&monitor, &output, "a"), expected_a.into());
            assert_eq!(runtime_output(&monitor, &output, "b"), expected_b.into());
        }
    }
}

#[test]
fn dynamic_source_replacement_uses_retained_value_for_new_no_val_dependency() {
    let spec =
        elaborated("in x: Int\nin y: Int\nin source: Str\nout z: Int\nz = dynamic(source: Int)");
    let typed = spec.clone();

    for mut monitor in [
        DataflowMonitor::compile_with_semantics(spec.clone(), Semantics::Untimed).unwrap(),
        DataflowMonitor::compile_checked(typed).unwrap(),
    ] {
        let mut output = [Value::NoVal];
        let first = runtime_input_row(
            &monitor,
            &[
                ("x", Value::Int(10)),
                ("y", Value::Int(20)),
                ("source", Value::Str("x".into())),
            ],
        );
        monitor.evaluate(&first, &mut output).unwrap();
        assert_eq!(output, [Value::Int(10)]);

        let replacement = runtime_input_row(
            &monitor,
            &[
                ("x", Value::NoVal),
                ("y", Value::NoVal),
                ("source", Value::Str("y".into())),
            ],
        );
        monitor.evaluate(&replacement, &mut output).unwrap();
        assert_eq!(output, [Value::Int(20)]);
    }
}

#[test]
fn defer_retains_a_noval_active_body_result() {
    let spec = elaborated(
        "in x: Int\nin y: Int\nin source: Str\nout z: Int\n\
        z = defer(source: Int)",
    );
    let typed = spec.clone();

    for mut monitor in [
        DataflowMonitor::compile_with_semantics(spec.clone(), Semantics::Untimed).unwrap(),
        DataflowMonitor::compile_checked(typed).unwrap(),
    ] {
        let mut output = [Value::NoVal];
        let first = runtime_input_row(
            &monitor,
            &[
                ("x", Value::NoVal),
                ("y", Value::Int(0)),
                ("source", Value::Str("default(y[0], x)".into())),
            ],
        );
        monitor.evaluate(&first, &mut output).unwrap();
        assert_eq!(output, [Value::Int(0)]);

        let second = runtime_input_row(
            &monitor,
            &[
                ("x", Value::NoVal),
                ("y", Value::Deferred),
                ("source", Value::NoVal),
            ],
        );
        monitor.evaluate(&second, &mut output).unwrap();
        assert_eq!(output, [Value::Int(0)]);
    }
}

#[test]
fn dynamic_environment_slots_include_delayed_free_variables() {
    let spec = elaborated(
        "in x: Int\nin source: Str\nout z: Int\
                \nz = dynamic(source: Int)",
    );
    let typed = spec.clone();

    for mut monitor in [
        DataflowMonitor::compile_with_semantics(spec, Semantics::Untimed).unwrap(),
        DataflowMonitor::compile_checked(typed).unwrap(),
    ] {
        let mut output = [Value::NoVal];
        for (x, expected) in [
            (Value::Int(3), Value::Int(0)),
            (Value::Int(4), Value::Int(3)),
        ] {
            let input = runtime_input_row(
                &monitor,
                &[("x", x), ("source", Value::Str("default(x[1], 0)".into()))],
            );
            monitor.evaluate(&input, &mut output).unwrap();
            assert_eq!(output, [expected]);
        }
    }
}

#[test]
fn dynamic_no_val_source_and_dependency_reuse_retained_outer_values() {
    let spec = elaborated("in x: Int\nin source: Str\nout z: Int\nz = dynamic(source: Int)");
    let mut monitor = DataflowMonitor::compile_with_semantics(spec, Semantics::Untimed).unwrap();
    let mut output = [Value::NoVal];

    let activation = runtime_input_row(
        &monitor,
        &[("x", Value::Int(9)), ("source", Value::Str("x + 1".into()))],
    );
    monitor.evaluate(&activation, &mut output).unwrap();
    assert_eq!(output, [Value::Int(10)]);

    let no_values = runtime_input_row(&monitor, &[("x", Value::NoVal), ("source", Value::NoVal)]);
    monitor.evaluate(&no_values, &mut output).unwrap();
    assert_eq!(output, [Value::Int(10)]);
}

#[test]
fn dataflow_delay_state_persists_across_evaluations() {
    let spec = elaborated("in x: Int\nout z: Int\nz = default(z[3], 0) + x");
    let mut monitor = DataflowMonitor::compile_with_semantics(spec, Semantics::Untimed).unwrap();

    assert_eq!(
        evaluate(&mut monitor, &[vec![1.into(), 2.into()]]),
        vec![vec![1.into(), 2.into()]]
    );
    assert_eq!(
        evaluate(&mut monitor, &[vec![3.into(), 4.into()]]),
        vec![vec![3.into(), 5.into()]]
    );
}

#[test]
fn dataflow_state_is_shared_between_event_and_row_evaluation() {
    let spec = elaborated("in x: Int\nout z: Int\nz = default(z[1], 0) + x");
    let mut monitor = DataflowMonitor::compile_with_semantics(spec, Semantics::Untimed).unwrap();

    assert_eq!(
        evaluate_events(
            &mut monitor,
            &[InputUpdate::new(VarName::new("x"), Value::Int(1),)]
        ),
        vec![vec![1.into()]]
    );
    assert_eq!(
        evaluate(&mut monitor, &[vec![2.into(), 3.into()]]),
        vec![vec![3.into(), 6.into()]]
    );
}

#[test]
fn dataflow_input_and_output_counts_are_validated() {
    let spec = elaborated("in x: Int\nin y: Int\nout z\nz = y");
    let mut monitor = DataflowMonitor::compile_with_semantics(spec, Semantics::Untimed).unwrap();

    let missing = [Value::Int(1)];
    let mut output = vec![Value::NoVal; monitor.output_vars().len()];
    assert!(matches!(
        monitor.evaluate(&missing, &mut output),
        Err(DataflowEvaluationError::InputCountMismatch { .. })
    ));

    let valid = [Value::Int(1), Value::Int(10)];
    assert!(matches!(
        monitor.evaluate(&valid, &mut []),
        Err(DataflowEvaluationError::OutputCountMismatch { .. })
    ));
}

#[test]
fn dataflow_compilers_accept_zero_stream_indices() {
    let spec = elaborated("in x: Int\nout z: Int\nz = x[0]");

    DataflowMonitor::compile_with_semantics(spec.clone(), Semantics::Untimed)
        .expect("untyped compilation should accept a zero stream index");
    let typed = spec;
    DataflowMonitor::compile_checked(typed)
        .expect("typed compilation should accept a zero stream index");
}

#[test]
fn interleaved_statement_order_keeps_positional_io_separate_from_dependencies() {
    let source = "in z: Int\n\
                  out b: Int\n\
                  b = a + z\n\
                  in q: Int\n\
                  aux a: Int\n\
                  a = q + 1\n\
                  out c: Int\n\
                  c = z - q";
    let specification = elaborated(&source);
    let typed = specification.clone();
    let untyped_program =
        DataflowProgram::compile_with_semantics(specification, Semantics::Untimed).unwrap();
    let typed_program = DataflowProgram::compile_checked(typed).unwrap();

    for program in [&untyped_program, &typed_program] {
        assert_eq!(
            program.input_vars(),
            &[VarName::new("z"), VarName::new("q")]
        );
        assert_eq!(
            program.output_vars(),
            &[VarName::new("b"), VarName::new("c")]
        );
        assert_eq!(
            program.stream_vars(),
            &[VarName::new("a"), VarName::new("b"), VarName::new("c")]
        );
    }
    let mut untyped = DataflowMonitor::from_program(untyped_program);
    let mut typed = DataflowMonitor::from_program(typed_program);
    let mut untyped_output = [Value::NoVal, Value::NoVal];
    let mut typed_output = [Value::NoVal, Value::NoVal];
    untyped
        .evaluate(&[Value::Int(10), Value::Int(2)], &mut untyped_output)
        .unwrap();
    typed
        .evaluate(&[Value::Int(10), Value::Int(2)], &mut typed_output)
        .unwrap();
    assert_eq!(untyped_output, [Value::Int(13), Value::Int(8)]);
    assert_eq!(typed_output, untyped_output);
}

#[test]
fn dataflow_compilation_reports_computed_dependency_cycles() {
    let spec = elaborated("in x: Int\nout z\naux a: Int\naux b: Int\na = b + x\nb = a + x\nz = a");

    let error = match DataflowMonitor::compile_with_semantics(spec, Semantics::Untimed) {
        Ok(_) => panic!("computed dependency cycle should be rejected"),
        Err(error) => error,
    };

    assert!(
        matches!(error, DataflowCompilationError::DependencyCycle(_)),
        "unexpected compile error: {error:?}"
    );
}

#[test]
fn checking_reports_unavailable_variables_before_dataflow_compiles() {
    let source = "out z\nz = missing + 1";
    let errors = source
        .parse::<DsrvSpecification>()
        .unwrap()
        .check_and_elaborate()
        .without_warnings()
        .expect_err("undeclared input should be rejected by checking");

    assert!(errors.iter().any(|error| matches!(
        error,
        crate::lang::dsrv::diagnostics::SemanticError::UndeclaredVariable(message, Some(span), _)
            if message.contains("missing")
                && *span == crate::lang::dsrv::span::Span::new(
                    source.find("missing").unwrap() as u32,
                    (source.find("missing").unwrap() + "missing".len()) as u32,
                )
    )));
}

#[test]
fn dataflow_compiles_elaborated_models_and_checking_refuses_invalid_ones() {
    let valid = elaborated("in x: Int\nout y\ny = x + 1");
    let program = DataflowProgram::compile_with_semantics(valid.clone(), Semantics::Untimed)
        .expect("program without consulting types");
    assert_eq!(program.input_vars(), &[VarName::new("x")]);
    assert_eq!(program.output_vars(), &[VarName::new("y")]);
    let mut monitor = DataflowMonitor::compile_checked(valid).expect("typed monitor");
    let mut output = [Value::NoVal];
    monitor.evaluate(&[Value::Int(4)], &mut output).unwrap();
    assert_eq!(output, [Value::Int(5)]);

    // Every specification is checked, so an ill-typed one never reaches
    // dataflow, whichever evaluation strategy would run it.
    let invalid_sources = [
        "out y: Bool\ny = 1",
        "in x: Int\nin x: Int\nout y\ny = x",
        "out y\ny = missing",
        "in source: Str\nout y\ny = dynamic(source: Int, {missing})",
    ];
    for source in invalid_sources {
        assert!(
            source
                .parse::<DsrvSpecification>()
                .map_or(true, |specification| specification
                    .check_and_elaborate()
                    .without_warnings()
                    .is_err()),
            "{source} must be refused before it can be compiled"
        );
    }

    // A valid distributed specification is refused by dataflow's own
    // capability admission, not by validation.
    let distributed = elaborated("language distributed\nout y\ny = dist(node1, node2)");
    for result in [
        DataflowProgram::compile_with_semantics(distributed.clone(), Semantics::Untimed)
            .map(|_| ()),
        DataflowMonitor::compile_with_semantics(distributed, Semantics::Untimed).map(|_| ()),
    ] {
        match result {
            Err(DataflowCompilationError::Unsupported(error)) => {
                assert_eq!(error.requirement.construct, "`dist`");
                assert_eq!(error.runtime, "dataflow");
            }
            other => panic!("dataflow must refuse `dist` at admission: {other:?}"),
        }
    }
}

#[test]
fn proof_consuming_compilers_skip_repeated_admission_and_typechecking() {
    let source = "in x: Int\nout y: Int\ny = x + 1";
    crate::lang::dsrv::reset_test_pipeline_counts();
    let specification = elaborated(source);
    assert_eq!(
        crate::lang::dsrv::test_pipeline_counts(),
        (1, 1),
        "elaboration parses and checks once"
    );

    for (semantics, expected) in [
        (Semantics::Untimed, (0, 1)),
        (Semantics::TypedUntimed, (1, 0)),
    ] {
        DataflowProgram::reset_root_compile_counts();
        let _program =
            DataflowProgram::compile_with_semantics(specification.clone(), semantics).unwrap();
        assert_eq!(
            DataflowProgram::root_compile_counts(),
            expected,
            "an elaborated specification should reach lowering exactly once"
        );
        assert_eq!(
            crate::lang::dsrv::test_pipeline_counts(),
            (1, 1),
            "consuming an elaborated specification must not check it again"
        );
    }
}

#[test]
fn static_noval_is_refused_by_checking() {
    let output = VarName::new("output");
    let specification = DsrvSpecification::new(
        BTreeSet::new(),
        BTreeSet::from([output.clone()]),
        BTreeMap::from([(output, Expr::Val(SyntaxLiteral::NoVal))]),
        BTreeMap::new(),
        [],
    );
    let errors = specification
        .check_and_elaborate()
        .without_warnings()
        .expect_err("static NoVal is not a source literal");
    assert!(errors.iter().any(|error| matches!(
        error,
        crate::lang::dsrv::diagnostics::SemanticError::UnsupportedLiteral(message, _, _)
            if message.contains("runtime states")
    )));
}

#[test]
fn dataflow_rejects_unguarded_recursive_output() {
    let spec = elaborated("in x: Int\nout z: Int\nz = z + x");
    let error = DataflowMonitor::compile_with_semantics(spec, Semantics::Untimed)
        .err()
        .expect("unguarded recursion should be rejected");

    assert!(
        error.to_string().contains("positive stream delay"),
        "unexpected compile error: {error}"
    );
}

#[test]
fn dataflow_rejects_direct_recursive_output() {
    let spec = elaborated("out z: Int\nz = z");
    let error = DataflowMonitor::compile_with_semantics(spec, Semantics::Untimed)
        .err()
        .expect("direct recursion should be rejected");

    assert!(
        error.to_string().contains("positive stream delay"),
        "unexpected compile error: {error}"
    );
}

#[test]
fn dataflow_rejects_recursive_branch_output() {
    let spec = elaborated("in choose: Bool\nout z: Int\nz = if choose then z else 0");
    let error = DataflowMonitor::compile_with_semantics(spec, Semantics::Untimed)
        .err()
        .expect("recursive branch output should be rejected");

    assert!(
        error.to_string().contains("positive stream delay"),
        "unexpected compile error: {error}"
    );
}

#[test]
fn dataflow_rejects_recursive_function_capture() {
    let spec = elaborated("out z: Int\nz = (\\v: Int -> z)(1)");
    let error = DataflowMonitor::compile_with_semantics(spec, Semantics::Untimed)
        .err()
        .expect("recursive function capture should be rejected");

    assert!(
        error.to_string().contains("positive stream delay"),
        "unexpected compile error: {error}"
    );
}

#[test]
fn dataflow_preserves_temporal_state_in_direct_functions() {
    let spec = elaborated("in x: Int\nout z: Int\nz = (\\v: Int -> v + x[1])(x)");
    let rows = eval_dataflow_spec(
        spec,
        BTreeMap::from([(
            VarName::new("x"),
            vec![1.into(), 2.into(), 3.into(), 4.into()],
        )]),
    );
    let values = rows
        .into_iter()
        .map(|row| row[&VarName::new("z")].clone())
        .collect::<Vec<_>>();

    assert_eq!(values, vec![Value::Deferred, 3.into(), 5.into(), 7.into()]);
}

#[test]
fn dataflow_updates_captures_of_persistent_direct_functions() {
    let spec =
        elaborated("in x: Int\nin bias: Int\nout z: Int\nz = (\\v: Int -> v + x[1] + bias)(x)");
    let rows = eval_dataflow_spec(
        spec,
        BTreeMap::from([
            (VarName::new("x"), vec![1.into(), 2.into(), 3.into()]),
            (VarName::new("bias"), vec![10.into(), 20.into(), 30.into()]),
        ]),
    );
    let values = rows
        .into_iter()
        .map(|row| row[&VarName::new("z")].clone())
        .collect::<Vec<_>>();

    assert_eq!(values, vec![Value::Deferred, 23.into(), 35.into()]);
}

#[test]
fn dataflow_preserves_temporal_state_in_first_class_functions() {
    let spec = elaborated(
        "in x: Int\naux f: (Int -> Int)\nout z: Int\nf = \\v: Int -> v + x[1]\nz = f(x)",
    );
    let rows = eval_dataflow_spec(
        spec,
        BTreeMap::from([(
            VarName::new("x"),
            vec![1.into(), 2.into(), 3.into(), 4.into()],
        )]),
    );
    let values = rows
        .into_iter()
        .map(|row| row[&VarName::new("z")].clone())
        .collect::<Vec<_>>();

    assert_eq!(values, vec![Value::Deferred, 3.into(), 5.into(), 7.into()]);
}

#[test]
fn dataflow_updates_captures_of_first_class_function_instances() {
    let spec = elaborated(
        "in x: Int\nin bias: Int\naux f: (Int -> Int)\nout z: Int\n\
         f = \\v: Int -> v + x[1] + bias\nz = f(x)",
    );
    let rows = eval_dataflow_spec(
        spec,
        BTreeMap::from([
            (VarName::new("x"), vec![1.into(), 2.into(), 3.into()]),
            (VarName::new("bias"), vec![10.into(), 20.into(), 30.into()]),
        ]),
    );
    let values = rows
        .into_iter()
        .map(|row| row[&VarName::new("z")].clone())
        .collect::<Vec<_>>();

    assert_eq!(values, vec![Value::Deferred, 23.into(), 35.into()]);
}

#[test]
fn dataflow_function_switching_starts_a_new_call_site_instance() {
    let spec = elaborated(
        "in x: Int\nin choose: Bool\naux f: (Int -> Int)\naux g: (Int -> Int)\n\
         out z: Int\nf = \\v: Int -> v + x[1]\ng = \\v: Int -> v + x[1]\n\
         z = (if choose then f else g)(x)",
    );
    let rows = eval_dataflow_spec(
        spec,
        BTreeMap::from([
            (
                VarName::new("x"),
                vec![1.into(), 2.into(), 3.into(), 4.into(), 5.into()],
            ),
            (
                VarName::new("choose"),
                vec![
                    true.into(),
                    true.into(),
                    false.into(),
                    false.into(),
                    true.into(),
                ],
            ),
        ]),
    );
    let values = rows
        .into_iter()
        .map(|row| row[&VarName::new("z")].clone())
        .collect::<Vec<_>>();

    assert_eq!(
        values,
        vec![
            Value::Deferred,
            3.into(),
            Value::Deferred,
            7.into(),
            Value::Deferred,
        ]
    );
}

#[test]
fn dataflow_keeps_stateless_collection_functions_pointwise() {
    let spec =
        elaborated("in xs: List<Int>\nout z: List<Int>\nz = List.map(\\v: Int -> v + 1, xs)");
    let rows = eval_dataflow_spec(
        spec,
        BTreeMap::from([(
            VarName::new("xs"),
            vec![Value::List(vec![1.into(), 2.into()].into())],
        )]),
    );
    assert_eq!(
        rows[0][&VarName::new("z")],
        Value::List(vec![2.into(), 3.into()].into())
    );
}

#[test]
fn dataflow_applies_partially_applied_auxiliary_functions() {
    let spec = elaborated(
        "in x: Int\nin bias: Int\nout z: Int\naux add_bias\nadd_bias = partial(\\left: Int, right: Int -> left + right, bias)\nz = add_bias(x)",
    );
    let rows = eval_dataflow_spec(
        spec,
        BTreeMap::from([
            (VarName::new("x"), vec![1.into(), 2.into(), 3.into()]),
            (VarName::new("bias"), vec![10.into(), 20.into(), 30.into()]),
        ]),
    );
    let values = rows
        .into_iter()
        .map(|row| row[&VarName::new("z")].clone())
        .collect::<Vec<_>>();

    assert_eq!(values, vec![11.into(), 22.into(), 33.into()]);
}

#[test]
fn dataflow_applies_fixed_auxiliary_functions() {
    let spec = elaborated(
        "in x: Int\nout z: Int\naux increment\nincrement = fix(\\self: (Int -> Int), value: Int -> value + 1)\nz = increment(x)",
    );
    let rows = eval_dataflow_spec(
        spec,
        BTreeMap::from([(VarName::new("x"), vec![1.into(), 2.into(), 3.into()])]),
    );
    let values = rows
        .into_iter()
        .map(|row| row[&VarName::new("z")].clone())
        .collect::<Vec<_>>();

    assert_eq!(values, vec![2.into(), 3.into(), 4.into()]);
}

#[test]
fn dataflow_def_parameter_shadows_recursive_output() {
    let spec = elaborated(
        "use experimental::functions\n\
         def double(y: Int) -> Int = y * 2\n\
         in x: Int\n\
         out y: Int = default(y[1], 0) + double(x)",
    );
    let rows = eval_dataflow_spec(
        spec,
        BTreeMap::from([(VarName::new("x"), vec![3.into(), 4.into()])]),
    );
    let y = VarName::new("y");

    assert_eq!(rows[0][&y], Value::Int(6));
    assert_eq!(rows[1][&y], Value::Int(14));
}

#[test]
fn dataflow_rejects_temporal_collection_functions() {
    let spec = elaborated(
        "in x: Int\nin xs: List<Int>\nout z: List<Int>\nz = List.map(\\v: Int -> v + x[1], xs)",
    );
    let error = DataflowMonitor::compile_with_semantics(spec, Semantics::Untimed)
        .err()
        .expect("temporal collection callback should be rejected");

    assert!(error.to_string().contains("collection callback"));
}

#[test]
fn dataflow_rejects_temporal_direct_applications_in_collection_functions() {
    let spec = elaborated(
        "in xs: List<Int>\nin x: Int\nout z: List<Int>\nz = List.map(\\v: Int -> (\\w: Int -> w + x[1])(v), xs)",
    );
    let error = DataflowMonitor::compile_with_semantics(spec, Semantics::Untimed)
        .err()
        .expect("temporal collection callback should be rejected");

    assert!(error.to_string().contains("collection callback"));
}

/// A callback that applies a pure lambda directly, as an inlined `def` call
/// does, stages no temporal state, so a collection operation may call it.
#[test]
fn dataflow_applies_pure_direct_applications_in_collection_functions() {
    let spec = elaborated(
        "in xs: List<Int>\nin y: Int\nout z: List<Int>\n\
         z = List.filter(\\v: Int -> (\\w: Int -> w > y)(v), xs)",
    );
    let rows = eval_dataflow_spec(
        spec,
        BTreeMap::from([
            (
                VarName::new("xs"),
                vec![
                    Value::List(vec![1.into(), 2.into(), 3.into()].into()),
                    Value::List(vec![4.into(), 0.into()].into()),
                ],
            ),
            (VarName::new("y"), vec![1.into(), 3.into()]),
        ]),
    );
    let values = rows
        .into_iter()
        .map(|row| row[&VarName::new("z")].clone())
        .collect::<Vec<_>>();

    assert_eq!(
        values,
        vec![
            Value::List(vec![2.into(), 3.into()].into()),
            Value::List(vec![4.into()].into()),
        ]
    );
}

#[test]
fn dataflow_evaluates_ticks_without_inputs() {
    let spec = elaborated("out z\nz = 42");
    let mut monitor = DataflowMonitor::compile_with_semantics(spec, Semantics::Untimed).unwrap();

    let mut output = vec![Value::NoVal; monitor.output_vars().len()];
    for _ in 0..3 {
        monitor.evaluate(&[], &mut output).unwrap();
        assert_eq!(output, vec![42.into()]);
    }
}

#[test]
fn dataflow_dynamic_waits_for_computed_context_streams() {
    let spec = elaborated(
        "in x: Int\nin source: Str\nout before: Int\naux z: Int\nbefore = dynamic(source: Int, {z})\nz = x + 1",
    );
    let mut monitor = DataflowMonitor::compile_with_semantics(spec, Semantics::Untimed).unwrap();
    let inputs_by_var = BTreeMap::from([
        (VarName::new("x"), vec![1.into(), 2.into()]),
        (
            VarName::new("source"),
            vec![Value::Str("z".into()), Value::Str("z".into())],
        ),
    ]);
    let columns = monitor
        .input_vars()
        .iter()
        .map(|var| inputs_by_var[var].clone())
        .collect::<Vec<_>>();

    assert_eq!(
        evaluate(&mut monitor, &columns),
        vec![vec![2.into(), 3.into()]]
    );
}

#[test]
fn dataflow_explicit_full_dynamic_scope_keeps_computed_dependencies() {
    let spec = elaborated(
        "in x: Int\nin source: Str\nout before: Int\naux z: Int\nbefore = dynamic(source: Int, {x, source, z})\nz = x + 1",
    );
    let mut monitor = DataflowMonitor::compile_with_semantics(spec, Semantics::Untimed).unwrap();
    let inputs_by_var = BTreeMap::from([
        (VarName::new("x"), vec![1.into(), 2.into()]),
        (
            VarName::new("source"),
            vec![Value::Str("z".into()), Value::Str("z".into())],
        ),
    ]);
    let columns = monitor
        .input_vars()
        .iter()
        .map(|var| inputs_by_var[var].clone())
        .collect::<Vec<_>>();

    assert_eq!(
        evaluate(&mut monitor, &columns),
        vec![vec![2.into(), 3.into()]]
    );
}

fn runtime_input_row(monitor: &DataflowMonitor, values: &[(&str, Value)]) -> Vec<Value> {
    monitor
        .input_vars()
        .iter()
        .map(|var| {
            values
                .iter()
                .find_map(|(name, value)| (var == &VarName::new(name)).then(|| value.clone()))
                .unwrap_or_else(|| panic!("missing value for input `{var}`"))
        })
        .collect()
}

fn runtime_output(monitor: &DataflowMonitor, output: &[Value], name: &str) -> Value {
    let index = monitor
        .output_vars()
        .iter()
        .position(|var| var == &VarName::new(name))
        .unwrap_or_else(|| panic!("missing output `{name}`"));
    output[index].clone()
}

#[test]
fn dataflow_automatic_dynamic_scope_can_introduce_a_computed_dependency() {
    let spec = elaborated(
        "in x: Int\nin source: Str\nout before: Int\naux intermediate: Int\n\
                        before = dynamic(source: Int)\nintermediate = x + 1",
    );
    let typed = spec.clone();
    for mut monitor in [
        DataflowMonitor::compile_with_semantics(spec, Semantics::Untimed).unwrap(),
        DataflowMonitor::compile_checked(typed).unwrap(),
    ] {
        let mut output = vec![Value::NoVal; monitor.output_vars().len()];
        let input = runtime_input_row(
            &monitor,
            &[
                ("x", 4.into()),
                ("source", Value::Str("intermediate".into())),
            ],
        );

        monitor.evaluate(&input, &mut output).unwrap();

        assert_eq!(runtime_output(&monitor, &output, "before"), Value::Int(5));
    }
}

#[test]
fn dataflow_multiple_dynamics_reorder_atomically_when_dependencies_reverse() {
    let spec = elaborated(
        "in x: Int\nin a_source: Str\nin b_source: Str\nout a: Int\nout b: Int\n\
                        a = dynamic(a_source: Int)\nb = dynamic(b_source: Int)",
    );
    let typed = spec.clone();
    for mut monitor in [
        DataflowMonitor::compile_with_semantics(spec, Semantics::Untimed).unwrap(),
        DataflowMonitor::compile_checked(typed).unwrap(),
    ] {
        let mut output = vec![Value::NoVal; monitor.output_vars().len()];

        let first = runtime_input_row(
            &monitor,
            &[
                ("x", 10.into()),
                ("a_source", Value::Str("b + 1".into())),
                ("b_source", Value::Str("x".into())),
            ],
        );
        monitor.evaluate(&first, &mut output).unwrap();
        assert_eq!(runtime_output(&monitor, &output, "a"), Value::Int(11));
        assert_eq!(runtime_output(&monitor, &output, "b"), Value::Int(10));

        let second = runtime_input_row(
            &monitor,
            &[
                ("x", 20.into()),
                ("a_source", Value::Str("x".into())),
                ("b_source", Value::Str("a + 1".into())),
            ],
        );
        monitor.evaluate(&second, &mut output).unwrap();
        assert_eq!(runtime_output(&monitor, &output, "a"), Value::Int(20));
        assert_eq!(runtime_output(&monitor, &output, "b"), Value::Int(21));
    }
}

#[test]
fn dataflow_dependency_reordering_advances_temporal_state_once() {
    let spec = elaborated(
        "in x: Int\nin a_source: Str\nin b_source: Str\nout a: Int\nout b: Int\n\
                        a = dynamic(a_source: Int)\nb = dynamic(b_source: Int)",
    );
    let mut monitor = DataflowMonitor::compile_with_semantics(spec, Semantics::Untimed).unwrap();
    let mut output = vec![Value::NoVal; monitor.output_vars().len()];

    for (x, expected) in [(10, 0), (20, 10)] {
        let input = runtime_input_row(
            &monitor,
            &[
                ("x", x.into()),
                ("a_source", Value::Str("default(b[1], 0)".into())),
                ("b_source", Value::Str("x".into())),
            ],
        );
        monitor.evaluate(&input, &mut output).unwrap();
        assert_eq!(runtime_output(&monitor, &output, "a"), Value::Int(expected));
    }
}

#[test]
fn dataflow_runtime_dependency_cycles_poison_the_monitor() {
    let spec = elaborated(
        "in x: Int\nin a_source: Str\nin b_source: Str\nout a: Int\nout b: Int\n\
                        a = dynamic(a_source: Int)\nb = dynamic(b_source: Int)",
    );
    let mut monitor = DataflowMonitor::compile_with_semantics(spec, Semantics::Untimed).unwrap();
    let mut output = vec![Value::NoVal; monitor.output_vars().len()];
    let valid = runtime_input_row(
        &monitor,
        &[
            ("x", 1.into()),
            ("a_source", Value::Str("x".into())),
            ("b_source", Value::Str("a".into())),
        ],
    );
    monitor.evaluate(&valid, &mut output).unwrap();
    let previous_output = output.clone();

    let cycle = runtime_input_row(
        &monitor,
        &[
            ("x", 2.into()),
            ("a_source", Value::Str("b".into())),
            ("b_source", Value::Str("a".into())),
        ],
    );
    let error = monitor.evaluate(&cycle, &mut output).unwrap_err();
    assert!(matches!(
        error,
        crate::dataflow::DataflowEvaluationError::DynamicDependencyCycle(_)
    ));
    assert_eq!(
        output, previous_output,
        "failed ticks publish no output row"
    );
    assert!(matches!(
        monitor.evaluate(&cycle, &mut output),
        Err(crate::dataflow::DataflowEvaluationError::MonitorFailed)
    ));
}

#[test]
fn dataflow_defer_reorders_once_and_ignores_later_definitions() {
    let spec = elaborated(
        "in x: Int\nin a_source: Str\nin b_source: Str\nout a: Int\nout b: Int\n\
                        a = defer(a_source: Int)\nb = defer(b_source: Int)",
    );
    let mut monitor = DataflowMonitor::compile_with_semantics(spec, Semantics::Untimed).unwrap();
    let mut output = vec![Value::NoVal; monitor.output_vars().len()];

    for (x, a_source, b_source, expected_a, expected_b) in
        [(10, "b + 1", "x", 11, 10), (20, "x", "a + 1", 21, 20)]
    {
        let input = runtime_input_row(
            &monitor,
            &[
                ("x", x.into()),
                ("a_source", Value::Str(a_source.into())),
                ("b_source", Value::Str(b_source.into())),
            ],
        );
        monitor.evaluate(&input, &mut output).unwrap();
        assert_eq!(
            runtime_output(&monitor, &output, "a"),
            Value::Int(expected_a)
        );
        assert_eq!(
            runtime_output(&monitor, &output, "b"),
            Value::Int(expected_b)
        );
    }
}

#[test]
fn dataflow_nested_reconfiguration_failure_poisons_before_installation() {
    let spec_src = "in source: Str\nin secret: Int\nout z: Int\nz = dynamic(source: Int, {source})";
    let spec = elaborated(&spec_src);
    let mut monitor = DataflowMonitor::compile_with_semantics(spec, Semantics::Untimed).unwrap();
    let inputs_by_var = BTreeMap::from([
        (
            VarName::new("source"),
            vec![Value::Str("dynamic(\"secret\": Int)".into())],
        ),
        (VarName::new("secret"), vec![42.into()]),
    ]);
    let columns = monitor
        .input_vars()
        .iter()
        .map(|var| inputs_by_var[var].clone())
        .collect::<Vec<_>>();
    let input = columns
        .iter()
        .map(|column| column[0].clone())
        .collect::<Vec<_>>();
    let mut output = vec![Value::NoVal; monitor.output_vars().len()];

    let error = monitor.evaluate(&input, &mut output).unwrap_err();
    assert!(matches!(
        error,
        crate::dataflow::DataflowEvaluationError::UnsupportedNestedReconfiguration
    ));
    assert_eq!(output, [Value::NoVal], "failed ticks publish no output row");
    assert!(matches!(
        monitor.evaluate(&input, &mut output),
        Err(crate::dataflow::DataflowEvaluationError::MonitorFailed)
    ));
}

#[test]
fn dataflow_automatic_scope_does_not_add_unused_computed_dependencies() {
    let spec = elaborated(
        "in x: Int\nin source: Str\nout dynamic_out: Int\naux downstream: Int\ndynamic_out = dynamic(source: Int)\ndownstream = dynamic_out + 1",
    );
    let mut monitor = DataflowMonitor::compile_with_semantics(spec, Semantics::Untimed).unwrap();
    let inputs_by_var = BTreeMap::from([
        (VarName::new("x"), vec![1.into(), 2.into()]),
        (
            VarName::new("source"),
            vec![Value::Str("x".into()), Value::Str("x".into())],
        ),
    ]);
    let columns = monitor
        .input_vars()
        .iter()
        .map(|var| inputs_by_var[var].clone())
        .collect::<Vec<_>>();

    assert_eq!(
        evaluate(&mut monitor, &columns),
        vec![vec![1.into(), 2.into()]]
    );
}

#[test]
fn dataflow_evaluation_failures_poison_the_monitor() {
    let spec = elaborated("in source: Str\nout z: Int\nz = dynamic(source: Int)");
    let mut monitor = DataflowMonitor::compile_with_semantics(spec, Semantics::Untimed).unwrap();
    let invalid = [Value::Str("not valid dsrv syntax (".into())];
    let mut output = vec![Value::NoVal; monitor.output_vars().len()];

    let error = monitor.evaluate(&invalid, &mut output).unwrap_err();
    assert!(matches!(
        error,
        crate::dataflow::DataflowEvaluationError::ReconfigurableExpressionParse { .. }
    ));
    assert_eq!(output, [Value::NoVal], "failed ticks publish no output row");
    assert!(matches!(
        monitor.evaluate(&[Value::Str("1".into())], &mut output),
        Err(crate::dataflow::DataflowEvaluationError::MonitorFailed)
    ));
}

#[test]
fn untimed_dataflow_refuses_runtime_expression_that_does_not_check() {
    // `untimed` evaluation does not consult the elaborated types, but the
    // text it is given is checked against them all the same.
    let spec = elaborated("in source: Str\nout z: Int\nz = dynamic(source: Int)");
    let mut monitor = DataflowMonitor::compile_with_semantics(spec, Semantics::Untimed).unwrap();
    let mut output = vec![Value::NoVal; monitor.output_vars().len()];

    let error = monitor
        .evaluate(&[Value::Str("true".into())], &mut output)
        .unwrap_err();
    assert!(
        matches!(
            error,
            crate::dataflow::DataflowEvaluationError::ReconfigurableExpressionType { .. }
        ),
        "{error:?}"
    );
    assert_eq!(output, [Value::NoVal], "failed ticks publish no output row");
}

#[test]
fn checked_dataflow_dynamic_type_failures_poison_the_monitor() {
    let spec = elaborated("in source: Str\nout z: Int\nz = dynamic(source: Int)");
    let mut monitor = DataflowMonitor::compile_checked(spec).unwrap();
    let mut output = vec![Value::NoVal; monitor.output_vars().len()];

    let error = monitor
        .evaluate(&[Value::Str("true".into())], &mut output)
        .unwrap_err();
    assert!(matches!(
        error,
        crate::dataflow::DataflowEvaluationError::ReconfigurableExpressionType { .. }
    ));
    assert_eq!(output, [Value::NoVal], "failed ticks publish no output row");
    assert!(matches!(
        monitor.evaluate(&[Value::Str("1".into())], &mut output),
        Err(crate::dataflow::DataflowEvaluationError::MonitorFailed)
    ));
}

#[test]
fn checked_dataflow_nested_reconfiguration_poisons_the_monitor() {
    let spec = elaborated("in inner: Str\nin outer: Str\nout z: Int\nz = dynamic(outer: Int)");
    let mut monitor = DataflowMonitor::compile_checked(spec).unwrap();
    let inputs_by_var = BTreeMap::from([
        (VarName::new("inner"), Value::Str("true".into())),
        (
            VarName::new("outer"),
            Value::Str("dynamic(inner: Int)".into()),
        ),
    ]);
    let input = monitor
        .input_vars()
        .iter()
        .map(|var| inputs_by_var[var].clone())
        .collect::<Vec<_>>();
    let mut output = vec![Value::NoVal; monitor.output_vars().len()];

    let error = monitor.evaluate(&input, &mut output).unwrap_err();
    assert!(matches!(
        error,
        crate::dataflow::DataflowEvaluationError::UnsupportedNestedReconfiguration
    ));
    assert_eq!(output, [Value::NoVal], "failed ticks publish no output row");
    assert!(matches!(
        monitor.evaluate(&input, &mut output),
        Err(crate::dataflow::DataflowEvaluationError::MonitorFailed)
    ));
}

#[apply(async_test)]
async fn dataflow_matches_arithmetic(executor: Rc<LocalExecutor<'static>>) {
    assert_matches_current(
        executor,
        "in x: Int\nin y: Int",
        "(x + y) * 2 - 1",
        vec![
            ("x", vec![1.into(), 2.into(), 3.into(), 4.into()]),
            ("y", vec![10.into(), 20.into(), 30.into(), 40.into()]),
        ],
    )
    .await;
}

// Generic dataflow, the checked/specialized dataflow
// runtime, and the semi-sync reference must agree on revised operators.
#[apply(async_test)]
async fn dataflow_revised_operators_match_all_runtime_references(
    executor: Rc<LocalExecutor<'static>>,
) {
    let spec = elaborated(
        "in x: Int\nin exponent: Int\nout power: Int\nout different: Bool\n\
                power = x ** exponent\ndifferent = x != exponent",
    );
    let trace = assert_runtime_parity(
        executor.clone(),
        spec,
        BTreeMap::from([
            (
                VarName::new("x"),
                vec![Value::Int(2), Value::Int(-2), Value::Int(1), Value::Int(0)],
            ),
            (
                VarName::new("exponent"),
                vec![
                    Value::Int(3),
                    Value::Int(3),
                    Value::Int(i64::MAX),
                    Value::Int(0),
                ],
            ),
        ]),
    )
    .await;
    assert_eq!(
        output_trace(&trace, "power"),
        vec![Value::Int(8), Value::Int(-8), Value::Int(1), Value::Int(1)]
    );
    assert_eq!(
        output_trace(&trace, "different"),
        vec![
            Value::Bool(true),
            Value::Bool(true),
            Value::Bool(true),
            Value::Bool(false)
        ]
    );

    // Brackets remain temporal history access in the same parity harness.
    let temporal = elaborated("in x: Int\nout delayed: Int\ndelayed = x[1]");
    let trace = assert_runtime_parity(
        executor,
        temporal,
        BTreeMap::from([(
            VarName::new("x"),
            vec![Value::Int(10), Value::Int(20), Value::Int(30)],
        )]),
    )
    .await;
    assert_eq!(
        output_trace(&trace, "delayed"),
        vec![Value::Deferred, Value::Int(10), Value::Int(20)]
    );
}

// Revised operators survive source replacement through both
// reconfigurable forms, including an explicit scope and trailing comma.
#[apply(async_test)]
async fn reconfigurable_revised_operator_sources_match_static_results(
    executor: Rc<LocalExecutor<'static>>,
) {
    let inputs = BTreeMap::from([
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
    ]);
    let dynamic = "in x: Int\nin exponent: Int\nin source: Str\nout result: Int\n\
                   result = dynamic(source: Int, {x, exponent, source},)";
    let dynamic_trace =
        assert_runtime_parity(executor.clone(), elaborated(&dynamic), inputs.clone()).await;
    assert_eq!(
        output_trace(&dynamic_trace, "result"),
        vec![Value::Int(8), Value::Int(9), Value::Int(4)]
    );

    let evaluated = dynamic.replace("dynamic", "eval");
    let eval_trace =
        assert_runtime_parity(executor.clone(), elaborated(&evaluated), inputs.clone()).await;
    assert_eq!(
        output_trace(&eval_trace, "result"),
        vec![Value::Int(8), Value::Int(9), Value::Int(4)]
    );

    let deferred = "in x: Int\nin exponent: Int\nin source: Str\nout result: Int\n\
                    result = defer(source: Int)";
    let deferred_trace = assert_runtime_parity(executor, elaborated(&deferred), inputs).await;
    assert_eq!(
        output_trace(&deferred_trace, "result"),
        vec![Value::Int(8), Value::Int(9), Value::Int(4)]
    );
}

// A source whose revised expression is statically invalid is
// rejected during nested compilation, before an output row is published.
#[test]
fn reconfigured_negative_integer_power_reports_source_context() {
    let spec = elaborated("in source: Str\nout result: Int\nresult = dynamic(source: Int)");
    let mut monitor = DataflowMonitor::compile_checked(spec).unwrap();
    let mut output = vec![Value::NoVal];
    let error = monitor
        .evaluate(&[Value::Str("2 ** -1".into())], &mut output)
        .expect_err("known negative integer power must be rejected on installation");
    assert!(matches!(
        error,
        DataflowEvaluationError::ReconfigurableExpressionType { ref message, .. }
            if message.contains("integer exponent must be non-negative")
    ));
    assert_eq!(output, [Value::NoVal]);
    assert!(matches!(
        monitor.evaluate(&[Value::Str("2 ** 1".into())], &mut output),
        Err(DataflowEvaluationError::MonitorFailed)
    ));
}

// Only the selected arm runs, an arm reads both what its pattern bound and
// what it captured from around the match, and a guard decides between arms
// whose patterns both matched.
#[test]
fn dataflow_selects_one_match_arm() {
    let spec = elaborated(
        "use experimental::{tagged_unions, pattern_matching}\n\
         type State = Union<Stopped, Moving: Int>\n\
         in x: Int\n\
         in bias: Int\n\
         aux state: State\n\
         out speed: Int\n\
         out fast: Bool\n\
         state = Moving(x)\n\
         speed = match(state) {\n\
           Moving(n) if n > 1 -> n * 10 + bias,\n\
           Moving(n) -> n + bias,\n\
           Stopped -> 0,\n\
         }\n\
         fast = matches(state, Moving(n) if n > 1)\n",
    );
    let inputs = BTreeMap::from([
        (
            VarName::new("x"),
            vec![Value::Int(1), Value::Int(2), Value::Int(3)],
        ),
        (
            VarName::new("bias"),
            vec![Value::Int(100), Value::Int(200), Value::Int(300)],
        ),
    ]);
    let rows = eval_dataflow_spec(spec, inputs);
    assert_eq!(
        rows.iter()
            .map(|row| row[&VarName::new("speed")].clone())
            .collect::<Vec<_>>(),
        // 1 is not fast, so it takes the second arm; 2 and 3 are.
        vec![Value::Int(101), Value::Int(220), Value::Int(330)]
    );
    assert_eq!(
        rows.iter()
            .map(|row| row[&VarName::new("fast")].clone())
            .collect::<Vec<_>>(),
        vec![Value::Bool(false), Value::Bool(true), Value::Bool(true)]
    );
}

// A constructor lifts its payload like any other operand, and the graph
// agrees with the untimed evaluator that is its oracle.
#[test]
fn dataflow_builds_union_values_lifting_the_payload() {
    let spec = elaborated(
        "use experimental::{tagged_unions}\n\
         type State = Union<Stopped, Moving: Int>\n\
         in x: Int\n\
         out moving: State\n\
         out stopped: State\n\
         moving = Moving(x)\n\
         stopped = Stopped\n",
    );
    let inputs = BTreeMap::from([(
        VarName::new("x"),
        vec![Value::Int(1), Value::NoVal, Value::Int(3)],
    )]);
    let rows = eval_dataflow_spec(spec, inputs);
    let moving = |value: i64| Value::from(UnionValue::new("Moving", Some(Value::Int(value))));
    let stopped = Value::from(UnionValue::new("Stopped", None));
    assert_eq!(
        rows.iter()
            .map(|row| row[&VarName::new("moving")].clone())
            .collect::<Vec<_>>(),
        // The absent payload keeps the value the constructor last built.
        vec![moving(1), moving(1), moving(3)]
    );
    assert_eq!(
        rows.iter()
            .map(|row| row[&VarName::new("stopped")].clone())
            .collect::<Vec<_>>(),
        vec![stopped.clone(), stopped.clone(), stopped]
    );
}

#[apply(async_test)]
async fn dataflow_lifts_sparse_binary_inputs_across_rows(executor: Rc<LocalExecutor<'static>>) {
    assert_matches_current(
        executor,
        "in x: Int\nin y: Int",
        "x + y",
        vec![
            (
                "x",
                vec![Value::Int(1), Value::NoVal, Value::NoVal, Value::Int(4)],
            ),
            (
                "y",
                vec![Value::Int(10), Value::Int(20), Value::NoVal, Value::Int(40)],
            ),
        ],
    )
    .await;
}

#[test]
fn dataflow_event_batch_matches_sparse_rows_for_recursive_sum() {
    let spec_src =
        "in x: Int\nin y: Int\nout z: Int\nz = default(z[1], 0) + default(x, 0) + default(y, 0)";
    let spec = elaborated(&spec_src);
    let mut row_monitor = DataflowMonitor::compile_checked(spec.clone()).unwrap();
    let mut event_monitor = DataflowMonitor::compile_checked(spec).unwrap();

    let rows = vec![
        vec![Value::Int(1), Value::NoVal],
        vec![Value::NoVal, Value::Int(10)],
        vec![Value::Int(2), Value::NoVal],
        vec![Value::NoVal, Value::Int(20)],
    ];
    let row_outputs = evaluate(
        &mut row_monitor,
        &[
            rows.iter().map(|row| row[0].clone()).collect(),
            rows.iter().map(|row| row[1].clone()).collect(),
        ],
    );
    let event_outputs = evaluate_events(
        &mut event_monitor,
        &[
            InputUpdate::new(VarName::new("x"), Value::Int(1)),
            InputUpdate::new(VarName::new("y"), Value::Int(10)),
            InputUpdate::new(VarName::new("x"), Value::Int(2)),
            InputUpdate::new(VarName::new("y"), Value::Int(20)),
        ],
    );

    assert_eq!(event_outputs, row_outputs);
}

#[test]
fn dataflow_lazy_if_propagates_initial_no_val_from_either_branch() {
    let spec = elaborated(
        "in flag: Bool\nin good: Int\nin bad: Int\nout z\nz = if flag then good else bad",
    );
    let mut monitor = DataflowMonitor::compile_with_semantics(spec, Semantics::Untimed).unwrap();
    let inputs_by_var = BTreeMap::from([
        (
            VarName::new("flag"),
            vec![Value::Bool(true), Value::Bool(false)],
        ),
        (VarName::new("good"), vec![Value::Int(1), Value::NoVal]),
        (VarName::new("bad"), vec![Value::NoVal, Value::Int(2)]),
    ]);
    let input_columns = monitor
        .input_vars()
        .iter()
        .map(|var| inputs_by_var.get(var).cloned().unwrap())
        .collect::<Vec<_>>();

    let output = evaluate(&mut monitor, &input_columns);

    assert_eq!(output, vec![vec![Value::NoVal, Value::Int(2)]]);
}

#[test]
fn dataflow_lazy_if_reads_inputs_at_the_outer_tick() {
    let spec = elaborated("in flag: Bool\nin x: Int\nout z\nz = if flag then x else 0");
    let mut monitor = DataflowMonitor::compile_with_semantics(spec, Semantics::Untimed).unwrap();

    assert_eq!(
        evaluate(
            &mut monitor,
            &[
                vec![false.into(), true.into(), false.into(), true.into()],
                vec![10.into(), 20.into(), 30.into(), 40.into()],
            ]
        ),
        vec![vec![0.into(), 20.into(), 0.into(), 40.into()]]
    );
}

#[test]
fn dataflow_rejects_reconfigurable_expressions_in_dynamic_lazy_branches() {
    let spec = elaborated(
        "in flag: Bool\n\
                        in x: Int\n\
                        in s: Str\n\
                        out z: Int\n\
                        z = if flag then dynamic(s: Int) else x",
    );

    assert!(matches!(
        DataflowMonitor::compile_with_semantics(spec, Semantics::Untimed),
        Err(DataflowCompilationError::UnsupportedReconfiguration { .. })
    ));
}

#[test]
fn dataflow_fix_over_function_value_uses_lazy_branches_and_current_captures() {
    for (body, expected) in [
        (
            "if k >= 0 then bias else List.get([bias], k + 1)",
            [10, 20, 30],
        ),
        ("if k == 0 then bias else self(k - 1) + 1", [10, 22, 33]),
    ] {
        let source = format!(
            "in n: Int\nin bias: Int\nout result: Int\n\
             aux body\n\
             body = \\self: (Int -> Int), k: Int -> {body}\n\
             result = fix(body)(n)"
        );
        let rows = eval_dataflow_spec(
            elaborated(&source),
            BTreeMap::from([
                (VarName::new("n"), vec![0.into(), 2.into(), 3.into()]),
                (VarName::new("bias"), vec![10.into(), 20.into(), 30.into()]),
            ]),
        );
        let result = VarName::new("result");

        assert_eq!(
            rows.into_iter()
                .map(|mut row| row.remove(&result).unwrap())
                .collect::<Vec<_>>(),
            expected.map(Value::Int),
            "{body}"
        );
    }
}

#[test]
fn dataflow_lazy_if_allows_recursive_function_base_case() {
    let spec = elaborated(
        "in n: Int\n\
                        in bias: Int\n\
                        out z\n\
                        z = fix(\\self: (Int -> Int), k: Int -> if k == 0 then bias else self(k - 1) + 1)(n)",
    );
    let mut monitor = DataflowMonitor::compile_with_semantics(spec, Semantics::Untimed).unwrap();
    let inputs_by_var = BTreeMap::from([
        (
            VarName::new("n"),
            vec![Value::Int(0), Value::Int(3), Value::Int(5)],
        ),
        (
            VarName::new("bias"),
            vec![Value::Int(10), Value::Int(10), Value::Int(2)],
        ),
    ]);
    let input_columns = monitor
        .input_vars()
        .iter()
        .map(|var| inputs_by_var.get(var).cloned().unwrap())
        .collect::<Vec<_>>();

    let output = evaluate(&mut monitor, &input_columns);

    assert_eq!(
        output,
        vec![vec![Value::Int(10), Value::Int(13), Value::Int(7)]]
    );
}

#[apply(async_test)]
async fn dataflow_matches_comparison_and_if(executor: Rc<LocalExecutor<'static>>) {
    assert_matches_current(
        executor,
        "in x: Int\nin y: Int",
        "if x > 2 then x + 10 else y",
        vec![
            ("x", vec![1.into(), 2.into(), 3.into(), 4.into()]),
            ("y", vec![10.into(), 20.into(), 30.into(), 40.into()]),
        ],
    )
    .await;
}

#[apply(async_test)]
async fn dataflow_matches_list_operations(executor: Rc<LocalExecutor<'static>>) {
    assert_matches_current(
        executor,
        "in xs: List<Int>",
        "List.len(xs) + List.head(xs) + List.get(xs, 1)",
        vec![(
            "xs",
            vec![
                Value::List(vec![Value::Int(2), Value::Int(3)].into()),
                Value::List(vec![Value::Int(4), Value::Int(6), Value::Int(8)].into()),
            ],
        )],
    )
    .await;
}

#[apply(async_test)]
async fn dataflow_matches_map_operations(executor: Rc<LocalExecutor<'static>>) {
    assert_matches_current(
        executor,
        "in x: Int\nin m: Map<Int>",
        r#"Map.get(Map.insert(m, "z", x), "z") + Map.get(m, "a")"#,
        vec![
            ("x", vec![Value::Int(7), Value::Int(9)]),
            (
                "m",
                vec![
                    Value::Map(ValueMap::from([("a".into(), Value::Int(1))])),
                    Value::Map(ValueMap::from([("a".into(), Value::Int(2))])),
                ],
            ),
        ],
    )
    .await;
}

fn int_map(entries: &[(&str, i64)]) -> Value {
    Value::Map(
        entries
            .iter()
            .map(|(key, value)| (EcoString::from(*key), Value::Int(*value)))
            .collect(),
    )
}

fn output_column(rows: &[BTreeMap<VarName, Value>], name: &str) -> Vec<Value> {
    rows.iter()
        .map(|row| row[&VarName::new(name)].clone())
        .collect()
}

// One map stream fans out to readers and to updates. Each update yields a new
// map; the readers, the passthrough output and the retained operand of every
// other consumer keep the map they were given. An absent map reuses the last
// present one; a deferred map defers every consumer and is not retained.
#[test]
fn dataflow_map_fanout_updates_leave_shared_operands_unchanged() {
    let spec = elaborated(
        "in m: Map<Int>\n\
         in x: Int\n\
         out same: Map<Int>\n\
         out a: Int\n\
         out has_z: Bool\n\
         out inserted: Map<Int>\n\
         out removed: Map<Int>\n\
         same = m\n\
         a = Map.get(m, \"a\")\n\
         has_z = Map.has_key(m, \"z\")\n\
         inserted = Map.insert(m, \"z\", x)\n\
         removed = Map.remove(m, \"a\")",
    );
    let inputs = BTreeMap::from([
        (
            VarName::new("m"),
            vec![
                int_map(&[("a", 1), ("b", 2)]),
                Value::NoVal,
                Value::Deferred,
                int_map(&[("a", 3)]),
                Value::NoVal,
            ],
        ),
        (
            VarName::new("x"),
            vec![10.into(), 20.into(), 30.into(), Value::NoVal, 50.into()],
        ),
    ]);

    let rows = eval_dataflow_spec(spec, inputs);

    assert_eq!(
        output_column(&rows, "same"),
        vec![
            int_map(&[("a", 1), ("b", 2)]),
            Value::NoVal,
            Value::Deferred,
            int_map(&[("a", 3)]),
            Value::NoVal,
        ]
    );
    assert_eq!(
        output_column(&rows, "a"),
        vec![1.into(), 1.into(), Value::Deferred, 3.into(), 3.into()]
    );
    assert_eq!(
        output_column(&rows, "has_z"),
        vec![
            false.into(),
            false.into(),
            Value::Deferred,
            false.into(),
            false.into()
        ]
    );
    assert_eq!(
        output_column(&rows, "inserted"),
        vec![
            int_map(&[("a", 1), ("b", 2), ("z", 10)]),
            int_map(&[("a", 1), ("b", 2), ("z", 20)]),
            Value::Deferred,
            int_map(&[("a", 3), ("z", 30)]),
            int_map(&[("a", 3), ("z", 50)]),
        ]
    );
    assert_eq!(
        output_column(&rows, "removed"),
        vec![
            int_map(&[("b", 2)]),
            int_map(&[("b", 2)]),
            Value::Deferred,
            int_map(&[]),
            int_map(&[]),
        ]
    );
}

// A map read from history is the value committed at that tick: updating the
// read value, on this tick or a later one, does not change what history holds.
#[test]
fn dataflow_map_history_reads_are_unaffected_by_updates() {
    let spec = elaborated(
        "in m: Map<Int>\n\
         in x: Int\n\
         out previous: Map<Int>\n\
         out grown: Map<Int>\n\
         previous = default(m[1], Map(\"a\": 0))\n\
         grown = Map.insert(default(m[1], Map(\"a\": 0)), \"seen\", x)",
    );
    let inputs = BTreeMap::from([
        (
            VarName::new("m"),
            vec![
                int_map(&[("a", 1)]),
                int_map(&[("a", 2)]),
                int_map(&[("a", 3)]),
            ],
        ),
        (VarName::new("x"), vec![10.into(), 20.into(), 30.into()]),
    ]);

    let rows = eval_dataflow_spec(spec, inputs);

    assert_eq!(
        output_column(&rows, "previous"),
        vec![
            int_map(&[("a", 0)]),
            int_map(&[("a", 1)]),
            int_map(&[("a", 2)])
        ]
    );
    assert_eq!(
        output_column(&rows, "grown"),
        vec![
            int_map(&[("a", 0), ("seen", 10)]),
            int_map(&[("a", 1), ("seen", 20)]),
            int_map(&[("a", 2), ("seen", 30)]),
        ]
    );
}

#[apply(async_test)]
async fn dataflow_matches_update(executor: Rc<LocalExecutor<'static>>) {
    assert_matches_current(
        executor,
        "in x: Int\nin y: Int",
        "update(x, y)",
        vec![
            (
                "x",
                vec![Value::Int(1), Value::Int(2), Value::Int(3), Value::Int(4)],
            ),
            (
                "y",
                vec![Value::Deferred, Value::NoVal, Value::Int(30), Value::NoVal],
            ),
        ],
    )
    .await;
}

#[apply(async_test)]
async fn dataflow_matches_latch(executor: Rc<LocalExecutor<'static>>) {
    assert_matches_current(
        executor,
        "in x: Int\nin y: Bool",
        "latch(x, y)",
        vec![
            (
                "x",
                vec![Value::Int(1), Value::Int(2), Value::NoVal, Value::Int(4)],
            ),
            (
                "y",
                vec![
                    Value::NoVal,
                    Value::Bool(true),
                    Value::Bool(true),
                    Value::NoVal,
                ],
            ),
        ],
    )
    .await;
}

#[apply(async_test)]
async fn dataflow_matches_dynamic(executor: Rc<LocalExecutor<'static>>) {
    let _ = executor;
    let spec = elaborated("in x: Int\nin y: Int\nin s: Str\nout z: Int\nz = dynamic(s: Int)");
    let mut monitor = DataflowMonitor::compile_with_semantics(spec, Semantics::Untimed).unwrap();
    let outputs = evaluate(
        &mut monitor,
        &[
            vec![Value::Int(1), Value::Int(2), Value::Int(3)],
            vec![Value::Int(10), Value::Int(20), Value::Int(30)],
            vec![
                Value::Str("x + y".into()),
                Value::Str("x + y".into()),
                Value::Str("x * y".into()),
            ],
        ],
    );

    assert_eq!(
        outputs,
        vec![vec![Value::Int(11), Value::Int(22), Value::Int(90)]]
    );
}

#[apply(async_test)]
async fn dataflow_matches_defer(executor: Rc<LocalExecutor<'static>>) {
    let _ = executor;
    let spec = elaborated("in x: Int\nin s: Str\nout z: Int\nz = defer(s: Int)");
    let mut monitor = DataflowMonitor::compile_with_semantics(spec, Semantics::Untimed).unwrap();
    let outputs = evaluate(
        &mut monitor,
        &[
            vec![Value::Int(1), Value::Int(2), Value::Int(3)],
            vec![Value::Deferred, Value::Str("x + 1".into()), Value::Deferred],
        ],
    );

    assert_eq!(
        outputs,
        vec![vec![Value::Deferred, Value::Int(3), Value::Int(4)]]
    );
}

#[test]
fn typed_and_untyped_dataflow_defer_scope_failures_poison_the_monitor() {
    let spec = elaborated("in x: Int\nin y: Int\nin s: Str\nout z: Int\nz = defer(s: Int, {x})");
    let untyped = DataflowMonitor::compile_with_semantics(spec.clone(), Semantics::Untimed)
        .expect("untyped explicit defer should compile");
    let typed =
        DataflowMonitor::compile_checked(spec).expect("typed explicit defer should compile");

    for mut monitor in [untyped, typed] {
        let values = BTreeMap::from([
            (VarName::new("x"), Value::Int(1)),
            (VarName::new("y"), Value::Int(2)),
            (VarName::new("s"), Value::Str("y".into())),
        ]);
        let input = monitor
            .input_vars()
            .iter()
            .map(|var| values[var].clone())
            .collect::<Vec<_>>();
        let mut output = vec![Value::NoVal; monitor.output_vars().len()];
        let error = monitor.evaluate(&input, &mut output).unwrap_err();
        assert!(matches!(
            error,
            crate::dataflow::DataflowEvaluationError::ReconfigurableExpressionContext(_)
        ));
        assert_eq!(output, [Value::NoVal], "failed ticks publish no output row");
        assert!(matches!(
            monitor.evaluate(&input, &mut output),
            Err(crate::dataflow::DataflowEvaluationError::MonitorFailed)
        ));
    }
}

#[apply(async_test)]
async fn dataflow_dynamic_temporal_dependency_starts_at_introduction(
    executor: Rc<LocalExecutor<'static>>,
) {
    let _ = executor;
    let spec = elaborated("in x: Int\nin s: Str\nout z: Int\nz = dynamic(s: Int)");
    let mut monitor = DataflowMonitor::compile_with_semantics(spec, Semantics::Untimed).unwrap();
    let outputs = evaluate(
        &mut monitor,
        &[
            vec![Value::Int(1), Value::Int(2), Value::Int(3), Value::Int(4)],
            vec![
                Value::Deferred,
                Value::Deferred,
                Value::Str("x[1]".into()),
                Value::Str("x[1]".into()),
            ],
        ],
    );

    assert_eq!(
        outputs,
        vec![vec![
            Value::Deferred,
            Value::Deferred,
            Value::Deferred,
            Value::Int(3),
        ]]
    );
}

#[apply(async_test)]
async fn dataflow_semisync_defer_activation_and_redefinition_parity(
    executor: Rc<LocalExecutor<'static>>,
) {
    let rows = assert_dataflow_semisync_runtime_parity(
        executor,
        "in x: Int\nin source: Str\nout z: Int\nz = defer(source: Int)",
        BTreeMap::from([
            (
                VarName::new("x"),
                vec![
                    Value::Int(10),
                    Value::Int(11),
                    Value::Int(12),
                    Value::Int(13),
                    Value::Int(14),
                    Value::NoVal,
                    Value::Int(16),
                    Value::Int(17),
                ],
            ),
            (
                VarName::new("source"),
                vec![
                    Value::Deferred,
                    Value::NoVal,
                    Value::Str("x".into()),
                    Value::Str("x + 1".into()),
                    Value::Deferred,
                    Value::NoVal,
                    Value::Str("x * 2".into()),
                    Value::Str("x - 1".into()),
                ],
            ),
        ]),
    )
    .await;

    let actual = rows
        .iter()
        .map(|row| row[&VarName::new("z")].clone())
        .collect::<Vec<_>>();
    assert_eq!(
        actual,
        vec![
            Value::Deferred,
            Value::Deferred,
            Value::Int(12),
            Value::Int(13),
            Value::Int(14),
            Value::Int(14),
            Value::Int(16),
            Value::Int(17),
        ]
    );
}

#[apply(async_test)]
async fn dataflow_semisync_dynamic_replacement_and_special_source_parity(
    executor: Rc<LocalExecutor<'static>>,
) {
    let rows = assert_dataflow_semisync_runtime_parity(
        executor,
        "in x: Int\nin source: Str\nout z: Int\nz = dynamic(source: Int)",
        BTreeMap::from([
            (
                VarName::new("x"),
                vec![
                    Value::Int(10),
                    Value::Int(11),
                    Value::Int(12),
                    Value::Int(13),
                    Value::Int(14),
                    Value::Int(7),
                    Value::Int(8),
                ],
            ),
            (
                VarName::new("source"),
                vec![
                    Value::Str("x".into()),
                    Value::Str("x".into()),
                    Value::NoVal,
                    Value::Str("x + 1".into()),
                    Value::Str("x".into()),
                    Value::Str("x * 2".into()),
                    Value::Str("x * 2".into()),
                ],
            ),
        ]),
    )
    .await;

    let actual = rows
        .iter()
        .map(|row| row[&VarName::new("z")].clone())
        .collect::<Vec<_>>();
    assert_eq!(
        actual,
        vec![
            Value::Int(10),
            Value::Int(11),
            Value::Int(12),
            Value::Int(14),
            Value::Int(14),
            Value::Int(14),
            Value::Int(16),
        ]
    );
}

#[apply(async_test)]
async fn dataflow_semisync_dynamic_temporal_state_across_no_val_parity(
    executor: Rc<LocalExecutor<'static>>,
) {
    assert_dataflow_semisync_runtime_parity(
        executor,
        "in x: Int\nin source: Str\nout z: Int\nz = dynamic(source: Int)",
        BTreeMap::from([
            (
                VarName::new("x"),
                vec![
                    Value::Int(10),
                    Value::NoVal,
                    Value::Int(20),
                    Value::NoVal,
                    Value::Int(30),
                    Value::Int(40),
                    Value::NoVal,
                ],
            ),
            (
                VarName::new("source"),
                vec![
                    Value::Str("x[1]".into()),
                    Value::Str("x[1]".into()),
                    Value::NoVal,
                    Value::Str("x[2]".into()),
                    Value::Str("x[2]".into()),
                    Value::Deferred,
                    Value::Str("x[1]".into()),
                ],
            ),
        ]),
    )
    .await;
}

#[apply(async_test)]
async fn dataflow_semisync_sparse_interdependent_outputs_parity(
    executor: Rc<LocalExecutor<'static>>,
) {
    let x = vec![
        Value::Int(1),
        Value::NoVal,
        Value::Int(3),
        Value::NoVal,
        Value::Int(5),
        Value::NoVal,
    ];
    let y = vec![
        Value::NoVal,
        Value::Int(10),
        Value::NoVal,
        Value::Int(20),
        Value::NoVal,
        Value::Int(30),
    ];

    assert_dataflow_semisync_runtime_parity(
        executor.clone(),
        "in x: Int\nin y: Int\nin source: Str\n\
         out sum: Int\nout dynamic_value: Int\n\
         sum = x + y\n\
         dynamic_value = dynamic(source: Int)",
        BTreeMap::from([
            (VarName::new("x"), x.clone()),
            (VarName::new("y"), y.clone()),
            (
                VarName::new("source"),
                vec![
                    Value::Str("x".into()),
                    Value::NoVal,
                    Value::Str("y".into()),
                    Value::Deferred,
                    Value::Str("x + y".into()),
                    Value::NoVal,
                ],
            ),
        ]),
    )
    .await;

    assert_dataflow_semisync_runtime_parity(
        executor,
        "in x: Int\nin y: Int\nin source: Str\n\
         out sum: Int\nout deferred_value: Int\n\
         sum = x + y\n\
         deferred_value = defer(source: Int)",
        BTreeMap::from([
            (VarName::new("x"), x),
            (VarName::new("y"), y),
            (
                VarName::new("source"),
                vec![
                    Value::NoVal,
                    Value::Deferred,
                    Value::Str("x[1]".into()),
                    Value::Str("x".into()),
                    Value::NoVal,
                    Value::Deferred,
                ],
            ),
        ]),
    )
    .await;
}

#[apply(async_test)]
async fn dataflow_semisync_all_no_val_and_single_tick_boundaries(
    executor: Rc<LocalExecutor<'static>>,
) {
    let all_no_val = vec![Value::NoVal; 5];
    assert_dataflow_semisync_runtime_parity(
        executor.clone(),
        "in x: Int\nin source: Str\nout z: Int\nz = dynamic(source: Int)",
        BTreeMap::from([
            (VarName::new("x"), all_no_val.clone()),
            (VarName::new("source"), all_no_val.clone()),
        ]),
    )
    .await;

    assert_dataflow_semisync_runtime_parity(
        executor.clone(),
        "in x: Int\nin source: Str\nout z: Int\nz = defer(source: Int)",
        BTreeMap::from([
            (VarName::new("x"), all_no_val.clone()),
            (VarName::new("source"), all_no_val),
        ]),
    )
    .await;

    let single_tick = BTreeMap::from([
        (VarName::new("x"), vec![Value::Int(7)]),
        (VarName::new("source"), vec![Value::Str("x[1]".into())]),
    ]);
    assert_dataflow_semisync_runtime_parity(
        executor.clone(),
        "in x: Int\nin source: Str\nout z: Int\nz = dynamic(source: Int)",
        single_tick.clone(),
    )
    .await;
    assert_dataflow_semisync_runtime_parity(
        executor,
        "in x: Int\nin source: Str\nout z: Int\nz = defer(source: Int)",
        single_tick,
    )
    .await;
}

#[apply(async_test)]
async fn dataflow_semisync_definition_arrival_by_stream_index_parity(
    executor: Rc<LocalExecutor<'static>>,
) {
    let expressions = ["x", "x[0]", "x[1]", "x[2]", "default(x[2], 99)"];

    for operator in ["dynamic", "defer"] {
        for activation_tick in 0..4 {
            for expression in expressions {
                let mut sources = vec![Value::Deferred; 7];
                sources[activation_tick] = Value::Str(expression.into());
                sources[(activation_tick + 1)..].fill(Value::NoVal);
                let spec =
                    format!("in x: Int\nin source: Str\nout z: Int\nz = {operator}(source: Int)");
                assert_dataflow_semisync_runtime_parity(
                    executor.clone(),
                    &spec,
                    BTreeMap::from([
                        (
                            VarName::new("x"),
                            vec![
                                1.into(),
                                2.into(),
                                3.into(),
                                4.into(),
                                5.into(),
                                6.into(),
                                7.into(),
                            ],
                        ),
                        (VarName::new("source"), sources),
                    ]),
                )
                .await;
            }
        }
    }
}

#[apply(async_test)]
async fn dataflow_semisync_sparse_history_by_stream_index_parity(
    executor: Rc<LocalExecutor<'static>>,
) {
    for operator in ["dynamic", "defer"] {
        for expression in ["x[0]", "x[1]", "x[2]", "default(x[2], 99)"] {
            for presence_mask in 0_u8..16 {
                let x = (0..4)
                    .map(|tick| {
                        if presence_mask & (1 << tick) == 0 {
                            Value::NoVal
                        } else {
                            Value::Int(i64::from(tick + 1))
                        }
                    })
                    .collect::<Vec<_>>();
                let spec =
                    format!("in x: Int\nin source: Str\nout z: Int\nz = {operator}(source: Int)");
                assert_dataflow_semisync_runtime_parity(
                    executor.clone(),
                    &spec,
                    BTreeMap::from([
                        (VarName::new("x"), x),
                        (
                            VarName::new("source"),
                            vec![
                                Value::Str(expression.into()),
                                Value::NoVal,
                                Value::NoVal,
                                Value::NoVal,
                            ],
                        ),
                    ]),
                )
                .await;
            }
        }
    }
}

#[apply(async_test)]
async fn dataflow_semisync_dynamic_replacement_tick_and_history_parity(
    executor: Rc<LocalExecutor<'static>>,
) {
    for replacement_tick in 1..6 {
        for replacement in ["y", "y[1]", "default(y[2], 77)"] {
            let mut sources = vec![Value::NoVal; 7];
            sources[0] = Value::Str("x[1]".into());
            sources[replacement_tick] = Value::Str(replacement.into());
            assert_dataflow_semisync_runtime_parity(
                executor.clone(),
                "in x: Int\nin y: Int\nin source: Str\nout z: Int\n\
                 z = dynamic(source: Int)",
                BTreeMap::from([
                    (
                        VarName::new("x"),
                        vec![
                            1.into(),
                            Value::NoVal,
                            3.into(),
                            4.into(),
                            Value::NoVal,
                            6.into(),
                            7.into(),
                        ],
                    ),
                    (
                        VarName::new("y"),
                        vec![
                            10.into(),
                            20.into(),
                            Value::NoVal,
                            40.into(),
                            50.into(),
                            Value::NoVal,
                            70.into(),
                        ],
                    ),
                    (VarName::new("source"), sources),
                ]),
            )
            .await;
        }
    }
}

#[apply(async_test)]
async fn dataflow_semisync_dynamic_special_source_runs_parity(
    executor: Rc<LocalExecutor<'static>>,
) {
    let tails = [
        vec![Value::NoVal, Value::NoVal, Value::NoVal],
        vec![Value::Deferred, Value::NoVal, Value::NoVal],
        vec![Value::NoVal, Value::Deferred, Value::NoVal],
        vec![Value::Deferred, Value::Deferred, Value::NoVal],
        vec![Value::NoVal, Value::NoVal, Value::Deferred],
        vec![Value::Deferred, Value::NoVal, Value::Deferred],
    ];

    for initial in [Value::NoVal, Value::Deferred, Value::Str("x".into())] {
        for tail in &tails {
            let mut sources = vec![initial.clone()];
            sources.extend(tail.iter().cloned());
            sources.push(Value::Str("x[1]".into()));
            sources.push(Value::NoVal);
            assert_dataflow_semisync_runtime_parity(
                executor.clone(),
                "in x: Int\nin source: Str\nout z: Int\nz = dynamic(source: Int)",
                BTreeMap::from([
                    (
                        VarName::new("x"),
                        vec![
                            1.into(),
                            2.into(),
                            Value::NoVal,
                            4.into(),
                            5.into(),
                            Value::NoVal,
                        ],
                    ),
                    (VarName::new("source"), sources),
                ]),
            )
            .await;
        }
    }
}

#[apply(async_test)]
async fn dataflow_semisync_compiled_expression_shapes_parity(executor: Rc<LocalExecutor<'static>>) {
    for operator in ["dynamic", "defer"] {
        for expression in [
            "x + y",
            "if flag then x else y",
            "if flag then x[1] else y[1]",
            "default(x[1], y)",
            "(\\v: Int -> v + 1)(x)",
            "(\\a: Int, b: Int -> a + b)(x, y)",
        ] {
            let spec = format!(
                "in x: Int\nin y: Int\nin flag: Bool\nin source: Str\nout z: Int\n\
                 z = {operator}(source: Int)"
            );
            assert_dataflow_semisync_runtime_parity(
                executor.clone(),
                &spec,
                BTreeMap::from([
                    (
                        VarName::new("x"),
                        vec![1.into(), Value::NoVal, 3.into(), 4.into(), Value::NoVal],
                    ),
                    (
                        VarName::new("y"),
                        vec![10.into(), 20.into(), Value::NoVal, 40.into(), 50.into()],
                    ),
                    (
                        VarName::new("flag"),
                        vec![
                            true.into(),
                            false.into(),
                            Value::NoVal,
                            true.into(),
                            false.into(),
                        ],
                    ),
                    (
                        VarName::new("source"),
                        vec![
                            Value::Str(expression.into()),
                            Value::NoVal,
                            Value::NoVal,
                            Value::NoVal,
                            Value::NoVal,
                        ],
                    ),
                ]),
            )
            .await;
        }
    }
}

#[apply(async_test)]
async fn dataflow_semisync_dynamic_new_input_dependencies_parity(
    executor: Rc<LocalExecutor<'static>>,
) {
    for replacement in ["y", "y[1]", "default(y[2], 77)", "x + y"] {
        assert_dataflow_semisync_runtime_parity(
            executor.clone(),
            "in x: Int\nin y: Int\nin source: Str\nout z: Int\nz = dynamic(source: Int)",
            BTreeMap::from([
                (
                    VarName::new("x"),
                    vec![1.into(), 2.into(), Value::NoVal, 4.into(), 5.into()],
                ),
                (
                    VarName::new("y"),
                    vec![10.into(), Value::NoVal, 30.into(), 40.into(), 50.into()],
                ),
                (
                    VarName::new("source"),
                    vec![
                        Value::Str("x".into()),
                        Value::NoVal,
                        Value::Str(replacement.into()),
                        Value::NoVal,
                        Value::NoVal,
                    ],
                ),
            ]),
        )
        .await;
    }
}

#[apply(async_test)]
async fn dataflow_semisync_defer_late_new_input_dependency_parity(
    executor: Rc<LocalExecutor<'static>>,
) {
    for expression in ["y", "y[1]", "default(y[2], 77)"] {
        assert_dataflow_semisync_runtime_parity(
            executor.clone(),
            "in x: Int\nin y: Int\nin source: Str\nout z: Int\nz = defer(source: Int)",
            BTreeMap::from([
                (
                    VarName::new("x"),
                    vec![1.into(), 2.into(), 3.into(), 4.into(), 5.into()],
                ),
                (
                    VarName::new("y"),
                    vec![10.into(), Value::NoVal, 30.into(), 40.into(), 50.into()],
                ),
                (
                    VarName::new("source"),
                    vec![
                        Value::Deferred,
                        Value::NoVal,
                        Value::Str(expression.into()),
                        Value::NoVal,
                        Value::NoVal,
                    ],
                ),
            ]),
        )
        .await;
    }
}

#[apply(async_test)]
async fn dataflow_semisync_dynamic_new_computed_dependency_parity(
    executor: Rc<LocalExecutor<'static>>,
) {
    for replacement in ["intermediate", "intermediate[1]"] {
        assert_dataflow_semisync_runtime_parity(
            executor.clone(),
            "in x: Int\nin source: Str\nout z: Int\naux intermediate: Int\n\
             intermediate = x + 1\n\
             z = dynamic(source: Int, {x, intermediate})",
            BTreeMap::from([
                (
                    VarName::new("x"),
                    vec![1.into(), 2.into(), Value::NoVal, 4.into(), 5.into()],
                ),
                (
                    VarName::new("source"),
                    vec![
                        Value::Str("x".into()),
                        Value::NoVal,
                        Value::Str(replacement.into()),
                        Value::NoVal,
                        Value::NoVal,
                    ],
                ),
            ]),
        )
        .await;
    }
}

#[apply(async_test)]
async fn dataflow_semisync_stateful_compiled_operators_parity(
    executor: Rc<LocalExecutor<'static>>,
) {
    for operator in ["dynamic", "defer"] {
        for expression in [
            "update(x, y)",
            "latch(x, flag)",
            "default(x[2], y)",
            "if when(x) then 1 else 0",
        ] {
            let spec = format!(
                "in x: Int\nin y: Int\nin flag: Bool\nin source: Str\nout z: Int\n\
                 z = {operator}(source: Int)"
            );
            assert_dataflow_semisync_runtime_parity(
                executor.clone(),
                &spec,
                BTreeMap::from([
                    (
                        VarName::new("x"),
                        vec![
                            1.into(),
                            Value::NoVal,
                            3.into(),
                            4.into(),
                            Value::NoVal,
                            6.into(),
                        ],
                    ),
                    (
                        VarName::new("y"),
                        vec![
                            Value::Deferred,
                            Value::NoVal,
                            30.into(),
                            Value::NoVal,
                            50.into(),
                            60.into(),
                        ],
                    ),
                    (
                        VarName::new("flag"),
                        vec![
                            Value::NoVal,
                            true.into(),
                            Value::NoVal,
                            false.into(),
                            true.into(),
                            Value::NoVal,
                        ],
                    ),
                    (
                        VarName::new("source"),
                        vec![
                            Value::Deferred,
                            Value::Str(expression.into()),
                            Value::NoVal,
                            Value::NoVal,
                            Value::NoVal,
                            Value::NoVal,
                        ],
                    ),
                ]),
            )
            .await;
        }
    }
}

#[apply(async_test)]
async fn dataflow_semisync_dynamic_switch_away_and_back_parity(
    executor: Rc<LocalExecutor<'static>>,
) {
    let choices = [
        Value::NoVal,
        Value::Deferred,
        Value::Str("x[1]".into()),
        Value::Str("y[1]".into()),
    ];
    for sequence in 0_usize..64 {
        let mut encoded = sequence;
        let mut sources = vec![Value::Str("x[1]".into())];
        for _ in 0..3 {
            sources.push(choices[encoded % choices.len()].clone());
            encoded /= choices.len();
        }
        sources.push(Value::Str("x[1]".into()));
        sources.push(Value::NoVal);
        assert_dataflow_semisync_runtime_parity(
            executor.clone(),
            "in x: Int\nin y: Int\nin source: Str\nout z: Int\nz = dynamic(source: Int)",
            BTreeMap::from([
                (
                    VarName::new("x"),
                    vec![
                        1.into(),
                        Value::NoVal,
                        3.into(),
                        4.into(),
                        5.into(),
                        Value::NoVal,
                    ],
                ),
                (
                    VarName::new("y"),
                    vec![
                        10.into(),
                        20.into(),
                        Value::NoVal,
                        40.into(),
                        Value::NoVal,
                        60.into(),
                    ],
                ),
                (VarName::new("source"), sources),
            ]),
        )
        .await;
    }
}

#[test]
fn dataflow_nested_runtime_reconfiguration_poisons_the_monitor() {
    for outer in ["dynamic", "defer"] {
        let spec = elaborated(&format!(
            "in x: Int\nin inner: Str\nin outer: Str\nout z: Int\nz = {outer}(outer: Int)"
        ));
        let mut monitor =
            DataflowMonitor::compile_with_semantics(spec, Semantics::Untimed).unwrap();
        let input = runtime_input_row(
            &monitor,
            &[
                ("x", Value::Int(1)),
                ("inner", Value::Str("x".into())),
                ("outer", Value::Str("dynamic(inner: Int)".into())),
            ],
        );
        let mut output = vec![Value::NoVal; 1];

        let error = monitor.evaluate(&input, &mut output).unwrap_err();
        assert!(matches!(
            error,
            crate::dataflow::DataflowEvaluationError::UnsupportedNestedReconfiguration
        ));
        assert_eq!(output, [Value::NoVal], "failed ticks publish no output row");
        assert!(matches!(
            monitor.evaluate(&input, &mut output),
            Err(crate::dataflow::DataflowEvaluationError::MonitorFailed)
        ));
    }
}

#[apply(async_test)]
async fn dataflow_semisync_paired_sparse_inputs_across_expression_shapes_parity(
    executor: Rc<LocalExecutor<'static>>,
) {
    for x_mask in 0_u8..16 {
        let y_mask = x_mask.rotate_left(2) ^ 0b0101;
        let values = |mask: u8, scale: i64| {
            (0..4)
                .map(|tick| {
                    if mask & (1 << tick) == 0 {
                        Value::NoVal
                    } else {
                        Value::Int(scale * i64::from(tick + 1))
                    }
                })
                .collect::<Vec<_>>()
        };
        for expression in [
            "x + y",
            "if flag then x else y",
            "(\\a: Int, b: Int -> a + b)(x, y)",
        ] {
            assert_dataflow_semisync_runtime_parity(
                executor.clone(),
                "in x: Int\nin y: Int\nin flag: Bool\nin source: Str\nout z: Int\nz = dynamic(source: Int)",
                BTreeMap::from([
                    (VarName::new("x"), values(x_mask, 1)),
                    (VarName::new("y"), values(y_mask, 10)),
                    (VarName::new("flag"), vec![true.into(), false.into(), Value::NoVal, true.into()]),
                    (VarName::new("source"), vec![Value::Str(expression.into()), Value::NoVal, Value::NoVal, Value::NoVal]),
                ]),
            ).await;
        }
    }
}

/// Every combination of an absent, deferred or defined condition and branch values, one per tick.
/// The branch values differ by tick so that the selected one is visible in the result.
pub(super) fn eager_if_operand_trace() -> [Vec<Value>; 3] {
    let conditions = [
        Value::NoVal,
        Value::Deferred,
        Value::Bool(true),
        Value::Bool(false),
    ];
    let mut trace: [Vec<Value>; 3] = Default::default();
    for condition in &conditions {
        for then_state in 0..3 {
            for else_state in 0..3 {
                let tick = trace[0].len() as i64;
                let operand = |state: u8, base: i64| match state {
                    0 => Value::NoVal,
                    1 => Value::Deferred,
                    _ => Value::Int(base + tick),
                };
                trace[0].push(condition.clone());
                trace[1].push(operand(then_state, 100));
                trace[2].push(operand(else_state, 200));
            }
        }
    }
    trace
}

/// The eager `if` as an ordinary lifted function of its three operands: each operand keeps its
/// last present value, absence takes precedence over deferral, and otherwise the condition
/// selects.
pub(super) fn eager_if_oracle(trace: &[Vec<Value>; 3]) -> Vec<Value> {
    let mut retained: [Option<Value>; 3] = Default::default();
    (0..trace[0].len())
        .map(|tick| {
            let operands = std::array::from_fn::<Value, 3, _>(|operand| {
                let current = trace[operand][tick].clone();
                if current == Value::NoVal {
                    retained[operand].clone().unwrap_or(Value::NoVal)
                } else {
                    retained[operand] = Some(current.clone());
                    current
                }
            });
            if operands.contains(&Value::NoVal) {
                Value::NoVal
            } else if operands.contains(&Value::Deferred) {
                Value::Deferred
            } else if operands[0] == Value::Bool(true) {
                operands[1].clone()
            } else {
                operands[2].clone()
            }
        })
        .collect()
}

#[apply(async_test)]
async fn eager_if_is_a_lifted_function_in_every_runtime(executor: Rc<LocalExecutor<'static>>) {
    let [condition, then_values, else_values] = eager_if_operand_trace();
    let expected = eager_if_oracle(&[condition.clone(), then_values.clone(), else_values.clone()]);
    let z = VarName::new("z");
    let inputs = |source: Option<&str>| {
        let mut inputs = BTreeMap::from([
            (VarName::new("c"), condition.clone()),
            (VarName::new("x"), then_values.clone()),
            (VarName::new("y"), else_values.clone()),
        ]);
        if let Some(source) = source {
            let mut column = vec![Value::NoVal; condition.len()];
            column[0] = Value::Str(source.into());
            inputs.insert(VarName::new("source"), column);
        }
        inputs
    };

    let source = "in c: Bool\nin x: Int\nin y: Int\nout z: Int\nz = if c then x else y";

    // The specialised dataflow runtime, the unspecialised one and semi-sync, which ignores types
    // and so evaluates through the untyped combinators.
    let rows = assert_runtime_parity(executor.clone(), elaborated(source), inputs(None)).await;
    assert_eq!(
        rows.iter().map(|row| row[&z].clone()).collect::<Vec<_>>(),
        expected,
        "dataflow and untyped semi-sync"
    );

    // The asynchronous runtime, through the untyped and the typed combinators.
    let ticks = condition.len();
    let untyped = eval_runtime_with::<UntimedDsrvSemantics>(
        executor.clone(),
        elaborated(source),
        inputs(None),
        ticks,
    )
    .await;
    assert_eq!(stream_trace(&untyped, "z"), expected, "untyped async");
    let typed = eval_runtime_with::<crate::semantics::CheckedUntimedDsrvSemantics>(
        executor.clone(),
        elaborated(source),
        inputs(None),
        ticks,
    )
    .await;
    assert_eq!(stream_trace(&typed, "z"), expected, "typed async");

    // The causal semi-sync combinators.
    let causal = eval_causal_semisync_values(
        executor.clone(),
        elaborated(source),
        inputs(None),
        &z,
        ticks,
    )
    .await;
    assert_eq!(causal, expected, "causal semi-sync");

    // Inside a `dynamic` body, which semi-sync evaluates through yet another path.
    assert_dataflow_semisync_runtime_parity(
        executor,
        "in c: Bool\nin x: Int\nin y: Int\nin source: Str\nout z: Int\n\
         z = dynamic(source: Int)",
        inputs(Some("if c then x else y")),
    )
    .await;
}

/// The values the causal semi-sync runtime gives `output`, without their explanations.
async fn eval_causal_semisync_values(
    executor: Rc<LocalExecutor<'static>>,
    spec: ElaboratedDsrvSpecification,
    inputs: BTreeMap<VarName, Vec<Value>>,
    output: &VarName,
    limit: usize,
) -> Vec<Value> {
    use crate::causal::CausalSet;
    use crate::semantics::{CausalDsrvSemantics, CausalSemiSyncConfig, annotate_input};

    let input = annotate_input::<CausalSet>(map::input_stream(inputs), spec.input_vars().clone());
    let (output_writer, outputs) = channel_output(spec.output_vars().clone()).await;
    let runtime =
        SemiSyncRuntimeBuilder::<CausalSemiSyncConfig<CausalSet>, CausalDsrvSemantics>::new()
            .executor(executor.clone())
            .model(spec)
            .input(input.into())
            .output_writer(output_writer)
            .build()
            .await;
    executor.spawn(runtime.run()).detach();
    outputs
        .take(limit)
        .map(|mut row| row.remove(output).expect("causal output is present").value)
        .collect()
        .await
}

#[apply(async_test)]
async fn eager_if_agrees_with_its_boolean_encoding_in_every_runtime(
    executor: Rc<LocalExecutor<'static>>,
) {
    let [condition, then_values, else_values] = eager_if_operand_trace();
    // Only Bool branches have a Boolean encoding.
    let as_bool = |values: Vec<Value>| {
        values
            .into_iter()
            .map(|value| match value {
                Value::Int(n) => Value::Bool(n % 2 == 0),
                other => other,
            })
            .collect::<Vec<_>>()
    };
    let inputs = BTreeMap::from([
        (VarName::new("c"), condition),
        (VarName::new("a"), as_bool(then_values)),
        (VarName::new("b"), as_bool(else_values)),
    ]);
    let rows = assert_runtime_parity(
        executor,
        elaborated(
            "in c: Bool\nin a: Bool\nin b: Bool\nout via_if: Bool\nout via_bool: Bool\n\
             via_if = if c then a else b\n\
             via_bool = (c && a) || (!c && b)",
        ),
        inputs,
    )
    .await;
    for (tick, row) in rows.iter().enumerate() {
        assert_eq!(
            row[&VarName::new("via_if")],
            row[&VarName::new("via_bool")],
            "tick {tick}"
        );
    }
}

#[apply(async_test)]
async fn dataflow_semisync_dynamic_result_domains_parity(executor: Rc<LocalExecutor<'static>>) {
    let cases = [
        (
            "in x: Bool\nin y: Bool\nin source: Str\nout z: Bool\nz = dynamic(source: Bool)",
            "x && y",
            vec![true.into(), Value::NoVal, false.into(), true.into()],
            vec![false.into(), true.into(), Value::NoVal, true.into()],
        ),
        (
            "in x: Str\nin y: Str\nin source: Str\nout z: Str\nz = dynamic(source: Str)",
            "x ++ y",
            vec!["a".into(), Value::NoVal, "c".into(), "d".into()],
            vec!["1".into(), "2".into(), Value::NoVal, "4".into()],
        ),
    ];

    for (spec, expression, x, y) in cases {
        assert_dataflow_semisync_runtime_parity(
            executor.clone(),
            spec,
            BTreeMap::from([
                (VarName::new("x"), x),
                (VarName::new("y"), y),
                (
                    VarName::new("source"),
                    vec![
                        Value::Str(expression.into()),
                        Value::NoVal,
                        Value::Deferred,
                        Value::NoVal,
                    ],
                ),
            ]),
        )
        .await;
    }

    assert_dataflow_semisync_runtime_parity(
        executor,
        "in xs: List<Int>\nin x: Int\nin source: Str\nout z: List<Int>\nz = dynamic(source: List<Int>)",
        BTreeMap::from([
            (
                VarName::new("xs"),
                vec![
                    Value::List(vec![1.into()].into()),
                    Value::NoVal,
                    Value::List(vec![3.into()].into()),
                    Value::List(vec![4.into()].into()),
                ],
            ),
            (VarName::new("x"), vec![10.into(), 20.into(), Value::NoVal, 40.into()]),
            (
                VarName::new("source"),
                vec![Value::Str("List.append(xs, x)".into()), Value::NoVal, Value::NoVal, Value::NoVal],
            ),
        ]),
    ).await;
}

#[apply(async_test)]
async fn dataflow_semisync_collection_operator_lifting_parity(
    executor: Rc<LocalExecutor<'static>>,
) {
    for expression in [
        "List(x, y)",
        "List.concat(xs, ys)",
        "List.tail(xs)",
        "List.map(\\v: Int -> v + 1, xs)",
        "List.filter(\\v: Int -> v > 1, xs)",
    ] {
        assert_dataflow_semisync_runtime_parity(
            executor.clone(),
            "in x: Int\nin y: Int\nin xs: List<Int>\nin ys: List<Int>\nin source: Str\n\
             out z: List<Int>\nz = dynamic(source: List<Int>)",
            BTreeMap::from([
                (
                    VarName::new("x"),
                    vec![1.into(), Value::NoVal, 3.into(), 4.into()],
                ),
                (
                    VarName::new("y"),
                    vec![10.into(), 20.into(), Value::NoVal, 40.into()],
                ),
                (
                    VarName::new("xs"),
                    vec![
                        Value::List(vec![1.into(), 2.into()].into()),
                        Value::NoVal,
                        Value::List(vec![3.into(), 4.into()].into()),
                        Value::List(vec![4.into(), 5.into()].into()),
                    ],
                ),
                (
                    VarName::new("ys"),
                    vec![
                        Value::List(vec![10.into()].into()),
                        Value::List(vec![20.into()].into()),
                        Value::NoVal,
                        Value::List(vec![40.into()].into()),
                    ],
                ),
                (
                    VarName::new("source"),
                    vec![
                        Value::Str(expression.into()),
                        Value::NoVal,
                        Value::NoVal,
                        Value::NoVal,
                    ],
                ),
            ]),
        )
        .await;
    }

    assert_dataflow_semisync_runtime_parity(
        executor,
        "in xs: List<Int>\nin initial: Int\nin source: Str\nout z: Int\nz = dynamic(source: Int)",
        BTreeMap::from([
            (
                VarName::new("xs"),
                vec![
                    Value::List(vec![1.into(), 2.into()].into()),
                    Value::NoVal,
                    Value::List(vec![3.into()].into()),
                    Value::List(vec![4.into()].into()),
                ],
            ),
            (
                VarName::new("initial"),
                vec![10.into(), 20.into(), Value::NoVal, 40.into()],
            ),
            (
                VarName::new("source"),
                vec![
                    Value::Str("List.fold(\\a: Int, v: Int -> a + v, initial, xs)".into()),
                    Value::NoVal,
                    Value::NoVal,
                    Value::NoVal,
                ],
            ),
        ]),
    )
    .await;
}

fn keyed_record(key: i64) -> Value {
    Value::from(BTreeMap::from([
        ("key".into(), Value::Int(key)),
        (
            "label".into(),
            Value::Str("a label longer than inline".into()),
        ),
    ]))
}

fn keyed_records(keys: impl IntoIterator<Item = i64>) -> Value {
    Value::List(keys.into_iter().map(keyed_record).collect())
}

#[apply(async_test)]
async fn dataflow_semisync_record_list_filter_and_edit_parity(
    executor: Rc<LocalExecutor<'static>>,
) {
    let record = "Struct<key: Int, label: Str>";
    let spec = format!(
        "in xs: List<{record}>\nin k: Int\n\
         out none: List<{record}>\nout one: List<{record}>\nout all_but_one: List<{record}>\n\
         out all: List<{record}>\nout previous: List<{record}>\nout joined_left: List<{record}>\n\
         out joined_right: List<{record}>\nout appended: List<{record}>\nout tail: List<{record}>\n\
         none = List.filter(\\r: {record} -> false, xs)\n\
         one = List.filter(\\r: {record} -> r.key == k, xs)\n\
         all_but_one = List.filter(\\r: {record} -> r.key != k, xs)\n\
         all = List.filter(\\r: {record} -> r.key >= 0, xs)\n\
         previous = List.filter(\\r: {record} -> r.key >= 0, xs[1])\n\
         joined_left = List.concat(none, xs)\n\
         joined_right = List.concat(all, none)\n\
         appended = List.append(all, {{ key: k, label: \"new\" }})\n\
         tail = List.tail(xs)"
    );
    let rows = assert_dataflow_semisync_runtime_parity(
        executor,
        &spec,
        BTreeMap::from([
            (
                VarName::new("xs"),
                vec![
                    keyed_records(0..3),
                    Value::NoVal,
                    keyed_records(3..5),
                    keyed_records([5]),
                ],
            ),
            (
                VarName::new("k"),
                vec![1.into(), 2.into(), 3.into(), 5.into()],
            ),
        ]),
    )
    .await;
    let output = |tick: usize, name: &str| rows[tick][&VarName::new(name)].clone();
    let new_record = |key: i64| {
        Value::from(BTreeMap::from([
            ("key".into(), Value::Int(key)),
            ("label".into(), Value::Str("new".into())),
        ]))
    };

    assert_eq!(output(0, "none"), keyed_records([]));
    assert_eq!(output(0, "one"), keyed_records([1]));
    assert_eq!(output(0, "all_but_one"), keyed_records([0, 2]));
    assert_eq!(output(0, "all"), keyed_records(0..3));
    assert_eq!(output(0, "previous"), Value::Deferred);
    assert_eq!(output(0, "joined_left"), keyed_records(0..3));
    assert_eq!(output(0, "joined_right"), keyed_records(0..3));
    let Value::List(mut appended) = keyed_records(0..3) else {
        unreachable!()
    };
    appended.push(new_record(1));
    assert_eq!(output(0, "appended"), Value::List(appended));
    assert_eq!(output(0, "tail"), keyed_records(1..3));

    // An absent list is the retained one: the new key selects from it.
    assert_eq!(output(1, "one"), keyed_records([2]));
    assert_eq!(output(1, "all_but_one"), keyed_records([0, 1]));
    assert_eq!(output(1, "previous"), keyed_records(0..3));

    assert_eq!(output(3, "one"), keyed_records([5]));
    assert_eq!(output(3, "all_but_one"), keyed_records([]));
    assert_eq!(output(3, "previous"), keyed_records([3, 4]));
    assert_eq!(output(3, "tail"), keyed_records([]));
}

#[apply(async_test)]
async fn dataflow_semisync_map_operator_lifting_parity(executor: Rc<LocalExecutor<'static>>) {
    for expression in ["Map.insert(m, \"z\", x)", "Map.remove(m, \"a\")"] {
        assert_dataflow_semisync_runtime_parity(
            executor.clone(),
            "in m: Map<Int>\nin x: Int\nin source: Str\nout z: Map<Int>\n\
             z = dynamic(source: Map<Int>)",
            BTreeMap::from([
                (
                    VarName::new("m"),
                    vec![
                        Value::Map(ValueMap::from([("a".into(), 1.into())])),
                        Value::NoVal,
                        Value::Map(ValueMap::from([("a".into(), 3.into())])),
                        Value::Map(ValueMap::from([("a".into(), 4.into())])),
                    ],
                ),
                (
                    VarName::new("x"),
                    vec![10.into(), 20.into(), Value::NoVal, 40.into()],
                ),
                (
                    VarName::new("source"),
                    vec![
                        Value::Str(expression.into()),
                        Value::NoVal,
                        Value::NoVal,
                        Value::NoVal,
                    ],
                ),
            ]),
        )
        .await;
    }

    assert_dataflow_semisync_runtime_parity(
        executor,
        "in m: Map<Int>\nin x: Int\nin source: Str\nout z: Int\nz = dynamic(source: Int)",
        BTreeMap::from([
            (
                VarName::new("m"),
                vec![
                    Value::Map(ValueMap::from([("a".into(), 1.into())])),
                    Value::NoVal,
                    Value::Map(ValueMap::from([("a".into(), 3.into())])),
                    Value::Map(ValueMap::from([("a".into(), 4.into())])),
                ],
            ),
            (
                VarName::new("x"),
                vec![10.into(), 20.into(), Value::NoVal, 40.into()],
            ),
            (
                VarName::new("source"),
                vec![
                    Value::Str("Map.get(m, \"a\") + x".into()),
                    Value::NoVal,
                    Value::NoVal,
                    Value::NoVal,
                ],
            ),
        ]),
    )
    .await;
}

#[apply(async_test)]
async fn dataflow_semisync_partial_application_parity(executor: Rc<LocalExecutor<'static>>) {
    for expression in ["partial(\\a: Int, b: Int -> a + b, x)(y)"] {
        assert_dataflow_semisync_runtime_parity(
            executor.clone(),
            "in x: Int\nin y: Int\nin source: Str\nout z: Int\nz = dynamic(source: Int)",
            BTreeMap::from([
                (
                    VarName::new("x"),
                    vec![1.into(), Value::NoVal, 3.into(), 4.into()],
                ),
                (
                    VarName::new("y"),
                    vec![10.into(), 20.into(), Value::NoVal, 40.into()],
                ),
                (
                    VarName::new("source"),
                    vec![
                        Value::Str(expression.into()),
                        Value::NoVal,
                        Value::NoVal,
                        Value::NoVal,
                    ],
                ),
            ]),
        )
        .await;
    }
}

#[apply(async_test)]
async fn dataflow_semisync_collection_access_lifting_parity(executor: Rc<LocalExecutor<'static>>) {
    for expression in [
        "List.get(xs, index) + x",
        "List.head(xs) + x",
        "List.len(xs) + x",
    ] {
        assert_dataflow_semisync_runtime_parity(
            executor.clone(),
            "in xs: List<Int>\nin index: Int\nin x: Int\nin source: Str\nout z: Int\n\
             z = dynamic(source: Int)",
            BTreeMap::from([
                (
                    VarName::new("xs"),
                    vec![
                        Value::List(vec![1.into(), 2.into()].into()),
                        Value::NoVal,
                        Value::List(vec![3.into(), 4.into()].into()),
                        Value::List(vec![4.into(), 5.into()].into()),
                    ],
                ),
                (
                    VarName::new("index"),
                    vec![0.into(), 1.into(), Value::NoVal, 0.into()],
                ),
                (
                    VarName::new("x"),
                    vec![10.into(), 20.into(), Value::NoVal, 40.into()],
                ),
                (
                    VarName::new("source"),
                    vec![
                        Value::Str(expression.into()),
                        Value::NoVal,
                        Value::NoVal,
                        Value::NoVal,
                    ],
                ),
            ]),
        )
        .await;
    }
}

#[apply(async_test)]
async fn dataflow_semisync_map_predicate_lifting_parity(executor: Rc<LocalExecutor<'static>>) {
    assert_dataflow_semisync_runtime_parity(
        executor,
        "in m: Map<Int>\nin source: Str\nout z: Bool\nz = dynamic(source: Bool)",
        BTreeMap::from([
            (
                VarName::new("m"),
                vec![
                    Value::Map(ValueMap::from([("a".into(), 1.into())])),
                    Value::NoVal,
                    Value::Map(ValueMap::new()),
                    Value::NoVal,
                ],
            ),
            (
                VarName::new("source"),
                vec![
                    Value::Str("Map.has_key(m, \"a\")".into()),
                    Value::NoVal,
                    Value::NoVal,
                    Value::NoVal,
                ],
            ),
        ]),
    )
    .await;
}

#[apply(async_test)]
async fn dataflow_semisync_stateful_helper_presence_matrix_parity(
    executor: Rc<LocalExecutor<'static>>,
) {
    for presence_mask in 0_u8..16 {
        let sparse_ints = |scale: i64| {
            (0..4)
                .map(|tick| {
                    if presence_mask & (1 << tick) == 0 {
                        Value::NoVal
                    } else {
                        Value::Int(scale * i64::from(tick + 1))
                    }
                })
                .collect::<Vec<_>>()
        };
        for expression in [
            "update(x, replacement)",
            "default(x, replacement)",
            "init(x, replacement)",
        ] {
            assert_dataflow_semisync_runtime_parity(
                executor.clone(),
                "in x: Int\nin replacement: Int\nin source: Str\nout z: Int\nz = dynamic(source: Int)",
                BTreeMap::from([
                    (VarName::new("x"), sparse_ints(1)),
                    (VarName::new("replacement"), vec![Value::Deferred, 20.into(), Value::NoVal, 40.into()]),
                    (VarName::new("source"), vec![Value::Str(expression.into()), Value::NoVal, Value::NoVal, Value::NoVal]),
                ]),
            ).await;
        }
    }
}

#[apply(async_test)]
async fn dataflow_dynamic_recursive_function_uses_lazy_base_case(
    executor: Rc<LocalExecutor<'static>>,
) {
    let source = "in n: Int\nin bias: Int\nin source: Str\nout z: Int\nz = dynamic(source: Int)";
    let spec = elaborated(&source);
    let rows = eval_dataflow_runtime(
        executor,
        spec,
        BTreeMap::from([
            (VarName::new("n"), vec![0.into(), 2.into(), Value::NoVal, 1.into()]),
            (VarName::new("bias"), vec![10.into(), 20.into(), 30.into(), Value::NoVal]),
            (
                VarName::new("source"),
                vec![
                    Value::Str("fix(\\self: (Int -> Int), k: Int -> if k == 0 then bias else self(k - 1) + 1)(n)".into()),
                    Value::NoVal,
                    Value::NoVal,
                    Value::NoVal,
                ],
            ),
        ]),
        4,
    )
    .await;

    assert_eq!(
        rows,
        vec![
            BTreeMap::from([(VarName::new("z"), Value::Int(10))]),
            BTreeMap::from([(VarName::new("z"), Value::Int(22))]),
            BTreeMap::from([(VarName::new("z"), Value::Int(32))]),
            BTreeMap::from([(VarName::new("z"), Value::Int(31))]),
        ]
    );
}

#[apply(async_test)]
async fn dataflow_multiple_runtime_compiled_outputs_complete_each_tick(
    executor: Rc<LocalExecutor<'static>>,
) {
    let spec = elaborated(
        "in x: Int\nin y: Int\nin left_source: Str\nin right_source: Str\n\
         out left: Int\nout right: Int\n\
         left = dynamic(left_source: Int)\n\
         right = defer(right_source: Int)",
    );
    let rows = eval_dataflow_runtime(
        executor,
        spec,
        BTreeMap::from([
            (
                VarName::new("x"),
                vec![1.into(), Value::NoVal, 3.into(), 4.into()],
            ),
            (
                VarName::new("y"),
                vec![10.into(), 20.into(), Value::NoVal, 40.into()],
            ),
            (
                VarName::new("left_source"),
                vec![
                    Value::Str("x".into()),
                    Value::NoVal,
                    Value::Str("y".into()),
                    Value::NoVal,
                ],
            ),
            (
                VarName::new("right_source"),
                vec![
                    Value::Deferred,
                    Value::Str("y".into()),
                    Value::NoVal,
                    Value::Deferred,
                ],
            ),
        ]),
        4,
    )
    .await;

    assert_eq!(
        rows,
        vec![
            BTreeMap::from([
                (VarName::new("left"), Value::Int(1)),
                (VarName::new("right"), Value::Deferred),
            ]),
            BTreeMap::from([
                (VarName::new("left"), Value::Int(1)),
                (VarName::new("right"), Value::Int(20)),
            ]),
            BTreeMap::from([
                (VarName::new("left"), Value::Int(20)),
                (VarName::new("right"), Value::Int(20)),
            ]),
            BTreeMap::from([
                (VarName::new("left"), Value::Int(40)),
                (VarName::new("right"), Value::Int(40)),
            ]),
        ]
    );
}

#[apply(async_test)]
async fn dataflow_semisync_computed_property_source_parity(executor: Rc<LocalExecutor<'static>>) {
    for operator in ["dynamic", "defer"] {
        let application = if operator == "dynamic" {
            "dynamic(property: Int, {x, y, property})"
        } else {
            "defer(property: Int)"
        };
        let spec = format!(
            "in x: Int\nin y: Int\nin choose: Bool\nin left: Str\nin right: Str\n\
             out z: Int\naux property: Str\n\
             property = if choose then left else right\n\
             z = {application}"
        );
        assert_dataflow_semisync_runtime_parity(
            executor.clone(),
            &spec,
            BTreeMap::from([
                (
                    VarName::new("x"),
                    vec![1.into(), Value::NoVal, 3.into(), 4.into(), 5.into()],
                ),
                (
                    VarName::new("y"),
                    vec![10.into(), 20.into(), Value::NoVal, 40.into(), 50.into()],
                ),
                (
                    VarName::new("choose"),
                    vec![
                        true.into(),
                        Value::NoVal,
                        false.into(),
                        true.into(),
                        false.into(),
                    ],
                ),
                (
                    VarName::new("left"),
                    vec![
                        "x".into(),
                        Value::NoVal,
                        "x[1]".into(),
                        Value::NoVal,
                        Value::NoVal,
                    ],
                ),
                (
                    VarName::new("right"),
                    vec![
                        "y".into(),
                        Value::NoVal,
                        "y[1]".into(),
                        Value::NoVal,
                        Value::NoVal,
                    ],
                ),
            ]),
        )
        .await;
    }
}

#[apply(async_test)]
async fn dataflow_semisync_downstream_of_runtime_compiled_output_parity(
    executor: Rc<LocalExecutor<'static>>,
) {
    for operator in ["dynamic", "defer"] {
        let spec = format!(
            "in x: Int\nin source: Str\nout dynamic_value: Int\nout downstream: Int\n\
             dynamic_value = {operator}(source: Int)\n\
             downstream = default(dynamic_value[1], 0) + 1"
        );
        assert_dataflow_semisync_runtime_parity(
            executor.clone(),
            &spec,
            BTreeMap::from([
                (
                    VarName::new("x"),
                    vec![1.into(), Value::NoVal, 3.into(), 4.into(), 5.into()],
                ),
                (
                    VarName::new("source"),
                    vec![
                        Value::Deferred,
                        Value::Str("x".into()),
                        Value::NoVal,
                        Value::Deferred,
                        Value::NoVal,
                    ],
                ),
            ]),
        )
        .await;
    }
}

#[apply(async_test)]
async fn dataflow_semisync_new_property_uses_current_global_tick(
    executor: Rc<LocalExecutor<'static>>,
) {
    assert_dataflow_semisync_runtime_parity(
        executor,
        "in x: Int\nin source: Str\nout z: Int\nz = dynamic(source: Int)",
        BTreeMap::from([
            (VarName::new("x"), vec![1.into(), Value::NoVal, 3.into()]),
            (
                VarName::new("source"),
                vec![Value::Deferred, Value::Str("x".into()), Value::NoVal],
            ),
        ]),
    )
    .await;
}

#[apply(async_test)]
async fn dataflow_async_new_property_uses_current_global_tick(
    executor: Rc<LocalExecutor<'static>>,
) {
    let spec = elaborated("in x: Int\nin source: Str\nout z: Int\nz = dynamic(source: Int)");
    let inputs = BTreeMap::from([
        (VarName::new("x"), vec![1.into(), Value::NoVal, 3.into()]),
        (
            VarName::new("source"),
            vec![Value::Deferred, Value::Str("x".into()), Value::NoVal],
        ),
    ]);
    let dataflow = eval_dataflow_runtime(executor.clone(), spec.clone(), inputs.clone(), 3).await;
    let asynchronous = eval_runtime_with::<UntimedDsrvSemantics>(executor, spec, inputs, 3).await;
    assert_eq!(dataflow, asynchronous);
}

#[apply(async_test)]
async fn dataflow_matches_sindex_default(executor: Rc<LocalExecutor<'static>>) {
    assert_matches_current(
        executor,
        "in x: Int\nin y: Int",
        "default(x[1], 0) + y",
        vec![
            ("x", vec![1.into(), 2.into(), 3.into(), 4.into(), 5.into()]),
            (
                "y",
                vec![10.into(), 20.into(), 30.into(), 40.into(), 50.into()],
            ),
        ],
    )
    .await;
}

#[apply(async_test)]
async fn dataflow_runtime_matches_recursive_accumulator(executor: Rc<LocalExecutor<'static>>) {
    let spec = elaborated("in x: Int\nout z: Int\nz = default(z[1], 0) + x");
    let inputs = BTreeMap::from([(
        VarName::new("x"),
        vec![1.into(), 2.into(), 3.into(), 4.into(), 5.into()],
    )]);

    let expected = eval_runtime_with::<UntimedDsrvSemantics>(
        executor.clone(),
        spec.clone(),
        inputs.clone(),
        5,
    )
    .await;
    let actual = eval_dataflow_spec(spec, inputs);

    assert_eq!(actual, expected);
    assert_eq!(
        actual
            .iter()
            .map(|values| values[&VarName::new("z")].clone())
            .collect::<Vec<_>>(),
        vec![1.into(), 3.into(), 6.into(), 10.into(), 15.into()]
    );
}

#[apply(async_test)]
async fn dataflow_stateful_lifting_matches_current(executor: Rc<LocalExecutor<'static>>) {
    let vars = vec![(
        "x",
        vec![
            Value::Int(1),
            Value::NoVal,
            Value::Deferred,
            Value::NoVal,
            Value::Int(4),
        ],
    )];

    for expression in ["default(x, 0)", "is_defined(x)", "when(x)"] {
        let expected = eval_untimed(executor.clone(), expression, vars.clone()).await;
        let actual = eval_dataflow("in x: Int", expression, vars.clone());
        assert_eq!(actual, expected, "dataflow differed for `{expression}`");
    }
}

#[test]
fn dataflow_lifting_does_not_depend_on_recursive_plan_shape() {
    // The recursive branch is wrapped in `default`, because an eager `if` propagates the
    // initial `Deferred` of `z[1]` even when that branch is not selected.
    let spec =
        elaborated("in x: Int\nout z: Int\nz = if false then default(z[1], 0) else default(x, 42)");
    let mut monitor = DataflowMonitor::compile_with_semantics(spec, Semantics::Untimed).unwrap();

    let output = evaluate(
        &mut monitor,
        &[vec![
            Value::Int(1),
            Value::NoVal,
            Value::Deferred,
            Value::NoVal,
            Value::Int(4),
        ]],
    );

    assert_eq!(
        output,
        vec![vec![
            Value::Int(1),
            Value::Int(1),
            Value::Int(42),
            Value::Int(42),
            Value::Int(4),
        ]]
    );
}

/// `dynamic` emits the currently installed expression evaluated at the current
/// tick.  When a new expression is installed and evaluates to `NoVal`, the node
/// must not republish the previous expression's result: DynSRV defines
/// `dynamic(psi)` at index `i` as the installed body `psi_k` evaluated at `i`,
/// with no reference to the node's own earlier output.  Retention is available
/// to specifications explicitly via `default(dynamic(e), z[-1])`.
#[apply(async_test)]
async fn dynamic_does_not_republish_a_superseded_expression_result(
    executor: Rc<LocalExecutor<'static>>,
) {
    let spec_src = "in x: Int\nin y: Int\nin source: Str\n\
                    out z: Int\naux sum: Int\n\
                    z = dynamic(source: Int, {x, y, source, sum})\n\
                    sum = x + y";
    // `x` is never present, so the body `x` is absent on every tick it is installed.
    let inputs = BTreeMap::from([
        (
            VarName::new("x"),
            vec![Value::NoVal, Value::NoVal, Value::Int(7)],
        ),
        (VarName::new("y"), vec![0.into(), 0.into(), 0.into()]),
        (
            VarName::new("source"),
            vec![
                // Yields the distinctive value 3.
                Value::Str("default(x[4], 3) + y".into()),
                Value::Str("x".into()),
                Value::Str("x".into()),
            ],
        ),
    ]);

    let rows = assert_dataflow_semisync_runtime_parity(executor.clone(), spec_src, inputs).await;

    assert_eq!(
        output_trace(&rows, "z"),
        vec![Value::Int(3), Value::NoVal, Value::Int(7)],
        "installing `x` while `x` is absent must yield NoVal, not the superseded `3`"
    );
}

/// A `NoVal` source reuses the last retained property text, matching
/// `last(i, psi, C)`.  This is retention of the *source*, which is unaffected by
/// the node-result rule above.
#[apply(async_test)]
async fn dynamic_absent_source_reuses_the_retained_property_text(
    executor: Rc<LocalExecutor<'static>>,
) {
    let spec_src = "in x: Int\nin y: Int\nin source: Str\n\
                    out z: Int\naux sum: Int\n\
                    z = dynamic(source: Int, {x, y, source, sum})\n\
                    sum = x + y";
    let inputs = BTreeMap::from([
        (
            VarName::new("x"),
            vec![Value::NoVal, Value::NoVal, Value::NoVal],
        ),
        (VarName::new("y"), vec![0.into(), 0.into(), 0.into()]),
        (
            VarName::new("source"),
            vec![
                Value::Str("default(x[4], 3) + y".into()),
                // Absent source keeps the previous body installed.
                Value::NoVal,
                Value::Str("x".into()),
            ],
        ),
    ]);

    let rows = assert_dataflow_semisync_runtime_parity(executor.clone(), spec_src, inputs).await;

    assert_eq!(
        output_trace(&rows, "z"),
        vec![Value::Int(3), Value::Int(3), Value::NoVal]
    );
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum LifecycleErrorSignature {
    FunctionApplication(String),
    InputCount { expected: usize, actual: usize },
    OutputCount { expected: usize, actual: usize },
    Parse { expression: String, message: String },
    Type { expression: String, message: String },
    Context(Vec<VarName>),
    InvalidSource(String),
    InvalidDynamicProgram(InvalidDynamicProgramSignature),
    DynamicDependencyCycle(VarName),
    UnsupportedNestedReconfiguration,
    RevisionOverflow,
    MonitorFailed,
    MatchGuardNotBool(String),
    MatchUnmatched(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum InvalidDynamicProgramSignature {
    UnguardedRecursiveOutput,
    UnknownVariable(VarName),
    TemporalFunctionBody(&'static str),
    PreviousValueInRuntimeText(VarName, u64),
    PreviousValueOfBoundName(VarName, u64),
}

#[derive(Clone, Debug, PartialEq)]
struct LifecyclePropertyObservation {
    rows: Vec<Vec<Value>>,
    error: Option<LifecycleErrorSignature>,
    consumed: usize,
    suffix: Vec<Vec<Value>>,
    revision: MonitorRevision,
    interface_revision: InterfaceRevision,
    definition_key: DefinitionKey,
    input_vars: Vec<VarName>,
    output_vars: Vec<VarName>,
}

fn lifecycle_property_input(monitor: &DataflowMonitor, row: &[Value]) -> Vec<Value> {
    monitor
        .input_vars()
        .iter()
        .map(|name| {
            if name == &VarName::new("x") {
                row[0].clone()
            } else if name == &VarName::new("flag") {
                row[1].clone()
            } else if name == &VarName::new("timestamp") {
                row[2].clone()
            } else {
                unreachable!("lifecycle generator declares only x, flag, and timestamp")
            }
        })
        .collect()
}

fn lifecycle_property_inputs(program: &DataflowProgram, rows: &[Vec<Value>]) -> Vec<Vec<Value>> {
    let monitor = DataflowMonitor::from_program(program.clone());
    rows.iter()
        .map(|row| lifecycle_property_input(&monitor, row))
        .collect()
}

fn lifecycle_property_error(error: &DataflowEvaluationError) -> LifecycleErrorSignature {
    match error {
        DataflowEvaluationError::FunctionApplication(error) => {
            LifecycleErrorSignature::FunctionApplication(error.to_string())
        }
        DataflowEvaluationError::MatchGuardNotBool(value) => {
            LifecycleErrorSignature::MatchGuardNotBool(value.clone())
        }
        DataflowEvaluationError::MatchUnmatched(value) => {
            LifecycleErrorSignature::MatchUnmatched(value.clone())
        }

        DataflowEvaluationError::InputCountMismatch { expected, actual } => {
            LifecycleErrorSignature::InputCount {
                expected: *expected,
                actual: *actual,
            }
        }
        DataflowEvaluationError::OutputCountMismatch { expected, actual } => {
            LifecycleErrorSignature::OutputCount {
                expected: *expected,
                actual: *actual,
            }
        }
        DataflowEvaluationError::ReconfigurableExpressionParse {
            expression,
            message,
        } => LifecycleErrorSignature::Parse {
            expression: expression.to_string(),
            message: message.clone(),
        },
        DataflowEvaluationError::ReconfigurableExpressionType {
            expression,
            message,
        } => LifecycleErrorSignature::Type {
            expression: expression.to_string(),
            message: message.clone(),
        },
        DataflowEvaluationError::ReconfigurableExpressionContext(variables) => {
            LifecycleErrorSignature::Context(variables.clone())
        }
        DataflowEvaluationError::InvalidExpressionSource(message) => {
            LifecycleErrorSignature::InvalidSource(message.clone())
        }
        DataflowEvaluationError::InvalidDynamicProgram(error) => {
            let error = match error {
                StreamProgramError::UnguardedRecursiveOutput => {
                    InvalidDynamicProgramSignature::UnguardedRecursiveOutput
                }
                StreamProgramError::UnknownVariable(variable) => {
                    InvalidDynamicProgramSignature::UnknownVariable(variable.clone())
                }
                StreamProgramError::TemporalFunctionBody { operator } => {
                    InvalidDynamicProgramSignature::TemporalFunctionBody(operator)
                }
                StreamProgramError::PreviousValueInRuntimeText { stream, offset } => {
                    InvalidDynamicProgramSignature::PreviousValueInRuntimeText(
                        stream.clone(),
                        *offset,
                    )
                }
                StreamProgramError::PreviousValueOfBoundName { name, offset } => {
                    InvalidDynamicProgramSignature::PreviousValueOfBoundName(name.clone(), *offset)
                }
            };
            LifecycleErrorSignature::InvalidDynamicProgram(error)
        }
        DataflowEvaluationError::DynamicDependencyCycle(variable) => {
            LifecycleErrorSignature::DynamicDependencyCycle(variable.clone())
        }
        DataflowEvaluationError::UnsupportedNestedReconfiguration => {
            LifecycleErrorSignature::UnsupportedNestedReconfiguration
        }
        DataflowEvaluationError::RevisionOverflow => LifecycleErrorSignature::RevisionOverflow,
        DataflowEvaluationError::MonitorFailed => LifecycleErrorSignature::MonitorFailed,
    }
}

fn lifecycle_property_observation(
    monitor: &mut DataflowMonitor,
    inputs: &[Vec<Value>],
    prefix: Vec<Vec<Value>>,
) -> LifecyclePropertyObservation {
    let mut outputs = prefix;
    let mut consumed = 0;
    let mut iterator = inputs.iter();
    let result = monitor.evaluate_trace(iterator.by_ref().inspect(|_| consumed += 1), &mut outputs);
    let suffix = iterator.cloned().collect();
    let error = result.as_ref().err().map(lifecycle_property_error);
    LifecyclePropertyObservation {
        consumed,
        suffix,
        rows: outputs,
        error,
        revision: monitor.revision(),
        interface_revision: monitor.interface_revision(),
        definition_key: monitor.definition_key().clone(),
        input_vars: monitor.input_vars().to_vec(),
        output_vars: monitor.output_vars().to_vec(),
    }
}

fn lifecycle_property_apply_at(
    monitor: &mut DataflowMonitor,
    operation: LifecycleOperation,
    raw_trace: &[Vec<Value>],
    tick: usize,
    outputs: &mut Vec<Vec<Value>>,
) -> Option<LifecycleErrorSignature> {
    match operation {
        LifecycleOperation::ResetA | LifecycleOperation::ResetB => {
            monitor.reset();
            None
        }
        LifecycleOperation::EmptyA | LifecycleOperation::EmptyB => {
            monitor
                .evaluate_trace(std::iter::empty::<Vec<Value>>(), outputs)
                .expect("empty trace is infallible");
            None
        }
        LifecycleOperation::TickA | LifecycleOperation::TickB => {
            let Some(raw_row) = raw_trace.get(tick % raw_trace.len().max(1)) else {
                return None;
            };
            let input = lifecycle_property_input(monitor, raw_row);
            monitor
                .evaluate_trace([input], outputs)
                .err()
                .as_ref()
                .map(lifecycle_property_error)
        }
    }
}

#[test]
fn lifecycle_trace_consumption_retains_suffix_after_dynamic_error_prefix() {
    let specification =
        elaborated("in x: Int\nin source: Str\nout z: Int\nz = dynamic(source: Int)");
    let program =
        DataflowProgram::compile_with_semantics(specification, Semantics::Untimed).unwrap();
    let inputs = [
        vec![Value::Int(1), Value::Str("x + 1".into())],
        vec![Value::Int(2), Value::Str("(".into())],
        vec![Value::Int(3), Value::Str("x + 3".into())],
    ];
    let mut monitor = DataflowMonitor::from_program(program);

    let observation = lifecycle_property_observation(&mut monitor, &inputs, Vec::new());

    assert_eq!(observation.consumed, 2);
    assert_eq!(observation.rows, vec![vec![Value::Int(2)]]);
    assert!(matches!(
        observation.error,
        Some(LifecycleErrorSignature::Parse { .. })
    ));
    assert_eq!(observation.suffix, vec![inputs[2].clone()]);
}

#[cfg(feature = "jit")]
fn lifecycle_property_jit_shape(monitor: &DataflowMonitor) -> (JitPlan, usize, Vec<usize>, bool) {
    let report = monitor
        .jit_report()
        .expect("JIT-enabled monitor has a report");
    (
        report.plan(),
        report.compiled_artifacts(),
        report.unsupported_streams().to_vec(),
        report.backend_error().is_some(),
    )
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(DATAFLOW_PROPTEST_CASES))]

    /// A reset removes semantic state from every bounded valid generated graph. The reset side is
    /// compared with a separately instantiated monitor from the same single compiled program.
    #[test]
    fn lifecycle_prop_reset_contamination(case in arb_lifecycle_case()) {
        let program = DataflowProgram::compile_with_semantics(case.specification.clone(), Semantics::Untimed)
            .expect("lifecycle generator produces a valid program");
        let trace_a = lifecycle_property_inputs(&program, &case.trace_a);
        let trace_b = lifecycle_property_inputs(&program, &case.trace_b);
        let mut subject = DataflowMonitor::from_program(program.clone());
        let mut fresh = DataflowMonitor::from_program(program);
        let _ = lifecycle_property_observation(&mut subject, &trace_a, Vec::new());
        subject.reset();
        let after_reset = lifecycle_property_observation(&mut subject, &trace_b, Vec::new());
        let cold = lifecycle_property_observation(&mut fresh, &trace_b, Vec::new());
        prop_assert_eq!(
            after_reset,
            cold,
            "reset contamination for recipes {:?}",
            case.recipes
        );

        let checked = case
            .specification.clone();
        let checked_program =
            DataflowProgram::compile_checked(checked).expect("checked program should compile");
        let checked_a = lifecycle_property_inputs(&checked_program, &case.trace_a);
        let checked_b = lifecycle_property_inputs(&checked_program, &case.trace_b);
        let mut checked_subject = DataflowMonitor::from_program(checked_program.clone());
        let mut checked_fresh = DataflowMonitor::from_program(checked_program);
        let _ = lifecycle_property_observation(&mut checked_subject, &checked_a, Vec::new());
        checked_subject.reset();
        prop_assert_eq!(
            lifecycle_property_observation(&mut checked_subject, &checked_b, Vec::new()),
            lifecycle_property_observation(&mut checked_fresh, &checked_b, Vec::new())
        );
    }

    /// evaluate_trace remains an append-only ordered loop when one trace is partitioned at
    /// arbitrary (including duplicate) split points.
    #[test]
    fn lifecycle_prop_chunking(
        case in arb_lifecycle_case(),
        cuts in prop::collection::vec(0usize..=16, 0..=8)
    ) {
        let program = DataflowProgram::compile_with_semantics(case.specification.clone(), Semantics::Untimed)
            .expect("lifecycle generator produces a valid program");
        let inputs = lifecycle_property_inputs(&program, &case.trace_b);
        let prefix = vec![vec![Value::Int(999)]];

        let mut whole = DataflowMonitor::from_program(program.clone());
        let whole_observation =
            lifecycle_property_observation(&mut whole, &inputs, prefix.clone());

        let mut boundaries = cuts;
        boundaries.push(0);
        boundaries.push(inputs.len());
        boundaries.sort_unstable();
        let mut chunked = DataflowMonitor::from_program(program.clone());
        let mut chunked_rows = prefix.clone();
        let mut chunked_consumed = 0;
        let mut chunked_error = None;
        let mut chunked_suffix = Vec::new();
        let mut start = 0;
        for end in boundaries {
            let end = end.min(inputs.len());
            let mut consumed = 0;
            let mut iterator = inputs[start..end].iter();
            let result = chunked.evaluate_trace(
                iterator.by_ref().inspect(|_| consumed += 1),
                &mut chunked_rows,
            );
            let local_suffix = iterator.cloned().collect::<Vec<_>>();
            let error = result.as_ref().err().map(lifecycle_property_error);
            chunked_consumed += consumed;
            if error.is_some() {
                chunked_error = error;
                chunked_suffix = local_suffix;
                chunked_suffix.extend_from_slice(&inputs[end..]);
                break;
            }
            start = end;
        }
        let chunked_observation = LifecyclePropertyObservation {
            rows: chunked_rows,
            error: chunked_error,
            consumed: chunked_consumed,
            suffix: chunked_suffix,
            revision: chunked.revision(),
            interface_revision: chunked.interface_revision(),
            definition_key: chunked.definition_key().clone(),
            input_vars: chunked.input_vars().to_vec(),
            output_vars: chunked.output_vars().to_vec(),
        };

        let mut individual = DataflowMonitor::from_program(program);
        let mut individual_rows = prefix;
        let mut individual_error = None;
        let mut individual_consumed = 0;
        let mut individual_suffix = Vec::new();
        for (index, input) in inputs.iter().enumerate() {
            let mut output = vec![Value::NoVal; individual.output_vars().len()];
            match individual.evaluate(input, &mut output) {
                Ok(()) => {
                    individual_rows.push(output);
                    individual_consumed += 1;
                }
                Err(error) => {
                    individual_error = Some(lifecycle_property_error(&error));
                    individual_consumed += 1;
                    individual_suffix.extend_from_slice(&inputs[index + 1..]);
                    break;
                }
            }
        }
        let individual_observation = LifecyclePropertyObservation {
            rows: individual_rows,
            error: individual_error,
            consumed: individual_consumed,
            suffix: individual_suffix,
            revision: individual.revision(),
            interface_revision: individual.interface_revision(),
            definition_key: individual.definition_key().clone(),
            input_vars: individual.input_vars().to_vec(),
            output_vars: individual.output_vars().to_vec(),
        };

        prop_assert_eq!(chunked_observation, whole_observation.clone());
        prop_assert_eq!(individual_observation, whole_observation);
    }

    /// Two sessions made from the same immutable handle remain isolated under arbitrary tick,
    /// empty-trace, and reset interleaving. Isolated replay is the oracle after every event.
    #[test]
    fn lifecycle_prop_session_interleaving(
        case in arb_lifecycle_case(),
        schedule in arb_operation_schedule()
    ) {
        let program = DataflowProgram::compile_with_semantics(case.specification.clone(), Semantics::Untimed)
            .expect("lifecycle generator produces a valid program");
        let mut interleaved_a = DataflowMonitor::from_program(program.clone());
        let mut interleaved_b = DataflowMonitor::from_program(program.clone());
        let mut isolated_a = DataflowMonitor::from_program(program.clone());
        let mut isolated_b = DataflowMonitor::from_program(program);
        let mut interleaved_a_rows = Vec::new();
        let mut interleaved_b_rows = Vec::new();
        let mut isolated_a_rows = Vec::new();
        let mut isolated_b_rows = Vec::new();
        let mut a_cursor = 0;
        let mut b_cursor = 0;

        for operation in schedule {
            let (interleaved, isolated, raw_trace, tick, interleaved_rows, isolated_rows) =
                match operation {
                    LifecycleOperation::TickA
                    | LifecycleOperation::ResetA
                    | LifecycleOperation::EmptyA => (
                        &mut interleaved_a,
                        &mut isolated_a,
                        &case.trace_a,
                        a_cursor,
                        &mut interleaved_a_rows,
                        &mut isolated_a_rows,
                    ),
                    LifecycleOperation::TickB
                    | LifecycleOperation::ResetB
                    | LifecycleOperation::EmptyB => (
                        &mut interleaved_b,
                        &mut isolated_b,
                        &case.trace_b,
                        b_cursor,
                        &mut interleaved_b_rows,
                        &mut isolated_b_rows,
                    ),
                };
            let interleaved_error = lifecycle_property_apply_at(
                interleaved,
                operation,
                raw_trace,
                tick,
                interleaved_rows,
            );
            let isolated_error = lifecycle_property_apply_at(
                isolated,
                operation,
                raw_trace,
                tick,
                isolated_rows,
            );
            prop_assert_eq!(interleaved_error, isolated_error);
            prop_assert_eq!(
                lifecycle_property_observation(interleaved, &[], interleaved_rows.clone()),
                lifecycle_property_observation(isolated, &[], isolated_rows.clone())
            );
            match operation {
                LifecycleOperation::TickA => a_cursor += 1,
                LifecycleOperation::TickB => b_cursor += 1,
                _ => {}
            }
        }
    }
}

#[cfg(feature = "jit")]
proptest! {
    #![proptest_config(ProptestConfig::with_cases(RUNTIME_EQUIVALENCE_PROPTEST_CASES))]

    /// The integrated JIT's selected activation threshold survives reset while hotness and
    /// artifacts are recreated from a cold monitor. Backend wording is intentionally excluded.
    #[test]
    fn lifecycle_prop_jit_reset_contamination(
        case in arb_lifecycle_case(),
        threshold in prop_oneof![
            Just(JitConfig::after_events(0)),
            Just(JitConfig::after_events(1)),
            Just(JitConfig::after_events(3)),
            Just(JitConfig::eager()),
        ]
    ) {
        let checked = case
            .specification.clone();
        let program = DataflowProgram::compile_checked(checked)
            .expect("checked lifecycle program should compile");
        let trace_a = lifecycle_property_inputs(&program, &case.trace_a);
        let trace_b = lifecycle_property_inputs(&program, &case.trace_b);
        let mut subject = DataflowMonitor::from_program_with_jit(program.clone(), threshold);
        let mut fresh = DataflowMonitor::from_program_with_jit(program, threshold);
        let _ = lifecycle_property_observation(&mut subject, &trace_a, Vec::new());
        subject.reset();
        let after_reset = lifecycle_property_observation(&mut subject, &trace_b, Vec::new());
        let cold = lifecycle_property_observation(&mut fresh, &trace_b, Vec::new());
        prop_assert_eq!(after_reset, cold);
        prop_assert_eq!(lifecycle_property_jit_shape(&subject), lifecycle_property_jit_shape(&fresh));
    }
}

/// Runtime source is parsed at its occurrence's prepared site, so it may call
/// a def that site could call, in every runtime and on both the typed and the
/// unspecialised dataflow path.
#[apply(async_test)]
async fn runtime_source_calls_a_def_at_its_site_in_every_runtime(
    executor: Rc<LocalExecutor<'static>>,
) {
    let source = "use experimental::{functions}\n\
        def twice(n: Int) -> Int = n * 2\n\
        in source: Str\nin x: Int\nout y: Int\nout d: Int\n\
        y = dynamic(source: Int)\nd = defer(source: Int)";
    let inputs = BTreeMap::from([
        (
            VarName::new("source"),
            vec![
                Value::Str("twice(x)".into()),
                Value::Str("twice(x) + 1".into()),
            ],
        ),
        (VarName::new("x"), vec![Value::Int(1), Value::Int(5)]),
    ]);
    let expected_y = vec![Value::Int(2), Value::Int(11)];
    let expected_d = vec![Value::Int(2), Value::Int(10)];

    let unspecialised = eval_dataflow_spec(elaborated(source), inputs.clone());
    assert_eq!(output_trace(&unspecialised, "y"), expected_y);
    assert_eq!(output_trace(&unspecialised, "d"), expected_d);

    let mut typed = DataflowMonitor::compile_checked(elaborated(source)).unwrap();
    let columns = typed
        .input_vars()
        .iter()
        .map(|var| inputs[var].clone())
        .collect::<Vec<_>>();
    let typed = evaluate(&mut typed, &columns);
    assert_eq!(typed, [expected_y.clone(), expected_d.clone()]);

    // The asynchronous runtime reports each output separately.
    let untyped = eval_runtime_with::<UntimedDsrvSemantics>(
        executor.clone(),
        elaborated(source),
        inputs.clone(),
        4,
    )
    .await;
    assert_eq!(stream_trace(&untyped, "y"), expected_y);
    assert_eq!(stream_trace(&untyped, "d"), expected_d);

    let checked = eval_runtime_with::<crate::semantics::CheckedUntimedDsrvSemantics>(
        executor,
        elaborated(source),
        inputs,
        4,
    )
    .await;
    assert_eq!(stream_trace(&checked, "y"), expected_y);
    assert_eq!(stream_trace(&checked, "d"), expected_d);
}

/// The unspecialised dataflow path checks arriving source against the type
/// elaboration gave its occurrence, as the typed path does, although neither
/// graph was built from bare syntax.
#[test]
fn unspecialised_dataflow_checks_runtime_source_against_its_site() {
    let spec = "in source: Str\nout y: Int\ny = dynamic(source: Int)";
    for semantics in [Semantics::Untimed, Semantics::TypedUntimed] {
        let mut monitor =
            DataflowMonitor::compile_with_semantics(elaborated(spec), semantics).unwrap();
        let mut output = vec![Value::NoVal];
        let error = monitor
            .evaluate(&[Value::Str("true".into())], &mut output)
            .expect_err("a Bool source does not check against Int");
        assert!(
            matches!(
                error,
                DataflowEvaluationError::ReconfigurableExpressionType { .. }
            ),
            "{semantics:?}: {error:?}"
        );
    }
}

/// The checked untimed interpreter accepts nested runtime source. The nested
/// occurrence belongs to no specification, so its site comes from the
/// preparation of the accepted source itself, with concrete environment
/// and result information.
#[apply(async_test)]
async fn nested_runtime_source_is_accepted_at_its_own_prepared_site(
    executor: Rc<LocalExecutor<'static>>,
) {
    let spec =
        elaborated("in outer: Str\nin inner: Str\nin x: Int\nout y: Int\ny = dynamic(outer: Int)");
    let inputs = BTreeMap::from([
        (
            VarName::new("outer"),
            vec![Value::Str("dynamic(inner: Int) + 1".into()); 2],
        ),
        (
            VarName::new("inner"),
            vec![Value::Str("x".into()), Value::Str("x * 10".into())],
        ),
        (VarName::new("x"), vec![Value::Int(2), Value::Int(3)]),
    ]);
    let rows = eval_runtime_with::<crate::semantics::CheckedUntimedDsrvSemantics>(
        executor, spec, inputs, 2,
    )
    .await;
    assert_eq!(
        output_trace(&rows, "y"),
        vec![Value::Int(3), Value::Int(31)]
    );
}

/// The values `name` took, in order, when each row reports some outputs.
fn stream_trace(rows: &[BTreeMap<VarName, Value>], name: &str) -> Vec<Value> {
    let name = VarName::new(name);
    rows.iter()
        .filter_map(|row| row.get(&name).cloned())
        .collect()
}
