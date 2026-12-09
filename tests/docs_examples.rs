//! The code the documentation shows, compiled and run.
//!
//! Every `rust` block in `docs/` that demonstrates a call is included from this file by an
//! `ANCHOR` region, so the book cannot show an API that no longer exists. Editing a region here
//! changes the rendered documentation; renaming one breaks `mdbook build`.
//!
//! Each anchored region is a complete top-level function, including its imports, because the
//! include copies the region verbatim: a region inside a function body renders with that body's
//! indentation and without the paths a reader needs. The `#[test]` wrappers at the end run them.
//!
//! Most examples use the guide's running example, so the values a reader sees on the page are the
//! values these assertions check. `group_updates_into_ticks` and the batch-representation examples
//! do not: they need two variables to show a tick, and the running example has one input.

// ANCHOR: monitor_evaluate
fn evaluate_two_ticks() -> anyhow::Result<()> {
    use trustworthiness_checker::dataflow::DataflowMonitor;
    use trustworthiness_checker::{ElaboratedDsrvSpecification, Value, VarName};

    let source = "in x: Int\n\
        out alert: Bool\n\
        out total: Int\n\
        out scaled: Int\n\
        alert = total > 20\n\
        total = default(total[1], 0) + scaled\n\
        scaled = x * 2";
    let (spec, warnings) = ElaboratedDsrvSpecification::parse(source)?.into_parts();
    assert!(warnings.is_empty(), "{warnings:?}");
    let spec = spec.map_err(|errors| anyhow::anyhow!("{errors:?}"))?;
    let mut monitor = DataflowMonitor::compile_checked(spec)?;
    let outputs = monitor.output_vars().to_vec();
    let output_index = |name: &str| {
        outputs
            .iter()
            .position(|variable| variable == &VarName::new(name))
            .expect("declared output")
    };
    let mut row = vec![Value::NoVal; outputs.len()];

    monitor.evaluate(&[Value::Int(4)], &mut row)?;
    assert_eq!(row[output_index("total")], Value::Int(8));
    assert_eq!(row[output_index("alert")], Value::Bool(false));

    monitor.evaluate(&[Value::Int(8)], &mut row)?;
    assert_eq!(row[output_index("total")], Value::Int(24));
    assert_eq!(row[output_index("alert")], Value::Bool(true));
    Ok(())
}
// ANCHOR_END: monitor_evaluate

// ANCHOR: dataflow_program_lifecycle
fn reuse_a_compiled_program_for_independent_traces() -> anyhow::Result<()> {
    use trustworthiness_checker::dataflow::{DataflowMonitor, DataflowProgram};
    use trustworthiness_checker::{ElaboratedDsrvSpecification, Value};

    let source = "in x: Int\n\
        out total: Int\n\
        total = default(total[1], 0) + x";
    let (spec, warnings) = ElaboratedDsrvSpecification::parse(source)?.into_parts();
    assert!(warnings.is_empty(), "{warnings:?}");
    let spec = spec.map_err(|errors| anyhow::anyhow!("{errors:?}"))?;
    let program = DataflowProgram::compile_checked(spec)?;

    let mut first = DataflowMonitor::from_program(program.clone());
    let mut second = DataflowMonitor::from_program(program);
    let mut first_rows = Vec::new();
    first.evaluate_trace([[Value::Int(2)], [Value::Int(3)]], &mut first_rows)?;
    assert_eq!(first_rows, vec![vec![Value::Int(2)], vec![Value::Int(5)]]);

    let mut second_rows = Vec::new();
    second.evaluate_trace([[Value::Int(10)]], &mut second_rows)?;
    assert_eq!(second_rows, vec![vec![Value::Int(10)]]);

    first.reset();
    let mut restarted_rows = Vec::new();
    first.evaluate_trace([[Value::Int(3)]], &mut restarted_rows)?;
    assert_eq!(restarted_rows, vec![vec![Value::Int(3)]]);
    Ok(())
}
// ANCHOR_END: dataflow_program_lifecycle

// ANCHOR: reconfiguration_request
fn build_reconfiguration_request() -> anyhow::Result<()> {
    use trustworthiness_checker::io::ReconfigurationRequest;

    let replacement = "in x: Int\n\
        out alert: Bool\n\
        out total: Int\n\
        out scaled: Int\n\
        alert = total > 40\n\
        total = default(total[1], 0) + scaled\n\
        scaled = x * 2";

    let request = ReconfigurationRequest::new(replacement);
    request.validate()?;
    assert_eq!(request.specification, replacement);
    Ok(())
}
// ANCHOR_END: reconfiguration_request

// ANCHOR: input_batch_from_ticks
fn group_updates_into_ticks() -> anyhow::Result<()> {
    use trustworthiness_checker::{InputBatch, InputUpdate};

    let batch = InputBatch::from_ticks(vec![
        vec![InputUpdate::new("x".into(), 1)],
        vec![
            InputUpdate::new("x".into(), 2),
            InputUpdate::new("y".into(), 3),
        ],
    ])?;

    assert_eq!(batch.tick_count(), 2);
    assert_eq!(batch.update_count(), 3);
    Ok(())
}
// ANCHOR_END: input_batch_from_ticks

// ANCHOR: input_pipeline_build
fn read_configured_input_batches() -> anyhow::Result<()> {
    use std::collections::BTreeSet;

    use futures::StreamExt;
    use trustworthiness_checker::io::{InputPipeline, InputSource};
    use trustworthiness_checker::{InputBatch, Value, VarName};

    smol::block_on(async {
        let source = InputSource::in_memory_ticks([
            InputBatch::update("x", Value::Int(4)),
            InputBatch::update("x", Value::Int(8)),
        ]);
        let pipeline = InputPipeline::new(source);
        let mut input = pipeline.build(BTreeSet::from([VarName::new("x")])).await?;

        let first = input.next().await.expect("first configured batch")?;
        let second = input.next().await.expect("second configured batch")?;
        assert_eq!((first.tick_count(), second.tick_count()), (1, 1));
        assert!(input.next().await.is_none());
        Ok(())
    })
}
// ANCHOR_END: input_pipeline_build

// ANCHOR: input_window_batch
fn collect_ticks_without_merging_them() -> anyhow::Result<()> {
    use std::{collections::BTreeSet, num::NonZeroUsize};

    use futures::StreamExt;
    use trustworthiness_checker::io::{InputPipeline, InputPolicy, InputSource, InputWindow};
    use trustworthiness_checker::{InputBatch, InputUpdate, Value, VarName};

    smol::block_on(async {
        let source = InputSource::in_memory_ticks([
            InputBatch::tick(vec![
                InputUpdate::new("x".into(), Value::Int(1)),
                InputUpdate::new("y".into(), Value::Int(2)),
            ])?,
            InputBatch::update("x", Value::Int(3)),
        ]);
        let limits = InputWindow::new(None, NonZeroUsize::new(3))?;
        let pipeline = InputPipeline::new(source).with_policy(InputPolicy::Batch(limits))?;
        let mut input = pipeline
            .build(BTreeSet::from([VarName::new("x"), VarName::new("y")]))
            .await?;

        let batch = input.next().await.expect("collected batch")?;
        assert_eq!(batch.tick_count(), 2);
        assert_eq!(batch.update_count(), 3);
        assert!(input.next().await.is_none());
        Ok(())
    })
}
// ANCHOR_END: input_window_batch

// ANCHOR: batch_representation
fn build_a_mixed_batch() -> anyhow::Result<trustworthiness_checker::OutputBatch<i32>> {
    use trustworthiness_checker::{OutputBatch, OutputUpdate, VarName};

    // Ticks 0 and 1: one independent update, then one simultaneous pair.
    let listed = OutputBatch::from_ticks(vec![
        vec![OutputUpdate::new("x".into(), 1)],
        vec![
            OutputUpdate::new("x".into(), 2),
            OutputUpdate::new("y".into(), 20),
        ],
    ])?;
    // Ticks 2 and 3: two rows sharing the layout [x, y], stored as one flat buffer.
    let layout: Vec<VarName> = vec!["x".into(), "y".into()];
    let rows = OutputBatch::packed_rows(layout, [3, 30, 4, 40])?;

    let batch = listed.concat(rows)?;

    assert_eq!(batch.tick_count(), 4);
    assert_eq!(batch.update_count(), 7);
    assert_eq!(batch.len(), 7); // `len` counts updates, not ticks
    Ok(batch)
}
// ANCHOR_END: batch_representation

// ANCHOR: batch_iterate_ticks
fn iterate_borrowed_ticks(batch: &trustworthiness_checker::OutputBatch<i32>) {
    use trustworthiness_checker::VarName;

    // Each item is one logical tick, whatever segment stores it.
    let widths: Vec<usize> = batch.ticks().map(|tick| tick.len()).collect();
    assert_eq!(widths, [1, 2, 2, 2]);

    // `&OutputBatch` iterates the same borrowed ticks.
    let mut updates = 0;
    for tick in batch {
        updates += tick.updates().count();
    }
    assert_eq!(updates, 7);

    // Tick 3 is read directly from the packed value buffer.
    let (x, y) = (VarName::from("x"), VarName::from("y"));
    let last = batch.ticks().last().expect("four ticks");
    let values: Vec<(&VarName, i32)> = last
        .updates()
        .map(|update| (update.variable, *update.value))
        .collect();
    assert_eq!(values, [(&x, 4), (&y, 40)]);
}
// ANCHOR_END: batch_iterate_ticks

// ANCHOR: batch_iterate_updates
fn iterate_flat_updates(batch: &trustworthiness_checker::OutputBatch<i32>) {
    // `updates()` concatenates every tick, so it cannot show which values were simultaneous.
    let names: Vec<String> = batch
        .updates()
        .map(|update| update.variable.name())
        .collect();
    let values: Vec<i32> = batch.updates().map(|update| *update.value).collect();
    assert_eq!(names, ["x", "x", "y", "x", "y", "x", "y"]);
    assert_eq!(values, [1, 2, 20, 3, 30, 4, 40]);
}
// ANCHOR_END: batch_iterate_updates

// ANCHOR: batch_owned_ticks
fn take_owned_ticks(batch: trustworthiness_checker::OutputBatch<i32>) {
    use trustworthiness_checker::OutputUpdate;

    // Consuming the batch builds one `Vec` per tick; packed rows are expanded here.
    let ticks: Vec<Vec<OutputUpdate<i32>>> = batch.into_ticks().collect();
    assert_eq!(ticks.len(), 4);
    assert_eq!(
        ticks[2],
        [
            OutputUpdate::new("x".into(), 3),
            OutputUpdate::new("y".into(), 30),
        ]
    );
}
// ANCHOR_END: batch_owned_ticks

// ANCHOR: batch_select_variables
fn select_one_variable(batch: trustworthiness_checker::OutputBatch<i32>) -> anyhow::Result<()> {
    use std::collections::BTreeSet;

    // Tick 0 has no `y`, so it disappears; the other ticks keep only their `y` value.
    let only_y = batch.select_variables(&BTreeSet::from(["y".into()]))?;
    let widths: Vec<usize> = only_y.ticks().map(|tick| tick.len()).collect();
    assert_eq!(widths, [1, 1, 1]);
    let values: Vec<i32> = only_y.updates().map(|update| *update.value).collect();
    assert_eq!(values, [20, 30, 40]);
    Ok(())
}
// ANCHOR_END: batch_select_variables

// ANCHOR: input_batch_iteration
fn iterate_input_batch() -> anyhow::Result<()> {
    use trustworthiness_checker::{InputBatch, InputUpdate, VarName};

    let batch = InputBatch::update("x", 1).concat(InputBatch::tick(vec![
        InputUpdate::new("x".into(), 2),
        InputUpdate::new("y".into(), 20),
    ])?)?;

    // An input batch offers the same borrowed tick and update views.
    let (x, y) = (VarName::from("x"), VarName::from("y"));
    let ticks: Vec<Vec<(&VarName, i32)>> = batch
        .ticks()
        .map(|tick| {
            tick.updates()
                .map(|update| (update.variable, *update.value))
                .collect()
        })
        .collect();
    assert_eq!(ticks, [vec![(&x, 1)], vec![(&x, 2), (&y, 20)]]);
    Ok(())
}
// ANCHOR_END: input_batch_iteration

// ANCHOR: output_pipeline_open
fn write_one_output_row() -> anyhow::Result<()> {
    use trustworthiness_checker::io::output::{
        OutputBackendConfig, OutputDestination, OutputPipeline,
    };
    use trustworthiness_checker::{OutputBatch, Value, VarName};

    smol::block_on(async {
        let destination =
            OutputDestination::<Value>::new("local-null", OutputBackendConfig::null());
        let pipeline = OutputPipeline::from_destination(destination)?;

        let resolved = pipeline.resolve(
            [
                VarName::new("alert"),
                VarName::new("total"),
                VarName::new("scaled"),
            ],
            std::iter::empty::<VarName>(),
            None,
        )?;
        let mut writer = pipeline.open(resolved).await?;

        writer
            .feed(OutputBatch::update("total", Value::Int(8)))
            .await?;
        writer.flush().await?;
        writer.close().await?;
        Ok(())
    })
}
// ANCHOR_END: output_pipeline_open

// ANCHOR: dsrv_operator_syntax
fn evaluate_revised_operator_syntax() -> anyhow::Result<()> {
    use trustworthiness_checker::dataflow::DataflowMonitor;
    use trustworthiness_checker::{ElaboratedDsrvSpecification, Value, VarName};

    let source = "in base: Int\n\
        in exponent: Int\n\
        out different: Bool\n\
        out signed_power: Int\n\
        out both_positive: Bool\n\
        different = base != exponent\n\
        signed_power = (-base) ** exponent\n\
        both_positive = base > 0 and exponent > 0";
    let (spec, warnings) = ElaboratedDsrvSpecification::parse(source)?.into_parts();
    assert!(warnings.is_empty(), "{warnings:?}");
    let spec = spec.map_err(|errors| anyhow::anyhow!("{errors:?}"))?;
    let mut monitor = DataflowMonitor::compile_checked(spec)?;
    let outputs = monitor.output_vars().to_vec();
    let output_index = |name: &str| {
        outputs
            .iter()
            .position(|variable| variable == &VarName::new(name))
            .expect("declared output")
    };
    let mut row = vec![Value::NoVal; outputs.len()];

    monitor.evaluate(&[Value::Int(2), Value::Int(3)], &mut row)?;
    assert_eq!(row[output_index("different")], Value::Bool(true));
    assert_eq!(row[output_index("signed_power")], Value::Int(-8));
    assert_eq!(row[output_index("both_positive")], Value::Bool(true));
    Ok(())
}
// ANCHOR_END: dsrv_operator_syntax

// ANCHOR: dsrv_numeric_literals
fn parse_numeric_literal_syntax() -> anyhow::Result<()> {
    use trustworthiness_checker::lang::dsrv::ast::{ExprView, SyntaxLiteral};
    use trustworthiness_checker::lang::dsrv::parser::parse_expr;
    use trustworthiness_checker::{CheckedDsrvSpecification, Value};

    let literals = [
        ("42", Value::Int(42)),
        ("0.5", Value::Float(0.5)),
        ("1.0", Value::Float(1.0)),
        ("1e6", Value::Float(1_000_000.0)),
        ("1E-6", Value::Float(1e-6)),
        ("1.5e+3", Value::Float(1_500.0)),
    ];
    for (source, expected) in literals {
        let expression = parse_expr(source)?;
        let matches_expected = match (&expected, expression.as_ref().view()) {
            (Value::Int(expected), ExprView::Val(SyntaxLiteral::Int(actual))) => {
                *actual == *expected
            }
            (Value::Float(expected), ExprView::Val(SyntaxLiteral::Float(actual))) => {
                actual.to_bits() == expected.to_bits()
            }
            _ => false,
        };
        assert!(matches_expected, "{source} parsed to an unexpected value");
    }

    for literal in ["1e2.3", "1.2e3.4"] {
        let source = format!("out result: Float\nresult = {literal}");
        let rejected = CheckedDsrvSpecification::parse(&source)
            .map_or(true, |report| report.result().is_err());
        assert!(
            rejected,
            "{literal} must be rejected as a malformed numeric specification"
        );
    }
    Ok(())
}
// ANCHOR_END: dsrv_numeric_literals

// ANCHOR: dsrv_trailing_commas_and_list_get
fn evaluate_trailing_commas_and_list_get() -> anyhow::Result<()> {
    use trustworthiness_checker::dataflow::DataflowMonitor;
    use trustworthiness_checker::{ElaboratedDsrvSpecification, Value, VarName};

    let source = "in values: List<Int,>\n\
        out first: Int\n\
        out count: Int\n\
        first = List.get(values, 0,)\n\
        count = List.len(values,)";
    let (spec, warnings) = ElaboratedDsrvSpecification::parse(source)?.into_parts();
    assert!(warnings.is_empty(), "{warnings:?}");
    let spec = spec.map_err(|errors| anyhow::anyhow!("{errors:?}"))?;
    let mut monitor = DataflowMonitor::compile_checked(spec)?;
    let outputs = monitor.output_vars().to_vec();
    let output_index = |name: &str| {
        outputs
            .iter()
            .position(|variable| variable == &VarName::new(name))
            .expect("declared output")
    };
    let mut row = vec![Value::NoVal; outputs.len()];

    monitor.evaluate(
        &[Value::List(vec![Value::Int(7), Value::Int(9)].into())],
        &mut row,
    )?;
    assert_eq!(row[output_index("first")], Value::Int(7));
    assert_eq!(row[output_index("count")], Value::Int(2));
    Ok(())
}
// ANCHOR_END: dsrv_trailing_commas_and_list_get

// ANCHOR: dsrv_else_if_chain
fn evaluate_else_if_chain() -> anyhow::Result<()> {
    use trustworthiness_checker::dataflow::DataflowMonitor;
    use trustworthiness_checker::{ElaboratedDsrvSpecification, Value, VarName};

    let source = "in temperature: Int\n\
        out level: Int\n\
        level = if temperature > 90 then 2\n\
                else if temperature > 70 then 1\n\
                else 0";
    let (spec, warnings) = ElaboratedDsrvSpecification::parse(source)?.into_parts();
    assert!(warnings.is_empty(), "{warnings:?}");
    let spec = spec.map_err(|errors| anyhow::anyhow!("{errors:?}"))?;
    let mut monitor = DataflowMonitor::compile_checked(spec)?;
    let output = VarName::new("level");
    let mut row = vec![Value::NoVal];

    for (temperature, expected) in [(95, 2), (80, 1), (40, 0)] {
        monitor.evaluate(&[Value::Int(temperature)], &mut row)?;
        assert_eq!(
            row[monitor
                .output_vars()
                .iter()
                .position(|variable| variable == &output)
                .expect("declared output")],
            Value::Int(expected)
        );
    }
    Ok(())
}
// ANCHOR_END: dsrv_else_if_chain

// ANCHOR: dsrv_newtypes
fn evaluate_phantom_newtypes() -> anyhow::Result<()> {
    use trustworthiness_checker::dataflow::DataflowMonitor;
    use trustworthiness_checker::{ElaboratedDsrvSpecification, Value};

    let declarations = "use experimental::{newtypes, generics, functions}\n\
        newtype Journal = Unit\n\
        newtype Producer = Unit\n\
        newtype Instant<D> = Float\n\
        def at<D>(x: Float) -> Instant<D> = Instant::new(x)\n\
        def later<D>(a: Instant<D>, b: Instant<D>) -> Bool =\n\
          Instant::value(b) > Instant::value(a)\n\
        in x: Float\n";
    let source = format!(
        "{declarations}aux start: Instant<Journal> = at(0.0)\n\
         aux now: Instant<Journal> = at(x)\n\
         out moved: Bool = later(start, now)"
    );
    let (spec, _) = ElaboratedDsrvSpecification::parse(&source)?.into_parts();
    let spec = spec.map_err(|errors| anyhow::anyhow!("{errors:?}"))?;
    let mut monitor = DataflowMonitor::compile_checked(spec)?;
    let mut row = vec![Value::NoVal];
    monitor.evaluate(&[Value::Float(1.5)], &mut row)?;
    assert_eq!(row[0], Value::Bool(true));

    // Instants of two domains do not mix, and nothing converts one into
    // the other: both are refused when the specification is checked.
    for mixed in [
        "aux start: Instant<Producer> = at(0.0)\n\
         aux now: Instant<Journal> = at(x)\n\
         out moved: Bool = later(start, now)",
        "aux now: Instant<Journal> = at(x)\nout raw: Float = now",
    ] {
        let (checked, _) =
            ElaboratedDsrvSpecification::parse(&format!("{declarations}{mixed}"))?.into_parts();
        assert!(checked.is_err(), "{mixed} must not check");
    }
    Ok(())
}
// ANCHOR_END: dsrv_newtypes

// ANCHOR: dsrv_newtype_constants
fn evaluate_newtype_constant() -> anyhow::Result<()> {
    use trustworthiness_checker::dataflow::DataflowMonitor;
    use trustworthiness_checker::{ElaboratedDsrvSpecification, Value};

    let declarations = "use experimental::{newtypes, generics, functions, constants}\n\
        newtype Journal = Unit\n\
        newtype Producer = Unit\n\
        newtype Duration<D> = Float\n\
        def seconds<D>(x: Float) -> Duration<D> =\n\
          if x >= 0.0 then Duration::new(x) else Duration::new(0.0)\n\
        def longer<D>(a: Duration<D>, b: Duration<D>) -> Bool =\n\
          Duration::value(a) > Duration::value(b)\n\
        const budget: Duration<Journal> = seconds(0.2)\n\
        in x: Float\n";
    let source = format!(
        "{declarations}aux elapsed: Duration<Journal> = seconds(x)\n\
         out over: Bool = longer(elapsed, budget)"
    );
    let (spec, _) = ElaboratedDsrvSpecification::parse(&source)?.into_parts();
    let spec = spec.map_err(|errors| anyhow::anyhow!("{errors:?}"))?;
    let mut monitor = DataflowMonitor::compile_checked(spec)?;
    let mut row = vec![Value::NoVal];
    for (x, over) in [(0.1, false), (0.5, true)] {
        monitor.evaluate(&[Value::Float(x)], &mut row)?;
        assert_eq!(row[0], Value::Bool(over));
    }

    // The constant is a `Duration<Journal>` wherever it is named, so it is
    // neither a `Float` nor a duration in another domain.
    for misuse in [
        "out raw: Float = budget",
        "out other: Duration<Producer> = budget",
    ] {
        let (checked, _) =
            ElaboratedDsrvSpecification::parse(&format!("{declarations}{misuse}"))?.into_parts();
        assert!(checked.is_err(), "{misuse} must not check");
    }
    Ok(())
}
// ANCHOR_END: dsrv_newtype_constants

// ANCHOR: dsrv_struct_update
fn evaluate_struct_update() -> anyhow::Result<()> {
    use trustworthiness_checker::dataflow::DataflowMonitor;
    use trustworthiness_checker::{ElaboratedDsrvSpecification, Value, ValueMap, VarName};

    let declarations = "type Reading = Struct<x: Int, label: Str, valid: Bool>\n\
        in reading: Reading\n";
    let source = format!(
        "{declarations}out checked: Reading = {{ valid: reading.x >= 0, ..reading }}\n\
         out cleared: Reading = {{ x: 0, valid: true, ..checked }}"
    );
    let (spec, _) = ElaboratedDsrvSpecification::parse(&source)?.into_parts();
    let spec = spec.map_err(|errors| anyhow::anyhow!("{errors:?}"))?;
    let mut monitor = DataflowMonitor::compile_checked(spec)?;
    let reading = |x: i64, valid: bool| {
        Value::Map(ValueMap::from([
            ("x".into(), Value::Int(x)),
            ("label".into(), Value::Str("left".into())),
            ("valid".into(), Value::Bool(valid)),
        ]))
    };
    let mut row = vec![Value::NoVal; 2];
    monitor.evaluate(&[reading(-3, true)], &mut row)?;
    let at = |name: &str| {
        monitor
            .output_vars()
            .iter()
            .position(|variable| variable == &VarName::new(name))
            .expect("declared output")
    };
    assert_eq!(row[at("checked")], reading(-3, false));
    assert_eq!(row[at("cleared")], reading(0, true));

    // Each field must be one the base has, with the type the base gives it,
    // and the base must be a struct.
    for misuse in [
        "out bad: Reading = { unit: \"mm\", ..reading }",
        "out bad: Reading = { x: \"zero\", ..reading }",
        "out bad: Reading = { x: 0, ..reading.x }",
    ] {
        let (checked, _) =
            ElaboratedDsrvSpecification::parse(&format!("{declarations}{misuse}"))?.into_parts();
        assert!(checked.is_err(), "{misuse} must not check");
    }
    Ok(())
}
// ANCHOR_END: dsrv_struct_update

// ANCHOR: dsrv_local_streams
fn evaluate_local_streams() -> anyhow::Result<()> {
    use trustworthiness_checker::dataflow::DataflowMonitor;
    use trustworthiness_checker::{ElaboratedDsrvSpecification, Value, VarName};

    let source = "use experimental::{local_streams, functions, generics}\n\
        def is_positive(n: Int) -> Bool = n > 0\n\
        def remembered<T, selected: (T -> Bool)>(input: T) -> Bool = seen\n\
        where {\n\
          seen: Bool = default(seen[1], false) || selected(input)\n\
        }\n\
        in x: Int\n\
        out ever_positive: Bool = remembered::<is_positive>(x)\n\
        out total: Int = previous + x\n\
        where {\n\
          previous: Int = default(total[1], 0)\n\
        }";
    let (spec, _) = ElaboratedDsrvSpecification::parse(source)?.into_parts();
    let spec = spec.map_err(|errors| anyhow::anyhow!("{errors:?}"))?;
    let mut monitor = DataflowMonitor::compile_checked(spec)?;
    let at = |name: &str| {
        monitor
            .output_vars()
            .iter()
            .position(|variable| variable == &VarName::new(name))
            .expect("declared output")
    };
    let (total, ever_positive) = (at("total"), at("ever_positive"));
    let mut row = vec![Value::NoVal; 2];
    for (x, sum, seen) in [(-2, -2, false), (3, 1, true), (-1, 0, true)] {
        monitor.evaluate(&[Value::Int(x)], &mut row)?;
        assert_eq!(row[total], Value::Int(sum));
        assert_eq!(row[ever_positive], Value::Bool(seen));
    }
    Ok(())
}
// ANCHOR_END: dsrv_local_streams

// ANCHOR: dsrv_duration_literals
fn check_duration_literals() -> anyhow::Result<()> {
    use trustworthiness_checker::ElaboratedDsrvSpecification;

    let declarations = "use experimental::high_level_dsrv\n\
        use std::time::{Duration, TimeInterval}\n\
        use std::option::Option\n\
        newtype JournalTime = Unit\n\
        newtype ProducerTime = Unit\n\
        const budget: Duration<JournalTime> = 100 ms\n\
        in reassessment_interval: Option<TimeInterval<JournalTime>>\n";
    let checks = |equation: &str| -> anyhow::Result<bool> {
        let source = format!("{declarations}{equation}");
        let (checked, _) = ElaboratedDsrvSpecification::parse(&source)?.into_parts();
        Ok(checked.is_ok())
    };
    assert!(checks(
        "out reassessment_late: Bool = std::time::exceeds(reassessment_interval, budget)"
    )?);
    assert!(checks(
        "out late: Bool = std::time::exceeds(reassessment_interval, -1e-1 s)"
    )?);

    // A literal takes its domain from its context, so it needs one, and a
    // duration of another domain does not fit.
    assert!(!checks("out bare = 100 ms")?);
    assert!(!checks(
        "const other: Duration<ProducerTime> = 100 ms\n\
         out late: Bool = std::time::exceeds(reassessment_interval, other)"
    )?);
    Ok(())
}
// ANCHOR_END: dsrv_duration_literals

#[test]
fn dataflow_monitor_evaluates_rows() {
    evaluate_two_ticks().expect("documented monitor example should run");
}

#[test]
fn dataflow_program_lifecycle_reuses_compilation_and_resets_state() {
    reuse_a_compiled_program_for_independent_traces()
        .expect("documented lifecycle example should run");
}

#[test]
fn reconfiguration_request_validates_structure() {
    build_reconfiguration_request().expect("documented request example should run");
}

#[test]
fn input_batch_groups_updates_into_ticks() {
    group_updates_into_ticks().expect("documented batch example should run");
}

#[test]
fn input_pipeline_yields_one_batch_per_configured_tick() {
    read_configured_input_batches().expect("documented input example should run");
}

#[test]
fn input_window_batches_ticks_without_merging_them() {
    collect_ticks_without_merging_them().expect("documented input-window example should run");
}

#[test]
fn batch_representation_preserves_ticks_across_storage() {
    build_a_mixed_batch().expect("documented batch representation example should run");
}

#[test]
fn batch_iteration_exposes_ticks_updates_and_owned_ticks() {
    let batch = build_a_mixed_batch().expect("documented batch should build");
    iterate_borrowed_ticks(&batch);
    iterate_flat_updates(&batch);
    take_owned_ticks(batch);
    iterate_input_batch().expect("documented input iteration example should run");
}

#[test]
fn batch_selection_removes_only_empty_ticks() {
    let batch = build_a_mixed_batch().expect("documented batch should build");
    select_one_variable(batch).expect("documented selection example should run");
}

#[test]
fn output_pipeline_writes_a_row_and_closes() {
    write_one_output_row().expect("documented output example should run");
}

#[test]
fn revised_operator_reference_example_runs() {
    evaluate_revised_operator_syntax().expect("documented operator example should run");
}

#[test]
fn numeric_literal_reference_example_runs() {
    parse_numeric_literal_syntax().expect("documented literal example should run");
}

#[test]
fn trailing_comma_reference_example_runs() {
    evaluate_trailing_commas_and_list_get().expect("documented trailing-comma example should run");
}

#[test]
fn else_if_reference_example_runs() {
    evaluate_else_if_chain().expect("documented conditional example should run");
}

#[test]
fn newtype_reference_example_runs() {
    evaluate_phantom_newtypes().expect("documented newtype example should run");
}

#[test]
fn newtype_constant_reference_example_runs() {
    evaluate_newtype_constant().expect("documented newtype constant example should run");
}

#[test]
fn struct_update_reference_example_runs() {
    evaluate_struct_update().expect("documented struct update example should run");
}

#[test]
fn local_streams_reference_example_runs() {
    evaluate_local_streams().expect("documented local streams example should run");
}

#[test]
fn duration_literal_reference_example_runs() {
    check_duration_literals().expect("documented duration literal example should run");
}
