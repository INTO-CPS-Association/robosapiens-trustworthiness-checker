//! Shared expansion, checking and execution fixtures for DSRV feature tests.

use crate::VarName;
use crate::core::{ExecutionPolicy, OutputInterface, RuntimeSpec, Semantics, Value};
use crate::dataflow::DataflowMonitor;
use crate::dsrv_fixtures::WithoutWarnings;
use crate::lang::dsrv::DsrvSourceError;
use crate::lang::dsrv::ElaboratedDsrvSpecification;
use crate::lang::dsrv::ast::DsrvSpecification;
use crate::lang::dsrv::ast::imports::ModuleName;
use crate::lang::dsrv::diagnostics::SemanticError;
use crate::lang::dsrv::modules::{ModuleCollector, show_path};
use crate::lang::dsrv::parser::parse_str;
use crate::lang::dsrv::source_map::SourceLabel;
use crate::runtime::builder::GeneralRuntimeBuilder;
use futures::FutureExt;
use smol::LocalExecutor;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::rc::Rc;

/// Expand a program whose root is `root` and whose modules are supplied
/// from `modules`.
pub(super) fn expand(
    root: &str,
    modules: &[(&str, &str)],
) -> Result<DsrvSpecification, DsrvSourceError> {
    expand_with_collector(ModuleCollector::new(root)?, modules, |_| None)
}

pub(super) fn expand_labelled(
    root: &str,
    modules: &[(&str, &str)],
) -> Result<DsrvSpecification, DsrvSourceError> {
    let label = |name: &str| SourceLabel::Path(format!("{name}.dsrv").into());
    expand_with_collector(
        ModuleCollector::with_label(root, label("root"))?,
        modules,
        |name| Some(label(name)),
    )
}

fn expand_with_collector(
    mut collector: ModuleCollector,
    modules: &[(&str, &str)],
    label: impl Fn(&str) -> Option<SourceLabel>,
) -> Result<DsrvSpecification, DsrvSourceError> {
    while let Some(module) = collector.next_request().map(<[ModuleName]>::to_vec) {
        let wanted = show_path(&module);
        let text = modules
            .iter()
            .find(|(name, _)| *name == wanted)
            .unwrap_or_else(|| panic!("no source for {wanted}"))
            .1;
        match label(&wanted) {
            Some(label) => collector.supply_labelled(text, label)?,
            None => collector.supply(text)?,
        }
    }
    collector.finish()?.expand(None)
}

pub(super) fn check_errors(spec: DsrvSpecification) -> Vec<SemanticError> {
    spec.check()
        .without_warnings()
        .err()
        .unwrap_or_else(|| panic!("expected checking to fail ({:?})", "checked"))
}

pub(super) fn elaborate(spec: DsrvSpecification) -> ElaboratedDsrvSpecification {
    spec.check_and_elaborate()
        .without_warnings()
        .unwrap_or_else(|errors| panic!("{errors:?}"))
}

/// Check under both policies, then run on the dataflow runtime, typed and
/// untyped, which must agree. Each row names its inputs; each result names
/// every output.
pub(super) fn run_on_dataflow(
    spec: &DsrvSpecification,
    rows: &[&[(&str, Value)]],
) -> Vec<BTreeMap<String, Value>> {
    let mut agreed: Option<Vec<BTreeMap<String, Value>>> = None;
    let elaborated = spec
        .clone()
        .check_and_elaborate()
        .without_warnings()
        .unwrap_or_else(|errors| panic!("{errors:?}\n{spec}"));
    let monitors = [
        DataflowMonitor::compile_checked(elaborated.clone()).unwrap(),
        DataflowMonitor::compile_with_semantics(elaborated, crate::core::Semantics::Untimed)
            .unwrap(),
    ];
    for mut monitor in monitors {
        let inputs = monitor.input_vars().to_vec();
        let outputs = monitor.output_vars().to_vec();
        let results = rows
            .iter()
            .map(|row| {
                let input: Vec<Value> = inputs
                    .iter()
                    .map(|name| {
                        row.iter()
                            .find(|(written, _)| VarName::from(*written) == *name)
                            .map_or(Value::NoVal, |(_, value)| value.clone())
                    })
                    .collect();
                let mut output = vec![Value::NoVal; outputs.len()];
                monitor.evaluate(&input, &mut output).unwrap();
                outputs
                    .iter()
                    .map(|name| name.name())
                    .zip(output)
                    .collect::<BTreeMap<_, _>>()
            })
            .collect::<Vec<_>>();
        match &agreed {
            Some(agreed) => assert_eq!(&results, agreed),
            None => agreed = Some(results),
        }
    }
    agreed.expect("at least one monitor")
}

/// Evaluate `source` on a dataflow monitor, one tick per row of named inputs,
/// returning each tick's outputs by name.
pub(super) fn dataflow_rows(
    source: &str,
    ticks: &[Vec<(&str, Value)>],
) -> Vec<BTreeMap<String, Value>> {
    let spec = elaborate(parse_str(source).unwrap_or_else(|error| panic!("{source}: {error}")));
    let mut monitor = DataflowMonitor::compile_checked(spec).expect("compiles");
    let inputs = monitor.input_vars().to_vec();
    let outputs = monitor.output_vars().to_vec();
    ticks
        .iter()
        .map(|tick| {
            let values = inputs
                .iter()
                .map(|input| {
                    tick.iter()
                        .find(|(name, _)| *name == input.name())
                        .unwrap_or_else(|| panic!("no value for {}", input.name()))
                        .1
                        .clone()
                })
                .collect::<Vec<_>>();
            let mut row = vec![Value::NoVal; outputs.len()];
            monitor.evaluate(&values, &mut row).expect("evaluates");
            outputs.iter().map(|name| name.name()).zip(row).collect()
        })
        .collect()
}

/// One output's value on every tick.
pub(super) fn column(rows: &[BTreeMap<String, Value>], name: &str) -> Vec<Value> {
    rows.iter().map(|row| row[name].clone()).collect()
}

pub(super) fn is_type_error(errors: &[SemanticError]) -> bool {
    errors
        .iter()
        .any(|error| matches!(error, SemanticError::TypeError(_)))
}

/// Run the elaborated `spec` on `runtime` over `inputs`, one value per tick
/// for each input, returning each tick's outputs and the failure that
/// stopped it, if any. A failure is an error from the runtime or a panic in
/// its evaluation, which is how both runtimes report a failed operation.
pub(super) fn run(
    runtime: RuntimeSpec,
    semantics: Semantics,
    spec: ElaboratedDsrvSpecification,
    inputs: BTreeMap<VarName, Vec<Value>>,
) -> (Vec<BTreeMap<VarName, Value>>, Option<String>) {
    let executor = Rc::new(LocalExecutor::new());
    let (sender, mut receiver) = crate::io::channel::output(1024);
    let outputs = spec.output_vars().clone();
    let run = {
        let executor = Rc::clone(&executor);
        async move {
            let writer = crate::io::channel::open_output(
                sender,
                OutputInterface::outputs(outputs.iter().cloned()).expect("an interface"),
            )
            .await
            .expect("the channel opens");
            let monitor = GeneralRuntimeBuilder::new()
                .executor(Rc::clone(&executor))
                .model(spec)
                .input(crate::io::map::input_stream(inputs))
                .output_writer(writer)
                .runtime(runtime)
                .semantics(semantics)
                .build()
                .await
                .expect("the runtime builds");
            crate::core::Runtime::run(monitor).await
        }
    };
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        smol::block_on(executor.run(std::panic::AssertUnwindSafe(run).catch_unwind()))
    }));
    let failure = match outcome {
        Ok(Ok(Ok(()))) => None,
        Ok(Ok(Err(error))) => Some(format!("{error:#}")),
        Ok(Err(panic)) | Err(panic) => Some(panic_message(panic)),
    };
    let mut rows = Vec::new();
    while let Ok(row) = receiver.try_recv() {
        rows.push(row);
    }
    (rows, failure)
}

fn panic_message(panic: Box<dyn std::any::Any + Send>) -> String {
    panic
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| panic.downcast_ref::<&str>().map(|text| (*text).to_owned()))
        .unwrap_or_else(|| "a panic with no message".to_owned())
}

/// Run `spec` on dataflow and semi-sync, comparing outputs and failure presence.
///
/// On failure, the synchronous dataflow runtime has published every tick
/// before the failing one, which is what the returned rows are; semi-sync
/// publishes asynchronously and may not have written its last completed
/// tick when the failure stops it, so its rows need only be a prefix of
/// them. Which tick failed is established from the failure itself: callers
/// check that it names the value that arrived at that tick.
pub(super) fn run_both(
    spec: ElaboratedDsrvSpecification,
    inputs: BTreeMap<VarName, Vec<Value>>,
) -> (Vec<BTreeMap<VarName, Value>>, Option<String>) {
    let semantics = Semantics::TypedUntimed;
    let (dataflow_rows, dataflow_failure) = run(
        RuntimeSpec::Dataflow(ExecutionPolicy::Synchronous),
        semantics,
        spec.clone(),
        inputs.clone(),
    );
    let (semi_rows, semi_failure) = run(RuntimeSpec::SemiSync, semantics, spec, inputs);
    assert_eq!(
        dataflow_failure.is_some(),
        semi_failure.is_some(),
        "only one runtime failed: dataflow {dataflow_failure:?}, semi-sync {semi_failure:?}"
    );
    match (&dataflow_failure, &semi_failure) {
        (Some(_), Some(_)) => {
            assert!(
                dataflow_rows.starts_with(&semi_rows),
                "semi-sync published {semi_rows:?}, which dataflow did not: {dataflow_rows:?}"
            );
        }
        _ => assert_eq!(dataflow_rows, semi_rows, "the runtimes disagree on outputs"),
    }
    (dataflow_rows, dataflow_failure)
}

pub(super) fn inputs<const N: usize>(
    values: [(&str, Vec<Value>); N],
) -> BTreeMap<VarName, Vec<Value>> {
    values
        .into_iter()
        .map(|(name, values)| (VarName::from(name), values))
        .collect()
}

/// A scratch directory of files, removed when dropped.
pub(super) struct Scratch {
    pub(super) dir: PathBuf,
}

impl Scratch {
    /// Write each of `files`, a path relative to a fresh directory for
    /// `name` and its text.
    pub(super) fn new(name: &str, files: &[(&str, &str)]) -> Self {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("the clock is after the epoch")
            .as_nanos();
        let dir =
            std::env::temp_dir().join(format!("tc-dsrv-{name}-{}-{unique}", std::process::id()));
        for (relative, text) in files {
            let path = dir.join(relative);
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent).expect("a scratch directory");
            }
            std::fs::write(path, text).expect("a scratch file");
        }
        Self { dir }
    }

    /// The path of `relative` in the directory.
    pub(super) fn file(&self, relative: &str) -> String {
        self.dir.join(relative).display().to_string()
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}
