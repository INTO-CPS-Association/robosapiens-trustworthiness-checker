//! What each runtime declares and, where file input permits, runs.
//!
//! Runtimes declare their capabilities where they are implemented; nothing
//! lists them centrally. This test runs the checker for every runtime that
//! accepts file input. A capability fixture must finish or receive the
//! expected admission refusal; a panic, timeout, or other failure fails.
//!
//! The declarations, checked against those runnable outcomes, form the table in
//! `docs/src/reference/runtime-capabilities.md`. Regenerate it with
//! `CAPABILITY_TABLE=overwrite cargo test --test runtime_capabilities`.

use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use clap::ValueEnum;
use trustworthiness_checker::cli::args::RuntimeKind;
use trustworthiness_checker::core::{RuntimeCapabilities, RuntimeCapability};
use trustworthiness_checker::runtime::builder::{
    DistValueConfig, SemiSyncValueConfig, ValueConfig,
};
use trustworthiness_checker::runtime::reconfigurable_semi_sync::ReconfSemiSyncRuntime;
use trustworthiness_checker::runtime::semi_sync::SemiSyncRuntime;
use trustworthiness_checker::semantics::{
    CheckedUntimedDsrvSemantics, DistributedSemantics, MonitoringSemantics,
};

/// Runtimes that cannot be started from a specification and an input file,
/// with the reason. Every other runtime is run.
const NOT_RUN: &[(&str, &str)] = &[
    ("distributed", "needs distribution settings"),
    ("reconf-semi-sync", "needs an input pipeline"),
    ("reconf-dataflow", "needs an input pipeline"),
];

const SEMANTICS: &[&str] = &["typed-untimed", "untimed"];

const DOCUMENTED_RUNTIME_CAPABILITIES: &[RuntimeCapability] = &[
    RuntimeCapability::Distribution,
    RuntimeCapability::TaggedUnions,
    RuntimeCapability::PatternMatching,
    RuntimeCapability::LazyIf,
    RuntimeCapability::StreamFunctions,
];

/// What each CLI runtime admits: the capabilities of the evaluator it
/// selects, or the complete set a runtime declares beside its evaluator.
fn declared(runtime: &str) -> RuntimeCapabilities {
    match runtime {
        "async" => {
            <CheckedUntimedDsrvSemantics as MonitoringSemantics<ValueConfig>>::RUNTIME_CAPABILITIES
        }
        "semi-sync" => {
            SemiSyncRuntime::<SemiSyncValueConfig, CheckedUntimedDsrvSemantics>::RUNTIME_CAPABILITIES
        }
        "reconf-semi-sync" => ReconfSemiSyncRuntime::<
            SemiSyncValueConfig,
            CheckedUntimedDsrvSemantics,
        >::RUNTIME_CAPABILITIES,
        "dataflow" => trustworthiness_checker::dataflow::RUNTIME_CAPABILITIES,
        "reconf-dataflow" => {
            trustworthiness_checker::runtime::dataflow::RECONFIGURABLE_RUNTIME_CAPABILITIES
        }
        "distributed" => {
            <DistributedSemantics as MonitoringSemantics<DistValueConfig>>::RUNTIME_CAPABILITIES
        }
        _ => panic!("no capability declaration mapped for {runtime}"),
    }
}

/// A specification and input that use exactly one capability.
fn fixture(capability: RuntimeCapability) -> (&'static str, &'static str) {
    match capability {
        RuntimeCapability::Distribution => ("distribution.dsrv", "distribution.input"),
        RuntimeCapability::TaggedUnions => ("tagged_union.dsrv", "tagged_union.input"),
        RuntimeCapability::PatternMatching => ("pattern_matching.dsrv", "pattern_matching.input"),
        RuntimeCapability::LazyIf => ("lazy_if.dsrv", "lazy_if.input"),
        RuntimeCapability::StreamFunctions => ("stream_function.dsrv", "stream_function.input"),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Outcome {
    Admitted,
    Refused,
}

fn run(runtime: &str, semantics: &str, capability: RuntimeCapability) -> Outcome {
    let (specification, input) = fixture(capability);
    let fixtures = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/");
    let mut child = Command::new(env!("CARGO_BIN_EXE_trustworthiness_checker"))
        .args([
            &format!("{fixtures}{specification}"),
            "--input-file",
            &format!("{fixtures}{input}"),
            "--output-stdout",
            "--runtime",
            runtime,
            "--semantics",
            semantics,
        ])
        .env("RUST_LOG", "error")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("the checker starts");
    let deadline = Instant::now() + Duration::from_secs(30);
    while child
        .try_wait()
        .expect("the checker can be polled")
        .is_none()
    {
        if Instant::now() > deadline {
            child.kill().ok();
            panic!("{runtime}/{semantics} did not finish with {capability}");
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    let output = child.wait_with_output().expect("the checker's output");
    let stderr = String::from_utf8_lossy(&output.stderr);
    let refusal =
        format!("cannot run on the {runtime} runtime, which does not support {capability}");
    match (output.status.success(), stderr.contains(&refusal)) {
        (true, false) if !stderr.contains("panicked") => Outcome::Admitted,
        (false, true) if !stderr.contains("panicked") => {
            if capability == RuntimeCapability::StreamFunctions {
                assert!(
                    stderr.contains("a stream function instance at Span"),
                    "{stderr}"
                );
                assert!(
                    output.stdout.is_empty(),
                    "{runtime}/{semantics} ran before refusing"
                );
            }
            Outcome::Refused
        }
        _ => {
            panic!("{runtime}/{semantics} neither ran nor refused {capability} cleanly:\n{stderr}")
        }
    }
}

fn runtimes() -> Vec<String> {
    RuntimeKind::value_variants()
        .iter()
        .map(|runtime| runtime.to_possible_value().unwrap().get_name().to_owned())
        .collect()
}

fn table() -> String {
    let mut table = String::from("| Runtime |");
    for capability in DOCUMENTED_RUNTIME_CAPABILITIES {
        table.push_str(&format!(" {capability} |"));
    }
    table.push_str("\n|---|");
    for _ in DOCUMENTED_RUNTIME_CAPABILITIES {
        table.push_str("---|");
    }
    table.push('\n');
    for runtime in runtimes() {
        table.push_str(&format!("| `{runtime}` |"));
        let skipped = NOT_RUN.iter().find(|(name, _)| *name == runtime);
        for capability in DOCUMENTED_RUNTIME_CAPABILITIES {
            let admitted = declared(&runtime).contains(*capability);
            if skipped.is_none() {
                for semantics in SEMANTICS {
                    let observed = run(&runtime, semantics, *capability);
                    assert_eq!(
                        observed == Outcome::Admitted,
                        admitted,
                        "{runtime}/{semantics} differs from its declared {capability} capability"
                    );
                }
            }
            table.push_str(if admitted { " yes |" } else { " no |" });
        }
        table.push('\n');
    }
    table
}

#[test]
fn every_runtime_is_run_or_named_with_a_reason() {
    let runtimes = runtimes();
    for (name, _) in NOT_RUN {
        assert!(
            runtimes.iter().any(|runtime| runtime == name),
            "{name} is not a runtime"
        );
    }
    assert!(runtimes.len() > NOT_RUN.len(), "some runtime must be run");
}

/// Only the dataflow runtime runs a lazy `if`; every other runtime that can
/// be started refuses it at admission, under every semantics.
#[test]
fn only_dataflow_runs_a_lazy_if() {
    for runtime in runtimes() {
        if NOT_RUN.iter().any(|(name, _)| *name == runtime) {
            continue;
        }
        let expected = if runtime == "dataflow" {
            Outcome::Admitted
        } else {
            Outcome::Refused
        };
        for semantics in SEMANTICS {
            assert_eq!(
                run(&runtime, semantics, RuntimeCapability::LazyIf),
                expected,
                "{runtime}/{semantics}"
            );
        }
    }
}

#[test]
fn the_documented_table_matches_what_the_runtimes_do() {
    const START: &str = "<!-- runtime-capabilities:start -->\n";
    const END: &str = "<!-- runtime-capabilities:end -->";
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/docs/src/reference/runtime-capabilities.md"
    );
    let page = std::fs::read_to_string(path).expect("the runtime capabilities page");
    let start = page.find(START).expect("start marker") + START.len();
    let end = page.find(END).expect("end marker");
    let observed = table();
    if page[start..end] != observed
        && std::env::var_os("CAPABILITY_TABLE").is_some_and(|value| value == "overwrite")
    {
        let updated = format!("{}{observed}{}", &page[..start], &page[end..]);
        std::fs::write(path, updated).expect("rewrite the runtime capabilities page");
        return;
    }
    assert_eq!(
        &page[start..end],
        observed,
        "the runtimes' behaviour changed; regenerate with \
         CAPABILITY_TABLE=overwrite cargo test --test runtime_capabilities"
    );
}
