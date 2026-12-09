use std::path::Path;
use std::rc::Rc;
use std::time::Duration;

// #![deny(warnings)]
use ::core::cfg_select;
use anyhow::{self, Context};
use clap::{CommandFactory, FromArgMatches, error::ErrorKind, parser::ValueSource};
use mstlo::Variables;
use smol::LocalExecutor;
use tracing::{debug, info, warn};
use tracing_appender::non_blocking::WorkerGuard;
use tracing_subscriber::filter::EnvFilter;
use tracing_subscriber::{fmt, prelude::*};
use trustworthiness_checker::cli::adapters::{
    DistributionModeBuilder, RedisKnowledgeOverrides, apply_redis_knowledge_overrides,
    input_source, output_pipeline, redis_knowledge_config_from_cli,
};
use trustworthiness_checker::cli::diagnostics::{REPLACEMENT_LABEL, present_warnings};
use trustworthiness_checker::core::{Runtime, RuntimeSpec, Semantics};
use trustworthiness_checker::distributed::scheduling::dist_constraint_evaluator::dist_constraint_input_vars;
use trustworthiness_checker::io::{
    InputConfigFile, InputPipeline, InputPolicy, InputReduction, InputSource, InputSources,
    InputWindow, RedisKnowledgeConfig,
};
use trustworthiness_checker::lang::dsrv::modules::load_specification_file;
use trustworthiness_checker::lang::mstlo::MstloSpecification;
use trustworthiness_checker::runtime::GeneralRuntimeBuilder;
use trustworthiness_checker::runtime::builder::{
    DistributionMode, LangSpecification, prepare_replacement,
};
use trustworthiness_checker::runtime::mstlo::MstloTimedValue;
use trustworthiness_checker::{self as tc, Specification};
use trustworthiness_checker::{Value, VarName};

use macro_rules_attribute::apply;
use smol_macros::main as smol_main;
use trustworthiness_checker::cli::args::{Cli, InputWindowMode, Language, resolve_runtime};

#[cfg(feature = "jemalloc")]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[cfg(feature = "span-tracing")]
use tracing_subscriber::fmt::format::FmtSpan;

#[apply(smol_main)]
async fn main(executor: Rc<LocalExecutor<'static>>) -> anyhow::Result<()> {
    let mut cmd = Cli::command();
    let matches = cmd.clone().get_matches_from(std::env::args_os());
    let cli = Cli::from_arg_matches(&matches)
        .map_err(|e| anyhow::anyhow!(e.to_string()))
        .context("Failed to parse CLI arguments")?;
    cli.validate().context("Invalid CLI combination")?;

    let _log_guard = init_tracing(cli.log_file.as_deref())?;
    debug!("CLI arguments: {:?}", cli);

    let runtime_was_explicit = matches
        .value_source("runtime")
        .is_some_and(|source| source == ValueSource::CommandLine);
    let runtime = resolve_runtime(
        cli.language,
        cli.runtime,
        cli.execution_policy,
        runtime_was_explicit,
    )
    .unwrap_or_else(|error| {
        cmd.error(ErrorKind::ArgumentConflict, error.to_string())
            .exit()
    });

    if matches!(cli.language, Language::MSTLO) {
        return run_mstlo(executor, cli, runtime).await;
    }

    let builder = GeneralRuntimeBuilder::<LangSpecification, Value>::new().shutdown_timeout(
        cli.io_shutdown_timeout_ms
            .map(std::time::Duration::from_millis),
    );

    let mqtt_port = cli.mqtt_port;
    let redis_port = cli.redis_port;

    let builder = builder.executor(executor.clone());

    let builder = builder.semantics(cli.semantics);

    // A DSRV model and every live replacement are checked as the chosen
    // semantics requires, and their warnings shown, before any runtime sees
    // them.
    let builder = builder.prepare_replacement(move |source| {
        prepare_replacement(source, |warnings| {
            present_warnings(REPLACEMENT_LABEL, source, warnings)
        })
    });

    let builder = builder.runtime(runtime);

    let builder = if let Some(topic) = cli.reconf_topic.clone() {
        builder.reconf_topic(topic)
    } else {
        builder
    };

    let builder = builder.use_context_transfer(!cli.no_context_transfer);

    let builder = builder
        .scheduler_mode(cli.scheduler_communication())
        .mqtt_protocol(cli.mqtt_protocol());

    debug!("Choosing distribution mode");
    let dist_constraints = cli.distribution_constraints.clone();
    let distribution_mode_builder = DistributionModeBuilder::new(cli.distribution_mode.clone())
        .maybe_mqtt_port(mqtt_port)
        .maybe_local_node(cli.local_node.clone())
        .runtime(runtime)
        .maybe_dist_constraints(dist_constraints.clone())
        .dist_constraint_solver(cli.dist_constraint_solver)
        .ros_dist_graph_topic(cli.ros_dist_graph_topic.clone());
    debug!("Building distribution mode");
    let distribution_mode = distribution_mode_builder.build().await?;
    debug!(?distribution_mode, "Distribution mode built");
    let builder = builder.distribution_mode(distribution_mode);

    let program = load_specification_file(cli.model.as_str(), cli.dsrv_requested_dialect())
        .await
        // The source diagnostic already includes its complete message and location.
        .map_err(|error| anyhow::anyhow!(error.to_string()))
        .context("Model file could not be parsed")?;
    let model = program.specification;
    let experiments = model
        .source_context()
        .language()
        .experiment_names()
        .collect::<Vec<_>>();
    if !experiments.is_empty() {
        warn!(
            "running with experimental DSRV features, which may change without notice: {}",
            experiments.join(", ")
        );
    }
    info!(%model, "Parsed model");
    let (checked, warnings) = model.check_and_elaborate().into_parts();
    present_warnings(cli.model.as_str(), &program.root_source, &warnings)?;
    let model = checked.map_err(|errors| {
        let errors = errors
            .iter()
            .map(|error| format!("  {error}"))
            .collect::<Vec<_>>();
        anyhow::anyhow!("Model failed type checking:\n{}", errors.join("\n"))
    })?;

    // Localise the checked model to contain only the local variables (if
    // needed); localisation keeps every node's type, so it is not rechecked.
    let model = match &builder.distribution_mode {
        DistributionMode::LocalMonitor(locality_mode) => {
            debug!(?locality_mode, "Localising model");
            let model = model
                .try_localise(locality_mode)
                .context("Distributed model failed localisation")?;
            info!(?model, output_vars=?model.output_vars(), input_vars=?model.input_vars(), "Localised model");
            model
        }
        _ => model,
    };
    if cli.semantics == Semantics::Causal {
        return run_causal(executor, cli, model).await;
    }
    let model = LangSpecification::from(model);

    let builder = builder.model(model.clone());

    // Restrict distributed input subscriptions to constraint variables and their
    // true input dependencies without changing the language specification.
    let subscribed_input_vars = if matches!(runtime, RuntimeSpec::Distributed) {
        match (&dist_constraints, &model) {
            (Some(constraints), LangSpecification::Dsrv(model)) if !constraints.is_empty() => {
                let localized_constraint_vars: Vec<VarName> =
                    constraints.iter().cloned().map(VarName::from).collect();
                let localized = model
                    .try_localise(&localized_constraint_vars)
                    .context("Distribution constraints failed localisation")?;
                let mut input_vars = localized.input_vars().clone();
                input_vars.extend(dist_constraint_input_vars(
                    model.source().unchecked(),
                    &localized_constraint_vars,
                ));
                input_vars
            }
            _ => model.input_vars(),
        }
    } else {
        model.input_vars()
    };

    info!(
        input_vars = ?subscribed_input_vars,
        "Input variables selected for subscription"
    );

    // Configure the reusable input pipeline. Resource acquisition happens in
    // `build`, after the model's requested variables are known.
    let input_pipeline = configure_input_pipeline::<Value>(
        cli.input_mode.clone(),
        executor.clone(),
        mqtt_port,
        redis_port,
        cli.mqtt_protocol(),
        Some(InputSource::<Value>::redis_knowledge),
        &cli,
    )?;
    let builder = if matches!(
        runtime,
        RuntimeSpec::ReconfSemiSync | RuntimeSpec::ReconfDataflow(_)
    ) {
        builder.input_pipeline(input_pipeline)?
    } else if matches!(model, LangSpecification::Dsrv(_)) {
        // The builder binds typed sources to the model's declared input
        // types before it opens them.
        builder
            .input_pipeline(input_pipeline)?
            .input_variables(subscribed_input_vars)
    } else {
        builder.input(
            input_pipeline
                .build(subscribed_input_vars)
                .await
                .context("Input stream could not be built")?,
        )
    };

    let output_pipeline = output_pipeline::<Value>(
        cli.output_selection.clone(),
        executor.clone(),
        mqtt_port,
        redis_port,
        cli.mqtt_protocol(),
    )?;
    let output_pipeline = output_pipeline.with_executor(executor.clone());
    let builder = builder.output_pipeline(output_pipeline);

    // Create the runtime
    let monitor = builder.build().await?;

    monitor.run().await
}

async fn run_causal(
    executor: Rc<LocalExecutor<'static>>,
    cli: Cli,
    model: tc::lang::dsrv::ElaboratedDsrvSpecification,
) -> anyhow::Result<()> {
    use tc::causal::{CausalSet, CausalValue};
    use tc::semantics::CausalRuntimeBuilder;

    tc::core::ensure_runtime_support(
        &model,
        tc::core::RuntimeCapabilities::NONE,
        "causal semi-sync",
    )?;
    let pipeline = output_pipeline::<CausalValue<CausalSet>>(
        cli.output_selection.clone(),
        executor.clone(),
        cli.mqtt_port,
        cli.redis_port,
        cli.mqtt_protocol(),
    )?
    .with_shutdown_timeout(cli.io_shutdown_timeout_ms.map(Duration::from_millis));
    let resolved = pipeline.resolve(model.output_vars(), model.aux_vars(), None)?;
    let input_pipeline = configure_input_pipeline::<Value>(
        cli.input_mode.clone(),
        executor.clone(),
        cli.mqtt_port,
        cli.redis_port,
        cli.mqtt_protocol(),
        Some(InputSource::<Value>::redis_knowledge),
        &cli,
    )?;
    let mut writer = pipeline
        .open(resolved)
        .await
        .context("Causal output could not be opened")?;
    let input = match input_pipeline.build(model.input_vars().clone()).await {
        Ok(input) => input,
        Err(error) => {
            let error = error.context("Causal input could not be opened");
            return Err(
                match writer.shutdown_deadline().timeout(writer.close()).await {
                    Ok(Ok(())) => error,
                    Ok(Err(cleanup)) => {
                        error.context(format!("also failed to close causal output: {cleanup}"))
                    }
                    Err(timeout) => error.context(format!("closing causal output: {timeout}")),
                },
            );
        }
    };
    let monitor = CausalRuntimeBuilder::new()
        .executor(executor)
        .model(model)
        .input(input)
        .output_writer(writer)
        .build()
        .await?;
    monitor.run().await
}

async fn run_mstlo(
    executor: Rc<LocalExecutor<'static>>,
    cli: Cli,
    runtime: RuntimeSpec,
) -> anyhow::Result<()> {
    let RuntimeSpec::Mstlo(execution_policy) = runtime else {
        anyhow::bail!("MSTLO CLI configuration requires RuntimeSpec::Mstlo")
    };

    let model: MstloSpecification = tc::lang::mstlo::parse_file(cli.model.as_str())
        .await
        .context("MSTLO model file could not be parsed")?;
    info!(%model, "Parsed MSTLO model");

    let input_pipeline = configure_input_pipeline::<MstloTimedValue>(
        cli.input_mode.clone(),
        executor.clone(),
        cli.mqtt_port,
        cli.redis_port,
        cli.mqtt_protocol(),
        None,
        &cli,
    )?;

    let input = input_pipeline
        .build(model.input_vars())
        .await
        .context("MSTLO input stream could not be built")?;
    let output_pipeline = output_pipeline::<MstloTimedValue>(
        cli.output_selection.clone(),
        executor.clone(),
        cli.mqtt_port,
        cli.redis_port,
        cli.mqtt_protocol(),
    )?;
    let output_pipeline = output_pipeline.with_executor(executor.clone());

    let builder = GeneralRuntimeBuilder::<MstloSpecification, MstloTimedValue>::new()
        .shutdown_timeout(
            cli.io_shutdown_timeout_ms
                .map(std::time::Duration::from_millis),
        )
        .executor(executor)
        .model(model)
        .input(input)
        .output_pipeline(output_pipeline)
        .runtime(RuntimeSpec::Mstlo(execution_policy))
        .semantics(cli.semantics)
        .mstlo_algorithm(cli.mstlo_algorithm)
        .mstlo_synchronization_strategy(cli.mstlo_synchronization)
        .mstlo_variables(parse_mstlo_variables(cli.mstlo_vars.as_deref())?);

    let monitor = builder.build().await?;
    monitor.run().await
}

fn configure_input_pipeline<V>(
    input_mode: trustworthiness_checker::cli::args::InputMode,
    executor: Rc<LocalExecutor<'static>>,
    mqtt_port: Option<u16>,
    redis_port: Option<u16>,
    mqtt_protocol: trustworthiness_checker::io::mqtt::MqttProtocol,
    redis_knowledge_builder: Option<fn(RedisKnowledgeConfig) -> InputSource<V>>,
    cli: &Cli,
) -> anyhow::Result<InputPipeline<V>>
where
    V: trustworthiness_checker::core::FileInputValue
        + trustworthiness_checker::core::RosStreamValue
        + 'static,
{
    let overrides = RedisKnowledgeOverrides::from_cli(cli);
    let mut pipeline = if let Some(path) = &input_mode.input_config {
        let contents = std::fs::read_to_string(path)
            .with_context(|| format!("input config {path:?} could not be read"))?;
        let mut config: InputConfigFile =
            json5::from_str(&contents).context("input config JSON5 could not be parsed")?;
        apply_redis_knowledge_overrides(&mut config, &overrides)?;
        let sources = InputSources::<V>::from_config(
            config,
            executor.clone(),
            mqtt_port,
            redis_port,
            mqtt_protocol,
        )?;
        InputPipeline::from_sources(sources)
    } else if input_mode.redis_knowledge_input {
        let Some(redis_knowledge_builder) = redis_knowledge_builder else {
            anyhow::bail!(
                "Redis knowledge input produces ordinary `Value` input and is unsupported for MSTLO"
            );
        };
        let config = redis_knowledge_config_from_cli(redis_port, &overrides)?;
        InputPipeline::new(redis_knowledge_builder(config))
    } else {
        InputPipeline::new(input_source(
            input_mode,
            executor.clone(),
            mqtt_port,
            redis_port,
            mqtt_protocol,
        )?)
    };

    if let Some(window_ms) = cli.input_window_ms {
        let window = InputWindow::new(
            Some(Duration::from_millis(window_ms)),
            cli.input_window_update_limit,
        )?;
        pipeline = pipeline.with_policy(
            match cli.input_window_mode.unwrap_or(InputWindowMode::Batch) {
                InputWindowMode::Batch => InputPolicy::Batch(window),
                InputWindowMode::AtomicStep => InputPolicy::WindowToStep {
                    window,
                    reduction: InputReduction::LastUpdateWins,
                },
            },
        )?;
    } else if cli.input_window_update_limit.is_some() {
        let window = InputWindow::new(None, cli.input_window_update_limit)?;
        pipeline = pipeline.with_policy(
            match cli.input_window_mode.unwrap_or(InputWindowMode::Batch) {
                InputWindowMode::Batch => InputPolicy::Batch(window),
                InputWindowMode::AtomicStep => InputPolicy::WindowToStep {
                    window,
                    reduction: InputReduction::LastUpdateWins,
                },
            },
        )?;
    }
    Ok(pipeline.with_executor(executor))
}

fn parse_mstlo_variables(bindings: Option<&[String]>) -> anyhow::Result<Variables> {
    let variables = Variables::new();
    for binding in bindings.unwrap_or(&[]) {
        let (name, value) = binding.split_once('=').ok_or_else(|| {
            anyhow::anyhow!("MSTLO variable binding `{binding}` must have format name=value")
        })?;
        anyhow::ensure!(
            !name.trim().is_empty(),
            "MSTLO variable name cannot be empty"
        );
        let value = value.trim().parse::<f64>().with_context(|| {
            format!(
                "MSTLO variable `{}` value `{}` is not a valid float",
                name.trim(),
                value.trim()
            )
        })?;
        let name = Box::leak(name.trim().to_string().into_boxed_str()) as &'static str;
        variables.set(name, value);
    }
    Ok(variables)
}

fn init_tracing(log_file: Option<&str>) -> anyhow::Result<WorkerGuard> {
    let (writer, guard) = match log_file {
        Some(path) => {
            let path = Path::new(path);
            if let Some(parent) = path.parent() {
                if !parent.as_os_str().is_empty() {
                    anyhow::ensure!(
                        parent.exists(),
                        "Log directory does not exist: {}",
                        parent.display()
                    );
                    anyhow::ensure!(
                        parent.is_dir(),
                        "Log path parent is not a directory: {}",
                        parent.display()
                    );
                }
            }
            let file = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(path)?;
            tracing_appender::non_blocking(file)
        }
        None => tracing_appender::non_blocking(std::io::stderr()),
    };

    let fmt_layer = cfg_select! {
        feature = "span-tracing" => {
            fmt::layer()
                .with_writer(writer)
                .with_span_events(FmtSpan::FULL)
                .with_file(true)
                .with_line_number(true)
        },
        _ => {
            fmt::layer()
                .with_writer(writer)
                .with_file(true)
                .with_line_number(true)
        },
    };

    tracing_subscriber::registry()
        .with(fmt_layer)
        .with(EnvFilter::from_default_env())
        .init();

    Ok(guard)
}
