//! The RPIO observation sources as the input factory holds, binds and opens
//! them: finite replay of journal files, with or without clock samples, and
//! live Redis journals, with or without periodic clock samples. Each
//! delivers one variable in the ordinary [`Value`] domain.

use std::any::{Any, TypeId};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use futures::StreamExt;

use crate::core::{InputStream, REDIS_HOSTNAME, StreamType, Value, VarName};
use crate::io::RetryPolicy;
use crate::io::config::{RpioCaptureCheck, SourceConfig};
#[cfg(feature = "redis")]
use crate::utils::cancellation_token::CancellationToken;

use super::observation_clock::{FiniteObservationClock, JournalBinding, LiveObservationClock};
use super::{JournalDecoder, RecordTypes, UNLABELLED_CLOCK};

/// One configured RPIO observation source, as yet unopened.
#[derive(Clone, Debug)]
pub(crate) enum RpioSource {
    ObservationFile {
        variable: VarName,
        /// The clock that stamped the journal, whose records name none.
        journal_clock: Option<String>,
        files: Vec<String>,
        capture_checks: Vec<RpioCaptureCheck>,
        /// The application types records are read against, once bound.
        types: Arc<RecordTypes>,
    },
    ObservationClockFile(FiniteObservationClock),
    Observation {
        host: String,
        port: Option<u16>,
        database: u32,
        variable: VarName,
        phase_stream: String,
        knowledge_stream: String,
        retry: RetryPolicy,
        /// The application types records are read against, once bound.
        types: Arc<RecordTypes>,
    },
    ObservationClock(LiveObservationClock),
}

impl RpioSource {
    /// The source a validated RPIO observation configuration describes, for
    /// an input pipeline of value domain `V`. Redis sources default to the
    /// configured Redis port.
    ///
    /// # Panics
    ///
    /// If `config` is not one of the RPIO observation kinds.
    pub(crate) fn from_config<V: 'static>(
        config: SourceConfig,
        redis_port: Option<u16>,
    ) -> anyhow::Result<Self> {
        match config {
            SourceConfig::RpioObservationFile {
                variable,
                journal_clock,
                files,
                capture_checks,
            } => {
                ensure_value_domain::<V>("RPIO observation file")?;
                Ok(Self::ObservationFile {
                    variable,
                    journal_clock,
                    files,
                    capture_checks,
                    types: Default::default(),
                })
            }
            SourceConfig::RpioObservationClockFile {
                variable,
                domain,
                journal_clock,
                files,
                capture_checks,
                clock_values,
                clock_samples,
                steps,
            } => {
                ensure_value_domain::<V>("RPIO observation-clock file")?;
                Ok(Self::ObservationClockFile(FiniteObservationClock {
                    binding: JournalBinding {
                        variable,
                        domain: domain.map(Into::into),
                        journal_clock: journal_clock.into(),
                        types: Default::default(),
                    },
                    files,
                    capture_checks,
                    clock_values: clock_values
                        .into_iter()
                        .map(|value| {
                            value
                                .as_f64()
                                .expect("validated observation clock value is finite")
                        })
                        .collect(),
                    clock_samples,
                    steps,
                }))
            }
            SourceConfig::RpioObservation {
                host,
                port,
                database,
                retry,
                variable,
                phase_stream,
                knowledge_stream,
            } => {
                ensure_value_domain::<V>("RPIO observation")?;
                Ok(Self::Observation {
                    host: host.unwrap_or_else(|| REDIS_HOSTNAME.to_owned()),
                    port: port.or(redis_port),
                    database,
                    variable,
                    phase_stream,
                    knowledge_stream,
                    retry: retry.unwrap_or_else(RetryPolicy::input_default),
                    types: Default::default(),
                })
            }
            SourceConfig::RpioObservationClock {
                host,
                port,
                database,
                retry,
                variable,
                domain,
                journal_clock,
                phase_stream,
                knowledge_stream,
                clock_period_ms,
            } => {
                ensure_value_domain::<V>("RPIO observation-clock")?;
                Ok(Self::ObservationClock(LiveObservationClock {
                    binding: JournalBinding {
                        variable,
                        domain: domain.map(Into::into),
                        journal_clock: journal_clock.into(),
                        types: Default::default(),
                    },
                    host: host.unwrap_or_else(|| REDIS_HOSTNAME.to_owned()),
                    port: port.or(redis_port),
                    database,
                    phase_stream,
                    knowledge_stream,
                    period: clock_period_ms.map(std::time::Duration::from_millis),
                    retry: retry.unwrap_or_else(RetryPolicy::input_default),
                }))
            }
            _ => unreachable!("only RPIO observation configurations describe an RPIO source"),
        }
    }

    /// The one variable the source delivers.
    pub(crate) fn variable(&self) -> &VarName {
        match self {
            Self::ObservationFile { variable, .. } | Self::Observation { variable, .. } => variable,
            Self::ObservationClockFile(source) => &source.binding.variable,
            Self::ObservationClock(source) => &source.binding.variable,
        }
    }

    /// Whether the source replays files to EOF rather than following a live
    /// journal.
    pub(crate) fn is_finite(&self) -> bool {
        matches!(
            self,
            Self::ObservationFile { .. } | Self::ObservationClockFile(_)
        )
    }

    /// Bind the source to what the specification declares for its variable;
    /// see [`InputSources::bind_declared_types`](crate::io::InputSources::bind_declared_types).
    pub(crate) fn bind_declared_types(
        &mut self,
        declared: &BTreeMap<VarName, StreamType>,
    ) -> anyhow::Result<()> {
        let binding = match self {
            Self::ObservationFile {
                variable, types, ..
            }
            | Self::Observation {
                variable, types, ..
            } => {
                if let Some(declared) = declared.get(variable) {
                    *types = Arc::new(RecordTypes::of_record(declared));
                }
                return Ok(());
            }
            Self::ObservationClockFile(source) => &mut source.binding,
            Self::ObservationClock(source) => &mut source.binding,
        };
        if let Some(declared) = declared.get(&binding.variable) {
            binding.bind_declared(declared)?;
        }
        Ok(())
    }

    /// Open a finite replay. A live journal is opened only with its drain
    /// control, by `open_live`.
    pub(crate) fn open<V: 'static>(
        self,
        variables: &BTreeSet<VarName>,
    ) -> anyhow::Result<InputStream<V>> {
        match self {
            Self::ObservationFile {
                variable,
                journal_clock,
                files,
                capture_checks,
                types,
            } => {
                anyhow::ensure!(
                    variables.len() == 1 && variables.contains(&variable),
                    "RPIO observation file source must bind only its configured variable `{variable}`"
                );
                // A record names no clock: the configured one, a
                // frozen capture's, or else an explicitly unlabelled one.
                let journal_clock = journal_clock
                    .or_else(|| {
                        capture_checks
                            .first()
                            .map(|check| check.journal_clock.clone())
                    })
                    .unwrap_or_else(|| UNLABELLED_CLOCK.to_owned());
                let decoder = JournalDecoder::new(types, Some(journal_clock.into()));
                ensure_value_domain::<V>("RPIO observation file")?;
                let batches = super::observation_file::read_files(
                    &files,
                    variable,
                    &decoder,
                    &capture_checks,
                )?;
                Ok(value_stream(
                    Box::pin(futures::stream::iter(batches.into_iter().map(Ok))),
                    "RPIO observation file",
                ))
            }
            Self::ObservationClockFile(source) => {
                let variable = &source.binding.variable;
                anyhow::ensure!(
                    variables.len() == 1 && variables.contains(variable),
                    "RPIO observation-clock file source must bind only its configured variable `{variable}`"
                );
                ensure_value_domain::<V>("RPIO observation-clock file")?;
                Ok(value_stream(source.open()?, "RPIO observation-clock file"))
            }
            #[cfg(feature = "redis")]
            Self::Observation { .. } | Self::ObservationClock(_) => {
                anyhow::bail!("a live RPIO journal is opened with its drain control")
            }
            #[cfg(not(feature = "redis"))]
            Self::Observation {
                host,
                port,
                database,
                phase_stream,
                knowledge_stream,
                retry,
                ..
            } => {
                let _ = (host, port, database, phase_stream, knowledge_stream, retry);
                anyhow::bail!("Redis support not enabled")
            }
            #[cfg(not(feature = "redis"))]
            Self::ObservationClock(LiveObservationClock {
                host,
                port,
                database,
                phase_stream,
                knowledge_stream,
                period,
                retry,
                ..
            }) => {
                let _ = (
                    host,
                    port,
                    database,
                    phase_stream,
                    knowledge_stream,
                    period,
                    retry,
                );
                anyhow::bail!("Redis support not enabled")
            }
        }
    }

    /// Open a live journal together with the signal that stops it fetching,
    /// after which it drains what it holds; `None` for a finite replay.
    #[cfg(feature = "redis")]
    pub(crate) async fn open_live<V: 'static>(
        &self,
        variables: &BTreeSet<VarName>,
    ) -> anyhow::Result<Option<(InputStream<V>, CancellationToken)>> {
        let (values, stop, what) = match self {
            Self::ObservationFile { .. } | Self::ObservationClockFile(_) => return Ok(None),
            Self::Observation {
                host,
                port,
                database,
                variable,
                phase_stream,
                knowledge_stream,
                retry,
                types,
            } => {
                ensure_binds_only(variables, variable)?;
                ensure_value_domain::<V>("RPIO observation")?;
                let (values, stop) = super::observation_redis::open(
                    host.clone(),
                    *port,
                    *database,
                    phase_stream.clone(),
                    knowledge_stream.clone(),
                    variable.clone(),
                    // Each entry's envelope names the clock that stamped it.
                    JournalDecoder::new(types.clone(), None),
                    *retry,
                )
                .await?;
                (values, stop, "RPIO observation")
            }
            Self::ObservationClock(source) => {
                ensure_binds_only(variables, &source.binding.variable)?;
                ensure_value_domain::<V>("RPIO observation-clock")?;
                let (values, stop) = source.clone().open().await?;
                (values, stop, "RPIO observation-clock")
            }
        };
        Ok(Some((value_stream(values, what), stop)))
    }
}

#[cfg(feature = "redis")]
fn ensure_binds_only(variables: &BTreeSet<VarName>, variable: &VarName) -> anyhow::Result<()> {
    anyhow::ensure!(
        variables.len() == 1 && variables.contains(variable),
        "RPIO observation source must bind only `{variable}`"
    );
    Ok(())
}

/// Refuse an input pipeline whose value domain is not [`Value`], which every
/// RPIO observation source produces.
fn ensure_value_domain<V: 'static>(what: &str) -> anyhow::Result<()> {
    anyhow::ensure!(
        TypeId::of::<V>() == TypeId::of::<Value>(),
        "{what} input produces ordinary `Value` input and is unsupported for MSTLO or other non-Value input domains"
    );
    Ok(())
}

/// A `Value` stream as the stream of the requested value domain, which a
/// caller has already checked is `Value`.
fn value_stream<V: 'static>(mut values: InputStream<Value>, what: &'static str) -> InputStream<V> {
    Box::pin(async_stream::try_stream! {
        while let Some(batch) = values.next().await {
            let batch = batch?.try_map_values(|value| {
                let value: Box<dyn Any> = Box::new(value);
                value
                    .downcast::<V>()
                    .map(|value| *value)
                    .map_err(|_| anyhow::anyhow!("{what} value-domain conversion failed"))
            })?;
            yield batch;
        }
    })
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::rc::Rc;

    use futures::StreamExt;
    use smol::LocalExecutor;

    use crate::core::{Value, VarName};
    use crate::io::config::InputConfigFile;
    use crate::io::mqtt::MqttProtocol;
    use crate::io::{InputPipeline, InputSources};

    #[test]
    fn live_sources_retry_like_the_other_network_sources() {
        use super::RpioSource;
        use crate::io::RetryPolicy;
        use crate::io::config::SourceConfig;

        let source = |json: &str| {
            let config: InputConfigFile = json5::from_str(json).unwrap();
            config.validate().unwrap();
            let config: SourceConfig = config.sources["journal"].clone();
            RpioSource::from_config::<Value>(config, None).unwrap()
        };
        let retry = |source: RpioSource| match source {
            RpioSource::Observation { retry, .. } => retry,
            RpioSource::ObservationClock(source) => source.retry,
            _ => panic!("expected a live RPIO source"),
        };
        for kind in [
            r#"kind:"rpio-observation",variable:"observation""#,
            r#"kind:"rpio-observation-clock",variable:"observation",journal_clock:"redis.server.time""#,
        ] {
            assert_eq!(
                retry(source(&format!("{{sources:{{journal:{{{kind}}}}}}}"))),
                RetryPolicy::input_default(),
                "{kind}"
            );
            let explicit = retry(source(&format!(
                "{{sources:{{journal:{{{kind},retry:{{max_attempts:2,initial_delay_ms:7,max_delay_ms:9}}}}}}}}"
            )));
            assert_eq!(
                (explicit.initial_backoff(), explicit.max_backoff()),
                (
                    std::time::Duration::from_millis(7),
                    std::time::Duration::from_millis(9)
                ),
                "{kind}"
            );
        }
    }

    #[test]
    fn configured_rpio_observation_file_is_a_finite_value_source() {
        let path = std::env::temp_dir().join(format!(
            "tc-rpio-config-{}-{}.jsonl",
            std::process::id(),
            line!()
        ));
        std::fs::write(
            &path,
            r#"{"schema_version":2,"$tag":"Knowledge","payload":{"version":{"ref":{"store_epoch":"E","global_write_sequence":1,"key":"K"},"value":{"$tag":"K","payload":{"n":7}},"written_by":{"$tag":"External","payload":{"name":"test"}}},"arrival":{"journal_time":1.0}}}
"#,
        )
        .unwrap();
        let config: InputConfigFile = json5::from_str(&format!(
            r#"{{ sources: {{ journal: {{ kind: "rpio-observation-file", variable: "observation", files: [{}] }} }} }}"#,
            serde_json::to_string(&path.display().to_string()).unwrap()
        ))
        .unwrap();
        let sources = InputSources::<Value>::from_config(
            config,
            Rc::new(LocalExecutor::new()),
            None,
            None,
            MqttProtocol::default(),
        )
        .unwrap();
        smol::block_on(async {
            let input = InputPipeline::from_sources(sources)
                .build(BTreeSet::from([VarName::new("observation")]))
                .await
                .unwrap();
            let mut drain = input.into_drain();
            let batch = drain.next().await.unwrap().unwrap();
            assert_eq!((batch.tick_count(), batch.update_count()), (1, 1));
            assert!(drain.next().await.is_none());
        });
        let _ = std::fs::remove_file(path);
    }

    /// Without Redis support, a live journal is refused as the other Redis
    /// sources are.
    #[cfg(not(feature = "redis"))]
    #[test]
    fn live_sources_need_redis_support() {
        for kind in [
            r#"kind:"rpio-observation",variable:"observation""#,
            r#"kind:"rpio-observation-clock",variable:"observation",journal_clock:"redis.server.time""#,
        ] {
            let config: InputConfigFile =
                json5::from_str(&format!("{{sources:{{journal:{{{kind}}}}}}}")).unwrap();
            let executor = Rc::new(LocalExecutor::new());
            let sources = InputSources::<Value>::from_config(
                config,
                executor.clone(),
                None,
                None,
                MqttProtocol::default(),
            )
            .unwrap();
            let error = smol::block_on(
                InputPipeline::from_sources(sources)
                    .with_executor(executor)
                    .build(BTreeSet::from([VarName::new("observation")])),
            )
            .err()
            .unwrap_or_else(|| panic!("{kind} opened without Redis support"));
            assert!(
                format!("{error:#}").contains("Redis support not enabled"),
                "{kind}: {error:#}"
            );
        }
    }
}
