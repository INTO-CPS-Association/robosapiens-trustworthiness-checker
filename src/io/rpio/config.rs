//! Configuration of the RPIO observation input sources: the types their
//! [`SourceConfig`] variants carry, their defaults and their validation.
//! The variants themselves stay in [`SourceConfig`] beside every other
//! transport, and `io::config` re-exports these types.

use serde::{Deserialize, Serialize};

use crate::VarName;
use crate::io::config::{SourceConfig, SourceId};

pub(crate) fn default_database() -> u32 {
    0
}

pub(crate) fn default_phase_stream() -> String {
    "maple:observation:phase".to_owned()
}

pub(crate) fn default_knowledge_stream() -> String {
    "maple:observation:knowledge".to_owned()
}

/// One step of a finite group schedule, as written in a step file line or
/// inline: the members whose next tick forms one logical tick, and the
/// "now" that tick must reach, if the schedule states it.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ReplayStepConfig {
    pub step: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub time: Option<serde_json::Number>,
}

/// Where a finite group's schedule comes from.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(untagged)]
pub enum ReplaySteps {
    /// A JSON Lines step file, captured beside the journal it schedules.
    File(String),
    /// Steps written in the configuration itself.
    Inline(Vec<ReplayStepConfig>),
}

/// Clock samples covering a prefix of the delivered capture. `through`
/// counts records; it is independent of immutable Knowledge write identities.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RpioReplaySample {
    pub time: serde_json::Number,
    pub through: usize,
    #[serde(default, skip_serializing_if = "is_false")]
    pub with_record: bool,
}

fn is_false(value: &bool) -> bool {
    !value
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(untagged)]
pub enum RpioReplaySamples {
    File(String),
    Inline(Vec<RpioReplaySample>),
}

/// Frozen extent and bytes of one journal capture. Entries correspond to the
/// configured files in order.
/// Record counts describe capture positions, never Knowledge write counters.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RpioCaptureCheck {
    pub records: usize,
    pub sha256: String,
    pub journal_clock: String,
}

fn validate_capture_checks(
    source: &str,
    files: &[String],
    checks: &[RpioCaptureCheck],
    clock: Option<&str>,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        checks.is_empty() || checks.len() == files.len(),
        "input source `{source}` capture_checks must name every file in configured order"
    );
    for check in checks {
        anyhow::ensure!(
            check.sha256.len() == 64 && check.sha256.bytes().all(|b| b.is_ascii_hexdigit()),
            "input source `{source}` capture SHA-256 must contain 64 hexadecimal digits"
        );
        anyhow::ensure!(
            !check.journal_clock.trim().is_empty(),
            "input source `{source}` capture journal_clock must not be empty"
        );
        if let Some(clock) = clock {
            anyhow::ensure!(
                check.journal_clock == clock,
                "input source `{source}` capture clock `{}` differs from journal_clock `{clock}`",
                check.journal_clock
            );
        }
    }
    Ok(())
}

/// Check one RPIO observation source's own fields; other source kinds have
/// none to check here. The caller checks that its variable is bound by no
/// other source.
pub(crate) fn validate_source(source: &SourceId, config: &SourceConfig) -> anyhow::Result<()> {
    match config {
        SourceConfig::RpioObservationFile {
            variable,
            journal_clock,
            files,
            capture_checks,
            ..
        } => {
            anyhow::ensure!(
                journal_clock
                    .as_deref()
                    .is_none_or(|clock| !clock.trim().is_empty()),
                "input source `{source}` has an empty journal_clock"
            );
            validate_capture_checks(source, files, capture_checks, journal_clock.as_deref())?;
            anyhow::ensure!(
                !variable.name().trim().is_empty(),
                "input source `{source}` has an empty observation variable"
            );
            anyhow::ensure!(
                !files.is_empty(),
                "input source `{source}` requires at least one observation file"
            );
            for path in files {
                anyhow::ensure!(
                    !path.trim().is_empty(),
                    "input source `{source}` has an empty observation file path"
                );
            }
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
            ..
        } => {
            validate_capture_checks(source, files, capture_checks, Some(journal_clock))?;
            if let Some(samples) = clock_samples {
                anyhow::ensure!(
                    clock_values.is_empty() && steps.is_none(),
                    "input source `{source}` clock_samples cannot be mixed with clock_values or steps"
                );
                match samples {
                    RpioReplaySamples::File(path) => anyhow::ensure!(
                        !path.trim().is_empty(),
                        "input source `{source}` has an empty clock sample file path"
                    ),
                    RpioReplaySamples::Inline(samples) => anyhow::ensure!(
                        samples
                            .iter()
                            .all(|s| s.time.as_f64().is_some_and(f64::is_finite)),
                        "input source `{source}` clock sample times must be finite"
                    ),
                }
            }
            validate_observation_binding(source, variable, domain.as_deref(), journal_clock)?;
            anyhow::ensure!(
                !files.is_empty(),
                "input source `{source}` requires at least one observation file"
            );
            for path in files {
                anyhow::ensure!(
                    !path.trim().is_empty(),
                    "input source `{source}` has an empty observation file path"
                );
            }
            anyhow::ensure!(
                clock_values
                    .iter()
                    .all(|value| value.as_f64().is_some_and(f64::is_finite)),
                "input source `{source}` clock values must be finite"
            );
            match steps {
                Some(ReplaySteps::File(path)) => anyhow::ensure!(
                    !path.trim().is_empty(),
                    "input source `{source}` has an empty step file path"
                ),
                Some(ReplaySteps::Inline(steps)) => {
                    for step in steps {
                        anyhow::ensure!(
                            step.time
                                .as_ref()
                                .is_none_or(|time| time.as_f64().is_some_and(f64::is_finite)),
                            "input source `{source}` step times must be finite"
                        );
                    }
                }
                None => {}
            }
        }
        SourceConfig::RpioObservation {
            variable,
            phase_stream,
            knowledge_stream,
            ..
        } => {
            anyhow::ensure!(
                !variable.name().trim().is_empty(),
                "input source `{source}` has an empty observation variable"
            );
            anyhow::ensure!(
                !phase_stream.trim().is_empty(),
                "input source `{source}` has an empty RPIO phase stream"
            );
            anyhow::ensure!(
                !knowledge_stream.trim().is_empty(),
                "input source `{source}` has an empty RPIO knowledge stream"
            );
            anyhow::ensure!(
                phase_stream != knowledge_stream,
                "input source `{source}` requires distinct RPIO phase and knowledge streams"
            );
        }
        SourceConfig::RpioObservationClock {
            variable,
            domain,
            journal_clock,
            phase_stream,
            knowledge_stream,
            clock_period_ms,
            ..
        } => {
            validate_observation_binding(source, variable, domain.as_deref(), journal_clock)?;
            anyhow::ensure!(
                !phase_stream.trim().is_empty() && !knowledge_stream.trim().is_empty(),
                "input source `{source}` has an empty RPIO stream"
            );
            anyhow::ensure!(
                phase_stream != knowledge_stream,
                "input source `{source}` requires distinct RPIO phase and knowledge streams"
            );
            anyhow::ensure!(
                clock_period_ms.is_none_or(|period| period > 0),
                "input source `{source}` clock_period_ms must be positive"
            );
            anyhow::ensure!(
                clock_period_ms.is_none() || journal_clock == "redis.server.time",
                "input source `{source}` samples the Redis server clock (`redis.server.time`), but its journal_clock is `{journal_clock}`"
            );
        }
        _ => {}
    }
    Ok(())
}

/// The checks every RPIO observation-plus-clock source shares: one named
/// variable, a nonempty domain if one is named, and a clock label.
fn validate_observation_binding(
    source: &SourceId,
    variable: &VarName,
    domain: Option<&str>,
    journal_clock: &str,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        !variable.name().trim().is_empty(),
        "input source `{source}` has an empty observation variable"
    );
    anyhow::ensure!(
        domain.is_none_or(|domain| !domain.trim().is_empty()),
        "input source `{source}` has an empty time `domain`"
    );
    anyhow::ensure!(
        !journal_clock.trim().is_empty(),
        "input source `{source}` has an empty `journal_clock`"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::config::InputConfigFile;

    fn input_config(json: &str) -> InputConfigFile {
        json5::from_str(json).expect("input config should deserialize")
    }

    #[test]
    fn frozen_capture_config_requires_a_check_for_each_file_and_the_bound_clock() {
        let text = r#"{sources:{trace:{kind:"rpio-observation-clock-file",variable:"observation",journal_clock:"fixture.journal",files:["trace.jsonl"],capture_checks:[{records:8,sha256:"SHA",journal_clock:"fixture.journal"}]}}}"#
            .replace("SHA", &"a".repeat(64));
        input_config(&text).validate().unwrap();
        for (invalid, expected) in [
            (
                text.replace(
                    "files:[\"trace.jsonl\"]",
                    "files:[\"trace.jsonl\",\"second.jsonl\"]",
                ),
                "every file",
            ),
            (text.replace(&"a".repeat(64), "short"), "64 hexadecimal"),
        ] {
            let error = input_config(&invalid).validate().unwrap_err().to_string();
            assert!(error.contains(expected), "{error}");
        }
        let invalid = text.replacen(
            "journal_clock:\"fixture.journal\"",
            "journal_clock:\"other.clock\"",
            1,
        );
        assert!(
            input_config(&invalid)
                .validate()
                .unwrap_err()
                .to_string()
                .contains("differs from journal_clock")
        );
    }

    #[test]
    fn observation_clock_file_binds_a_clock_and_takes_inline_or_file_steps() {
        let valid = input_config(
            r#"{sources:{trace:{kind:"rpio-observation-clock-file",variable:"observation",domain:"JournalTime",journal_clock:"fixture.journal",files:["trace.jsonl"],clock_values:[1,2.5],steps:[{step:["journal"]},{step:["journal","clock"],time:1}]}}}"#,
        );
        valid.validate().unwrap();
        let SourceConfig::RpioObservationClockFile { steps, .. } = &valid.sources["trace"] else {
            panic!("expected RPIO observation-clock file source")
        };
        let Some(ReplaySteps::Inline(steps)) = steps else {
            panic!("expected inline steps")
        };
        assert_eq!(steps[1].step, ["journal", "clock"]);

        let file = input_config(
            r#"{sources:{trace:{kind:"rpio-observation-clock-file",variable:"observation",journal_clock:"fixture.journal",files:["trace.jsonl"],steps:"trace.steps.jsonl"}}}"#,
        );
        file.validate().unwrap();
        assert!(matches!(
            &file.sources["trace"],
            SourceConfig::RpioObservationClockFile {
                steps: Some(ReplaySteps::File(_)),
                domain: None,
                ..
            }
        ));

        for (invalid, message) in [
            (
                r#"{sources:{trace:{kind:"rpio-observation-clock-file",variable:"observation",journal_clock:"",files:["trace.jsonl"]}}}"#,
                "journal_clock",
            ),
            (
                r#"{sources:{trace:{kind:"rpio-observation-clock-file",variable:"observation",domain:" ",journal_clock:"c",files:["trace.jsonl"]}}}"#,
                "domain",
            ),
            (
                r#"{sources:{trace:{kind:"rpio-observation-clock-file",variable:"observation",journal_clock:"c",files:["trace.jsonl"],steps:""}}}"#,
                "step file",
            ),
        ] {
            let error = input_config(invalid).validate().unwrap_err().to_string();
            assert!(error.contains(message), "{invalid}: {error}");
        }
        for unknown in [
            r#"{sources:{trace:{kind:"rpio-observation-clock-file",record_variable:"record",variable:"observation",journal_clock:"c",files:["trace.jsonl"]}}}"#,
            r#"{sources:{trace:{kind:"rpio-observation-clock-file",variable:"observation",journal_clock:"c",files:["trace.jsonl"],steps:[{step:["journal"],at:1}]}}}"#,
        ] {
            assert!(
                json5::from_str::<InputConfigFile>(unknown).is_err(),
                "accepted {unknown}"
            );
        }
    }

    #[test]
    fn rpio_observation_source_uses_defaults_and_rejects_bad_streams() {
        let config =
            input_config(r#"{sources:{journal:{kind:"rpio-observation",variable:"observation"}}}"#);
        config.validate().unwrap();
        let SourceConfig::RpioObservation {
            database,
            phase_stream,
            knowledge_stream,
            ..
        } = &config.sources["journal"]
        else {
            panic!("expected rpio-observation source")
        };
        assert_eq!(*database, 0);
        assert_eq!(phase_stream, "maple:observation:phase");
        assert_eq!(knowledge_stream, "maple:observation:knowledge");

        for json in [
            r#"{sources:{journal:{kind:"rpio-observation",variable:"x",phase_stream:""}}}"#,
            r#"{sources:{journal:{kind:"rpio-observation",variable:"x",knowledge_stream:""}}}"#,
            r#"{sources:{journal:{kind:"rpio-observation",variable:"x",phase_stream:"same",knowledge_stream:"same"}}}"#,
        ] {
            let config = input_config(json);
            assert!(config.validate().is_err(), "accepted {json}");
        }
    }

    #[test]
    fn live_observation_clock_requires_a_clock_label_and_positive_period() {
        let valid = input_config(
            r#"{sources:{journal:{kind:"rpio-observation-clock",variable:"observation",journal_clock:"redis.server.time",clock_period_ms:100}}}"#,
        );
        valid.validate().unwrap();
        let SourceConfig::RpioObservationClock {
            database,
            phase_stream,
            knowledge_stream,
            ..
        } = &valid.sources["journal"]
        else {
            panic!("expected live RPIO observation-clock source")
        };
        assert_eq!(*database, 0);
        assert_ne!(phase_stream, knowledge_stream);

        for invalid in [
            r#"{sources:{journal:{kind:"rpio-observation-clock",variable:"observation",journal_clock:"",clock_period_ms:100}}}"#,
            r#"{sources:{journal:{kind:"rpio-observation-clock",variable:"observation",journal_clock:"redis.server.time",clock_period_ms:0}}}"#,
        ] {
            assert!(
                input_config(invalid).validate().is_err(),
                "accepted {invalid}"
            );
        }
    }

    #[test]
    fn live_sources_accept_the_network_sources_retry() {
        for kind in [
            r#"kind:"rpio-observation",variable:"observation""#,
            r#"kind:"rpio-observation-clock",variable:"observation",journal_clock:"redis.server.time""#,
        ] {
            let default = input_config(&format!("{{sources:{{journal:{{{kind}}}}}}}"));
            default.validate().unwrap();
            let explicit = input_config(&format!(
                "{{sources:{{journal:{{{kind},retry:{{max_attempts:3,initial_delay_ms:10,max_delay_ms:40}}}}}}}}"
            ));
            explicit.validate().unwrap();
            let retry = |config: &InputConfigFile| match &config.sources["journal"] {
                SourceConfig::RpioObservation { retry, .. }
                | SourceConfig::RpioObservationClock { retry, .. } => *retry,
                _ => panic!("expected a live RPIO source"),
            };
            assert_eq!(retry(&default), None, "{kind}");
            let expected = crate::io::RetryPolicy::new(
                crate::io::RetryLimit::Attempts(3.try_into().unwrap()),
                std::time::Duration::from_millis(10),
                std::time::Duration::from_millis(40),
            )
            .unwrap();
            assert_eq!(retry(&explicit), Some(expected), "{kind}");
            let serialized = serde_json::to_value(&explicit).unwrap();
            assert_eq!(
                serialized["sources"]["journal"]["retry"]["max_delay_ms"],
                40
            );

            for invalid in [
                "retry:{initial_delay_ms:0,max_delay_ms:1}",
                "retry:{initial_delay_ms:5,max_delay_ms:4}",
                "retry:{attempts:2}",
            ] {
                let json = format!("{{sources:{{journal:{{{kind},{invalid}}}}}}}");
                assert!(
                    json5::from_str::<InputConfigFile>(&json).is_err(),
                    "accepted {json}"
                );
            }
        }
    }
}
