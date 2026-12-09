//! RPIO journal records and clock samples as one typed observation input.
//!
//! The composed source delivers one input variable whose every tick is the
//! DSRV value `rpio::journal::timing::Observation<K, E, M, D>`:
//!
//! ```text
//! Struct<record: Option<TimedValue<Record<K, E, M>, D>>,
//!        clock: Option<ClockSample<D>>>
//! ```
//!
//! A record arrives with its journal admission time as `record.time`, a
//! `std::time::Instant<D>`; the record itself is unchanged, so its
//! `arrival.journal_time` is the same instant as a `Float`. A clock sample
//! carries its clock, its instant and how it was taken. A tick with no
//! record has `record = None`, never a repetition of the last record.
//!
//! The source is bound ([`JournalBinding`]) to one domain `D`, named by the
//! specification's declaration of the input or by configuration, and to the
//! label of the clock that stamps journal times. A live journal entry
//! carrying another label is an input error at that entry. A record carries
//! no label, so the binding supplies it. Records are read by one
//! [`JournalDecoder`](super::JournalDecoder) per journal.
//!
//! Finite replay uses a schedule of journal records and clock samples. Live
//! input delivers each record and each covered Redis-server clock sample on
//! a separate tick.

use std::sync::Arc;

use anyhow::Context;
use ecow::EcoString;

use crate::core::time::{ClockId, ClockSample, SampleOrigin, SecondsDomain};
use crate::core::{InputBatch, InputStream, StreamType, UnionValue, Value, ValueMap, VarName};
use crate::io::config::ReplaySteps;

use super::decoder::JournalDecoder;
use super::model::DecodedRecord;
use super::replay_steps::{self, Contribution, ObservationTick};
use super::wire::RecordTypes;

/// What binds a composed source to the specification: its variable, the
/// time domain of its instants, the clock that stamps journal times, and the
/// application types its records are read against.
#[derive(Clone, Debug)]
pub(crate) struct JournalBinding {
    pub variable: VarName,
    /// The canonical spelling of the domain marker `D`, once known.
    pub domain: Option<EcoString>,
    pub journal_clock: EcoString,
    /// The application types records are decoded against, from the declared
    /// type once bound; undeclared before.
    pub types: Arc<RecordTypes>,
}

impl JournalBinding {
    /// The bound domain. A source opened without one has nothing to brand
    /// its instants with, so it is refused before it reads anything.
    pub(crate) fn domain(&self) -> anyhow::Result<SecondsDomain> {
        let marker = self.domain.as_ref().with_context(|| {
            format!(
                "RPIO observation-clock input `{}` has no time domain: declare the input's type \
                 as an Observation over std::time::Instant<D>, or name D as `domain` in its \
                 source configuration",
                self.variable
            )
        })?;
        Ok(SecondsDomain::new(marker.clone()))
    }

    /// Bind the domain the specification declares for this source's
    /// variable. A configured domain must agree with the declaration; a
    /// declaration that names no instant type leaves the binding as it is.
    pub(crate) fn bind_declared(&mut self, declared: &StreamType) -> anyhow::Result<()> {
        // Application values are read against the declared K, E and M.
        self.types = Arc::new(RecordTypes::of_observation(declared));
        let Some(marker) = declared_domain(declared).with_context(|| {
            format!(
                "the declared type of RPIO observation input `{}` cannot carry this source's \
                 instants",
                self.variable
            )
        })?
        else {
            return Ok(());
        };
        match &self.domain {
            Some(configured) if *configured != marker => anyhow::bail!(
                "RPIO observation input `{}` is declared over time domain `{marker}`, but its \
                 source configuration binds domain `{configured}`",
                self.variable
            ),
            _ => self.domain = Some(marker),
        }
        Ok(())
    }

    /// A decoder for one journal read against this binding's types and clock.
    pub(crate) fn decoder(&self) -> JournalDecoder {
        JournalDecoder::new(self.types.clone(), Some(self.journal_clock.clone()))
    }
}

/// The domain marker an observation type declares through the instants of
/// its record and clock sample, if it declares one.
fn declared_domain(declared: &StreamType) -> anyhow::Result<Option<EcoString>> {
    let instant_of = |field: &str| -> Option<&StreamType> {
        let StreamType::Union(option) = struct_field(declared, field)? else {
            return None;
        };
        let some = option
            .alternatives()
            .iter()
            .find(|alternative| alternative.tag() == "Some")?;
        let crate::core::UnionPayload::Of(payload) = some.payload() else {
            return None;
        };
        struct_field(payload, "time")
    };
    let mut found: Option<EcoString> = None;
    for field in ["record", "clock"] {
        let Some(instant) = instant_of(field) else {
            continue;
        };
        let Some(marker) = SecondsDomain::marker_of_instant(instant)? else {
            continue;
        };
        match &found {
            Some(previous) if *previous != marker => anyhow::bail!(
                "its record instants are in domain `{previous}` and its clock instants in `{marker}`"
            ),
            _ => found = Some(marker),
        }
    }
    Ok(found)
}

fn struct_field<'a>(ty: &'a StreamType, name: &str) -> Option<&'a StreamType> {
    let StreamType::Struct(fields, _) = ty else {
        return None;
    };
    fields
        .iter()
        .find(|(field, _)| field == name)
        .map(|(_, ty)| ty)
}

fn option(value: Option<Value>) -> Value {
    UnionValue::new(if value.is_some() { "Some" } else { "None" }, value).into()
}

/// `TimedValue<Record, D>`: the record and its admission instant.
fn timed_record(domain: &SecondsDomain, time: f64, record: Value) -> Value {
    Value::Map(ValueMap::from([
        ("time".into(), domain.instant(time)),
        ("value".into(), record),
    ]))
}

/// One tick of the observation input, from what the tick's contributions
/// wrote.
impl ObservationTick {
    fn into_value(self) -> Value {
        Value::Map(ValueMap::from([
            ("record".into(), option(self.record)),
            ("clock".into(), option(self.clock)),
        ]))
    }
}

/// A journal record as a contribution to one tick. Only a phase record
/// advances "now"; Knowledge and incomplete records do not.
fn record_tick(domain: &SecondsDomain, record: DecodedRecord) -> Contribution {
    let is_phase = matches!(record.value(), Value::Union(record) if record.tag() == "Phase");
    let time = record.admitted_at().time;
    Contribution {
        value: timed_record(domain, time, record.into_value()),
        advances_now_to: is_phase.then_some(time),
    }
}

/// A clock sample as a contribution to one tick, advancing "now".
fn clock_tick(domain: &SecondsDomain, sample: &ClockSample<SecondsDomain>) -> Contribution {
    Contribution {
        value: sample.to_value(domain),
        advances_now_to: Some(sample.time),
    }
}

/// A finite composed source: journal files and replayed clock samples.
#[derive(Clone, Debug)]
pub(crate) struct FiniteObservationClock {
    pub binding: JournalBinding,
    pub files: Vec<String>,
    pub capture_checks: Vec<crate::io::config::RpioCaptureCheck>,
    pub clock_values: Vec<f64>,
    pub clock_samples: Option<crate::io::config::RpioReplaySamples>,
    pub steps: Option<ReplaySteps>,
}

impl FiniteObservationClock {
    fn records(&self) -> anyhow::Result<Vec<super::observation_file::FileRecord>> {
        for check in &self.capture_checks {
            anyhow::ensure!(
                check.journal_clock.as_str() == self.binding.journal_clock.as_str(),
                "RPIO capture clock `{}` differs from configured journal_clock `{}`",
                check.journal_clock,
                self.binding.journal_clock
            );
        }
        let records = super::observation_file::read_records(
            &self.files,
            &self.binding.decoder(),
            &self.capture_checks,
        )?;
        for entry in &records {
            let clock = &entry.record.admitted_at().clock;
            anyhow::ensure!(
                clock.as_str() == self.binding.journal_clock.as_str(),
                "RPIO observation at `{}`: journal clock `{}` differs from the configured clock `{}`",
                entry.cursor,
                clock.as_str(),
                self.binding.journal_clock
            );
        }
        Ok(records)
    }

    /// Read both members, check the whole schedule, and return the ticks.
    /// Nothing is yielded from a schedule that fails.
    fn materialise(&self) -> anyhow::Result<Vec<ObservationTick>> {
        let domain = self.binding.domain()?;
        let records = self.records()?;
        let journal = records
            .into_iter()
            .map(|record| record_tick(&domain, record.record))
            .collect::<Vec<_>>();
        let clock = self
            .clock_values
            .iter()
            .map(|&time| {
                clock_tick(
                    &domain,
                    &ClockSample {
                        clock: ClockId::new(self.binding.journal_clock.clone()),
                        time,
                        origin: SampleOrigin::Replay,
                    },
                )
            })
            .collect::<Vec<_>>();
        replay_steps::schedule(journal, clock, self.steps.as_ref())
    }

    pub(crate) fn open(mut self) -> anyhow::Result<InputStream<Value>> {
        if let Some(samples) = self.clock_samples.take() {
            return self.open_sampled(samples);
        }
        let ticks = self.materialise()?;
        let variable = self.binding.variable;
        Ok(Box::pin(futures::stream::iter(ticks.into_iter().map(
            move |tick| Ok(InputBatch::update(variable.clone(), tick.into_value())),
        ))))
    }

    fn open_sampled(
        self,
        schedule: crate::io::config::RpioReplaySamples,
    ) -> anyhow::Result<InputStream<Value>> {
        anyhow::ensure!(
            self.clock_values.is_empty() && self.steps.is_none(),
            "clock_samples cannot be mixed with clock_values or steps"
        );
        let domain = self.binding.domain()?;
        let records = self.records()?;
        // Validate the whole schedule before yielding.
        // File samples remain in the rewound reader, rather than a Vec.
        let mut samples = super::replay_samples::Samples::open(schedule, records.len())?;
        let clock = ClockId::new(self.binding.journal_clock.clone());
        let variable = self.binding.variable;
        Ok(Box::pin(async_stream::try_stream! {
            let mut pending = samples.next()?;
            let sample_tick = |sample: &crate::io::config::RpioReplaySample| {
                clock_tick(&domain, &ClockSample {
                    clock: clock.clone(),
                    time: sample.time.as_f64().expect("validated finite clock sample"),
                    origin: SampleOrigin::Replay,
                })
            };
            for (index, record) in records.into_iter().enumerate() {
                let position = index + 1;
                while let Some(sample) = pending.as_ref().filter(|sample| sample.through < position) {
                    let mut tick = ObservationTick::default();
                    tick.clock(sample_tick(sample));
                    yield InputBatch::update(variable.clone(), tick.into_value());
                    pending = samples.next()?;
                }
                let mut tick = ObservationTick::default();
                tick.record(record_tick(&domain, record.record));
                if let Some(sample) = pending.as_ref().filter(|s| s.through == position && s.with_record) {
                    tick.clock(sample_tick(sample));
                    pending = samples.next()?;
                }
                yield InputBatch::update(variable.clone(), tick.into_value());
            }
            while let Some(sample) = pending {
                let mut tick = ObservationTick::default();
                tick.clock(sample_tick(&sample));
                yield InputBatch::update(variable.clone(), tick.into_value());
                pending = samples.next()?;
            }
        }))
    }
}

/// A live two-stream journal with fair, evidence-covered Redis clock samples.
#[derive(Clone, Debug)]
pub(crate) struct LiveObservationClock {
    pub binding: JournalBinding,
    pub host: String,
    pub port: Option<u16>,
    pub database: u32,
    pub phase_stream: String,
    pub knowledge_stream: String,
    pub period: Option<std::time::Duration>,
    pub retry: crate::io::RetryPolicy,
}

#[cfg(feature = "redis")]
impl LiveObservationClock {
    pub(crate) async fn open(
        self,
    ) -> anyhow::Result<(
        InputStream<Value>,
        crate::utils::cancellation_token::CancellationToken,
    )> {
        use super::observation_redis::{LiveTick, REDIS_SERVER_CLOCK};
        use futures::StreamExt;
        anyhow::ensure!(
            self.period.is_none() || self.binding.journal_clock == REDIS_SERVER_CLOCK,
            "RPIO observation input `{}` samples Redis server TIME (`{REDIS_SERVER_CLOCK}`), but its journal_clock is `{}`",
            self.binding.variable,
            self.binding.journal_clock
        );
        let domain = self.binding.domain()?;
        let journal_clock = self.binding.journal_clock.clone();
        let decoder = self.binding.decoder();
        let (mut ticks, stop) = super::observation_redis::open_ticks(
            self.host,
            self.port,
            self.database,
            self.phase_stream,
            self.knowledge_stream,
            self.period,
            decoder,
            self.retry,
        )
        .await?;
        let variable = self.binding.variable;
        Ok((
            Box::pin(async_stream::try_stream! {
                while let Some(tick) = ticks.next().await {
                    let mut observation = ObservationTick::default();
                    match tick? {
                        LiveTick::Record(record) => {
                            if record.journal_clock != journal_clock {
                                Err(anyhow::anyhow!(
                                    "RPIO observation entry `{}`: the journal_clock label is `{}`, but \
                                     this source is bound to `{journal_clock}`",
                                    record.cursor,
                                    record.journal_clock
                                ))?;
                            }
                            observation.record(record_tick(&domain, record.record));
                        }
                        LiveTick::Clock(sample) => observation.clock(clock_tick(&domain, &sample)),
                    };
                    yield InputBatch::update(variable.clone(), observation.into_value());
                }
            }),
            stop,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::replay_steps::{CLOCK, JOURNAL};
    use super::*;
    use crate::io::config::{ReplayStepConfig, RpioCaptureCheck};
    use futures::StreamExt;
    use sha2::{Digest, Sha256};

    fn replay() -> FiniteObservationClock {
        let path = "fixtures/rpio_journal_nominal.jsonl";
        let text = std::fs::read_to_string(path).unwrap();
        let clock = "fixture.journal";
        FiniteObservationClock {
            binding: JournalBinding {
                variable: VarName::new("observation"),
                domain: Some("JournalTime".into()),
                journal_clock: clock.into(),
                types: Default::default(),
            },
            files: vec![path.into()],
            capture_checks: vec![RpioCaptureCheck {
                records: text.lines().count(),
                sha256: format!("{:x}", Sha256::digest(&text)),
                journal_clock: clock.into(),
            }],
            clock_values: vec![2.0],
            clock_samples: None,
            steps: Some(ReplaySteps::Inline(
                (0..text.lines().count())
                    .map(|index| ReplayStepConfig {
                        step: if index == 2 {
                            vec![JOURNAL.into(), CLOCK.into()]
                        } else {
                            vec![JOURNAL.into()]
                        },
                        time: (index == 2).then(|| serde_json::Number::from(2)),
                    })
                    .collect(),
            )),
        }
    }

    #[test]
    fn replay_combines_a_record_and_sample_only_on_the_scheduled_tick() {
        let source = replay();
        let ticks = source.materialise().unwrap();
        assert_eq!(ticks.len(), 8);
        assert!(ticks.iter().all(|tick| tick.record.is_some()));
        assert_eq!(ticks.iter().position(|tick| tick.clock.is_some()), Some(2));
        assert_eq!(ticks.iter().filter(|tick| tick.clock.is_some()).count(), 1);
        let Value::Map(sample) = ticks[2].clock.as_ref().unwrap() else {
            panic!("expected a clock sample");
        };
        let Value::Newtype(instant) = &sample["time"] else {
            panic!("expected a domain-typed instant");
        };
        assert_eq!(instant.value(), &Value::Float(2.0));
    }

    #[test]
    fn replay_rejects_a_capture_whose_extent_does_not_match() {
        let mut source = replay();
        source.capture_checks[0].records -= 1;
        let error = source
            .open()
            .err()
            .expect("a mismatched capture fails to open");
        assert!(format!("{error:#}").contains("capture extent differs"));
    }

    #[test]
    fn replay_refuses_an_arrival_stamped_by_a_different_clock() {
        let mut source = replay();
        let text = std::fs::read_to_string("fixtures/rpio_journal_nominal.jsonl").unwrap();
        let first = text.lines().next().unwrap();
        let mut record: serde_json::Value = serde_json::from_str(first).unwrap();
        record["payload"]["arrival"]["journal_clock"] = "another.clock".into();
        let path = std::env::temp_dir().join(format!("tc-rpio-{}.jsonl", uuid::Uuid::new_v4()));
        std::fs::write(&path, format!("{record}\n")).unwrap();
        source.files = vec![path.display().to_string()];
        source.capture_checks.clear();
        let error = source.records().unwrap_err();
        std::fs::remove_file(path).unwrap();
        assert!(format!("{error:#}").contains("differs from the configured clock"));
    }

    #[test]
    fn replay_preserves_covered_sample_order() {
        use crate::io::config::{RpioReplaySample, RpioReplaySamples};
        let mut source = replay();
        source.clock_values.clear();
        source.steps = None;
        source.clock_samples = Some(RpioReplaySamples::Inline(vec![
            RpioReplaySample {
                time: 0.into(),
                through: 0,
                with_record: false,
            },
            RpioReplaySample {
                time: 1.into(),
                through: 3,
                with_record: true,
            },
            RpioReplaySample {
                time: 2.into(),
                through: 3,
                with_record: false,
            },
        ]));
        let stream = source.open().unwrap();
        let ticks = futures::executor::block_on(stream.collect::<Vec<_>>());
        let present: Vec<_> = ticks
            .iter()
            .map(|tick| {
                let batch = tick.as_ref().unwrap();
                let update = batch.updates().next().unwrap();
                let Value::Map(fields) = update.value else {
                    panic!("expected an observation")
                };
                let some =
                    |name| matches!(&fields[name], Value::Union(option) if option.tag() == "Some");
                (some("record"), some("clock"))
            })
            .collect();
        assert_eq!(present.len(), 10);
        assert_eq!(
            present[..5],
            [
                (false, true),
                (true, false),
                (true, false),
                (true, true),
                (false, true)
            ]
        );
        assert!(present[5..].iter().all(|&tick| tick == (true, false)));
    }

    /// The fixture's records one per step, the step at `index` declaring `time`.
    fn steps_declaring(index: usize, time: f64) -> ReplaySteps {
        ReplaySteps::Inline(
            (0..8)
                .map(|step| ReplayStepConfig {
                    step: vec![JOURNAL.into()],
                    time: (step == index).then(|| serde_json::Number::from_f64(time).unwrap()),
                })
                .collect(),
        )
    }

    // Only a phase record advances "now". A step that delivers a Knowledge
    // record leaves it where the last phase record put it, so the step
    // cannot declare the Knowledge record's own time.
    #[test]
    fn a_knowledge_record_does_not_advance_now() {
        let mut source = replay();
        source.clock_values.clear();
        // The second record is a startup write at 0.5, before any phase record.
        source.steps = Some(steps_declaring(1, 0.5));
        let error = format!("{:#}", source.materialise().err().unwrap());
        assert!(
            error.contains(r#"the step declares time 0.5, but "now" after it is not yet set"#),
            "{error}"
        );
        // The sixth is a Knowledge record at 1.25, after a phase record at 1.2.
        source.steps = Some(steps_declaring(5, 1.25));
        let error = format!("{:#}", source.materialise().err().unwrap());
        assert!(
            error.contains(r#"the step declares time 1.25, but "now" after it is 1.2"#),
            "{error}"
        );
        source.steps = Some(steps_declaring(5, 1.2));
        assert_eq!(source.materialise().unwrap().len(), 8);
    }

    // A replay without sample coverage opens as one batch per scheduled
    // tick: each record with its own admission instant, and the clock sample
    // only on the step that names it.
    #[test]
    fn replay_opens_as_one_update_per_scheduled_tick() {
        let stream = replay().open().unwrap();
        let ticks = futures::executor::block_on(stream.collect::<Vec<_>>());
        let observed: Vec<_> = ticks
            .iter()
            .map(|tick| {
                let batch = tick.as_ref().unwrap();
                assert_eq!((batch.tick_count(), batch.update_count()), (1, 1));
                let update = batch.updates().next().unwrap();
                assert_eq!(update.variable, &VarName::new("observation"));
                let Value::Map(fields) = update.value else {
                    panic!("expected an observation")
                };
                let Value::Union(record) = &fields["record"] else {
                    panic!("expected an optional record")
                };
                let Some(Value::Map(timed)) = record.payload() else {
                    panic!("every tick of this schedule carries a record")
                };
                let Value::Newtype(instant) = &timed["time"] else {
                    panic!("expected a domain-typed instant")
                };
                let Value::Union(kind) = &timed["value"] else {
                    panic!("expected a record")
                };
                let clock = matches!(&fields["clock"], Value::Union(o) if o.tag() == "Some");
                (kind.tag().to_string(), instant.value().clone(), clock)
            })
            .collect();
        let expected = [
            ("Knowledge", 0.0, false),
            ("Knowledge", 0.5, false),
            ("Phase", 1.0, true),
            ("Phase", 1.1, false),
            ("Phase", 1.2, false),
            ("Knowledge", 1.25, false),
            ("Phase", 1.3, false),
            ("Phase", 1.4, false),
        ]
        .map(|(kind, time, clock)| (kind.to_owned(), Value::Float(time), clock));
        assert_eq!(observed, expected);
    }
}
