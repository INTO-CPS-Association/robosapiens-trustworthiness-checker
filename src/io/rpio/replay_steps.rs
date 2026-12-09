//! The step schedule that interleaves a finite replay's records and clock samples into ticks.

use anyhow::{Context, Result, ensure};

use crate::core::Value;
use crate::io::config::{ReplayStepConfig, ReplaySteps};

pub(super) const JOURNAL: &str = "journal";
pub(super) const CLOCK: &str = "clock";

struct ReplayStep {
    members: Vec<String>,
    time: Option<f64>,
    at: String,
}

impl ReplayStep {
    fn new(config: ReplayStepConfig, at: String) -> Self {
        Self {
            members: config.step,
            time: config.time.as_ref().and_then(serde_json::Number::as_f64),
            at,
        }
    }
}

fn read_steps(steps: &ReplaySteps) -> Result<Vec<ReplayStep>> {
    match steps {
        ReplaySteps::Inline(steps) => Ok(steps
            .iter()
            .cloned()
            .enumerate()
            .map(|(index, step)| ReplayStep::new(step, format!("inline step {}", index + 1)))
            .collect()),
        ReplaySteps::File(path) => {
            let text = std::fs::read_to_string(path)
                .with_context(|| format!("step file `{path}` could not be read"))?;
            ensure!(
                text.is_empty() || text.ends_with('\n'),
                "step file `{path}` ends inside line {}: a captured schedule ends with a newline",
                text.lines().count()
            );
            text.lines()
                .enumerate()
                .filter(|(_, line)| !line.trim().is_empty())
                .map(|(index, line)| {
                    let at = format!("step file `{path}` line {}", index + 1);
                    let step = serde_json::from_str(line).with_context(|| at.clone())?;
                    Ok(ReplayStep::new(step, at))
                })
                .collect()
        }
    }
}

/// One member's value for a tick. A phase record or clock sample also
/// carries the instant it advances "now" to; other records carry none.
pub(super) struct Contribution {
    pub value: Value,
    pub advances_now_to: Option<f64>,
}

#[derive(Default)]
pub(super) struct ObservationTick {
    pub record: Option<Value>,
    pub clock: Option<Value>,
}

impl ObservationTick {
    pub fn record(&mut self, contribution: Contribution) {
        self.record = Some(contribution.value);
    }

    pub fn clock(&mut self, contribution: Contribution) {
        self.clock = Some(contribution.value);
    }
}

/// Validate the complete schedule before allowing replay to emit any ticks.
/// Only phase records and clock samples advance the held now.
pub(super) fn schedule(
    journal: Vec<Contribution>,
    clock: Vec<Contribution>,
    steps: Option<&ReplaySteps>,
) -> Result<Vec<ObservationTick>> {
    let mut journal = journal.into_iter();
    let mut clock = clock.into_iter();
    let Some(steps) = steps else {
        return Ok(journal
            .map(|record| {
                let mut tick = ObservationTick::default();
                tick.record(record);
                tick
            })
            .chain(clock.map(|sample| {
                let mut tick = ObservationTick::default();
                tick.clock(sample);
                tick
            }))
            .collect());
    };

    let steps = read_steps(steps)?;
    let mut ticks = Vec::with_capacity(steps.len());
    let mut now: Option<f64> = None;
    for ReplayStep { members, time, at } in steps {
        ensure!(!members.is_empty(), "{at}: the step names no member");
        let mut tick = ObservationTick::default();
        for member in members {
            let advances_now_to = match member.as_str() {
                JOURNAL if tick.record.is_none() => {
                    let record = journal.next().with_context(|| {
                        format!("{at}: member `{member}` has no tick left for this step")
                    })?;
                    let advances_now_to = record.advances_now_to;
                    tick.record(record);
                    advances_now_to
                }
                CLOCK if tick.clock.is_none() => {
                    let sample = clock.next().with_context(|| {
                        format!("{at}: member `{member}` has no tick left for this step")
                    })?;
                    let advances_now_to = sample.advances_now_to;
                    tick.clock(sample);
                    advances_now_to
                }
                JOURNAL | CLOCK => anyhow::bail!("{at}: the step names member `{member}` twice"),
                _ => anyhow::bail!("{at}: `{member}` is not a replay member (journal, clock)"),
            };
            if let Some(time) = advances_now_to {
                now = Some(now.map_or(time, |previous| previous.max(time)));
            }
        }
        if let Some(declared) = time {
            ensure!(
                now == Some(declared),
                "{at}: the step declares time {declared}, but \"now\" after it is {}",
                now.map_or_else(|| "not yet set".to_owned(), |now| now.to_string())
            );
        }
        ticks.push(tick);
    }
    for (member, remaining) in [(JOURNAL, journal.len()), (CLOCK, clock.len())] {
        ensure!(
            remaining == 0,
            "member `{member}` has {remaining} tick(s) that no step consumes"
        );
    }
    Ok(ticks)
}
