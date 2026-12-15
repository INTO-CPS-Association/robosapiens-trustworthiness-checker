//! Decoding an RPIO observation journal, record by record.
//!
//! [`JournalDecoder`] reads records in the order a reader receives them, as
//! the `rpio::journal::Record<K, E, M>` values DSRV declares. A phase record
//! names the Knowledge versions it reads, writes or cites; each is completed
//! with the value and writer its Knowledge record wrote. Whether records
//! agree with each other is the DSRV coordinator's finding.

use std::sync::Arc;

use ecow::{EcoString, EcoVec};
use serde_json::Value as Json;

use crate::core::time::ClockId;
use crate::core::{Value, ValueMap};

use super::knowledge_resolver::{KnowledgeResolver, Version, definition};
use super::model::{AdmissionTimestamp, DecodedRecord, ObservationSeq};
use super::wire::{
    Path, RecordError, RecordTypes, declared, identity, knowledge, member, none, nullary,
    nullary_only, record_value, sequence, some, string, tagged, tagged_json, union_of,
};

/// The journal schema this decoder reads; a record of another version is
/// refused rather than read for whatever happens to match.
pub const SCHEMA_VERSION: i64 = 2;

/// The five phases of a MAPLE-K loop, as the journal spells them.
const ROLES: [&str; 5] = ["Monitor", "Analysis", "Plan", "Legitimate", "Execute"];

/// The communication kinds the default `rpclpy.rpio_observation` `JsonCodec`
/// writes on `Start` and `Event` envelopes.
const MESSAGE_KINDS: [&str; 2] = ["event", "message"];

/// Reads one journal's records, in the order a reader receives them.
#[derive(Clone, Debug, Default)]
pub struct JournalDecoder {
    types: Arc<RecordTypes>,
    /// The clock that stamped the journal, whose records do not name one.
    journal_clock: Option<EcoString>,
    versions: KnowledgeResolver,
    /// The records decoded so far; the next is given the next ordinal.
    read: ObservationSeq,
}

impl JournalDecoder {
    pub fn new(types: Arc<RecordTypes>, journal_clock: Option<EcoString>) -> Self {
        Self {
            types,
            journal_clock,
            ..Self::default()
        }
    }

    /// Remember the version a Knowledge record writes before the record is
    /// read in order. Phase and Knowledge records are two streams, so a
    /// capture may hold a phase record before the Knowledge record of a
    /// version it names.
    pub fn index(&mut self, record: &Json) -> Result<(), RecordError> {
        if let Some((version, written)) = definition(record) {
            self.versions.check_definition(&version, written)?;
            self.versions.remember(version, written.clone());
        }
        Ok(())
    }

    /// Decode the next record. A record that cannot be decoded changes
    /// nothing, so a live reader can retry one that names a version not yet
    /// written once its Knowledge record arrives.
    pub fn decode(&mut self, record: &Json) -> Result<DecodedRecord, RecordError> {
        let seq = self.read.next().ok_or_else(|| {
            RecordError::new("", "the journal holds more records than a reader counts")
        })?;
        let own = definition(record);
        let reader = Reader {
            types: &self.types,
            versions: &self.versions,
            journal_clock: self.journal_clock.as_deref(),
            seq,
        };
        let (admitted_at, value) = own
            .as_ref()
            .map_or(Ok(()), |(version, written)| {
                self.versions.check_definition(version, written)
            })
            .and_then(|()| reader.record(record))
            .map_err(|error| error.at(seq))?;
        if let Some((version, written)) = own {
            self.versions.remember(version, written.clone());
        }
        self.read = seq;
        Ok(DecodedRecord::new(seq, admitted_at, value))
    }
}

/// The decoding of one record: the reader's ordinal for it and what it is
/// read beside.
struct Reader<'a> {
    types: &'a RecordTypes,
    versions: &'a KnowledgeResolver,
    journal_clock: Option<&'a str>,
    seq: ObservationSeq,
}

/// The versions a phase record names, each with its path in the record.
type References<'a> = Vec<(&'a Json, Path)>;

impl Reader<'_> {
    fn record(&self, json: &Json) -> Result<(AdmissionTimestamp, Value), RecordError> {
        let at = Path::root();
        let schema = member(json, "schema_version", &at)?;
        if schema.as_i64() != Some(SCHEMA_VERSION) {
            return Err(at.error(
                "schema_version",
                format!("unsupported version {schema}; expected {SCHEMA_VERSION}"),
            ));
        }
        let tag = string(json, "$tag", &at)?;
        let payload = member(json, "payload", &at)?;
        let at = at.join("payload");
        let (stamp, arrival) =
            self.arrival(member(payload, "arrival", &at)?, &at.join("arrival"))?;
        let position = Value::Map(ValueMap::from([(
            "seq".into(),
            Value::Int(self.seq.get() as i64),
        )]));
        let activation =
            || self.activation(member(payload, "activation", &at)?, &at.join("activation"));
        let value = match tag {
            "Phase" => {
                let activation = activation()?;
                let references =
                    references(member(payload, "knowledge", &at)?, &at.join("knowledge"))?;
                let (step, evidence) =
                    self.step(member(payload, "step", &at)?, &references, &at)?;
                record_value(
                    "Phase",
                    [
                        ("position", position),
                        ("arrival", arrival),
                        ("activation", activation),
                        ("step", step),
                        ("evidence", evidence),
                    ],
                )
            }
            "Knowledge" => {
                let version =
                    self.written(member(payload, "version", &at)?, &at.join("version"))?;
                record_value(
                    "Knowledge",
                    [
                        ("position", position),
                        ("arrival", arrival),
                        ("version", version),
                    ],
                )
            }
            // An activation whose records stop short of its End, as the
            // producer or a reader keeping an unreadable record states it.
            "Incomplete" => record_value(
                "Incomplete",
                [
                    ("position", position),
                    ("arrival", arrival),
                    ("activation", activation()?),
                ],
            ),
            other => {
                return Err(Path::root().error(
                    "$tag",
                    format!("`{other}`, expected `Phase`, `Knowledge` or `Incomplete`"),
                ));
            }
        };
        Ok((stamp, value))
    }

    /// The admission time, natively and as the `Arrival` value. A record
    /// names no clock: the journal's binding does, or the label a source
    /// copied from the record's envelope.
    fn arrival(&self, json: &Json, at: &Path) -> Result<(AdmissionTimestamp, Value), RecordError> {
        let time = member(json, "journal_time", at)?
            .as_f64()
            .ok_or_else(|| at.error("journal_time", "expected a number of seconds"))?;
        let clock = match (json.get("journal_clock"), self.journal_clock) {
            (None, Some(clock)) if !clock.is_empty() => EcoString::from(clock),
            _ => identity(json, "journal_clock", at)?,
        };
        let stamp = AdmissionTimestamp {
            time,
            clock: ClockId::new(clock),
        };
        let value = Value::Map(ValueMap::from([(
            "journal_time".into(),
            Value::Float(time),
        )]));
        Ok((stamp, value))
    }

    /// `{run_id, activation_id, producer?, role, loop, caused_by}`. An
    /// activation that names no producer was produced by its role.
    fn activation(&self, json: &Json, at: &Path) -> Result<Value, RecordError> {
        let run = identity(json, "run_id", at)?;
        let id = identity(json, "activation_id", at)?;
        let role = string(json, "role", at)?;
        if !ROLES.contains(&role) {
            return Err(at.error(
                "role",
                format!("`{role}`, expected one of {}", ROLES.join(", ")),
            ));
        }
        let producer = match json.get("producer") {
            Some(_) => identity(json, "producer", at)?,
            None => role.into(),
        };
        let Json::Array(segments) = member(json, "loop", at)? else {
            return Err(at.error("loop", "expected a list of names"));
        };
        let loop_path = segments
            .iter()
            .map(|segment| match segment {
                Json::String(name) => Ok(Value::Str(name.as_str().into())),
                _ => Err(at.error("loop", "expected a list of names")),
            })
            .collect::<Result<EcoVec<_>, _>>()?;
        // The emission that woke an activation is a claim about another
        // record of its run: the coordinator judges it.
        let cause_at = at.join("caused_by");
        let caused_by = match union_of(member(json, "caused_by", at)?, &cause_at)? {
            ("None", None) => none(),
            ("Some", Some(emission)) => {
                let at = cause_at.join("payload");
                some(Value::Map(ValueMap::from([
                    (
                        "activation".into(),
                        activation_id(run.clone(), identity(emission, "activation_id", &at)?),
                    ),
                    (
                        "sequence_no".into(),
                        Value::Int(sequence(emission, "ordinal", &at)?),
                    ),
                ])))
            }
            _ => return Err(cause_at.here("expected `Some` emission or `None`")),
        };
        Ok(Value::Map(ValueMap::from([
            ("run_id".into(), Value::Str(run)),
            ("activation_id".into(), Value::Str(id)),
            ("producer".into(), Value::Str(producer)),
            ("role".into(), nullary(role)),
            ("loop".into(), Value::List(loop_path)),
            ("caused_by".into(), caused_by),
        ])))
    }

    /// `{ref, value, written_by}` as a Knowledge record writes it: a
    /// version, its value read as the arm of `K` its key names, and its
    /// writer.
    fn written(&self, json: &Json, at: &Path) -> Result<Value, RecordError> {
        let reference_at = at.join("ref");
        let reference = member(json, "ref", at)?;
        let store_epoch = identity(reference, "store_epoch", &reference_at)?;
        let write_sequence = sequence(reference, "global_write_sequence", &reference_at)?;
        let key = identity(reference, "key", &reference_at)?;
        let value_at = at.join("value");
        let value = member(json, "value", at)?;
        // The producer tags a value with its key; a value written without
        // the tag is the value itself.
        let value = match tagged_json(value) {
            Some((tag, payload)) if tag == key => payload.unwrap_or(&Json::Null),
            Some((tag, _)) => {
                return Err(value_at.here(format!(
                    "tagged `{tag}`, but the value is written under key `{key}`"
                )));
            }
            None => value,
        };
        let value = knowledge(value, &key, self.types.knowledge.as_ref(), &value_at)?;
        let writer_at = at.join("written_by");
        let (tag, writer) = union_of(member(json, "written_by", at)?, &writer_at)?;
        let writer = writer.ok_or_else(|| writer_at.error("payload", "missing"))?;
        let payload_at = writer_at.join("payload");
        let writer = match tag {
            "Activation" => activation_id(
                identity(writer, "run_id", &payload_at)?,
                identity(writer, "activation_id", &payload_at)?,
            ),
            "Node" | "External" => Value::Map(ValueMap::from([(
                "name".into(),
                Value::Str(identity(writer, "name", &payload_at)?),
            )])),
            other => {
                return Err(writer_at.here(format!(
                    "`{other}`, expected `Activation`, `Node` or `External`"
                )));
            }
        };
        Ok(Value::Map(ValueMap::from([
            (
                "ref".into(),
                Value::Map(ValueMap::from([
                    ("store_epoch".into(), Value::Str(store_epoch)),
                    ("global_write_sequence".into(), Value::Int(write_sequence)),
                    ("key".into(), Value::Str(key)),
                ])),
            ),
            ("value".into(), value),
            ("written_by".into(), tagged(tag, writer)),
        ])))
    }

    /// The version a record names, as its Knowledge record wrote it. A
    /// version no Knowledge record read so far wrote is unrecorded.
    fn resolve(&self, reference: &Json, at: &Path) -> Result<Value, RecordError> {
        let version = Version::of_json(reference)
            .ok_or_else(|| at.here("expected a version: a store epoch, a sequence and a key"))?;
        match self.versions.get(&version) {
            Some(written) => self.written(written, at),
            None => Err(RecordError::unrecorded(
                at.to_string(),
                &version.to_string(),
            )),
        }
    }

    /// The step a phase record took, and the evidence it cites. Only an
    /// Event cites evidence: the versions it names, each in the slot its key
    /// is cited in ([`slot_name`]).
    fn step(
        &self,
        json: &Json,
        references: &References<'_>,
        at: &Path,
    ) -> Result<(Value, Value), RecordError> {
        let step_at = at.join("step");
        let (tag, payload) = union_of(json, &step_at)?;
        let empty = Json::Object(Default::default());
        let payload = payload.unwrap_or(&empty);
        let at = step_at.join("payload");
        let mut evidence = EcoVec::new();
        let fields: Vec<(&str, Value)> = match tag {
            "Start" => {
                let trigger_at = at.join("trigger");
                let (trigger_tag, received) =
                    union_of(member(payload, "trigger", &at)?, &trigger_at)?;
                if trigger_tag != "Received" {
                    return Err(
                        trigger_at.error("$tag", format!("`{trigger_tag}`, expected `Received`"))
                    );
                }
                let received = received.ok_or_else(|| trigger_at.error("payload", "missing"))?;
                let received_at = trigger_at.join("payload");
                let (topic, message) = envelope(received, &received_at)?;
                vec![
                    ("topic", Value::Str(topic)),
                    (
                        "message",
                        declared(
                            message,
                            self.types.trigger.as_ref(),
                            &received_at.join("message"),
                        )?,
                    ),
                ]
            }
            "Event" => {
                let name = identity(payload, "name", &at)?;
                let event = member(payload, "payload", &at)?;
                let event_at = at.join("payload");
                let (topic, message) = envelope(event, &event_at)?;
                if topic != name {
                    return Err(at.error(
                        "name",
                        format!("`{name}`, but the event payload names topic `{topic}`"),
                    ));
                }
                let ordinal = sequence(
                    member(payload, "emission", &at)?,
                    "ordinal",
                    &at.join("emission"),
                )?;
                for (reference, at) in references {
                    let key = string(reference, "key", at)?;
                    evidence.push(Value::Map(ValueMap::from([
                        ("name".into(), Value::Str(slot_name(key))),
                        ("value".into(), self.resolve(reference, at)?),
                    ])));
                }
                vec![
                    ("topic", Value::Str(name)),
                    ("sequence_no", Value::Int(ordinal)),
                    (
                        "message",
                        declared(
                            message,
                            self.types.event.as_ref(),
                            &event_at.join("message"),
                        )?,
                    ),
                ]
            }
            // A Read or Write is of the first version it names of its key,
            // or of the first it names when the step states no key.
            "Read" | "Write" => {
                let key = match payload.get("key") {
                    Some(_) => Some(identity(payload, "key", &at)?),
                    None => None,
                };
                let accessed = references.iter().find(|(reference, _)| {
                    key.as_ref().is_none_or(|key| {
                        reference.get("key").and_then(Json::as_str) == Some(key.as_str())
                    })
                });
                let key = match (key, accessed) {
                    (Some(key), _) => key,
                    (None, Some((reference, at))) => identity(reference, "key", at)?,
                    (None, None) => {
                        return Err(at.error("key", "missing, and the record names no version"));
                    }
                };
                let value = match (accessed, tag) {
                    (Some((reference, at)), "Read") => some(self.resolve(reference, at)?),
                    (Some((reference, at)), _) => self.resolve(reference, at)?,
                    (None, "Read") => none(),
                    (None, _) => return Err(step_at.here("a Write names the version it wrote")),
                };
                vec![("key", Value::Str(key)), ("value", value)]
            }
            "ServiceStarted" => vec![
                ("service", Value::Str(identity(payload, "service", &at)?)),
                (
                    "request_id",
                    Value::Str(identity(payload, "request_id", &at)?),
                ),
            ],
            "ServiceCompleted" => {
                let outcome_at = at.join("outcome");
                let (outcome, carried) = union_of(member(payload, "outcome", &at)?, &outcome_at)?;
                if outcome != "Delivered" && outcome != "NotDelivered" {
                    return Err(outcome_at.here(format!(
                        "`{outcome}`, expected `Delivered` or `NotDelivered`"
                    )));
                }
                nullary_only(outcome, carried, &outcome_at)?;
                vec![
                    ("service", Value::Str(identity(payload, "service", &at)?)),
                    (
                        "request_id",
                        Value::Str(identity(payload, "request_id", &at)?),
                    ),
                    ("outcome", nullary(outcome)),
                ]
            }
            "End" => vec![(
                "outcome",
                self.outcome(member(payload, "outcome", &at)?, &at.join("outcome"))?,
            )],
            other => {
                return Err(step_at.error(
                    "$tag",
                    format!(
                        "`{other}`, expected one of Start, Read, Write, Event, ServiceStarted, \
                         ServiceCompleted or End"
                    ),
                ));
            }
        };
        let step = Value::Map(
            fields
                .into_iter()
                .map(|(name, value)| (EcoString::from(name), value))
                .collect(),
        );
        Ok((tagged(tag, step), Value::List(evidence)))
    }

    /// An End's outcome: the journal's fixed vocabulary, with every evidence
    /// field the version it names.
    fn outcome(&self, json: &Json, at: &Path) -> Result<Value, RecordError> {
        let (tag, payload) = union_of(json, at)?;
        let fields = |payload: &Json, names: &[&str], at: &Path| -> Result<Value, RecordError> {
            names
                .iter()
                .map(|name| {
                    let field = member(payload, name, at)?;
                    let value = if *name == "reason" {
                        abort_reason(field, &at.join(name))?
                    } else {
                        self.resolve(field, &at.join(name))?
                    };
                    Ok((EcoString::from(*name), value))
                })
                .collect::<Result<ValueMap, _>>()
                .map(Value::Map)
        };
        let inner = |choices: &[(&str, &[&str])]| -> Result<Value, RecordError> {
            let payload = payload.ok_or_else(|| at.error("payload", "missing"))?;
            let at = at.join("payload");
            let (inner, inner_payload) = union_of(payload, &at)?;
            let Some((_, names)) = choices.iter().find(|(name, _)| *name == inner) else {
                let expected: Vec<&str> = choices.iter().map(|(name, _)| *name).collect();
                return Err(at.error(
                    "$tag",
                    format!("`{inner}`, expected one of {}", expected.join(", ")),
                ));
            };
            if names.is_empty() {
                return nullary_only(inner, inner_payload, &at).map(|()| nullary(inner));
            }
            let inner_payload = inner_payload.ok_or_else(|| at.error("payload", "missing"))?;
            Ok(tagged(
                inner,
                fields(inner_payload, names, &at.join("payload"))?,
            ))
        };
        let payload_at = at.join("payload");
        let required = || payload.ok_or_else(|| at.error("payload", "missing"));
        let value = match tag {
            "Monitored" => fields(required()?, &["observation"], &payload_at)?,
            "Aborted" => fields(required()?, &["reason"], &payload_at)?,
            "Analysed" => inner(&[("Nominal", &[]), ("Anomaly", &["evidence"])])?,
            "Planned" => inner(&[("Generated", &["plan"]), ("NoPlan", &[])])?,
            "Legitimised" => inner(&[
                ("Accepted", &["plan", "legitimate_result"]),
                ("Rejected", &["plan", "legitimate_result"]),
            ])?,
            "Executed" => inner(&[
                ("Applied", &["plan", "effect"]),
                ("NotApplied", &["plan", "reason"]),
            ])?,
            other => {
                return Err(at.error(
                    "$tag",
                    format!(
                        "`{other}`, expected one of Monitored, Analysed, Planned, Legitimised, \
                         Executed or Aborted"
                    ),
                ));
            }
        };
        Ok(tagged(tag, value))
    }
}

fn activation_id(run: EcoString, id: EcoString) -> Value {
    Value::Map(ValueMap::from([
        ("run_id".into(), Value::Str(run)),
        ("activation_id".into(), Value::Str(id)),
    ]))
}

/// `BudgetExhausted` or `Failed: Str`.
fn abort_reason(json: &Json, at: &Path) -> Result<Value, RecordError> {
    let (tag, payload) = union_of(json, at)?;
    match (tag, payload) {
        ("BudgetExhausted", payload) => nullary_only(tag, payload, at).map(|()| nullary(tag)),
        ("Failed", Some(Json::String(text))) => Ok(tagged(tag, Value::Str(text.as_str().into()))),
        ("Failed", _) => Err(at.error("payload", "expected the text of the failure")),
        (other, _) => Err(at.error(
            "$tag",
            format!("`{other}`, expected `BudgetExhausted` or `Failed`"),
        )),
    }
}

/// The versions a phase record names: `Nothing`, `One` or `Several`.
fn references<'a>(json: &'a Json, at: &Path) -> Result<References<'a>, RecordError> {
    Ok(match union_of(json, at)? {
        ("Nothing", None) => Vec::new(),
        ("One", Some(reference)) => vec![(reference, at.join("payload"))],
        ("Several", Some(Json::Array(references))) => references
            .iter()
            .enumerate()
            .map(|(index, reference)| (reference, at.join(&format!("payload.{index}"))))
            .collect(),
        _ => return Err(at.here("expected `Nothing`, `One` or `Several` versions")),
    })
}

/// The standard `rpclpy.rpio_observation` `JsonCodec` envelope:
/// `{"kind": "event" | "message", "topic": Str, "message": Json}`.
fn envelope<'a>(json: &'a Json, at: &Path) -> Result<(EcoString, &'a Json), RecordError> {
    let Json::Object(members) = json else {
        return Err(at.here("expected an object"));
    };
    if let Some(extra) = members
        .keys()
        .find(|key| !matches!(key.as_str(), "kind" | "topic" | "message"))
    {
        return Err(at.error(
            extra,
            "unexpected field; expected only `kind`, `topic` and `message`",
        ));
    }
    let kind = string(json, "kind", at)?;
    if !MESSAGE_KINDS.contains(&kind) {
        return Err(at.error("kind", format!("`{kind}`, expected `event` or `message`")));
    }
    Ok((identity(json, "topic", at)?, member(json, "message", at)?))
}

/// The slot an Event cites a version of `key` in. The journal names the
/// versions an Event cites but not their slots, so these are the names the
/// ScrewDetection loop's specifications read them by; any other key is cited
/// under its own name in snake case.
fn slot_name(key: &str) -> EcoString {
    match key {
        "FrameRef" => "frame".into(),
        "Detections" | "LegitResult" => "result".into(),
        "ActiveModel" => "active".into(),
        "EntropyHistory" => "history".into(),
        "RunningAvgEntropy" => "average".into(),
        "InPlanning" => "planning".into(),
        "ReplanningCounter" => "counter".into(),
        "CandidateModel" => "plan".into(),
        "ActionCommand" => "command".into(),
        other => snake_case(other),
    }
}

/// Convert an unmapped Knowledge key such as `RoomReading` to `room_reading`.
fn snake_case(tag: &str) -> EcoString {
    let mut name = String::with_capacity(tag.len() + 4);
    for (index, character) in tag.chars().enumerate() {
        if character.is_uppercase() {
            if index > 0 {
                name.push('_');
            }
            name.extend(character.to_lowercase());
        } else {
            name.push(character);
        }
    }
    name.into()
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use crate::core::{ClosedUnion, StreamType, UnionAlternative, UnionPayload};

    use super::*;

    /// The fixture journal: startup writes, then one Monitor activation.
    fn journal() -> Vec<Json> {
        std::fs::read_to_string("fixtures/rpio_journal_nominal.jsonl")
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    fn decoder() -> JournalDecoder {
        JournalDecoder::new(Default::default(), Some("bound.clock".into()))
    }

    /// The fixture decoded as a capture is: its writes indexed, then read.
    fn decoded(types: RecordTypes) -> Vec<DecodedRecord> {
        let mut decoder = JournalDecoder::new(Arc::new(types), Some("bound.clock".into()));
        let journal = journal();
        for record in &journal {
            decoder.index(record).unwrap();
        }
        journal
            .iter()
            .map(|record| decoder.decode(record).unwrap())
            .collect()
    }

    /// The value at a path of field names, reading through union payloads.
    fn at<'a>(value: &'a Value, path: &[&str]) -> &'a Value {
        path.iter().fold(value, |value, name| match value {
            Value::Union(union) => match union.payload() {
                Some(Value::Map(fields)) => &fields[*name],
                other => panic!("no `{name}` in {other:?}"),
            },
            Value::Map(fields) => &fields[*name],
            other => panic!("no `{name}` in {other}"),
        })
    }

    fn union(arms: Vec<(&str, Option<StreamType>)>) -> StreamType {
        StreamType::Union(
            ClosedUnion::new(arms.into_iter().map(|(tag, payload)| {
                UnionAlternative::new(tag, payload.map_or(UnionPayload::Nullary, UnionPayload::Of))
            }))
            .unwrap(),
        )
    }

    fn option(inner: StreamType) -> StreamType {
        union(vec![("None", None), ("Some", Some(inner))])
    }

    fn open(fields: Vec<(&str, StreamType)>) -> StreamType {
        StreamType::Struct(
            fields
                .into_iter()
                .map(|(name, ty)| (EcoString::from(name), ty))
                .collect(),
            true,
        )
    }

    /// The fixture's application types, as a specification would declare them.
    fn types() -> RecordTypes {
        RecordTypes {
            knowledge: Some(union(vec![
                ("Detections", Some(open(vec![]))),
                (
                    "EntropyHistory",
                    Some(open(vec![
                        ("model_id", option(StreamType::Int)),
                        ("values", StreamType::List(Box::new(StreamType::Float))),
                    ])),
                ),
                (
                    "FrameRef",
                    Some(open(vec![
                        ("brightness", option(StreamType::Float)),
                        ("frame_path", option(StreamType::Str)),
                    ])),
                ),
            ])),
            event: Some(open(vec![("reason", option(StreamType::Str))])),
            trigger: Some(open(vec![("detection_type", option(StreamType::Str))])),
        }
    }

    fn activation(id: &str, role: &str, caused_by: Json) -> Json {
        json!({"run_id": "run-1", "activation_id": id, "loop": ["lab"], "role": role,
               "caused_by": caused_by})
    }

    fn phase(activation: &Json, step: Json, knowledge: Json) -> Json {
        json!({"schema_version": 2, "$tag": "Phase", "payload": {
            "activation": activation, "step": step, "knowledge": knowledge,
            "arrival": {"journal_time": 1.0}}})
    }

    fn frame(sequence: i64) -> Json {
        json!({"store_epoch": "S", "global_write_sequence": sequence, "key": "FrameRef"})
    }

    fn knowledge(reference: Json, value: Json, written_by: Json) -> Json {
        json!({"schema_version": 2, "$tag": "Knowledge", "payload": {
            "version": {"ref": reference, "value": value, "written_by": written_by},
            "arrival": {"journal_time": 0.5}}})
    }

    fn written_frame() -> Json {
        knowledge(
            frame(1),
            json!({"$tag": "FrameRef", "payload": {"id": 7}}),
            json!({"$tag": "Activation", "payload": {"run_id": "run-1", "activation_id": "m"}}),
        )
    }

    // Records are numbered by the reader, stamped by the bound clock, and
    // carry the journal's own identities: the run and activation ids.
    #[test]
    fn the_fixture_journal_decodes_in_reader_order() {
        for types in [types(), RecordTypes::default()] {
            let records = decoded(types);
            let ordinals: Vec<u64> = records.iter().map(|record| record.seq().get()).collect();
            assert_eq!(ordinals, [1, 2, 3, 4, 5, 6, 7, 8]);
            assert!(
                records
                    .iter()
                    .all(|record| record.admitted_at().clock.as_str() == "bound.clock")
            );
            let start = records[2].value();
            assert_eq!(at(start, &["position", "seq"]), &Value::Int(3));
            assert_eq!(
                at(start, &["activation"]).to_string(),
                concat!(
                    r#"Map("activation_id": "a1", "caused_by": Union("None"), "#,
                    r#""loop": ["robot1", "screw_detection"], "producer": "Monitor", "#,
                    r#""role": Union("Monitor"), "run_id": "run-2026-09-20-0915")"#
                )
            );
            assert_eq!(
                at(start, &["step", "topic"]),
                &Value::Str("sensor_data_received".into())
            );
            assert_eq!(
                at(start, &["arrival"]).to_string(),
                r#"Map("journal_time": 1.0)"#
            );
            // A startup write by a writer outside the loop names no run.
            assert_eq!(
                at(records[0].value(), &["version", "written_by"]).to_string(),
                r#"Union("External", Map("name": "ur-pendant"))"#
            );
            // The Write carries the version its Knowledge record wrote, by
            // the activation the journal names.
            assert_eq!(
                at(records[4].value(), &["step", "value", "written_by"]).to_string(),
                concat!(
                    r#"Union("Activation", Map("activation_id": "a1", "#,
                    r#""run_id": "run-2026-09-20-0915"))"#
                )
            );
            assert_eq!(
                at(
                    records[7].value(),
                    &["step", "outcome", "observation", "ref"]
                ),
                at(records[5].value(), &["version", "ref"])
            );
        }
    }

    // Application values are read against the declared types: a tagged
    // Option is its arm, a missing Option is None, undeclared members are
    // dropped and the Knowledge arm is the version's key.
    #[test]
    fn application_values_are_type_directed() {
        let records = decoded(types());
        assert_eq!(
            at(records[3].value(), &["step", "value"]).to_string(),
            concat!(
                r#"Union("Some", Map("ref": Map("global_write_sequence": 11, "#,
                r#""key": "EntropyHistory", "store_epoch": "epoch-7"), "#,
                r#""value": Union("EntropyHistory", Map("model_id": Union("Some", 3), "#,
                r#""values": [0.41, 0.43, 0.44])), "#,
                r#""written_by": Union("Node", Map("name": "Monitor"))))"#
            )
        );
        let frame = at(records[5].value(), &["version", "value"]).to_string();
        assert_eq!(
            frame,
            r#"Union("FrameRef", Map("brightness": Union("Some", 0.62), "frame_path": Union("None")))"#
        );
        let untyped = decoded(RecordTypes::default());
        let frame = at(untyped[5].value(), &["version", "value"]).to_string();
        assert!(frame.contains("detection_type"), "{frame}");

        let mut wrong = journal()[1].clone();
        wrong["payload"]["version"]["value"]["payload"]["values"] = "high".into();
        let mut decoder = JournalDecoder::new(Arc::new(types()), Some("bound.clock".into()));
        let error = decoder.decode(&wrong).unwrap_err();
        assert_eq!(error.position.as_deref(), Some("1"));
        assert_eq!(error.field, "payload.version.value.values");
        let mut unknown = journal()[1].clone();
        unknown["payload"]["version"]["ref"]["key"] = "Unknown".into();
        unknown["payload"]["version"]["value"]["$tag"] = "Unknown".into();
        let error = decoder.decode(&unknown).unwrap_err();
        assert!(error.problem.contains("Unknown"), "{error}");
        let mut mistagged = journal()[1].clone();
        mistagged["payload"]["version"]["value"]["$tag"] = "FrameRef".into();
        let error = decoder.decode(&mistagged).unwrap_err();
        assert!(
            error.problem.contains("written under key `EntropyHistory`"),
            "{error}"
        );
    }

    // A woken activation names the emission that woke it; an Event cites
    // each version it names in the slot its key is read by; a trigger the
    // loop emitted carries the default JsonCodec envelope.
    #[test]
    fn events_cite_named_slots_and_wake_their_successors() {
        let monitor = activation("m", "Monitor", json!({"$tag": "None"}));
        let analysis = activation(
            "a",
            "Analysis",
            json!({"$tag": "Some", "payload": {"activation_id": "m", "ordinal": 1}}),
        );
        let other = json!({"store_epoch": "S", "global_write_sequence": 2, "key": "Other"});
        let journal = [
            written_frame(),
            knowledge(
                other.clone(),
                json!({"n": 1}),
                json!({"$tag": "Node", "payload": {"name": "Monitor", "run_id": "run-1"}}),
            ),
            phase(
                &monitor,
                json!({"$tag": "Event", "payload": {"name": "observation_recorded",
                    "payload": {"kind": "event", "topic": "observation_recorded",
                                "message": {"reason": null}},
                    "emission": {"activation_id": "m", "ordinal": 1}}}),
                json!({"$tag": "Several", "payload": [frame(1), other]}),
            ),
            phase(
                &analysis,
                json!({"$tag": "Start", "payload": {"trigger": {"$tag": "Received",
                    "payload": {"kind": "event", "topic": "observation_recorded",
                                "message": {"cycle_id": "c"}}}}}),
                json!({"$tag": "Nothing"}),
            ),
        ];
        let mut decoder = decoder();
        let records: Vec<_> = journal
            .iter()
            .map(|record| decoder.decode(record).unwrap())
            .collect();
        let event = records[2].value();
        assert_eq!(at(event, &["step", "sequence_no"]), &Value::Int(1));
        assert_eq!(
            at(event, &["step", "topic"]),
            &Value::Str("observation_recorded".into())
        );
        let Value::List(slots) = at(event, &["evidence"]) else {
            panic!("expected slots");
        };
        let names: Vec<_> = slots
            .iter()
            .map(|slot| at(slot, &["name"]).to_string())
            .collect();
        assert_eq!(names, [r#""frame""#, r#""other""#]);
        assert_eq!(
            at(&slots[0], &["value"]),
            at(records[0].value(), &["version"])
        );
        let woken = records[3].value();
        assert_eq!(
            at(woken, &["activation", "caused_by"]).to_string(),
            concat!(
                r#"Union("Some", Map("activation": Map("activation_id": "m", "#,
                r#""run_id": "run-1"), "sequence_no": 1))"#
            )
        );
        assert_eq!(
            at(woken, &["step", "topic"]),
            &Value::Str("observation_recorded".into())
        );
        assert_eq!(
            at(woken, &["step", "message"]).to_string(),
            r#"Map("cycle_id": "c")"#
        );
        assert_eq!(at(woken, &["evidence"]), &Value::List(EcoVec::new()));
    }

    // The decoder reads each record on its own: a second Start of one
    // activation decodes as the same activation, for the coordinator to
    // report, and a record of an activation never started decodes too.
    #[test]
    fn a_repeated_start_keeps_the_identity_the_journal_names() {
        let monitor = activation("m", "Monitor", json!({"$tag": "None"}));
        let start = phase(
            &monitor,
            json!({"$tag": "Start", "payload": {"trigger": {"$tag": "Received",
                "payload": {"kind": "message", "topic": "/sensor", "message": {}}}}}),
            json!({"$tag": "Nothing"}),
        );
        let end = phase(
            &activation("x", "Plan", json!({"$tag": "None"})),
            json!({"$tag": "End", "payload": {"outcome":
                {"$tag": "Planned", "payload": {"$tag": "NoPlan"}}}}),
            json!({"$tag": "Nothing"}),
        );
        let mut decoder = decoder();
        let first = decoder.decode(&start).unwrap();
        let second = decoder.decode(&start).unwrap();
        assert_eq!(
            at(first.value(), &["activation"]),
            at(second.value(), &["activation"])
        );
        assert_eq!(second.seq().get(), 2);
        let ended = decoder.decode(&end).unwrap();
        assert_eq!(
            at(ended.value(), &["activation", "activation_id"]),
            &Value::Str("x".into())
        );
    }

    // A record naming a version not yet written is unrecorded and changes
    // nothing: once the Knowledge record is read, it decodes at the ordinal
    // it was refused at.
    #[test]
    fn a_record_naming_an_unwritten_version_can_be_retried() {
        let monitor = activation("m", "Monitor", json!({"$tag": "None"}));
        let read = phase(
            &monitor,
            json!({"$tag": "Read", "payload": {"key": "FrameRef"}}),
            json!({"$tag": "One", "payload": frame(1)}),
        );
        let mut decoder = decoder();
        let error = decoder.decode(&read).unwrap_err();
        assert!(error.is_unrecorded(), "{error}");
        assert_eq!(error.position.as_deref(), Some("1"));
        decoder.index(&written_frame()).unwrap();
        let record = decoder.decode(&read).unwrap();
        assert_eq!(record.seq().get(), 1);
        assert_eq!(
            at(record.value(), &["step", "value"]).to_string(),
            concat!(
                r#"Union("Some", Map("ref": Map("global_write_sequence": 1, "key": "FrameRef", "#,
                r#""store_epoch": "S"), "value": Union("FrameRef", Map("id": 7)), "#,
                r#""written_by": Union("Activation", Map("activation_id": "m", "run_id": "run-1"))))"#
            )
        );
        // A Read that found nothing names no version; a Write names its own.
        let nothing = phase(
            &monitor,
            json!({"$tag": "Read", "payload": {"key": "FrameRef"}}),
            json!({"$tag": "Nothing"}),
        );
        let record = decoder.decode(&nothing).unwrap();
        assert_eq!(
            at(record.value(), &["step", "value"]).to_string(),
            r#"Union("None")"#
        );
        let unwritten = phase(
            &monitor,
            json!({"$tag": "Write", "payload": {"key": "FrameRef"}}),
            json!({"$tag": "Nothing"}),
        );
        assert!(decoder.decode(&unwritten).is_err());
    }

    // A write sequence is committed once in a store epoch: redelivery of the
    // same definition is accepted, another key or other contents are not.
    #[test]
    fn a_write_sequence_keeps_its_key_and_contents() {
        let written = written_frame();
        let mut decoder = decoder();
        let original = decoder.decode(&written).unwrap();
        let again = decoder.decode(&written).unwrap();
        assert_eq!(
            at(again.value(), &["version"]),
            at(original.value(), &["version"])
        );

        let mut different_key = written.clone();
        different_key["payload"]["version"]["ref"]["key"] = "SecondKey".into();
        different_key["payload"]["version"]["value"]["$tag"] = "SecondKey".into();
        let error = decoder.decode(&different_key).unwrap_err();
        assert!(error.problem.contains("reuses write sequence"), "{error}");
        assert!(decoder.index(&different_key).is_err());

        let mut different_value = written.clone();
        different_value["payload"]["version"]["value"]["payload"]["id"] = 8.into();
        let error = decoder.decode(&different_value).unwrap_err();
        assert!(
            error
                .problem
                .contains("differs from its earlier definition"),
            "{error}"
        );
        let mut other_epoch = different_key;
        other_epoch["payload"]["version"]["ref"]["store_epoch"] = "T".into();
        assert_eq!(decoder.decode(&other_epoch).unwrap().seq().get(), 3);
    }

    #[test]
    fn the_envelope_and_vocabulary_are_checked() {
        let start = journal()[2].clone();
        let error = decoder().decode(&json!({"schema_version": 4})).unwrap_err();
        assert_eq!(error.field, "schema_version");
        assert_eq!(error.problem, "unsupported version 4; expected 2");
        let cases: [fn(&mut Json); 6] = [
            |json| json["payload"]["activation"]["role"] = "Observer".into(),
            |json| json["payload"]["activation"]["run_id"] = "".into(),
            |json| json["payload"]["activation"]["caused_by"] = Json::Null,
            |json| json["payload"]["step"]["$tag"] = "Pause".into(),
            |json| json["payload"]["knowledge"] = json!({"$tag": "One"}),
            |json| json["$tag"] = "Unknown".into(),
        ];
        for edit in cases {
            let mut record = start.clone();
            edit(&mut record);
            assert!(decoder().decode(&record).is_err(), "{record}");
        }
        // A journal bound to no clock cannot stamp a record.
        let unbound = JournalDecoder::default().decode(&start).unwrap_err();
        assert_eq!(unbound.field, "payload.arrival.journal_clock");

        let mut misnamed = journal()[6].clone();
        misnamed["payload"]["step"]["payload"]["name"] = "plan_generated".into();
        let error = decoder().decode(&misnamed).unwrap_err();
        assert_eq!(error.field, "payload.step.payload.name");
        assert!(error.problem.contains("observation_recorded"), "{error}");

        let end = |outcome: Json| {
            let mut record = start.clone();
            record["payload"]["step"] = json!({"$tag": "End", "payload": {"outcome": outcome}});
            decoder().decode(&record)
        };
        let failed = end(json!({"$tag": "Aborted", "payload":
            {"reason": {"$tag": "Failed", "payload": "callback_exception"}}}))
        .unwrap();
        assert_eq!(
            at(failed.value(), &["step", "outcome"]).to_string(),
            r#"Union("Aborted", Map("reason": Union("Failed", "callback_exception")))"#
        );
        assert!(
            end(json!({"$tag": "Aborted", "payload":
            {"reason": {"$tag": "BudgetExhausted"}}}))
            .is_ok()
        );
        assert!(
            end(json!({"$tag": "Aborted", "payload":
            {"reason": {"$tag": "Timeout"}}}))
            .is_err()
        );
        assert!(end(json!({"$tag": "Analysed", "payload": {"$tag": "Maybe"}})).is_err());
    }

    // Topic strings are preserved verbatim on both Start and Event, without
    // case folding or identifier reconstruction, and Event checks exact
    // name/topic equality.
    #[test]
    fn arbitrary_topics_are_preserved_verbatim_across_start_and_event() {
        let monitor = activation("m", "Monitor", json!({"$tag": "None"}));
        let mut decoder = decoder();
        for (kind, topic) in [
            ("message", "/sensor"),
            ("message", "/camera/detection"),
            ("event", "camera_RGB"),
            ("event", "camera_rgb"),
            ("event", "plan__generated"),
            ("event", "plan_generated"),
            ("event", "ObservationRecorded"),
            ("message", "robot1/screw-detection:v2.0"),
        ] {
            let env = json!({"kind": kind, "topic": topic, "message": {}});
            let start = phase(
                &monitor,
                json!({"$tag": "Start", "payload": {"trigger": {"$tag": "Received", "payload": env}}}),
                json!({"$tag": "Nothing"}),
            );
            let event = phase(
                &monitor,
                json!({"$tag": "Event", "payload": {"name": topic, "payload": env,
                    "emission": {"activation_id": "m", "ordinal": 1}}}),
                json!({"$tag": "Nothing"}),
            );
            for record in [start, event] {
                let decoded = decoder.decode(&record).unwrap();
                assert_eq!(
                    at(decoded.value(), &["step", "topic"]),
                    &Value::Str(topic.into())
                );
            }
        }
        for (name, topic) in [
            ("camera_RGB", "camera_rgb"),
            ("plan__generated", "plan_generated"),
            ("/sensor", "sensor"),
            ("ObservationRecorded", "observation_recorded"),
        ] {
            let mismatched = phase(
                &monitor,
                json!({"$tag": "Event", "payload": {"name": name,
                    "payload": {"kind": "event", "topic": topic, "message": {}},
                    "emission": {"activation_id": "m", "ordinal": 1}}}),
                json!({"$tag": "Nothing"}),
            );
            let error = decoder.decode(&mismatched).unwrap_err();
            assert_eq!(error.field, "payload.step.payload.name");
            assert!(
                error.problem.contains(name) && error.problem.contains(topic),
                "{error}"
            );
        }
    }

    // Start and Event messages follow declared schema types: plain JSON values,
    // nulls and omitted optional fields decode to their declared types, extra
    // fields are dropped, and mismatches fail at the nested message path.
    #[test]
    fn start_and_event_messages_follow_declared_schema_types() {
        let mut schema = types();
        schema.trigger = Some(open(vec![
            ("detection_type", option(StreamType::Str)),
            ("value", StreamType::Float),
        ]));
        let typed_decoder =
            || JournalDecoder::new(Arc::new(schema.clone()), Some("bound.clock".into()));
        let mut start = journal()[2].clone();
        start["payload"]["step"]["payload"]["trigger"]["payload"]["message"] =
            json!({"detection_type": "screw", "value": 3.0, "extra": true});
        let decoded_start = typed_decoder().decode(&start).unwrap();
        assert_eq!(
            at(decoded_start.value(), &["step", "message"]).to_string(),
            r#"Map("detection_type": Union("Some", "screw"), "value": 3.0)"#
        );

        let mut event = journal()[6].clone();
        event["payload"]["step"]["payload"]["payload"]["message"] =
            json!({"reason": null, "extra": 1});
        assert_eq!(
            at(
                typed_decoder().decode(&event).unwrap().value(),
                &["step", "message"]
            )
            .to_string(),
            r#"Map("reason": Union("None"))"#
        );

        for (bad_message, suffix) in [
            (json!({"value": "bad"}), ".value"),
            (json!({}), ".value"),
            (Json::Null, ""),
            (json!("raw"), ""),
        ] {
            let mut record = start.clone();
            record["payload"]["step"]["payload"]["trigger"]["payload"]["message"] = bad_message;
            let error = typed_decoder().decode(&record).unwrap_err();
            assert_eq!(
                error.field,
                format!("payload.step.payload.trigger.payload.message{suffix}")
            );
        }
        for (bad_message, suffix) in [(json!({"reason": 7}), ".reason"), (Json::Null, "")] {
            let mut record = event.clone();
            record["payload"]["step"]["payload"]["payload"]["message"] = bad_message;
            let error = typed_decoder().decode(&record).unwrap_err();
            assert_eq!(
                error.field,
                format!("payload.step.payload.payload.message{suffix}")
            );
        }
    }

    // Legacy tagged/reconstructed Start and Event shapes and malformed
    // envelopes are explicitly rejected with no implicit fallback.
    #[test]
    fn legacy_and_malformed_envelopes_are_rejected() {
        let monitor = activation("m", "Monitor", json!({"$tag": "None"}));
        for (trigger, field) in [
            (json!({"$tag": "SensorDataReceived", "payload": {}}), "$tag"),
            (json!({"$tag": "Unrecognized"}), "$tag"),
            (
                json!({"$tag": "ObservationRecorded", "payload": {"detail": {"$tag": "ObservationRecorded"}}}),
                "$tag",
            ),
            (
                json!({"kind": "message", "topic": "/sensor", "message": {}}),
                "",
            ),
            (json!({"$tag": "Received"}), "payload"),
        ] {
            let record = phase(
                &monitor,
                json!({"$tag": "Start", "payload": {"trigger": trigger}}),
                json!({"$tag": "Nothing"}),
            );
            let error = decoder().decode(&record).unwrap_err();
            let expected = if field.is_empty() {
                "payload.step.payload.trigger".to_owned()
            } else {
                format!("payload.step.payload.trigger.{field}")
            };
            assert_eq!(error.field, expected, "{error}");
        }
        for (bad_envelope, field) in [
            (
                json!({"detail": {"$tag": "ObservationRecorded"}}),
                ".detail",
            ),
            (
                json!({"detail": {"$tag": "ObservationRecorded"}, "message": {}}),
                ".detail",
            ),
            (
                json!({"$tag": "Received", "payload": {"kind": "event", "topic": "observation_recorded", "message": {}}}),
                ".$tag",
            ),
            (Json::Null, ""),
            (
                json!({"kind": "event", "topic": "observation_recorded", "message": {}, "extra": 1}),
                ".extra",
            ),
            (
                json!({"topic": "observation_recorded", "message": {}}),
                ".kind",
            ),
            (
                json!({"kind": "service", "topic": "observation_recorded", "message": {}}),
                ".kind",
            ),
            (json!({"kind": "event", "message": {}}), ".topic"),
            (
                json!({"kind": "event", "topic": "", "message": {}}),
                ".topic",
            ),
            (
                json!({"kind": "event", "topic": "observation_recorded"}),
                ".message",
            ),
        ] {
            let start = phase(
                &monitor,
                json!({"$tag": "Start", "payload": {"trigger": {"$tag": "Received", "payload": bad_envelope}}}),
                json!({"$tag": "Nothing"}),
            );
            let event = phase(
                &monitor,
                json!({"$tag": "Event", "payload": {"name": "observation_recorded", "payload": bad_envelope,
                    "emission": {"activation_id": "m", "ordinal": 1}}}),
                json!({"$tag": "Nothing"}),
            );
            assert_eq!(
                decoder().decode(&start).unwrap_err().field,
                format!("payload.step.payload.trigger.payload{field}")
            );
            assert_eq!(
                decoder().decode(&event).unwrap_err().field,
                format!("payload.step.payload.payload{field}")
            );
        }
    }
}
