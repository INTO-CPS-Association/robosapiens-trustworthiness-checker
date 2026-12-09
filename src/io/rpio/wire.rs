//! Application values and errors of journal decoding.
//!
//! A Knowledge value and the message of a Start or an Event are read against
//! the types the specification declares for `Observation<K, E, M, D>`
//! ([`RecordTypes`]); where it declares none, a value is kept as the JSON it is.

use ecow::EcoString;
use serde_json::Value as Json;

use crate::core::{NewtypeValue, StreamType, UnionPayload, UnionValue, Value, ValueMap};

use super::model::ObservationSeq;

/// Why a record could not be decoded: where (the reader's count of the
/// record, once known, and the field) and what is wrong there.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{}field `{field}`: {problem}", .position.as_ref().map(|p| format!("record {p}, ")).unwrap_or_default())]
pub struct RecordError {
    pub position: Option<String>,
    pub field: String,
    pub problem: String,
    unrecorded: bool,
}

impl RecordError {
    pub(crate) fn new(field: impl Into<String>, problem: impl Into<String>) -> Self {
        Self {
            position: None,
            field: field.into(),
            problem: problem.into(),
            unrecorded: false,
        }
    }

    /// The record names a Knowledge version the reader has not seen yet.
    /// A live reader may wait for the missing definition and retry.
    #[cfg(any(feature = "redis", test))]
    pub fn is_unrecorded(&self) -> bool {
        self.unrecorded
    }

    pub(crate) fn unrecorded(field: impl Into<String>, version: &str) -> Self {
        Self {
            unrecorded: true,
            ..Self::new(
                field,
                format!("names {version}, which no record read before it wrote"),
            )
        }
    }

    pub(crate) fn at(mut self, seq: ObservationSeq) -> Self {
        self.position = Some(seq.to_string());
        self
    }
}

/// The application types a record's values are read against: the
/// specification's `K` (the Knowledge union), `E` (sent messages) and `M`
/// (received messages). A type the specification does not declare, as
/// before its types are bound, is `None`, and a value there is read as the
/// JSON it is.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RecordTypes {
    pub knowledge: Option<StreamType>,
    pub event: Option<StreamType>,
    pub trigger: Option<StreamType>,
}

impl RecordTypes {
    /// The `K`, `E` and `M` of a declared
    /// `Struct<record: Option<TimedValue<Record<K, E, M>, D>>, clock: ...>`.
    /// A part the declaration does not reach is undeclared.
    pub fn of_observation(declared: &StreamType) -> Self {
        Self::of(
            field(declared, "record")
                .and_then(|record| arm(record, "Some"))
                .and_then(|timed| field(timed, "value")),
        )
    }

    /// The `K`, `E` and `M` of a declared `Record<K, E, M>`, as a source
    /// without a clock delivers it. A part the declaration does not reach
    /// is undeclared.
    pub fn of_record(declared: &StreamType) -> Self {
        Self::of(Some(declared))
    }

    fn of(record: Option<&StreamType>) -> Self {
        let step = record
            .and_then(|record| arm(record, "Phase"))
            .and_then(|phase| field(phase, "step"));
        let message = |tag: &str| {
            step.and_then(|step| arm(step, tag))
                .and_then(|step| field(step, "message"))
                .cloned()
        };
        Self {
            knowledge: record
                .and_then(|record| arm(record, "Knowledge"))
                .and_then(|knowledge| field(knowledge, "version"))
                .and_then(|version| field(version, "value"))
                .cloned(),
            event: message("Event"),
            trigger: message("Start"),
        }
    }
}

fn field<'a>(declared: &'a StreamType, name: &str) -> Option<&'a StreamType> {
    match declared {
        StreamType::Struct(fields, _) => fields
            .iter()
            .find(|(field, _)| field == name)
            .map(|(_, ty)| ty),
        _ => None,
    }
}

fn arm<'a>(declared: &'a StreamType, tag: &str) -> Option<&'a StreamType> {
    match declared {
        StreamType::Union(alternatives) => match alternatives.alternative(tag)?.1.payload() {
            UnionPayload::Of(payload) => Some(payload),
            UnionPayload::Nullary => None,
        },
        _ => None,
    }
}

/// A field path inside a record, for error messages.
#[derive(Clone)]
pub(crate) struct Path(String);

impl std::fmt::Display for Path {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl Path {
    pub(crate) fn root() -> Self {
        Self(String::new())
    }

    pub(crate) fn join(&self, name: &str) -> Self {
        if self.0.is_empty() {
            Self(name.to_owned())
        } else {
            Self(format!("{}.{name}", self.0))
        }
    }

    pub(crate) fn error(&self, name: &str, problem: impl Into<String>) -> RecordError {
        RecordError::new(self.join(name).0, problem)
    }

    pub(crate) fn here(&self, problem: impl Into<String>) -> RecordError {
        RecordError::new(self.0.clone(), problem)
    }
}

/// A Knowledge value: the arm of `K` named by its key.
pub(super) fn knowledge(
    json: &Json,
    key: &EcoString,
    ty: Option<&StreamType>,
    at: &Path,
) -> Result<Value, RecordError> {
    let Some(ty) = ty else {
        return Ok(tagged(key, plain(json)));
    };
    let payload = match ty {
        StreamType::Union(alternatives) => match alternatives.alternative(key) {
            Some((_, alternative)) => match alternative.payload() {
                UnionPayload::Of(payload) => typed(json, payload, at)?,
                UnionPayload::Nullary => {
                    return Err(
                        at.here(format!("Knowledge key `{key}` is declared without a value"))
                    );
                }
            },
            None => {
                return Err(at.here(format!(
                    "Knowledge key `{key}` is not declared in the specification's Knowledge type"
                )));
            }
        },
        other => {
            return Err(at.here(format!(
                "the specification declares Knowledge as {other}, which is not a union of keys"
            )));
        }
    };
    Ok(tagged(key, payload))
}

/// An application value read against its declared type, or as the JSON it
/// is where the specification declares none.
pub(super) fn declared(
    json: &Json,
    ty: Option<&StreamType>,
    at: &Path,
) -> Result<Value, RecordError> {
    match ty {
        Some(ty) => typed(json, ty, at),
        None => Ok(plain(json)),
    }
}

/// An application value read against its declared type.
pub(super) fn typed(json: &Json, ty: &StreamType, at: &Path) -> Result<Value, RecordError> {
    let mismatch = || {
        let found = match json {
            Json::Null => "null".to_owned(),
            Json::Object(_) => "an object".to_owned(),
            Json::Array(_) => "a list".to_owned(),
            other => other.to_string(),
        };
        Err(at.here(format!("{found} does not have the declared type {ty}")))
    };
    Ok(match (ty, json) {
        (StreamType::Union(alternatives), _) if is_option(alternatives) => match json {
            Json::Null => none(),
            // The Option's own arms written as tagged values, as the
            // producer writes every Option; any other tag is the inner value's.
            _ if matches!(tagged_json(json), Some(("None" | "Some", _))) => {
                return union_typed(json, alternatives, at);
            }
            _ => {
                let UnionPayload::Of(inner) = alternatives
                    .alternative("Some")
                    .expect("checked by is_option")
                    .1
                    .payload()
                else {
                    unreachable!("checked by is_option")
                };
                some(typed(json, inner, at)?)
            }
        },
        (StreamType::Struct(fields, _), Json::Object(members)) => fields
            .iter()
            .map(|(name, ty)| {
                let at = at.join(name);
                let value = match members.get(name.as_str()) {
                    Some(value) => typed(value, ty, &at)?,
                    None => match ty {
                        StreamType::Union(alternatives) if is_option(alternatives) => none(),
                        _ => return Err(at.here("missing")),
                    },
                };
                Ok((name.clone(), value))
            })
            .collect::<Result<ValueMap, _>>()
            .map(Value::Map)?,
        (StreamType::List(inner), Json::Array(items)) => Value::List(
            items
                .iter()
                .enumerate()
                .map(|(index, item)| typed(item, inner, &at.join(&index.to_string())))
                .collect::<Result<_, _>>()?,
        ),
        (StreamType::Union(alternatives), _) if tagged_json(json).is_some() => {
            return union_typed(json, alternatives, at);
        }
        (StreamType::Newtype(schema), _) => {
            NewtypeValue::new(schema.brand().clone(), typed(json, schema.repr(), at)?).into()
        }
        (StreamType::Int, Json::Number(number)) => match number.as_i64() {
            Some(value) => Value::Int(value),
            None => return mismatch(),
        },
        // A float field may be written without a fraction.
        (StreamType::Float, Json::Number(number)) => match number.as_f64() {
            Some(value) => Value::Float(value),
            None => return mismatch(),
        },
        (StreamType::Str, Json::String(text)) => Value::Str(text.as_str().into()),
        (StreamType::Bool, Json::Bool(value)) => Value::Bool(*value),
        (StreamType::Unit, Json::Null) => Value::Unit,
        _ => return mismatch(),
    })
}

/// `{"$tag": T}` or `{"$tag": T, "payload": P}`: a union value as the wire
/// writes one.
pub(super) fn tagged_json(json: &Json) -> Option<(&str, Option<&Json>)> {
    let Json::Object(members) = json else {
        return None;
    };
    let Some(Json::String(tag)) = members.get("$tag") else {
        return None;
    };
    members
        .keys()
        .all(|key| key == "$tag" || key == "payload")
        .then(|| (tag.as_str(), members.get("payload")))
}

/// A tagged union value read against its declared arms.
fn union_typed(
    json: &Json,
    alternatives: &crate::core::ClosedUnion<StreamType>,
    at: &Path,
) -> Result<Value, RecordError> {
    let (tag, payload) = tagged_json(json).expect("the caller checked the union is tagged");
    let Some((_, alternative)) = alternatives.alternative(tag) else {
        let declared: Vec<&str> = alternatives
            .alternatives()
            .iter()
            .map(|alternative| alternative.tag().as_str())
            .collect();
        return Err(at.here(format!(
            "`{tag}` is not an arm of the declared union; its arms are {}",
            declared.join(", ")
        )));
    };
    match (alternative.payload(), payload) {
        (UnionPayload::Nullary, None) => Ok(nullary(tag)),
        (UnionPayload::Nullary, Some(_)) => {
            Err(at.error("payload", format!("`{tag}` carries no payload")))
        }
        (UnionPayload::Of(ty), Some(payload)) => {
            Ok(tagged(tag, typed(payload, ty, &at.join(tag))?))
        }
        (UnionPayload::Of(ty), None) => Ok(tagged(tag, typed(&Json::Null, ty, &at.join(tag))?)),
    }
}

fn is_option(alternatives: &crate::core::ClosedUnion<StreamType>) -> bool {
    matches!(
        (alternatives.alternatives(), alternatives.alternative("None"), alternatives.alternative("Some")),
        ([_, _], Some((_, none)), Some((_, some)))
            if matches!(none.payload(), UnionPayload::Nullary)
                && matches!(some.payload(), UnionPayload::Of(_))
    )
}

/// A JSON value as it is: `null` is `Unit`, a tagged object is a union and
/// any other object is a map.
pub(super) fn plain(json: &Json) -> Value {
    if let Some((tag, payload)) = tagged_json(json) {
        return UnionValue::new(tag, payload.map(plain)).into();
    }
    match json {
        Json::Null => Value::Unit,
        Json::Bool(value) => Value::Bool(*value),
        Json::Number(number) => match number.as_i64() {
            Some(value) => Value::Int(value),
            None => Value::Float(number.as_f64().unwrap_or(f64::NAN)),
        },
        Json::String(text) => Value::Str(text.as_str().into()),
        Json::Array(items) => Value::List(items.iter().map(plain).collect()),
        Json::Object(members) => Value::Map(
            members
                .iter()
                .map(|(name, value)| (name.as_str().into(), plain(value)))
                .collect(),
        ),
    }
}

pub(super) fn record_value<const N: usize>(tag: &str, fields: [(&str, Value); N]) -> Value {
    tagged(
        tag,
        Value::Map(
            fields
                .into_iter()
                .map(|(name, value)| (EcoString::from(name), value))
                .collect(),
        ),
    )
}

/// A tag that carries nothing, which is a value in its own right.
pub(super) fn nullary(tag: &str) -> Value {
    UnionValue::new(tag, None).into()
}

pub(super) fn tagged(tag: &str, payload: Value) -> Value {
    UnionValue::new(tag, Some(payload)).into()
}

pub(super) fn some(value: Value) -> Value {
    tagged("Some", value)
}

pub(super) fn none() -> Value {
    nullary("None")
}

/// `{"$tag": T}` or `{"$tag": T, "payload": P}`.
pub(super) fn union_of<'a>(
    json: &'a Json,
    at: &Path,
) -> Result<(&'a str, Option<&'a Json>), RecordError> {
    let Json::Object(members) = json else {
        return Err(at.here("expected a tagged value"));
    };
    let Some(Json::String(tag)) = members.get("$tag") else {
        return Err(at.here("expected a tagged value"));
    };
    if members.keys().any(|key| key != "$tag" && key != "payload") {
        return Err(at.here("a tagged value has only `$tag` and `payload`"));
    }
    Ok((tag, members.get("payload")))
}

pub(super) fn nullary_only(
    tag: &str,
    payload: Option<&Json>,
    at: &Path,
) -> Result<(), RecordError> {
    match payload {
        None => Ok(()),
        Some(_) => Err(at.error("payload", format!("`{tag}` carries no payload"))),
    }
}

pub(super) fn member<'a>(json: &'a Json, name: &str, at: &Path) -> Result<&'a Json, RecordError> {
    match json {
        Json::Object(members) => members.get(name).ok_or_else(|| at.error(name, "missing")),
        _ => Err(at.here("expected an object")),
    }
}

pub(super) fn string<'a>(json: &'a Json, name: &str, at: &Path) -> Result<&'a str, RecordError> {
    match member(json, name, at)? {
        Json::String(text) => Ok(text),
        other => Err(at.error(name, format!("{other}, expected a string"))),
    }
}

/// A string that names something, which the empty string does not.
pub(super) fn identity(json: &Json, name: &str, at: &Path) -> Result<EcoString, RecordError> {
    let text = string(json, name, at)?;
    if text.is_empty() {
        return Err(at.error(name, "empty, and an identity names something"));
    }
    Ok(text.into())
}

/// A sequence: a whole number from one that fits a positive `i64`.
pub(super) fn sequence(json: &Json, name: &str, at: &Path) -> Result<i64, RecordError> {
    match member(json, name, at)?.as_i64() {
        Some(value) if value >= 1 => Ok(value),
        _ => Err(at.error(name, "expected a whole number from 1")),
    }
}

#[cfg(test)]
mod tests {
    use crate::core::{ClosedUnion, UnionAlternative};

    use super::*;

    fn union(arms: Vec<(&str, Option<StreamType>)>) -> StreamType {
        StreamType::Union(
            ClosedUnion::new(arms.into_iter().map(|(tag, payload)| {
                UnionAlternative::new(tag, payload.map_or(UnionPayload::Nullary, UnionPayload::Of))
            }))
            .unwrap(),
        )
    }

    // A union in an application value is written `{"$tag": T, "payload": P}`;
    // an Option of one may be written with or without its own Some.
    #[test]
    fn tagged_unions_are_read_against_their_declared_arms() {
        let mode = union(vec![("Auto", None), ("Manual", Some(StreamType::Int))]);
        let option = union(vec![("None", None), ("Some", Some(mode.clone()))]);
        let ty = StreamType::Struct(
            [("mode", option), ("set", mode)]
                .into_iter()
                .map(|(name, ty)| (EcoString::from(name), ty))
                .collect(),
            true,
        );
        let read = |json: Json| typed(&json, &ty, &Path::root()).map(|value| value.to_string());
        let auto = r#"Union("Some", Union("Auto"))"#;
        for written in [
            serde_json::json!({"mode": {"$tag": "Auto"}, "set": {"$tag": "Manual", "payload": 2}}),
            serde_json::json!({"mode": {"$tag": "Some", "payload": {"$tag": "Auto"}}, "set": {"$tag": "Manual", "payload": 2}}),
        ] {
            let text = read(written).unwrap();
            assert!(
                text.contains(auto) && text.contains(r#"Union("Manual", 2)"#),
                "{text}"
            );
        }
        let none =
            read(serde_json::json!({"mode": {"$tag": "None"}, "set": {"$tag": "Auto"}})).unwrap();
        assert!(none.contains(r#""mode": Union("None")"#), "{none}");
        assert!(read(serde_json::json!({"set": {"$tag": "Other"}})).is_err());
        assert!(read(serde_json::json!({"set": {"$tag": "Auto", "payload": 1}})).is_err());
    }
}
