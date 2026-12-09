//! The Knowledge versions a journal has written.
//!
//! A phase record names the versions it reads, writes or cites; each is
//! written once, with its value and writer, by a Knowledge record. The
//! decoder completes a named version with exactly the version written under
//! that name, never another version of the same key.

use std::collections::BTreeMap;
use std::fmt;

use ecow::EcoString;
use serde_json::Value as Json;

use super::wire::RecordError;

/// A Knowledge version: its store epoch, its global write sequence and its
/// key together. The same key at another sequence, or the same sequence in
/// another store epoch, is another version.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Version {
    pub store_epoch: EcoString,
    pub global_write_sequence: i64,
    pub key: EcoString,
}

impl fmt::Display for Version {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "write {} of `{}` in store epoch `{}`",
            self.global_write_sequence, self.key, self.store_epoch
        )
    }
}

impl Version {
    /// The version a JSON `{store_epoch, global_write_sequence, key}` names,
    /// if it names one.
    pub(crate) fn of_json(json: &Json) -> Option<Self> {
        let store_epoch = json.get("store_epoch")?.as_str()?;
        let key = json.get("key")?.as_str()?;
        Some(Self {
            store_epoch: store_epoch.into(),
            global_write_sequence: json.get("global_write_sequence")?.as_i64()?,
            key: key.into(),
        })
    }
}

type WriteSlot = (EcoString, i64);

impl Version {
    fn slot(&self) -> WriteSlot {
        (self.store_epoch.clone(), self.global_write_sequence)
    }
}

/// The version a Knowledge record writes, and its `{ref, value, written_by}`.
pub(crate) fn definition(record: &Json) -> Option<(Version, &Json)> {
    if record.get("$tag")?.as_str()? != "Knowledge" {
        return None;
    }
    let written = record.pointer("/payload/version")?;
    Some((Version::of_json(written.get("ref")?)?, written))
}

/// The versions a journal has written, indexed by the write slot shared by
/// all Knowledge keys in a store epoch.
#[derive(Clone, Debug, Default)]
pub struct KnowledgeResolver {
    versions: BTreeMap<WriteSlot, (EcoString, Json)>,
}

impl KnowledgeResolver {
    /// The exact version the journal wrote, if its key agrees with the slot.
    pub fn get(&self, version: &Version) -> Option<&Json> {
        let (key, resolved) = self.versions.get(&version.slot())?;
        (key == &version.key).then_some(resolved)
    }

    /// Redelivery may repeat a definition with the same key, value and
    /// writer; a write sequence is otherwise committed once in a store epoch.
    pub(crate) fn check_definition(
        &self,
        version: &Version,
        written: &Json,
    ) -> Result<(), RecordError> {
        let Some((key, earlier)) = self.versions.get(&version.slot()) else {
            return Ok(());
        };
        if key != &version.key {
            return Err(RecordError::new(
                "payload.version",
                format!(
                    "{version} reuses write sequence {} of store epoch `{}`, already committed for `{key}`",
                    version.global_write_sequence, version.store_epoch
                ),
            ));
        }
        if earlier.get("value") != written.get("value")
            || earlier.get("written_by") != written.get("written_by")
        {
            return Err(RecordError::new(
                "payload.version",
                format!("an immutable write of {version} differs from its earlier definition"),
            ));
        }
        Ok(())
    }

    pub(crate) fn remember(&mut self, version: Version, written: Json) {
        self.versions.insert(version.slot(), (version.key, written));
    }
}
