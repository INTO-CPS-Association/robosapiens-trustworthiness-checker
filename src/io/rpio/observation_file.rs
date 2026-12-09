//! Reading RPIO journal files whole, for a finite replay.
//!
//! Each nonblank line is one journal record, in the order the capture holds
//! it; files are read in order as one journal. A capture of the journal's two
//! streams can name a write before the corresponding Knowledge record
//! appears, so those writes are indexed before the capture is decoded.
//!
//! Frozen captures are checked for their digest, record count, line
//! termination, and clock label before replay.

use anyhow::Context;
use ecow::EcoString;
use serde_json::Value as Json;
use sha2::{Digest, Sha256};

use crate::core::{InputBatch, Value, VarName};

use super::decoder::JournalDecoder;
use super::model::DecodedRecord;

/// One decoded journal record, and where it was read: the file and line, as
/// `path:line`.
#[derive(Debug)]
pub(crate) struct FileRecord {
    pub record: DecodedRecord,
    pub cursor: EcoString,
}

/// Every record of `files`, each as one update of `variable`.
pub(crate) fn read_files(
    files: &[String],
    variable: VarName,
    decoder: &JournalDecoder,
    checks: &[crate::io::config::RpioCaptureCheck],
) -> anyhow::Result<Vec<InputBatch<Value>>> {
    Ok(read_records(files, decoder, checks)?
        .into_iter()
        .map(|record| InputBatch::update(variable.clone(), record.record.into_value()))
        .collect())
}

/// Check each frozen capture before decoding its records.
pub(crate) fn read_records(
    files: &[String],
    decoder: &JournalDecoder,
    checks: &[crate::io::config::RpioCaptureCheck],
) -> anyhow::Result<Vec<FileRecord>> {
    anyhow::ensure!(
        checks.is_empty() || checks.len() == files.len(),
        "RPIO capture_checks must name every configured file in order"
    );
    let mut parsed = Vec::new();
    for (file_index, path) in files.iter().enumerate() {
        let contents = std::fs::read_to_string(path)
            .with_context(|| format!("RPIO observation file `{path}` could not be read"))?;
        let check = checks.get(file_index);
        if let Some(check) = check {
            let digest = format!("{:x}", Sha256::digest(contents.as_bytes()));
            anyhow::ensure!(
                digest.eq_ignore_ascii_case(&check.sha256),
                "RPIO observation file `{path}` SHA-256 differs from its frozen capture"
            );
            let records = contents
                .lines()
                .filter(|line| !line.trim().is_empty())
                .count();
            anyhow::ensure!(
                records == check.records,
                "RPIO observation file `{path}` capture extent differs: expected {} records, received {records}",
                check.records
            );
            anyhow::ensure!(
                contents.is_empty() || contents.ends_with('\n'),
                "RPIO observation file `{path}` has no final line terminator"
            );
        }
        for (index, line) in contents.lines().enumerate() {
            if line.trim().is_empty() {
                continue;
            }
            let cursor: EcoString = format!("{path}:{}", index + 1).into();
            let record: Json = serde_json::from_str(line)
                .with_context(|| format!("RPIO observation file `{path}` line {}", index + 1))?;
            if let Some(check) = check
                && let Some(clock) = record.pointer("/payload/arrival/journal_clock")
            {
                anyhow::ensure!(
                    clock.as_str() == Some(check.journal_clock.as_str()),
                    "RPIO observation file `{path}` line {} clock {clock} differs from capture clock `{}`",
                    index + 1,
                    check.journal_clock
                );
            }
            parsed.push((cursor, record));
        }
    }

    let mut decoder = decoder.clone();
    for (cursor, record) in &parsed {
        decoder.index(record).with_context(|| at(cursor))?;
    }
    let mut records = Vec::with_capacity(parsed.len());
    for (cursor, json) in parsed {
        let record = decoder.decode(&json).with_context(|| at(&cursor))?;
        records.push(FileRecord { record, cursor });
    }
    Ok(records)
}

/// `RPIO observation file `<path>` line <n>`, from a `path:line` cursor.
fn at(cursor: &str) -> String {
    let (path, line) = cursor.rsplit_once(':').expect("a cursor is path:line");
    format!("RPIO observation file `{path}` line {line}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replay_refuses_a_second_key_at_the_same_write_sequence() {
        let text = std::fs::read_to_string("fixtures/rpio_journal_nominal.jsonl").unwrap();
        let first = text.lines().next().unwrap();
        let mut second: Json = serde_json::from_str(first).unwrap();
        second["payload"]["version"]["ref"]["key"] = "SecondKey".into();
        second["payload"]["version"]["value"]["$tag"] = "SecondKey".into();

        let path = std::env::temp_dir().join(format!("tc-rpio-{}.jsonl", uuid::Uuid::new_v4()));
        let files = [path.display().to_string()];
        let decoder = JournalDecoder::new(Default::default(), Some("fixture.journal".into()));
        std::fs::write(&path, format!("{first}\n{second}\n")).unwrap();
        let conflict = read_records(&files, &decoder, &[]);

        second["payload"]["version"]["ref"]["store_epoch"] = "other-epoch".into();
        std::fs::write(&path, format!("{first}\n{second}\n")).unwrap();
        let other_epoch = read_records(&files, &decoder, &[]);
        std::fs::remove_file(path).unwrap();

        let message = format!("{:#}", conflict.unwrap_err());
        assert!(message.contains("line 2"), "{message}");
        assert!(message.contains("reuses write sequence"), "{message}");
        assert_eq!(other_epoch.unwrap().len(), 2);
    }
}
