//! Timed RPIO input against Redis and the equivalent finite capture.

#![cfg(feature = "testcontainers")]

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::rc::Rc;

use anyhow::Context;
use futures::StreamExt;
use macro_rules_attribute::apply;
use redis::AsyncCommands;
use serde_json::{Value as Json, json};
use sha2::{Digest, Sha256};
use smol::LocalExecutor;

use tc_testutils::redis::start_redis;
use tc_testutils::streams::with_timeout;
use trustworthiness_checker::async_test;
use trustworthiness_checker::core::REDIS_HOSTNAME;
use trustworthiness_checker::io::{InputConfigFile, InputPipeline, InputSources};
use trustworthiness_checker::{InputBatch, InputError, Value, VarName};

fn root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

/// A capture of the actual producer over Redis: its records, one
/// JSON text per line, its bytes and the clock that stamped it.
struct RedisCapture {
    lines: Vec<String>,
    bytes: Vec<u8>,
    clock: String,
}

impl RedisCapture {
    fn from_lines(lines: Vec<String>, clock: &str) -> Self {
        Self {
            bytes: format!("{}\n", lines.join("\n")).into_bytes(),
            lines,
            clock: clock.into(),
        }
    }
}

/// A compact Redis capture derived from `fixtures/rpio_journal_nominal.jsonl`:
/// every callback Write is preceded by its Knowledge record at the identical
/// timestamp, exercising Knowledge-first timestamp ties under `redis.server.time`.
fn redis_trial() -> RedisCapture {
    let raw = std::fs::read_to_string(root().join("fixtures/rpio_journal_nominal.jsonl")).unwrap();
    let mut records: Vec<Json> = raw
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    // Pair each Phase Write with the Knowledge record that follows it at the
    // same timestamp, placing Knowledge first as the live producer does.
    let mut index = 0;
    while index + 1 < records.len() {
        let is_write = records[index]["$tag"] == "Phase"
            && records[index]["payload"]["step"]["$tag"] == "Write";
        let next_is_knowledge = records[index + 1]["$tag"] == "Knowledge";
        if is_write && next_is_knowledge {
            let write_time = records[index]["payload"]["arrival"]["journal_time"].clone();
            records[index + 1]["payload"]["arrival"]["journal_time"] = write_time;
            records.swap(index, index + 1);
            index += 2;
        } else {
            index += 1;
        }
    }
    let lines = records
        .into_iter()
        .map(|record| serde_json::to_string(&record).unwrap())
        .collect();
    RedisCapture::from_lines(lines, "redis.server.time")
}

/// One tick's native resolved record and optional Redis clock sample. Record
/// order is measured by delivery count, independently of opaque source cursors.
#[derive(Debug, PartialEq)]
struct Tick {
    record: Option<Value>,
    clock: Option<(f64, String, String)>,
}

fn some(value: &Value) -> Option<&Value> {
    match value {
        Value::Union(option) if option.tag() == "Some" => option.payload(),
        _ => None,
    }
}

fn field<'a>(value: &'a Value, name: &str) -> &'a Value {
    let Value::Map(fields) = value else {
        panic!("expected a struct, got {value}")
    };
    &fields[name]
}

fn unwrap_newtype(value: &Value) -> &Value {
    match value {
        Value::Newtype(inner) => inner.value(),
        other => other,
    }
}

fn tick(batch: &InputBatch<Value>) -> Tick {
    let observation = &batch.updates().next().expect("one update").value;
    let record = some(field(observation, "record")).map(|timed| field(timed, "value").clone());
    let clock = some(field(observation, "clock")).map(|sample| {
        let Value::Float(time) = unwrap_newtype(field(sample, "time")) else {
            panic!("an instant")
        };
        let text = |name: &str| match field(sample, name) {
            Value::Str(text) => text.to_string(),
            other => panic!("{name}: {other}"),
        };
        (*time, text("clock"), text("origin"))
    });
    Tick { record, clock }
}

struct Live {
    port: u16,
    namespace: String,
    connection: redis::aio::MultiplexedConnection,
}

impl Live {
    async fn new(port: u16) -> anyhow::Result<Self> {
        let client = redis::Client::open(format!("redis://{REDIS_HOSTNAME}:{port}/0"))?;
        Ok(Self {
            port,
            namespace: format!("tc-reference-journal-{}", uuid::Uuid::new_v4()),
            connection: client.get_multiplexed_async_connection().await?,
        })
    }

    fn phase_key(&self) -> String {
        format!("{}:phase", self.namespace)
    }

    fn knowledge_key(&self) -> String {
        format!("{}:knowledge", self.namespace)
    }

    async fn add_raw(
        &mut self,
        knowledge: bool,
        id: &str,
        record: &str,
        time: &str,
    ) -> anyhow::Result<String> {
        let key = if knowledge {
            self.knowledge_key()
        } else {
            self.phase_key()
        };
        Ok(self
            .connection
            .xadd(
                key,
                id,
                &[
                    ("record", record),
                    ("journal_time", time),
                    ("journal_clock", "redis.server.time"),
                ],
            )
            .await?)
    }

    async fn add(&mut self, id: &str, record: &str) -> anyhow::Result<String> {
        let decoded: Json = serde_json::from_str(record)?;
        let time = decoded["payload"]["arrival"]["journal_time"].to_string();
        self.add_raw(decoded["$tag"] == "Knowledge", id, record, &time)
            .await
    }

    async fn add_all(&mut self, lines: &[String]) -> anyhow::Result<()> {
        for line in lines {
            self.add("*", line).await?;
        }
        Ok(())
    }

    async fn server_time(&mut self) -> anyhow::Result<f64> {
        let (seconds, micros): (u64, u64) =
            redis::cmd("TIME").query_async(&mut self.connection).await?;
        Ok(seconds as f64 + micros as f64 / 1e6)
    }

    fn config(&self, trial: &RedisCapture, extra: Json) -> InputConfigFile {
        serde_json::from_value(self.config_json(trial, extra)).unwrap()
    }

    fn config_json(&self, trial: &RedisCapture, extra: Json) -> Json {
        let mut source = json!({
            "kind": "rpio-observation-clock", "port": self.port,
            "variable": "observation", "domain": "JournalTime",
            "journal_clock": trial.clock,
            "phase_stream": self.phase_key(), "knowledge_stream": self.knowledge_key()
        });
        for (name, value) in extra.as_object().unwrap() {
            source[name] = value.clone();
        }
        json!({"sources": {"journal": source}})
    }
}

async fn open(
    config: InputConfigFile,
    executor: Rc<LocalExecutor<'static>>,
) -> anyhow::Result<trustworthiness_checker::io::OpenedInput<Value>> {
    let sources = InputSources::<Value>::from_config(
        config,
        executor.clone(),
        None,
        None,
        Default::default(),
    )?;
    InputPipeline::from_sources(sources)
        .with_executor(executor)
        .build(BTreeSet::from([VarName::new("observation")]))
        .await
}

async fn next(
    input: &mut (impl futures::Stream<Item = Result<InputBatch<Value>, InputError>> + Unpin),
    label: &str,
) -> anyhow::Result<Option<Result<Tick, InputError>>> {
    Ok(with_timeout(input.next(), 10, label)
        .await?
        .map(|batch| batch.map(|batch| tick(&batch))))
}

fn file_config(trial: &RedisCapture, file: &Path, variable: &str) -> Json {
    json!({"sources": {"journal": {
        "kind": "rpio-observation-clock-file", "variable": variable,
        "domain": "JournalTime", "journal_clock": trial.clock,
        "files": [file.display().to_string()],
        "capture_checks": [{"records":trial.lines.len(),
            "sha256":format!("{:x}", Sha256::digest(&trial.bytes)),
            "journal_clock":trial.clock}]
    }}})
}

async fn replayed(
    trial: &RedisCapture,
    executor: Rc<LocalExecutor<'static>>,
) -> anyhow::Result<Vec<Value>> {
    struct CaptureFile(PathBuf);
    impl Drop for CaptureFile {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }

    let file =
        CaptureFile(std::env::temp_dir().join(format!("tc-rpio-{}.jsonl", uuid::Uuid::new_v4())));
    std::fs::write(&file.0, &trial.bytes)?;
    let config = serde_json::from_value(file_config(trial, &file.0, "observation"))?;
    let mut input = open(config, executor).await?;
    let mut records = Vec::new();
    while let Some(tick) = next(&mut input, "replay").await? {
        records.push(tick?.record.context("a replayed record")?);
    }
    Ok(records)
}

/// Only the configured Phase and Knowledge streams are read. Knowledge is
/// visible before its same-time Phase Write, and exact tuples match replay.
#[apply(async_test)]
async fn live_records_equal_their_archive_and_only_the_two_journal_streams_are_read(
    executor: Rc<LocalExecutor<'static>>,
) -> anyhow::Result<()> {
    let container = start_redis().await;
    let mut live = Live::new(container.get_host_port_ipv4(6379).await?).await?;
    let trial = redis_trial();
    let _: String = live
        .connection
        .xadd(
            format!("{}:journal", live.namespace),
            "1-1",
            &[("record", "not a record")],
        )
        .await?;
    let _: () = live
        .connection
        .set(format!("{}:ActiveModel", live.namespace), "{}")
        .await?;
    live.add_all(&trial.lines).await?;
    let expected = replayed(&trial, executor.clone()).await?;
    assert_eq!(expected.len(), trial.lines.len());
    assert!(
        expected
            .iter()
            .any(|v| matches!(v, Value::Union(r) if r.tag() == "Knowledge"))
    );
    let mut input = open(live.config(&trial, json!({})), executor).await?;
    let mut records = Vec::new();
    while records.len() < expected.len() {
        let tick = next(&mut input, "live record")
            .await?
            .context("live input ended")??;
        assert!(
            tick.clock.is_none(),
            "periodic clocks are explicitly omitted"
        );
        records.push(tick.record.context("a live record")?);
    }
    assert_eq!(records, expected);
    // Every new Write is immediately preceded in the native capture by its
    // immutable definition at the identical timestamp, despite independent IDs.
    for pair in records.windows(2) {
        if let Value::Union(phase) = &pair[1]
            && phase.tag() == "Phase"
            && matches!(field(phase.payload().unwrap(), "step"), Value::Union(step) if step.tag() == "Write")
        {
            let Value::Union(knowledge) = &pair[0] else {
                panic!("Knowledge before Write")
            };
            assert_eq!(knowledge.tag(), "Knowledge");
            assert_eq!(
                field(
                    field(knowledge.payload().unwrap(), "arrival"),
                    "journal_time"
                ),
                field(field(phase.payload().unwrap(), "arrival"), "journal_time")
            );
        }
    }
    Ok(())
}

#[apply(async_test)]
async fn clock_samples_come_from_redis_time_after_the_records_they_cover(
    executor: Rc<LocalExecutor<'static>>,
) -> anyhow::Result<()> {
    let container = start_redis().await;
    let mut live = Live::new(container.get_host_port_ipv4(6379).await?).await?;
    let trial = redis_trial();
    let expected = replayed(&trial, executor.clone()).await?;
    let prefix = trial.lines.len() / 2;
    live.add_all(&trial.lines[..prefix]).await?;
    let before = live.server_time().await?;
    let mut input = open(live.config(&trial, json!({"clock_period_ms":5})), executor).await?;
    let mut delivered = 0;
    let mut clocks = Vec::new();
    let mut written = false;
    while clocks.len() < 6 || delivered < prefix + 1 {
        let tick = next(&mut input, "live tick").await?.context("ended")??;
        if let Some(record) = tick.record {
            assert_eq!(record, expected[delivered]);
            delivered += 1;
        }
        if let Some((time, label, origin)) = tick.clock {
            assert!(
                delivered >= prefix,
                "clock released after only {delivered} records"
            );
            assert_eq!(label, "redis.server.time");
            assert_eq!(origin, "Periodic");
            clocks.push(time);
        }
        if clocks.len() == 3 && !written {
            live.add("*", &trial.lines[prefix]).await?;
            written = true;
        }
    }
    let after = live.server_time().await?;
    assert!(
        clocks.windows(2).all(|pair| pair[0] <= pair[1]),
        "{clocks:?}"
    );
    assert!(
        clocks.iter().all(|time| (before..=after).contains(time)),
        "{before} {clocks:?} {after}"
    );
    assert_eq!(delivered, prefix + 1);
    Ok(())
}

#[apply(async_test)]
async fn live_replay_accepts_redelivery_and_rejects_reuse_of_a_write_sequence(
    executor: Rc<LocalExecutor<'static>>,
) -> anyhow::Result<()> {
    let container = start_redis().await;
    let mut live = Live::new(container.get_host_port_ipv4(6379).await?).await?;
    let text = std::fs::read_to_string(root().join("fixtures/rpio_journal_nominal.jsonl"))?;
    let first = text.lines().next().unwrap();
    let trial = RedisCapture::from_lines(vec![first.to_owned()], "redis.server.time");
    live.add("*", first).await?;
    let mut input = open(live.config(&trial, json!({})), executor).await?;
    let original = next(&mut input, "original write")
        .await?
        .context("live input ended")??;
    assert!(matches!(original.record, Some(Value::Union(record)) if record.tag() == "Knowledge"));

    live.add("*", first).await?;
    let redelivered = next(&mut input, "redelivered write")
        .await?
        .context("live input ended")??;
    assert!(
        matches!(redelivered.record, Some(Value::Union(record)) if record.tag() == "Knowledge")
    );

    let mut conflicting: Json = serde_json::from_str(first)?;
    conflicting["payload"]["version"]["ref"]["key"] = "SecondKey".into();
    conflicting["payload"]["version"]["value"]["$tag"] = "SecondKey".into();
    live.add("*", &conflicting.to_string()).await?;
    let error = next(&mut input, "conflicting write")
        .await?
        .context("live input ended")?
        .expect_err("live Redis admitted a second key at an already committed write sequence");
    assert!(
        error.to_string().contains("reuses write sequence"),
        "{error:#}"
    );
    Ok(())
}

/// Close every Redis connection but the test's own, as a server restart or
/// a network fault would.
async fn drop_other_connections(live: &mut Live) -> anyhow::Result<()> {
    let _: i64 = redis::cmd("CLIENT")
        .arg(&["KILL", "TYPE", "normal", "SKIPME", "yes"][..])
        .query_async(&mut live.connection)
        .await?;
    Ok(())
}

/// A dropped connection is reopened under the source's `retry`, and reading
/// resumes after the last record delivered: none is repeated or skipped.
#[apply(async_test)]
async fn a_reconnected_journal_resumes_after_the_last_delivered_record(
    executor: Rc<LocalExecutor<'static>>,
) -> anyhow::Result<()> {
    let container = start_redis().await;
    let mut live = Live::new(container.get_host_port_ipv4(6379).await?).await?;
    let trial = redis_trial();
    let expected = replayed(&trial, executor.clone()).await?;
    let prefix = trial.lines.len() / 2;
    live.add_all(&trial.lines[..prefix]).await?;
    let retry = json!({"retry": {"initial_delay_ms": 10, "max_delay_ms": 50}});
    let mut input = open(live.config(&trial, retry), executor).await?;
    let mut records = Vec::new();
    while records.len() < prefix {
        let tick = next(&mut input, "record before the fault")
            .await?
            .context("live input ended")??;
        records.push(tick.record.context("a live record")?);
    }
    drop_other_connections(&mut live).await?;
    live.add_all(&trial.lines[prefix..]).await?;
    while records.len() < expected.len() {
        let tick = next(&mut input, "record after reconnection")
            .await?
            .context("live input ended")??;
        records.push(tick.record.context("a live record")?);
    }
    assert_eq!(records, expected);
    Ok(())
}

/// Once the configured attempts are spent, a dropped connection ends the
/// source with an error, as for the other Redis sources.
#[apply(async_test)]
async fn a_dropped_connection_is_an_error_once_retry_attempts_are_spent(
    executor: Rc<LocalExecutor<'static>>,
) -> anyhow::Result<()> {
    let container = start_redis().await;
    let mut live = Live::new(container.get_host_port_ipv4(6379).await?).await?;
    let trial = redis_trial();
    live.add_all(&trial.lines[..1]).await?;
    let retry = json!({"retry": {"max_attempts": 1}});
    let mut input = open(live.config(&trial, retry), executor).await?;
    next(&mut input, "first record")
        .await?
        .context("live input ended")??;
    drop_other_connections(&mut live).await?;
    let error = next(&mut input, "the connection error")
        .await?
        .context("live input ended without an error")?
        .err()
        .context("a record arrived instead of the connection error")?;
    assert!(error.to_string().contains("RPIO Redis"), "{error}");
    Ok(())
}
