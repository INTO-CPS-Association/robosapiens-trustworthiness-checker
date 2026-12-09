//! Decodes the producer's RPIO observation journal into DSRV records, and
//! reads it as input: replayed from files, or followed live in Redis. It also
//! owns the embedded `rpio` DSRV library that declares those records.

mod config;
mod decoder;
mod knowledge_resolver;
mod library;
mod model;
mod observation_clock;
mod observation_file;
#[cfg(feature = "redis")]
mod observation_redis;
mod replay_samples;
mod replay_steps;
mod source;
mod wire;

/// Clock label for a journal read without an explicit clock binding.
const UNLABELLED_CLOCK: &str = "unlabelled";

pub use config::{
    ReplayStepConfig, ReplaySteps, RpioCaptureCheck, RpioReplaySample, RpioReplaySamples,
};
pub(crate) use config::{
    default_database, default_knowledge_stream, default_phase_stream, validate_source,
};
pub(crate) use library::LIBRARY;
pub(crate) use source::RpioSource;

use decoder::JournalDecoder;
use wire::RecordTypes;
