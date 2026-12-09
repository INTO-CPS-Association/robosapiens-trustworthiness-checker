//! Decodes the producer's RPIO observation journal into DSRV records.

mod decoder;
mod knowledge_resolver;
mod model;
mod wire;

/// Clock label for a journal read without an explicit clock binding.
pub const UNLABELLED_CLOCK: &str = "unlabelled";

pub use decoder::JournalDecoder;
pub use model::{AdmissionTimestamp, DecodedRecord, ObservationSeq};
pub use wire::{RecordError, RecordTypes};
