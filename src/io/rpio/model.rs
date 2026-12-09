//! One decoded journal record and its admission metadata.
//!
//! [`DecodedRecord`] keeps the reader's count of the record and its admission
//! time and clock natively beside the [`Value`] DSRV reads, so a source can
//! check its clock binding without looking into the Value.

use crate::core::Value;
use crate::core::time::ClockId;

/// A count of the records a reader has decoded: zero before the first, and
/// then the ordinal of the last one. The journal does not number its records,
/// so this is the reader's count, and it fits a positive `i64`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ObservationSeq(u64);

impl ObservationSeq {
    /// Nothing admitted yet: the boundary before the first record.
    pub const ZERO: Self = Self(0);
    pub const MAX: u64 = i64::MAX as u64;

    /// A sequence that fits a positive `i64`, or `None`.
    pub fn new(seq: u64) -> Option<Self> {
        (seq <= Self::MAX).then_some(Self(seq))
    }

    pub fn get(self) -> u64 {
        self.0
    }

    /// The sequence after this one; `None` rather than wrap.
    pub fn next(self) -> Option<Self> {
        Self::new(self.0 + 1)
    }
}

impl std::fmt::Display for ObservationSeq {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

/// When a record was admitted: a time, in seconds, read from the clock the
/// journal is bound to. JSON numbers are finite and the decoder refuses an
/// empty clock.
#[derive(Clone, Debug, PartialEq)]
pub struct AdmissionTimestamp {
    pub time: f64,
    pub clock: ClockId,
}

/// One decoded record: its admission metadata and the
/// `rpio::journal::Record` value it stands for.
///
/// Whether its clock is the one a source is bound to is the source's check;
/// what the record means beside other records is the DSRV coordinator's.
#[derive(Clone, Debug, PartialEq)]
pub struct DecodedRecord {
    seq: ObservationSeq,
    admitted_at: AdmissionTimestamp,
    value: Value,
}

impl DecodedRecord {
    pub(crate) fn new(seq: ObservationSeq, admitted_at: AdmissionTimestamp, value: Value) -> Self {
        Self {
            seq,
            admitted_at,
            value,
        }
    }

    /// The reader's ordinal of this record, from one.
    pub fn seq(&self) -> ObservationSeq {
        self.seq
    }

    pub fn admitted_at(&self) -> &AdmissionTimestamp {
        &self.admitted_at
    }

    pub fn value(&self) -> &Value {
        &self.value
    }

    pub fn into_value(self) -> Value {
        self.value
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_sequence_stops_before_it_leaves_a_positive_i64() {
        let last = ObservationSeq::new(ObservationSeq::MAX).unwrap();
        assert_eq!(last.next(), None);
        assert_eq!(ObservationSeq::new(ObservationSeq::MAX + 1), None);
        assert_eq!(ObservationSeq::ZERO.next().unwrap().get(), 1);
    }
}
