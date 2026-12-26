//! Rev.2 P4: CLEAR history-record interface (deterministic, OS-independent).
//!
//! The core never assumes a CLEAR IPC implementation. Records are held
//! unconfirmed until a matching ack arrives; a record failure never
//! re-executes delivery.

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClearAck {
    Confirmed,
    Failed,
    Unknown,
}

pub trait ClearSink {
    fn submit(&mut self, seq: u64, record: &[u8]) -> ClearAck;
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PendingRecord {
    pub seq: u64,
    pub bytes: Vec<u8>,
}

pub struct ClearLedger<S: ClearSink> {
    sink: S,
    pending: Vec<PendingRecord>,
}

impl<S: ClearSink> ClearLedger<S> {
    pub fn new(sink: S) -> Self {
        Self { sink, pending: Vec::new() }
    }

    pub fn pending(&self) -> &[PendingRecord] {
        &self.pending
    }

    /// Record a delivered frame. On Confirmed the record is released.
    /// On Failed/Unknown it stays pending and delivery is not repeated.
    pub fn record(&mut self, seq: u64, bytes: &[u8]) -> ClearAck {
        match self.sink.submit(seq, bytes) {
            ClearAck::Confirmed => ClearAck::Confirmed,
            ack => {
                if !self.pending.iter().any(|r| r.seq == seq) {
                    self.pending.push(PendingRecord { seq, bytes: bytes.to_vec() });
                }
                ack
            }
        }
    }

    pub fn retry_pending(&mut self) -> Vec<(u64, ClearAck)> {
        let mut results = Vec::new();
        let mut remaining = Vec::new();
        for record in self.pending.drain(..) {
            let ack = self.sink.submit(record.seq, &record.bytes);
            results.push((record.seq, ack));
            if ack != ClearAck::Confirmed {
                remaining.push(record);
            }
        }
        self.pending = remaining;
        results
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct FlakySink {
        fail_first: bool,
    }
    impl ClearSink for FlakySink {
        fn submit(&mut self, _seq: u64, _record: &[u8]) -> ClearAck {
            if self.fail_first {
                self.fail_first = false;
                ClearAck::Failed
            } else {
                ClearAck::Confirmed
            }
        }
    }

    #[test]
    fn failed_record_is_held_not_redelivered() {
        let mut ledger = ClearLedger::new(FlakySink { fail_first: true });
        assert_eq!(ledger.record(1, b"frame"), ClearAck::Failed);
        assert_eq!(ledger.pending().len(), 1);
        let results = ledger.retry_pending();
        assert_eq!(results, vec![(1, ClearAck::Confirmed)]);
        assert!(ledger.pending().is_empty());
    }
}
