//! Rev.2 §3.1–§3.5: deterministic, OS-independent LangP delivery core.
//!
//! Relay keeps LangP frames as opaque byte strings: it never interprets
//! payloads, CBOR, fragments, or cryptography (those are Lang's contract).
//! It only validates the `TOKEN:u8 | FLAGS:u8 | LEN:u16be | PAYLOAD` envelope
//! and manages explicit, bidirectional delivery state separately from
//! CLEAR record state. An unknown delivery outcome is never auto-resent.

use cosm_langp::{F_CONT, F_ENC, F_LAST, FRAME_HEADER_LEN};

/// Outcome of a single delivery attempt to an explicitly named destination.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeliveryOutcome {
    Delivered,
    NotDelivered,
    Unknown,
}

/// Transport abstraction. Implementations must deliver to the destination
/// given by the caller; the core never infers a destination from content.
pub trait Transport {
    fn send(&mut self, destination: &str, frame: &[u8]) -> DeliveryOutcome;
}

/// Lifecycle of one accepted frame. Delivery and CLEAR recording are
/// independent: a delivered frame stays `DeliveredUnrecorded` until the
/// CLEAR ack for its sequence id arrives.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeliveryState {
    Pending,
    DeliveredUnrecorded,
    Recorded,
    NotDelivered,
    Unknown,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Record {
    pub seq: u64,
    pub from: String,
    pub to: String,
    /// Original frame bytes, preserved verbatim.
    pub frame: Vec<u8>,
    pub state: DeliveryState,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DeliveryError {
    /// Frame envelope does not match the LangP wire format.
    InvalidFrame,
    /// Pending bytes would exceed capacity; caller must suppress admission.
    CapacityExceeded,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DeliveryConfig {
    pub max_pending_bytes: usize,
}

/// Validates only the LangP frame envelope. Payload bytes are not read
/// beyond the length check; no semantic interpretation occurs.
pub fn validate_frame(frame: &[u8]) -> Result<(), DeliveryError> {
    if frame.len() < FRAME_HEADER_LEN {
        return Err(DeliveryError::InvalidFrame);
    }
    let flags = frame[1];
    if flags & !(F_CONT | F_LAST | F_ENC) != 0 || flags & F_LAST != 0 && flags & F_CONT == 0 {
        return Err(DeliveryError::InvalidFrame);
    }
    let len = u16::from_be_bytes([frame[2], frame[3]]) as usize;
    if frame.len() != FRAME_HEADER_LEN + len {
        return Err(DeliveryError::InvalidFrame);
    }
    Ok(())
}

pub struct DeliveryCore<T: Transport> {
    config: DeliveryConfig,
    transport: T,
    next_seq: u64,
    records: Vec<Record>,
    pending_bytes: usize,
    recorded_count: usize,
}

impl<T: Transport> DeliveryCore<T> {
    pub fn new(config: DeliveryConfig, transport: T) -> Self {
        Self {
            config,
            transport,
            next_seq: 0,
            records: Vec::new(),
            pending_bytes: 0,
            recorded_count: 0,
        }
    }

    pub fn records(&self) -> &[Record] {
        &self.records
    }

    pub fn pending_bytes(&self) -> usize {
        self.pending_bytes
    }

    pub fn recorded_count(&self) -> usize {
        self.recorded_count
    }

    /// Accepts one explicit bidirectional delivery request.
    /// Capacity is enforced before admission; invalid frames are rejected.
    /// On `Unknown`, the record is kept and no automatic resend occurs.
    pub fn deliver(
        &mut self,
        from: &str,
        to: &str,
        frame: &[u8],
    ) -> Result<u64, DeliveryError> {
        validate_frame(frame)?;
        let new_pending = self
            .pending_bytes
            .checked_add(frame.len())
            .ok_or(DeliveryError::CapacityExceeded)?;
        if new_pending > self.config.max_pending_bytes {
            return Err(DeliveryError::CapacityExceeded);
        }
        let seq = self.next_seq;
        self.next_seq += 1;
        self.pending_bytes = new_pending;
        let outcome = self.transport.send(to, frame);
        let state = match outcome {
            DeliveryOutcome::Delivered => DeliveryState::DeliveredUnrecorded,
            DeliveryOutcome::NotDelivered => DeliveryState::NotDelivered,
            DeliveryOutcome::Unknown => DeliveryState::Unknown,
        };
        self.records.push(Record {
            seq,
            from: from.to_string(),
            to: to.to_string(),
            frame: frame.to_vec(),
            state,
        });
        Ok(seq)
    }

    /// CLEAR ack releases only the matching unrecorded delivered record.
    /// A record failure never triggers redelivery; delivery state is unchanged
    /// by this call except for the targeted record.
    pub fn clear_ack(&mut self, seq: u64) -> bool {
        if let Some(index) = self
            .records
            .iter()
            .position(|r| r.seq == seq && r.state == DeliveryState::DeliveredUnrecorded)
        {
            self.pending_bytes =
                self.pending_bytes.saturating_sub(self.records[index].frame.len());
            self.records.remove(index);
            self.recorded_count = self.recorded_count.saturating_add(1);
            return true;
        }
        false
    }

    /// Reclaim capacity for terminal states (NotDelivered / Unknown) only
    /// when explicitly called by the caller — never automatically.
    pub fn release_terminal(&mut self, seq: u64) -> bool {
        if let Some(index) = self.records.iter().position(|r| r.seq == seq) {
            if matches!(
                self.records[index].state,
                DeliveryState::NotDelivered | DeliveryState::Unknown
            ) {
                self.pending_bytes =
                    self.pending_bytes.saturating_sub(self.records[index].frame.len());
                self.records.remove(index);
                return true;
            }
        }
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cosm_langp::{encode_phase0_frame, F_ENC};

    struct FakeTransport {
        outcome: DeliveryOutcome,
        sent: Vec<(String, Vec<u8>)>,
    }
    impl Transport for FakeTransport {
        fn send(&mut self, destination: &str, frame: &[u8]) -> DeliveryOutcome {
            self.sent.push((destination.to_string(), frame.to_vec()));
            self.outcome
        }
    }

    fn core(outcome: DeliveryOutcome, capacity: usize) -> DeliveryCore<FakeTransport> {
        DeliveryCore::new(
            DeliveryConfig { max_pending_bytes: capacity },
            FakeTransport { outcome, sent: Vec::new() },
        )
    }

    #[test]
    fn bidirectional_delivery_preserves_original_bytes() {
        let frame = encode_phase0_frame(0x08, F_ENC, b"opaque").unwrap();
        let mut c = core(DeliveryOutcome::Delivered, 1024);
        let seq = c.deliver("a", "b", &frame).unwrap();
        let back = c.deliver("b", "a", &frame).unwrap();
        assert_ne!(seq, back);
        assert_eq!(c.records()[0].frame, frame);
        assert_eq!(c.records()[1].frame, frame);
        assert_eq!(c.records()[0].state, DeliveryState::DeliveredUnrecorded);
    }

    #[test]
    fn unknown_is_held_without_resend() {
        let frame = encode_phase0_frame(0x08, 0, b"x").unwrap();
        let mut c = core(DeliveryOutcome::Unknown, 1024);
        c.deliver("a", "b", &frame).unwrap();
        assert_eq!(c.records()[0].state, DeliveryState::Unknown);
        // No second send was made by the core itself.
        assert_eq!(c.transport.sent.len(), 1);
    }

    #[test]
    fn capacity_suppresses_new_admission() {
        let frame = encode_phase0_frame(0x08, 0, b"12345").unwrap();
        let mut c = core(DeliveryOutcome::Delivered, 10);
        assert!(c.deliver("a", "b", &frame).is_ok());
        assert_eq!(c.deliver("a", "b", &frame), Err(DeliveryError::CapacityExceeded));
        assert!(c.clear_ack(0));
        assert!(c.deliver("a", "b", &frame).is_ok());
    }

    #[test]
    fn clear_ack_only_releases_matching_record() {
        let frame = encode_phase0_frame(0x08, 0, b"x").unwrap();
        let mut c = core(DeliveryOutcome::Delivered, 1024);
        c.deliver("a", "b", &frame).unwrap();
        assert!(!c.clear_ack(99));
        assert_eq!(c.records()[0].state, DeliveryState::DeliveredUnrecorded);
        assert!(c.clear_ack(0));
        assert!(c.records().is_empty());
        assert_eq!(c.pending_bytes(), 0);
        assert_eq!(c.recorded_count(), 1);
        // Recorded delivery is not redelivered on later acks.
        assert!(!c.clear_ack(0));
    }

    #[test]
    fn invalid_frame_rejected() {
        let mut c = core(DeliveryOutcome::Delivered, 1024);
        assert_eq!(c.deliver("a", "b", &[0x08, 0x00, 0x00, 0x01]), Err(DeliveryError::InvalidFrame));
        assert!(c.records().is_empty());
    }

    #[test]
    fn sustained_delivery_releases_memory_and_matches_counter() {
        let frame = encode_phase0_frame(0x08, 0, b"x").unwrap();
        let mut c = core(DeliveryOutcome::Delivered, 1024 * 1024);
        for i in 0..10_000u64 {
            let seq = c.deliver("a", "b", &frame).unwrap();
            assert_eq!(seq, i);
            assert!(c.clear_ack(seq));
        }
        assert!(c.records().is_empty());
        assert_eq!(c.pending_bytes(), 0);
        assert_eq!(c.recorded_count(), 10_000);
    }
}
