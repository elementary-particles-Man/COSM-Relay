//! P1: Deterministic, OS-independent LangP delivery kernel.
//!
//! Relay is a lightweight messenger, never a supervisor of entities.
//! - Validates ONLY the LangP envelope (`TOKEN:u8 | FLAGS:u8 | LEN:u16be | PAYLOAD`).
//! - Never decrypts, interprets, updates dictionaries, or runs AI logic.
//! - Separates delivery outcome from semantic acceptance and execution outcome.
//! - Never retains delivered message bodies while waiting for CLEAR checkpointing.
//! - Never automatically resends on `Unknown` delivery outcome.

use cosm_langp::{F_CONT, F_ENC, F_LAST, FRAME_HEADER_LEN};
use serde::{Deserialize, Serialize};

/// Outcome of a single delivery attempt to an explicit destination.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum DeliveryOutcome {
    Delivered,
    /// Queued in MLA tmpfs for pull-based MCP recipient; NOT yet received-confirmed.
    Accepted,
    NotDelivered,
    Unknown,
}

/// Explicitly separated from `DeliveryOutcome` (Relay never infers this).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SemanticAcceptance {
    NotObserved,
    Accepted,
    Rejected,
}

/// Explicitly separated from `DeliveryOutcome` (Relay never executes work).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ExecutionOutcome {
    NotObserved,
    Completed,
    Failed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Direction {
    Outbound,
    Inbound,
}

/// Minimal progress marker sent to CLEAR checkpointing.
/// Deliberately contains NO message body, NO credentials, and NO nickname.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProgressMarker {
    pub v: u8,
    pub conv: String,
    pub msg: String,
    pub seq: u64,
    pub dir: Direction,
    pub from: String,
    pub to: String,
    pub state: DeliveryOutcome,
    pub frame_len: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CoreError {
    InvalidFrame,
    InvalidDestination,
    CapacityExceeded,
}

/// Validates ONLY the LangP frame header/length contract.
/// Payload bytes are never inspected or interpreted.
pub fn validate_langp_frame(frame: &[u8]) -> Result<(), CoreError> {
    if frame.len() < FRAME_HEADER_LEN {
        return Err(CoreError::InvalidFrame);
    }
    let flags = frame[1];
    if flags & !(F_CONT | F_LAST | F_ENC) != 0 || (flags & F_LAST != 0 && flags & F_CONT == 0) {
        return Err(CoreError::InvalidFrame);
    }
    let len = u16::from_be_bytes([frame[2], frame[3]]) as usize;
    if frame.len() != FRAME_HEADER_LEN + len {
        return Err(CoreError::InvalidFrame);
    }
    Ok(())
}

/// Result of one delivery transaction.
/// Contains NO retained plaintext/ciphertext body bytes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeliveryReceipt {
    pub conv: String,
    pub msg: String,
    pub seq: u64,
    pub from: String,
    pub to: String,
    pub outcome: DeliveryOutcome,
    pub semantic: SemanticAcceptance,
    pub execution: ExecutionOutcome,
    pub frame_len: usize,
    /// True only if the transport confirmed the delivery (never auto-resent on Unknown).
    pub auto_resend_permitted: bool,
}

impl DeliveryReceipt {
    pub fn to_progress_marker(&self, dir: Direction) -> ProgressMarker {
        ProgressMarker {
            v: 1,
            conv: self.conv.clone(),
            msg: self.msg.clone(),
            seq: self.seq,
            dir,
            from: self.from.clone(),
            to: self.to.clone(),
            state: self.outcome,
            frame_len: self.frame_len,
        }
    }
}

/// Tracks in-flight byte budget only. Zero conversation history is retained.
pub struct DeliveryKernel {
    max_in_flight_bytes: usize,
    in_flight_bytes: usize,
    next_seq: u64,
    delivered_count: u64,
    not_delivered_count: u64,
    unknown_count: u64,
}

impl DeliveryKernel {
    pub fn new(max_in_flight_bytes: usize) -> Self {
        Self {
            max_in_flight_bytes,
            in_flight_bytes: 0,
            next_seq: 1,
            delivered_count: 0,
            not_delivered_count: 0,
            unknown_count: 0,
        }
    }

    pub fn in_flight_bytes(&self) -> usize {
        self.in_flight_bytes
    }

    pub fn delivered_count(&self) -> u64 {
        self.delivered_count
    }

    pub fn not_delivered_count(&self) -> u64 {
        self.not_delivered_count
    }

    pub fn unknown_count(&self) -> u64 {
        self.unknown_count
    }

    /// Admit one frame into an explicit delivery transaction.
    /// The transport closure receives the verbatim frame bytes.
    /// Immediately upon return, in-flight bytes are released regardless of CLEAR status.
    pub fn deliver_once<F>(
        &mut self,
        conv: &str,
        msg: &str,
        from: &str,
        to: &str,
        frame: &[u8],
        send_fn: F,
    ) -> Result<DeliveryReceipt, CoreError>
    where
        F: FnOnce(&str, &[u8]) -> DeliveryOutcome,
    {
        if conv.is_empty() || from.is_empty() || to.is_empty() {
            return Err(CoreError::InvalidDestination);
        }
        validate_langp_frame(frame)?;

        let new_in_flight = self
            .in_flight_bytes
            .checked_add(frame.len())
            .ok_or(CoreError::CapacityExceeded)?;
        if new_in_flight > self.max_in_flight_bytes {
            return Err(CoreError::CapacityExceeded);
        }

        let seq = self.next_seq;
        self.next_seq = self.next_seq.saturating_add(1);
        self.in_flight_bytes = new_in_flight;

        let outcome = send_fn(to, frame);

        // Immediately release in-flight body accounting — NEVER wait for CLEAR.
        self.in_flight_bytes = self.in_flight_bytes.saturating_sub(frame.len());
        match outcome {
            DeliveryOutcome::Delivered => self.delivered_count += 1,
            DeliveryOutcome::Accepted => {}
            DeliveryOutcome::NotDelivered => self.not_delivered_count += 1,
            DeliveryOutcome::Unknown => self.unknown_count += 1,
        }

        Ok(DeliveryReceipt {
            conv: conv.to_string(),
            msg: msg.to_string(),
            seq,
            from: from.to_string(),
            to: to.to_string(),
            outcome,
            semantic: SemanticAcceptance::NotObserved,
            execution: ExecutionOutcome::NotObserved,
            frame_len: frame.len(),
            auto_resend_permitted: false,
        })
    }
}
