//! P6/P8: COSM-Relay Rev.3.1 runtime orchestrator.
//!
//! Coordinates:
//!   - `LanGate` (LAN profile, no WAN exposure by default)
//!   - `PresenceRegistry` (volatile subjects/connections & nicknames)
//!   - `DeliveryKernel` (opaque LangP delivery, zero history retention)
//!   - `MlaStaging` (in-flight tmpfs transaction staging, released immediately)
//!   - `ClearCheckpointWorker` (minimal progress markers on background thread)
//!   - Reconnect reconciliation helper ("where we left off") without auto-resend.
//!
//! P3: A staging release failure AFTER successful delivery is reported separately
//!     in `DeliveryResult::staging_release_error` and never misreported as `NotDelivered`.
//!     Only `DeliveryOutcome::Delivered` advances the volatile `last_seq` tracker.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::checkpoint::{CheckpointNotice, ClearCheckpointWorker, ProgressPosition};
use crate::core::{CoreError, DeliveryKernel, DeliveryOutcome, DeliveryReceipt, Direction};
use crate::gate::{LanGate, SubjectIdentity};
use crate::presence::{PresenceNotification, PresenceRegistry};
use crate::staging::{LangTmpfsPort, MlaStaging, StagingError};

pub const MAX_TRACKED_CONVS: usize = 4096;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReconcileReport {
    pub conv: String,
    pub peer_known_seq: u64,
    pub relay_remembered_seq: Option<u64>,
    pub clear_position: ProgressPosition,
    pub suggested_resume_seq: u64,
    pub auto_resend: bool,
}

#[derive(Debug)]
pub enum RuntimeError {
    Core(CoreError),
    Staging(StagingError),
}

pub struct DeliveryResult {
    pub receipt: DeliveryReceipt,
    pub checkpoint: CheckpointNotice,
    /// Separate from delivery outcome: true delivery is never downgraded to failure
    /// if post-delivery MLA cleanup encounters an error (P3).
    pub staging_release_error: Option<String>,
}

pub struct RelayRuntime<P: LangTmpfsPort> {
    pub gate: LanGate,
    pub presence: PresenceRegistry,
    pub kernel: DeliveryKernel,
    pub staging: MlaStaging<P>,
    #[cfg(unix)]
    pub checkpoint_worker: Option<ClearCheckpointWorker>,
    /// Bounded volatile last-delivered seq per (dest, conv) — zero body retention.
    last_seq: BTreeMap<(String, String), u64>,
    tx_counter: u64,
}

impl<P: LangTmpfsPort> RelayRuntime<P> {
    pub fn new(
        gate: LanGate,
        max_in_flight_bytes: usize,
        staging: MlaStaging<P>,
        #[cfg(unix)] checkpoint_worker: Option<ClearCheckpointWorker>,
    ) -> Self {
        Self {
            gate,
            presence: PresenceRegistry::new(),
            kernel: DeliveryKernel::new(max_in_flight_bytes),
            staging,
            #[cfg(unix)]
            checkpoint_worker,
            last_seq: BTreeMap::new(),
            tx_counter: 0,
        }
    }

    pub fn connect_subject(
        &mut self,
        session_id: &str,
        identity: &SubjectIdentity,
        self_nickname: Option<String>,
        operator_label: Option<String>,
    ) -> Vec<PresenceNotification> {
        self.presence
            .connect(session_id, identity, self_nickname, operator_label)
    }

    pub fn disconnect_subject(&mut self, session_id: &str) -> bool {
        self.presence.disconnect(session_id)
    }

    fn record_delivered_seq(&mut self, dest: &str, conv: &str, seq: u64) {
        let key = (dest.to_string(), conv.to_string());
        if !self.last_seq.contains_key(&key) && self.last_seq.len() >= MAX_TRACKED_CONVS {
            if let Some(oldest) = self.last_seq.keys().next().cloned() {
                self.last_seq.remove(&oldest);
            }
        }
        self.last_seq.insert(key, seq);
    }

    /// Stage opaque frame in MLA tmpfs, deliver verbatim, release MLA immediately
    /// (never wait for CLEAR), and submit ONLY a minimal progress marker to the
    /// decoupled CLEAR worker.
    pub fn relay_frame<F>(
        &mut self,
        conv: &str,
        msg: &str,
        from: &str,
        to: &str,
        dir: Direction,
        frame: &[u8],
        send_fn: F,
    ) -> Result<DeliveryResult, RuntimeError>
    where
        F: FnOnce(&str, &[u8]) -> DeliveryOutcome,
    {
        self.tx_counter = self.tx_counter.saturating_add(1);
        let tx_id = format!("tx-{}", self.tx_counter);

        // 1. Stage in MLA tmpfs for the duration of this transaction only.
        self.staging
            .stage_tx(&tx_id, frame)
            .map_err(RuntimeError::Staging)?;
        let staged = match self.staging.read_tx(&tx_id, frame.len() as u64) {
            Ok(b) => b,
            Err(e) => {
                let _ = self.staging.release_tx(&tx_id);
                return Err(RuntimeError::Staging(e));
            }
        };

        // 2. Deliver verbatim via DeliveryKernel.
        let deliver_res = self.kernel.deliver_once(conv, msg, from, to, &staged, send_fn);

        // 3. Release MLA tmpfs IMMEDIATELY — NEVER hold body for CLEAR ack.
        // P3: Do NOT confuse post-delivery release error with delivery failure.
        let release_err = self.staging.release_tx(&tx_id).err().map(|e| e.to_string());
        let receipt = match deliver_res {
            Ok(r) => r,
            Err(e) => return Err(RuntimeError::Core(e)),
        };

        // 4. P3: Only `Delivered` advances the volatile last-delivered seq tracker.
        if receipt.outcome == DeliveryOutcome::Delivered {
            self.record_delivered_seq(to, conv, receipt.seq);
        }

        // 5. Submit ONLY minimal progress marker to decoupled background CLEAR worker.
        #[cfg(unix)]
        let checkpoint = match self.checkpoint_worker.as_ref() {
            Some(worker) => worker.submit(receipt.to_progress_marker(dir)),
            None => CheckpointNotice::Disabled,
        };
        #[cfg(not(unix))]
        let checkpoint = CheckpointNotice::Disabled;

        Ok(DeliveryResult {
            receipt,
            checkpoint,
            staging_release_error: release_err,
        })
    }

    pub fn reconcile(&mut self, dest: &str, conv: &str, peer_known_seq: u64) -> ReconcileReport {
        let remembered = self
            .last_seq
            .get(&(dest.to_string(), conv.to_string()))
            .copied();
        let suggested_resume_seq = match remembered {
            Some(r) => peer_known_seq.min(r).saturating_add(1),
            None => peer_known_seq.saturating_add(1),
        };
        ReconcileReport {
            conv: conv.to_string(),
            peer_known_seq,
            relay_remembered_seq: remembered,
            clear_position: ProgressPosition::Unknown,
            suggested_resume_seq,
            auto_resend: false,
        }
    }
}
