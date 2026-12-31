//! P6/P8: COSM-Relay Rev.3.1 runtime orchestrator.
//!
//! Coordinates:
//!   - `LanGate` (LAN profile, no WAN exposure by default)
//!   - `PresenceRegistry` (volatile subjects/connections & nicknames)
//!   - `DeliveryKernel` (opaque LangP delivery, zero history retention)
//!   - `MlaStaging` (in-flight tmpfs transaction staging, released immediately)
//!   - `ClearCheckpointClient` (minimal progress markers only, bounded queue)
//!   - Reconnect reconciliation helper ("where we left off") without auto-resend.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::checkpoint::{CheckpointNotice, ClearCheckpointClient, ProgressPosition};
use crate::core::{
    CoreError, DeliveryKernel, DeliveryReceipt, Direction,
};
use crate::gate::{LanGate, SubjectIdentity};
use crate::presence::{PresenceNotification, PresenceRegistry};
use crate::staging::{LangTmpfsPort, MlaStaging, StagingError};

/// Reconciliation answer for reconnecting peers:
/// "Where did you get to?" / "Here is what I remember." / "Resume from here."
/// Never triggers automatic resend or rewind.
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
}

pub struct RelayRuntime<P: LangTmpfsPort> {
    pub gate: LanGate,
    pub presence: PresenceRegistry,
    pub kernel: DeliveryKernel,
    pub staging: MlaStaging<P>,
    #[cfg(unix)]
    pub checkpoint: Option<ClearCheckpointClient>,
    /// Volatile last-observed seq per (dest, conv) — zero body retention.
    last_seq: BTreeMap<(String, String), u64>,
    tx_counter: u64,
}

impl<P: LangTmpfsPort> RelayRuntime<P> {
    pub fn new(
        gate: LanGate,
        max_in_flight_bytes: usize,
        staging: MlaStaging<P>,
        #[cfg(unix)] checkpoint: Option<ClearCheckpointClient>,
    ) -> Self {
        Self {
            gate,
            presence: PresenceRegistry::new(),
            kernel: DeliveryKernel::new(max_in_flight_bytes),
            staging,
            #[cfg(unix)]
            checkpoint,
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

    /// Stage opaque frame in MLA tmpfs, deliver verbatim, release MLA immediately
    /// (never wait for CLEAR), and enqueue ONLY a minimal progress marker.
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
        F: FnOnce(&str, &[u8]) -> crate::core::DeliveryOutcome,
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

        // 3. Release MLA tmpfs IMMEDIATELY — NEVER hold body for CLEAR ack!
        let release_res = self.staging.release_tx(&tx_id);
        let receipt = match deliver_res {
            Ok(r) => r,
            Err(e) => return Err(RuntimeError::Core(e)),
        };
        release_res.map_err(RuntimeError::Staging)?;

        // 4. Record volatile last sequence number (no body retained).
        self.last_seq
            .insert((to.to_string(), conv.to_string()), receipt.seq);

        // 5. Enqueue ONLY minimal progress marker to bounded CLEAR client.
        #[cfg(unix)]
        let checkpoint = match self.checkpoint.as_mut() {
            Some(client) => client.enqueue(receipt.to_progress_marker(dir)),
            None => CheckpointNotice::Disabled,
        };
        #[cfg(not(unix))]
        let checkpoint = CheckpointNotice::Disabled;

        Ok(DeliveryResult {
            receipt,
            checkpoint,
        })
    }

    /// Reconnect reconciliation ("what do you remember?"). Never auto-resends.
    pub fn reconcile(
        &mut self,
        dest: &str,
        conv: &str,
        peer_known_seq: u64,
    ) -> ReconcileReport {
        let remembered = self
            .last_seq
            .get(&(dest.to_string(), conv.to_string()))
            .copied();
        #[cfg(unix)]
        let clear_position = match self.checkpoint.as_mut() {
            Some(c) => {
                let log_name = format!("relay-{}-{}", dest, conv);
                c.query_progress_position(&log_name)
            }
            None => ProgressPosition::Unknown,
        };
        #[cfg(not(unix))]
        let clear_position = ProgressPosition::Unknown;

        let suggested_resume_seq = match remembered {
            Some(r) => peer_known_seq.min(r).saturating_add(1),
            None => peer_known_seq.saturating_add(1),
        };
        ReconcileReport {
            conv: conv.to_string(),
            peer_known_seq,
            relay_remembered_seq: remembered,
            clear_position,
            suggested_resume_seq,
            auto_resend: false,
        }
    }
}
