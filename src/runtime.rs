//! P6/P8: COSM-Relay Rev.3.1 runtime orchestrator.

use std::collections::BTreeMap;
use std::time::{SystemTime, UNIX_EPOCH};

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
    pub staging_release_error: Option<String>,
}

/// Bundled delivery descriptor (eliminates clippy `too_many_arguments`).
pub struct RelayFrameRequest<'a> {
    pub conv: &'a str,
    pub msg: &'a str,
    pub from: &'a str,
    pub to: &'a str,
    pub dir: Direction,
    pub frame: &'a [u8],
}

pub struct RelayRuntime<P: LangTmpfsPort> {
    pub gate: LanGate,
    pub presence: PresenceRegistry,
    pub kernel: DeliveryKernel,
    pub staging: MlaStaging<P>,
    #[cfg(unix)]
    pub checkpoint_worker: Option<ClearCheckpointWorker>,
    last_seq: BTreeMap<(String, String), u64>,
    boot_epoch: u64,
    tx_counter: u64,
}

impl<P: LangTmpfsPort> RelayRuntime<P> {
    pub fn new(
        gate: LanGate,
        max_in_flight_bytes: usize,
        staging: MlaStaging<P>,
        #[cfg(unix)] checkpoint_worker: Option<ClearCheckpointWorker>,
    ) -> Self {
        let boot_epoch = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0);
        Self {
            gate,
            presence: PresenceRegistry::new(),
            kernel: DeliveryKernel::new(max_in_flight_bytes),
            staging,
            #[cfg(unix)]
            checkpoint_worker,
            last_seq: BTreeMap::new(),
            boot_epoch,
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

    pub fn relay_frame<F>(
        &mut self,
        req: RelayFrameRequest<'_>,
        send_fn: F,
    ) -> Result<DeliveryResult, RuntimeError>
    where
        F: FnOnce(&str, &[u8]) -> DeliveryOutcome,
    {
        self.tx_counter = self.tx_counter.saturating_add(1);
        let tx_id = format!("tx-{:x}-{}", self.boot_epoch, self.tx_counter);

        self.staging
            .stage_tx(&tx_id, req.frame)
            .map_err(RuntimeError::Staging)?;
        let staged = match self.staging.read_tx(&tx_id, req.frame.len() as u64) {
            Ok(b) => b,
            Err(e) => {
                let _ = self.staging.release_tx(&tx_id);
                return Err(RuntimeError::Staging(e));
            }
        };

        let deliver_res = self
            .kernel
            .deliver_once(req.conv, req.msg, req.from, req.to, &staged, send_fn);

        let release_err = self.staging.release_tx(&tx_id).err().map(|e| e.to_string());
        let receipt = match deliver_res {
            Ok(r) => r,
            Err(e) => return Err(RuntimeError::Core(e)),
        };

        if receipt.outcome == DeliveryOutcome::Delivered {
            self.record_delivered_seq(req.to, req.conv, receipt.seq);
        }

        #[cfg(unix)]
        let checkpoint = match self.checkpoint_worker.as_ref() {
            Some(worker) => worker.submit(receipt.to_progress_marker(req.dir)),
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

    pub fn reconcile(&self, dest: &str, conv: &str, peer_known_seq: u64) -> ReconcileReport {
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
