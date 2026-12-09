use super::envelope::{Envelope, MessageKind};
use super::state::{LaneState, Phase};
use super::types::{LaneId, MessageId, RunId, TaskId, TurnId, PROTOCOL_VERSION};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReconcileOutcome {
    TaskNotStarted,
    TaskRunning { turn_id: TurnId },
    TaskCompleted { report: Envelope },
    TaskFailed { report: Envelope },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Event {
    StartRun {
        lane_id: LaneId,
        binding_epoch: u64,
        run_id: RunId,
    },
    TaskReceived(Envelope),
    DispatchIntentRecorded {
        lane_id: LaneId,
        binding_epoch: u64,
        run_id: RunId,
        task_id: TaskId,
    },
    WorkerTurnBound {
        lane_id: LaneId,
        binding_epoch: u64,
        run_id: RunId,
        task_id: TaskId,
        turn_id: TurnId,
    },
    DispatchUncertain {
        lane_id: LaneId,
        binding_epoch: u64,
        run_id: RunId,
        task_id: TaskId,
        reason: String,
    },
    WorkerTurnCompleted {
        lane_id: LaneId,
        binding_epoch: u64,
        run_id: RunId,
        turn_id: TurnId,
        report_envelope: Envelope,
    },
    WorkerTurnFailed {
        lane_id: LaneId,
        binding_epoch: u64,
        run_id: RunId,
        turn_id: TurnId,
        failure_report_envelope: Envelope,
    },
    WorkerOutcomeUncertain {
        lane_id: LaneId,
        binding_epoch: u64,
        run_id: RunId,
        turn_id: TurnId,
        reason: String,
    },
    SupervisorAckReceived {
        lane_id: LaneId,
        binding_epoch: u64,
        run_id: RunId,
        report_id: MessageId,
    },
    DecisionResponseAccepted {
        lane_id: LaneId,
        binding_epoch: u64,
        run_id: RunId,
        continuation_task: Envelope,
    },
    PauseRequested {
        lane_id: LaneId,
    },
    ResumeRequested {
        lane_id: LaneId,
    },
    StopRequested {
        lane_id: LaneId,
    },
    Reconciled {
        lane_id: LaneId,
        binding_epoch: u64,
        run_id: RunId,
        outcome: ReconcileOutcome,
    },
    ServerRequestObserved {
        lane_id: LaneId,
        binding_epoch: u64,
        app_server_connection_generation: u64,
        task_id: TaskId,
        turn_id: TurnId,
        request_id: serde_json::Value,
        method: String,
        params: serde_json::Value,
    },
    ApprovalDecisionRecorded {
        lane_id: LaneId,
        binding_epoch: u64,
        app_server_connection_generation: u64,
        task_id: TaskId,
        turn_id: TurnId,
        request_id: serde_json::Value,
        decision: crate::core::approval::ApprovalDecision,
    },
    ApprovalResponseIntent {
        lane_id: LaneId,
        binding_epoch: u64,
        app_server_connection_generation: u64,
        task_id: TaskId,
        turn_id: TurnId,
        request_id: serde_json::Value,
        decision: crate::core::approval::ApprovalDecision,
    },
    ApprovalResponseSent {
        lane_id: LaneId,
        binding_epoch: u64,
        app_server_connection_generation: u64,
        task_id: TaskId,
        turn_id: TurnId,
        request_id: serde_json::Value,
    },
    ServerRequestResolved {
        lane_id: LaneId,
        binding_epoch: u64,
        app_server_connection_generation: u64,
        task_id: TaskId,
        turn_id: TurnId,
        request_id: serde_json::Value,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum DurableEventBody {
    RunStarted {
        run_id: RunId,
    },
    TaskAccepted {
        envelope: Envelope,
    },
    DispatchIntent {
        task_id: TaskId,
    },
    WorkerBound {
        task_id: TaskId,
        turn_id: TurnId,
    },
    ReportStored {
        report: Envelope,
    },
    DecisionReportStored {
        report: Envelope,
    },
    WorkerFailed {
        failure_report: Envelope,
    },
    Uncertain {
        reason: String,
    },
    ReportAcked {
        report_id: MessageId,
    },
    DecisionAccepted {
        continuation_task: Envelope,
    },
    PauseRequested {
        current_phase: Phase,
    },
    ResumeRequested {
        current_phase: Phase,
    },
    RunStopped {
        run_id: Option<RunId>,
    },
    Reconciled {
        outcome: ReconcileOutcome,
    },
    ServerRequestObserved {
        app_server_connection_generation: u64,
        task_id: TaskId,
        turn_id: TurnId,
        request_id: serde_json::Value,
        method: String,
        params: serde_json::Value,
    },
    ApprovalDecisionRecorded {
        app_server_connection_generation: u64,
        task_id: TaskId,
        turn_id: TurnId,
        request_id: serde_json::Value,
        decision: crate::core::approval::ApprovalDecision,
    },
    ApprovalResponseIntent {
        app_server_connection_generation: u64,
        task_id: TaskId,
        turn_id: TurnId,
        request_id: serde_json::Value,
        decision: crate::core::approval::ApprovalDecision,
    },
    ApprovalResponseSent {
        app_server_connection_generation: u64,
        task_id: TaskId,
        turn_id: TurnId,
        request_id: serde_json::Value,
    },
    ServerRequestResolved {
        app_server_connection_generation: u64,
        task_id: TaskId,
        turn_id: TurnId,
        request_id: serde_json::Value,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DurableJournalEvent {
    pub seq: u64,
    pub lane_id: LaneId,
    pub binding_epoch: u64,
    pub body: DurableEventBody,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum SideEffect {
    PersistEvent(DurableJournalEvent),
    DispatchWorkerTask {
        task_id: TaskId,
        payload_utf8: std::sync::Arc<str>,
        payload_sha256: [u8; 32],
    },
    NotifySupervisorReport {
        report: Envelope,
    },
    NotifyOperator {
        message: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReduceError {
    LaneMismatch,
    EpochMismatch,
    RunMismatch,
    TaskMismatch,
    TurnMismatch,
    MessageKindMismatch,
    UnsupportedProtocolVersion,
    PayloadHashMismatch,
    InvalidJsonPayload,
    TaskConflictSameIdDifferentPayload,
    DuplicateTaskIgnored,
    DuplicateAckIgnored,
    ReportIdMismatch,
    InReplyToMismatch,
    InvalidPhaseTransition {
        current: Phase,
        attempted: &'static str,
    },
    PausedCannotDispatch,
    NotEnabled,
    InvalidReconciliationOutcome {
        current: Phase,
        attempted: &'static str,
    },
}

pub fn reduce(
    state: &LaneState,
    event: Event,
) -> Result<(LaneState, Vec<SideEffect>), ReduceError> {
    match event {
        Event::StartRun {
            lane_id,
            binding_epoch,
            run_id,
        } => {
            if lane_id != state.lane_id {
                return Err(ReduceError::LaneMismatch);
            }
            if binding_epoch != state.binding_epoch {
                return Err(ReduceError::EpochMismatch);
            }
            if state.phase != Phase::Idle && state.phase != Phase::Stopped {
                return Err(ReduceError::InvalidPhaseTransition {
                    current: state.phase,
                    attempted: "StartRun",
                });
            }
            let mut next = state.clone();
            next.phase = Phase::WaitTask;
            next.enabled = true;
            next.pause_requested = false;
            next.run_id = Some(run_id.clone());
            next.active_task = None;
            next.active_task_envelope = None;
            next.worker_turn = None;
            next.pending_report = None;
            next.journal_seq += 1;

            let journal_event = DurableJournalEvent {
                seq: next.journal_seq,
                lane_id: next.lane_id.clone(),
                binding_epoch: next.binding_epoch,
                body: DurableEventBody::RunStarted { run_id },
            };
            let effects = vec![SideEffect::PersistEvent(journal_event)];
            Ok((next, effects))
        }

        Event::TaskReceived(envelope) => {
            if envelope.protocol_version != PROTOCOL_VERSION {
                return Err(ReduceError::UnsupportedProtocolVersion);
            }
            if envelope.lane_id != state.lane_id {
                return Err(ReduceError::LaneMismatch);
            }
            if envelope.binding_epoch != state.binding_epoch {
                return Err(ReduceError::EpochMismatch);
            }
            if Some(&envelope.run_id) != state.run_id.as_ref() {
                return Err(ReduceError::RunMismatch);
            }
            if envelope.kind != MessageKind::Task {
                return Err(ReduceError::MessageKindMismatch);
            }
            envelope
                .verify_integrity()
                .map_err(|_| ReduceError::PayloadHashMismatch)?;

            // Verify payload is valid JSON
            if serde_json::from_str::<serde_json::Value>(&envelope.payload_utf8).is_err() {
                return Err(ReduceError::InvalidJsonPayload);
            }

            // Check against task history (completed or previously accepted)
            if let Some(recorded_hash) = state.task_history.get(&envelope.task_id) {
                if recorded_hash == &envelope.payload_sha256 {
                    return Err(ReduceError::DuplicateTaskIgnored);
                } else {
                    return Err(ReduceError::TaskConflictSameIdDifferentPayload);
                }
            }

            // Check against currently active task
            if let Some(active_task_id) = &state.active_task {
                if active_task_id == &envelope.task_id {
                    let active_hash = state
                        .active_task_envelope
                        .as_ref()
                        .map(|e| e.payload_sha256);
                    if active_hash == Some(envelope.payload_sha256) {
                        return Err(ReduceError::DuplicateTaskIgnored);
                    } else {
                        return Err(ReduceError::TaskConflictSameIdDifferentPayload);
                    }
                }
            }

            if state.phase != Phase::WaitTask {
                return Err(ReduceError::InvalidPhaseTransition {
                    current: state.phase,
                    attempted: "TaskReceived",
                });
            }

            let mut next = state.clone();
            next.phase = Phase::Accepted;
            next.active_task = Some(envelope.task_id.clone());
            next.active_task_envelope = Some(envelope.clone());
            next.journal_seq += 1;

            let journal_event = DurableJournalEvent {
                seq: next.journal_seq,
                lane_id: next.lane_id.clone(),
                binding_epoch: next.binding_epoch,
                body: DurableEventBody::TaskAccepted {
                    envelope: envelope.clone(),
                },
            };
            let effects = vec![SideEffect::PersistEvent(journal_event)];
            Ok((next, effects))
        }

        Event::DispatchIntentRecorded {
            lane_id,
            binding_epoch,
            run_id,
            task_id,
        } => {
            if lane_id != state.lane_id {
                return Err(ReduceError::LaneMismatch);
            }
            if binding_epoch != state.binding_epoch {
                return Err(ReduceError::EpochMismatch);
            }
            if Some(&run_id) != state.run_id.as_ref() {
                return Err(ReduceError::RunMismatch);
            }
            if state.phase != Phase::Accepted {
                return Err(ReduceError::InvalidPhaseTransition {
                    current: state.phase,
                    attempted: "DispatchIntentRecorded",
                });
            }
            if state.pause_requested || !state.enabled {
                return Err(ReduceError::PausedCannotDispatch);
            }
            if state.active_task.as_ref() != Some(&task_id) {
                return Err(ReduceError::TaskMismatch);
            }

            let active_envelope = match &state.active_task_envelope {
                Some(env) if env.task_id == task_id => env,
                _ => return Err(ReduceError::TaskMismatch),
            };

            let mut next = state.clone();
            next.phase = Phase::Dispatching;
            next.journal_seq += 1;

            let journal_event = DurableJournalEvent {
                seq: next.journal_seq,
                lane_id: next.lane_id.clone(),
                binding_epoch: next.binding_epoch,
                body: DurableEventBody::DispatchIntent {
                    task_id: task_id.clone(),
                },
            };

            let effects = vec![
                SideEffect::PersistEvent(journal_event),
                SideEffect::DispatchWorkerTask {
                    task_id,
                    payload_utf8: active_envelope.payload_utf8.clone(),
                    payload_sha256: active_envelope.payload_sha256,
                },
            ];
            Ok((next, effects))
        }

        Event::WorkerTurnBound {
            lane_id,
            binding_epoch,
            run_id,
            task_id,
            turn_id,
        } => {
            if lane_id != state.lane_id {
                return Err(ReduceError::LaneMismatch);
            }
            if binding_epoch != state.binding_epoch {
                return Err(ReduceError::EpochMismatch);
            }
            if Some(&run_id) != state.run_id.as_ref() {
                return Err(ReduceError::RunMismatch);
            }
            if state.phase != Phase::Dispatching {
                return Err(ReduceError::InvalidPhaseTransition {
                    current: state.phase,
                    attempted: "WorkerTurnBound",
                });
            }
            if state.active_task.as_ref() != Some(&task_id) {
                return Err(ReduceError::TaskMismatch);
            }

            let mut next = state.clone();
            next.phase = Phase::Running;
            next.worker_turn = Some(turn_id.clone());
            next.journal_seq += 1;

            let journal_event = DurableJournalEvent {
                seq: next.journal_seq,
                lane_id: next.lane_id.clone(),
                binding_epoch: next.binding_epoch,
                body: DurableEventBody::WorkerBound { task_id, turn_id },
            };
            let effects = vec![SideEffect::PersistEvent(journal_event)];
            Ok((next, effects))
        }

        Event::DispatchUncertain {
            lane_id,
            binding_epoch,
            run_id,
            task_id,
            reason,
        } => {
            if lane_id != state.lane_id {
                return Err(ReduceError::LaneMismatch);
            }
            if binding_epoch != state.binding_epoch {
                return Err(ReduceError::EpochMismatch);
            }
            if Some(&run_id) != state.run_id.as_ref() {
                return Err(ReduceError::RunMismatch);
            }
            if state.active_task.as_ref() != Some(&task_id) {
                return Err(ReduceError::TaskMismatch);
            }
            if state.phase != Phase::Dispatching && state.phase != Phase::Accepted {
                return Err(ReduceError::InvalidPhaseTransition {
                    current: state.phase,
                    attempted: "DispatchUncertain",
                });
            }

            let mut next = state.clone();
            next.phase = Phase::Reconcile;
            next.journal_seq += 1;

            let journal_event = DurableJournalEvent {
                seq: next.journal_seq,
                lane_id: next.lane_id.clone(),
                binding_epoch: next.binding_epoch,
                body: DurableEventBody::Uncertain {
                    reason: reason.clone(),
                },
            };
            let effects = vec![
                SideEffect::PersistEvent(journal_event),
                SideEffect::NotifyOperator {
                    message: format!("Reconciliation required: {}", reason),
                },
            ];
            Ok((next, effects))
        }

        Event::WorkerTurnCompleted {
            lane_id,
            binding_epoch,
            run_id,
            turn_id,
            report_envelope,
        } => {
            if lane_id != state.lane_id {
                return Err(ReduceError::LaneMismatch);
            }
            if binding_epoch != state.binding_epoch {
                return Err(ReduceError::EpochMismatch);
            }
            if Some(&run_id) != state.run_id.as_ref() {
                return Err(ReduceError::RunMismatch);
            }
            if report_envelope.lane_id != state.lane_id {
                return Err(ReduceError::LaneMismatch);
            }
            if report_envelope.binding_epoch != state.binding_epoch {
                return Err(ReduceError::EpochMismatch);
            }
            if Some(&report_envelope.run_id) != state.run_id.as_ref() {
                return Err(ReduceError::RunMismatch);
            }
            if state.phase != Phase::Running {
                return Err(ReduceError::InvalidPhaseTransition {
                    current: state.phase,
                    attempted: "WorkerTurnCompleted",
                });
            }
            if state.worker_turn.as_ref() != Some(&turn_id) {
                return Err(ReduceError::TurnMismatch);
            }
            if Some(&report_envelope.task_id) != state.active_task.as_ref() {
                return Err(ReduceError::TaskMismatch);
            }
            if report_envelope.kind != MessageKind::Report
                && report_envelope.kind != MessageKind::DecisionRequired
            {
                return Err(ReduceError::MessageKindMismatch);
            }
            report_envelope
                .verify_integrity()
                .map_err(|_| ReduceError::PayloadHashMismatch)?;

            let is_decision_required = report_envelope.kind == MessageKind::DecisionRequired;

            let mut next = state.clone();
            next.phase = Phase::ReportReady;
            next.execution_substate = crate::core::state::ExecutionSubstate::Executing;
            next.pending_report = Some(report_envelope.clone());
            next.last_report_was_decision_required = is_decision_required;
            next.journal_seq += 1;

            let journal_body = if is_decision_required {
                DurableEventBody::DecisionReportStored {
                    report: report_envelope.clone(),
                }
            } else {
                DurableEventBody::ReportStored {
                    report: report_envelope.clone(),
                }
            };
            let journal_event = DurableJournalEvent {
                seq: next.journal_seq,
                lane_id: next.lane_id.clone(),
                binding_epoch: next.binding_epoch,
                body: journal_body,
            };

            let effects = vec![
                SideEffect::PersistEvent(journal_event),
                SideEffect::NotifySupervisorReport {
                    report: report_envelope,
                },
            ];
            Ok((next, effects))
        }

        Event::WorkerTurnFailed {
            lane_id,
            binding_epoch,
            run_id,
            turn_id,
            failure_report_envelope,
        } => {
            if lane_id != state.lane_id {
                return Err(ReduceError::LaneMismatch);
            }
            if binding_epoch != state.binding_epoch {
                return Err(ReduceError::EpochMismatch);
            }
            if Some(&run_id) != state.run_id.as_ref() {
                return Err(ReduceError::RunMismatch);
            }
            if failure_report_envelope.lane_id != state.lane_id {
                return Err(ReduceError::LaneMismatch);
            }
            if failure_report_envelope.binding_epoch != state.binding_epoch {
                return Err(ReduceError::EpochMismatch);
            }
            if Some(&failure_report_envelope.run_id) != state.run_id.as_ref() {
                return Err(ReduceError::RunMismatch);
            }
            if state.phase != Phase::Running {
                return Err(ReduceError::InvalidPhaseTransition {
                    current: state.phase,
                    attempted: "WorkerTurnFailed",
                });
            }
            if state.worker_turn.as_ref() != Some(&turn_id) {
                return Err(ReduceError::TurnMismatch);
            }
            if Some(&failure_report_envelope.task_id) != state.active_task.as_ref() {
                return Err(ReduceError::TaskMismatch);
            }
            if failure_report_envelope.kind != MessageKind::Report {
                return Err(ReduceError::MessageKindMismatch);
            }
            failure_report_envelope
                .verify_integrity()
                .map_err(|_| ReduceError::PayloadHashMismatch)?;

            let mut next = state.clone();
            next.phase = Phase::ReportReady;
            next.pending_report = Some(failure_report_envelope.clone());
            next.last_report_was_decision_required = false;
            next.journal_seq += 1;

            let journal_event = DurableJournalEvent {
                seq: next.journal_seq,
                lane_id: next.lane_id.clone(),
                binding_epoch: next.binding_epoch,
                body: DurableEventBody::WorkerFailed {
                    failure_report: failure_report_envelope.clone(),
                },
            };
            let effects = vec![
                SideEffect::PersistEvent(journal_event),
                SideEffect::NotifySupervisorReport {
                    report: failure_report_envelope,
                },
            ];
            Ok((next, effects))
        }

        Event::WorkerOutcomeUncertain {
            lane_id,
            binding_epoch,
            run_id,
            turn_id,
            reason,
        } => {
            if lane_id != state.lane_id {
                return Err(ReduceError::LaneMismatch);
            }
            if binding_epoch != state.binding_epoch {
                return Err(ReduceError::EpochMismatch);
            }
            if Some(&run_id) != state.run_id.as_ref() {
                return Err(ReduceError::RunMismatch);
            }
            if state.phase != Phase::Running {
                return Err(ReduceError::InvalidPhaseTransition {
                    current: state.phase,
                    attempted: "WorkerOutcomeUncertain",
                });
            }
            if state.worker_turn.as_ref() != Some(&turn_id) {
                return Err(ReduceError::TurnMismatch);
            }

            let mut next = state.clone();
            next.phase = Phase::Reconcile;
            next.journal_seq += 1;

            let journal_event = DurableJournalEvent {
                seq: next.journal_seq,
                lane_id: next.lane_id.clone(),
                binding_epoch: next.binding_epoch,
                body: DurableEventBody::Uncertain {
                    reason: reason.clone(),
                },
            };
            let effects = vec![
                SideEffect::PersistEvent(journal_event),
                SideEffect::NotifyOperator {
                    message: format!("Worker turn outcome uncertain: {}", reason),
                },
            ];
            Ok((next, effects))
        }

        Event::SupervisorAckReceived {
            lane_id,
            binding_epoch,
            run_id,
            report_id,
        } => {
            if lane_id != state.lane_id {
                return Err(ReduceError::LaneMismatch);
            }
            if binding_epoch != state.binding_epoch {
                return Err(ReduceError::EpochMismatch);
            }
            if Some(&run_id) != state.run_id.as_ref() {
                return Err(ReduceError::RunMismatch);
            }

            // Check idempotent duplicate ACK
            if state.last_acked_report.as_ref() == Some(&report_id) {
                return Err(ReduceError::DuplicateAckIgnored);
            }

            if state.phase != Phase::ReportReady {
                return Err(ReduceError::InvalidPhaseTransition {
                    current: state.phase,
                    attempted: "SupervisorAckReceived",
                });
            }

            let pending_msg_id = state.pending_report.as_ref().map(|e| e.message_id.clone());
            if pending_msg_id.as_ref() != Some(&report_id) {
                return Err(ReduceError::ReportIdMismatch);
            }

            let mut next = state.clone();
            next.last_acked_report = Some(report_id.clone());
            next.pending_report = None;

            // Record completed active task into task_history before clearing
            if let Some(active_task_id) = next.active_task.take() {
                if let Some(active_env) = next.active_task_envelope.take() {
                    next.task_history
                        .insert(active_task_id, active_env.payload_sha256);
                }
            }
            next.worker_turn = None;
            next.journal_seq += 1;

            if next.last_report_was_decision_required {
                next.phase = Phase::WaitDecision;
            } else if next.pause_requested {
                next.phase = Phase::Stopped;
            } else {
                next.phase = Phase::WaitTask;
            }

            let journal_event = DurableJournalEvent {
                seq: next.journal_seq,
                lane_id: next.lane_id.clone(),
                binding_epoch: next.binding_epoch,
                body: DurableEventBody::ReportAcked { report_id },
            };
            let effects = vec![SideEffect::PersistEvent(journal_event)];
            Ok((next, effects))
        }

        Event::DecisionResponseAccepted {
            lane_id,
            binding_epoch,
            run_id,
            continuation_task,
        } => {
            if lane_id != state.lane_id {
                return Err(ReduceError::LaneMismatch);
            }
            if binding_epoch != state.binding_epoch {
                return Err(ReduceError::EpochMismatch);
            }
            if Some(&run_id) != state.run_id.as_ref() {
                return Err(ReduceError::RunMismatch);
            }
            if continuation_task.protocol_version != PROTOCOL_VERSION {
                return Err(ReduceError::UnsupportedProtocolVersion);
            }
            if continuation_task.lane_id != state.lane_id {
                return Err(ReduceError::LaneMismatch);
            }
            if continuation_task.binding_epoch != state.binding_epoch {
                return Err(ReduceError::EpochMismatch);
            }
            if Some(&continuation_task.run_id) != state.run_id.as_ref() {
                return Err(ReduceError::RunMismatch);
            }
            if continuation_task.kind != MessageKind::Task {
                return Err(ReduceError::MessageKindMismatch);
            }
            if state.phase != Phase::WaitDecision {
                return Err(ReduceError::InvalidPhaseTransition {
                    current: state.phase,
                    attempted: "DecisionResponseAccepted",
                });
            }
            // in_reply_to must match last_acked_report
            if continuation_task.in_reply_to.as_ref() != state.last_acked_report.as_ref() {
                return Err(ReduceError::InReplyToMismatch);
            }
            continuation_task
                .verify_integrity()
                .map_err(|_| ReduceError::PayloadHashMismatch)?;

            if serde_json::from_str::<serde_json::Value>(&continuation_task.payload_utf8).is_err() {
                return Err(ReduceError::InvalidJsonPayload);
            }

            // Check against history
            if let Some(recorded_hash) = state.task_history.get(&continuation_task.task_id) {
                if recorded_hash == &continuation_task.payload_sha256 {
                    return Err(ReduceError::DuplicateTaskIgnored);
                } else {
                    return Err(ReduceError::TaskConflictSameIdDifferentPayload);
                }
            }

            let mut next = state.clone();
            next.phase = Phase::Accepted;
            next.active_task = Some(continuation_task.task_id.clone());
            next.active_task_envelope = Some(continuation_task.clone());
            next.last_report_was_decision_required = false;
            next.journal_seq += 1;

            let journal_event = DurableJournalEvent {
                seq: next.journal_seq,
                lane_id: next.lane_id.clone(),
                binding_epoch: next.binding_epoch,
                body: DurableEventBody::DecisionAccepted { continuation_task },
            };
            let effects = vec![SideEffect::PersistEvent(journal_event)];
            Ok((next, effects))
        }

        Event::PauseRequested { lane_id } => {
            if lane_id != state.lane_id {
                return Err(ReduceError::LaneMismatch);
            }
            let mut next = state.clone();
            next.pause_requested = true;
            next.journal_seq += 1;

            let journal_event = DurableJournalEvent {
                seq: next.journal_seq,
                lane_id: next.lane_id.clone(),
                binding_epoch: next.binding_epoch,
                body: DurableEventBody::PauseRequested {
                    current_phase: state.phase,
                },
            };
            let effects = vec![SideEffect::PersistEvent(journal_event)];
            Ok((next, effects))
        }

        Event::ResumeRequested { lane_id } => {
            if lane_id != state.lane_id {
                return Err(ReduceError::LaneMismatch);
            }
            let mut next = state.clone();
            next.pause_requested = false;
            next.journal_seq += 1;

            let journal_event = DurableJournalEvent {
                seq: next.journal_seq,
                lane_id: next.lane_id.clone(),
                binding_epoch: next.binding_epoch,
                body: DurableEventBody::ResumeRequested {
                    current_phase: state.phase,
                },
            };
            let effects = vec![SideEffect::PersistEvent(journal_event)];
            Ok((next, effects))
        }

        Event::StopRequested { lane_id } => {
            if lane_id != state.lane_id {
                return Err(ReduceError::LaneMismatch);
            }
            if state.phase != Phase::WaitTask
                && state.phase != Phase::Idle
                && state.phase != Phase::Stopped
            {
                return Err(ReduceError::InvalidPhaseTransition {
                    current: state.phase,
                    attempted: "StopRequestedWhileActive",
                });
            }

            let mut next = state.clone();
            next.phase = Phase::Stopped;
            next.enabled = false;
            next.journal_seq += 1;

            let journal_event = DurableJournalEvent {
                seq: next.journal_seq,
                lane_id: next.lane_id.clone(),
                binding_epoch: next.binding_epoch,
                body: DurableEventBody::RunStopped {
                    run_id: next.run_id.clone(),
                },
            };
            let effects = vec![SideEffect::PersistEvent(journal_event)];
            Ok((next, effects))
        }

        Event::Reconciled {
            lane_id,
            binding_epoch,
            run_id,
            outcome,
        } => {
            if lane_id != state.lane_id {
                return Err(ReduceError::LaneMismatch);
            }
            if binding_epoch != state.binding_epoch {
                return Err(ReduceError::EpochMismatch);
            }
            if Some(&run_id) != state.run_id.as_ref() {
                return Err(ReduceError::RunMismatch);
            }
            if state.phase != Phase::Reconcile {
                return Err(ReduceError::InvalidPhaseTransition {
                    current: state.phase,
                    attempted: "Reconciled",
                });
            }

            let mut next = state.clone();
            next.journal_seq += 1;

            match &outcome {
                ReconcileOutcome::TaskNotStarted => {
                    next.phase = Phase::Accepted;
                    next.worker_turn = None;
                }
                ReconcileOutcome::TaskRunning { turn_id } => {
                    next.phase = Phase::Running;
                    next.worker_turn = Some(turn_id.clone());
                }
                ReconcileOutcome::TaskCompleted { report } => {
                    if report.lane_id != state.lane_id
                        || report.binding_epoch != state.binding_epoch
                        || Some(&report.run_id) != state.run_id.as_ref()
                        || Some(&report.task_id) != state.active_task.as_ref()
                    {
                        return Err(ReduceError::InvalidReconciliationOutcome {
                            current: state.phase,
                            attempted: "TaskCompletedValidationFailed",
                        });
                    }
                    report
                        .verify_integrity()
                        .map_err(|_| ReduceError::PayloadHashMismatch)?;
                    next.phase = Phase::ReportReady;
                    next.last_report_was_decision_required =
                        report.kind == MessageKind::DecisionRequired;
                    next.pending_report = Some(report.clone());
                }
                ReconcileOutcome::TaskFailed { report } => {
                    if report.lane_id != state.lane_id
                        || report.binding_epoch != state.binding_epoch
                        || Some(&report.run_id) != state.run_id.as_ref()
                        || Some(&report.task_id) != state.active_task.as_ref()
                    {
                        return Err(ReduceError::InvalidReconciliationOutcome {
                            current: state.phase,
                            attempted: "TaskFailedValidationFailed",
                        });
                    }
                    report
                        .verify_integrity()
                        .map_err(|_| ReduceError::PayloadHashMismatch)?;
                    next.phase = Phase::ReportReady;
                    next.last_report_was_decision_required = false;
                    next.pending_report = Some(report.clone());
                }
            }

            let journal_event = DurableJournalEvent {
                seq: next.journal_seq,
                lane_id: next.lane_id.clone(),
                binding_epoch: next.binding_epoch,
                body: DurableEventBody::Reconciled { outcome },
            };
            let effects = vec![SideEffect::PersistEvent(journal_event)];
            Ok((next, effects))
        }
        Event::ServerRequestObserved {
            lane_id,
            binding_epoch,
            app_server_connection_generation,
            task_id,
            turn_id,
            request_id,
            method,
            params,
        } => {
            if lane_id != state.lane_id {
                return Err(ReduceError::LaneMismatch);
            }
            if binding_epoch != state.binding_epoch {
                return Err(ReduceError::EpochMismatch);
            }
            if state.phase != Phase::Running {
                return Err(ReduceError::InvalidPhaseTransition {
                    current: state.phase,
                    attempted: "ServerRequestObserved",
                });
            }
            if state.active_task.as_ref() != Some(&task_id)
                || state.worker_turn.as_ref() != Some(&turn_id)
            {
                return Err(ReduceError::TaskMismatch);
            }

            let mut next = state.clone();
            next.journal_seq += 1;
            next.execution_substate = crate::core::state::ExecutionSubstate::AwaitingApproval {
                request_id: request_id.clone(),
                method: method.clone(),
                details: params.clone(),
                started_at_ms: 0,
            };

            let journal_event = DurableJournalEvent {
                seq: next.journal_seq,
                lane_id: next.lane_id.clone(),
                binding_epoch: next.binding_epoch,
                body: DurableEventBody::ServerRequestObserved {
                    app_server_connection_generation,
                    task_id: task_id.clone(),
                    turn_id: turn_id.clone(),
                    request_id: request_id.clone(),
                    method: method.clone(),
                    params: params.clone(),
                },
            };
            Ok((next, vec![SideEffect::PersistEvent(journal_event)]))
        }

        Event::ApprovalDecisionRecorded {
            lane_id,
            binding_epoch,
            app_server_connection_generation,
            task_id,
            turn_id,
            request_id,
            decision,
        } => {
            if lane_id != state.lane_id {
                return Err(ReduceError::LaneMismatch);
            }
            if binding_epoch != state.binding_epoch {
                return Err(ReduceError::EpochMismatch);
            }
            if state.phase != Phase::Running {
                return Err(ReduceError::InvalidPhaseTransition {
                    current: state.phase,
                    attempted: "ApprovalDecisionRecorded",
                });
            }
            let mut next = state.clone();
            next.journal_seq += 1;
            next.execution_substate =
                crate::core::state::ExecutionSubstate::ApprovalResponsePending;

            let journal_event = DurableJournalEvent {
                seq: next.journal_seq,
                lane_id: next.lane_id.clone(),
                binding_epoch: next.binding_epoch,
                body: DurableEventBody::ApprovalDecisionRecorded {
                    app_server_connection_generation,
                    task_id: task_id.clone(),
                    turn_id: turn_id.clone(),
                    request_id: request_id.clone(),
                    decision: decision.clone(),
                },
            };
            Ok((next, vec![SideEffect::PersistEvent(journal_event)]))
        }

        Event::ApprovalResponseIntent {
            lane_id,
            binding_epoch,
            app_server_connection_generation,
            task_id,
            turn_id,
            request_id,
            decision,
        } => {
            if lane_id != state.lane_id {
                return Err(ReduceError::LaneMismatch);
            }
            if binding_epoch != state.binding_epoch {
                return Err(ReduceError::EpochMismatch);
            }
            let mut next = state.clone();
            next.journal_seq += 1;
            next.execution_substate =
                crate::core::state::ExecutionSubstate::ApprovalResponsePending;

            let journal_event = DurableJournalEvent {
                seq: next.journal_seq,
                lane_id: next.lane_id.clone(),
                binding_epoch: next.binding_epoch,
                body: DurableEventBody::ApprovalResponseIntent {
                    app_server_connection_generation,
                    task_id: task_id.clone(),
                    turn_id: turn_id.clone(),
                    request_id: request_id.clone(),
                    decision: decision.clone(),
                },
            };
            Ok((next, vec![SideEffect::PersistEvent(journal_event)]))
        }

        Event::ApprovalResponseSent {
            lane_id,
            binding_epoch,
            app_server_connection_generation,
            task_id,
            turn_id,
            request_id,
        } => {
            if lane_id != state.lane_id {
                return Err(ReduceError::LaneMismatch);
            }
            if binding_epoch != state.binding_epoch {
                return Err(ReduceError::EpochMismatch);
            }
            let mut next = state.clone();
            next.journal_seq += 1;
            next.execution_substate = crate::core::state::ExecutionSubstate::Executing;

            let journal_event = DurableJournalEvent {
                seq: next.journal_seq,
                lane_id: next.lane_id.clone(),
                binding_epoch: next.binding_epoch,
                body: DurableEventBody::ApprovalResponseSent {
                    app_server_connection_generation,
                    task_id: task_id.clone(),
                    turn_id: turn_id.clone(),
                    request_id: request_id.clone(),
                },
            };
            Ok((next, vec![SideEffect::PersistEvent(journal_event)]))
        }

        Event::ServerRequestResolved {
            lane_id,
            binding_epoch,
            app_server_connection_generation,
            task_id,
            turn_id,
            request_id,
        } => {
            if lane_id != state.lane_id {
                return Err(ReduceError::LaneMismatch);
            }
            if binding_epoch != state.binding_epoch {
                return Err(ReduceError::EpochMismatch);
            }
            let mut next = state.clone();
            next.journal_seq += 1;

            let journal_event = DurableJournalEvent {
                seq: next.journal_seq,
                lane_id: next.lane_id.clone(),
                binding_epoch: next.binding_epoch,
                body: DurableEventBody::ServerRequestResolved {
                    app_server_connection_generation,
                    task_id: task_id.clone(),
                    turn_id: turn_id.clone(),
                    request_id: request_id.clone(),
                },
            };
            Ok((next, vec![SideEffect::PersistEvent(journal_event)]))
        }
    }
}
