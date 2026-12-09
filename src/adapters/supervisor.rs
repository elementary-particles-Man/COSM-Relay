use crate::core::envelope::Envelope;
use crate::core::state::{ExecutionSubstate, Phase};
use crate::core::types::{LaneId, MessageId, TaskId};
use crate::runtime::RelayRuntime;
use serde::{Deserialize, Serialize};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

/// Worker observable state according to CR-STATUS-002 §3:
/// RUNNING, WAITING, BLOCKED, APPROVAL_REQUIRED, COMPLETED, UNKNOWN.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[allow(non_camel_case_types)]
pub enum WorkerObservableState {
    RUNNING,
    WAITING,
    BLOCKED,
    APPROVAL_REQUIRED,
    COMPLETED,
    UNKNOWN,
}

/// Report observable state according to CR-STATUS-002 §4:
/// NOT_GENERATED, GENERATING, STORED, DELIVERY_PENDING, DELIVERY_FAILED, ACK_PENDING, ACKED, UNKNOWN.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[allow(non_camel_case_types)]
pub enum ReportObservableState {
    NOT_GENERATED,
    GENERATING,
    STORED,
    DELIVERY_PENDING,
    DELIVERY_FAILED,
    ACK_PENDING,
    ACKED,
    UNKNOWN,
}

/// Next expected action according to CR-STATUS-002 §5:
/// WAIT, WAKE_SUPERVISOR, FETCH_REPORT, ACK_REPORT, SUBMIT_NEXT_TASK, HUMAN_APPROVAL, RECONCILE, STOP, UNKNOWN.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[allow(non_camel_case_types)]
pub enum NextExpectedAction {
    WAIT,
    WAKE_SUPERVISOR,
    FETCH_REPORT,
    ACK_REPORT,
    SUBMIT_NEXT_TASK,
    HUMAN_APPROVAL,
    RECONCILE,
    STOP,
    UNKNOWN,
}

/// Worker liveness DTO according to CR-STATUS-002 §2.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WorkerLivenessDto {
    pub state: WorkerObservableState,
    pub app_server_alive: bool,
    pub worker_pid: Option<u32>,
    pub app_server_connection_generation: u64,
    pub last_heartbeat_at: Option<i64>,
    pub heartbeat_age_ms: Option<u64>,
    pub current_task_id: Option<String>,
    pub active_turn_id: Option<String>,
    pub last_event_at: Option<i64>,
    pub last_progress_at: Option<i64>,
    pub pending_approval_count: usize,
    pub blocked_reason: Option<String>,
}

/// Tools exposed to Supervisor according to TR-DD-001 §6.3 and the
/// COSM-Relay MCP integration contract.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LaneStatusDto {
    // CR-STATUS-002 schema version
    pub schema_version: u32,

    // Existing fields maintained for 100% backward compatibility
    pub lane_id: String,
    pub phase: String,
    pub binding_epoch: u64,
    pub active_task: Option<String>,
    pub pending_report: Option<String>,
    pub is_decision_required: bool,
    pub pause_requested: bool,

    // Extended CR-STATUS-002 fields
    pub execution_substate: ExecutionSubstate,
    pub worker_liveness: WorkerLivenessDto,
    pub report_available: bool,
    pub report_id: Option<String>,
    pub report_state: ReportObservableState,
    pub next_expected_action: NextExpectedAction,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SubmitTaskRequest {
    pub lane_id: String,
    pub task_id: String,
    pub payload_json: String,
    pub in_reply_to: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SubmitTaskResponse {
    pub accepted: bool,
    pub message_id: String,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GetReportResponse {
    pub report_available: bool,
    pub report_id: Option<String>,
    pub task_id: Option<String>,
    pub is_decision_required: bool,
    pub payload_utf8: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AckReportRequest {
    pub lane_id: String,
    pub report_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AckReportResponse {
    pub acked: bool,
    pub new_phase: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FinishRequest {
    pub lane_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FinishResponse {
    pub finished: bool,
    pub new_phase: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InterruptTaskRequest {
    pub lane_id: String,
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InterruptTaskResponse {
    pub interrupted: bool,
    pub new_phase: String,
    pub message: String,
}

pub struct SupervisorAdapter {
    runtime: Arc<Mutex<RelayRuntime>>,
    allowed_lanes: Option<std::collections::HashSet<String>>,
}

impl SupervisorAdapter {
    pub fn new(runtime: Arc<Mutex<RelayRuntime>>, allowed_lane_id: LaneId) -> Self {
        let mut set = std::collections::HashSet::new();
        set.insert(allowed_lane_id.as_str().to_string());
        Self {
            runtime,
            allowed_lanes: Some(set),
        }
    }

    pub fn new_multi(runtime: Arc<Mutex<RelayRuntime>>, allowed_lane_ids: Vec<LaneId>) -> Self {
        let set = allowed_lane_ids
            .into_iter()
            .map(|l| l.as_str().to_string())
            .collect();
        Self {
            runtime,
            allowed_lanes: Some(set),
        }
    }

    pub fn new_unrestricted(runtime: Arc<Mutex<RelayRuntime>>) -> Self {
        Self {
            runtime,
            allowed_lanes: None,
        }
    }

    fn check_lane_allowed(&self, lane_id_str: &str) -> Result<LaneId, String> {
        if let Some(ref allowed) = self.allowed_lanes {
            if !allowed.contains(lane_id_str) {
                return Err(format!("Unauthorized lane ID: {}", lane_id_str));
            }
        }
        LaneId::new(lane_id_str).map_err(|e| format!("Invalid lane ID {}: {:?}", lane_id_str, e))
    }

    /// Check lane status (Read-only tool)
    pub fn status(&self, lane_id_str: &str) -> Result<LaneStatusDto, String> {
        let lane_id = self.check_lane_allowed(lane_id_str)?;
        let rt = self.runtime.lock().map_err(|e| e.to_string())?;
        let state = rt
            .get_state(&lane_id)
            .ok_or_else(|| "Lane not registered in runtime".to_string())?;

        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);

        // 1. WorkerObservableState derivation
        let is_awaiting_approval = matches!(
            state.execution_substate,
            ExecutionSubstate::AwaitingApproval { .. }
        );

        let (worker_state, mut blocked_reason) = if state.phase == Phase::Reconcile {
            (
                WorkerObservableState::BLOCKED,
                Some("Reconcile required due to fault or inconsistency".to_string()),
            )
        } else if state.phase == Phase::Stopped {
            (
                WorkerObservableState::BLOCKED,
                Some("Lane stopped".to_string()),
            )
        } else if is_awaiting_approval {
            (WorkerObservableState::APPROVAL_REQUIRED, None)
        } else if state.phase == Phase::Running {
            (WorkerObservableState::RUNNING, None)
        } else if state.phase == Phase::ReportReady || state.phase == Phase::WaitDecision {
            (WorkerObservableState::COMPLETED, None)
        } else if state.phase == Phase::Idle
            || state.phase == Phase::WaitTask
            || state.phase == Phase::Accepted
            || state.phase == Phase::Dispatching
        {
            (WorkerObservableState::WAITING, None)
        } else {
            (WorkerObservableState::UNKNOWN, None)
        };

        // Accepted means only that the task was durably received.  If the
        // dispatcher has observed a dead worker, expose that as blocked
        // rather than reporting a misleading execution wait.
        if state.phase == Phase::Accepted {
            if let Some(liveness) = state.worker_liveness.as_ref() {
                if !liveness.app_server_alive {
                    blocked_reason = liveness
                        .blocked_reason
                        .clone()
                        .or_else(|| Some("Worker process is not alive".to_string()));
                }
            }
        }
        let worker_state = if blocked_reason.is_some() {
            WorkerObservableState::BLOCKED
        } else {
            worker_state
        };

        // 2. WorkerLivenessDto derivation (real measured values without hallucination)
        let liveness_dto = if let Some(ref l) = state.worker_liveness {
            let last_hb = l.last_event_at_ms;
            let hb_age = last_hb.map(|ts| {
                if now_ms >= ts {
                    (now_ms - ts) as u64
                } else {
                    0
                }
            });

            WorkerLivenessDto {
                state: worker_state,
                app_server_alive: l.app_server_alive,
                worker_pid: l.worker_pid,
                app_server_connection_generation: l.app_server_connection_generation,
                last_heartbeat_at: last_hb,
                heartbeat_age_ms: hb_age,
                current_task_id: state.active_task.as_ref().map(|t| t.as_str().to_string()),
                active_turn_id: state.worker_turn.as_ref().map(|t| t.as_str().to_string()),
                last_event_at: l.last_event_at_ms,
                last_progress_at: l.last_progress_at_ms,
                pending_approval_count: l.pending_approval_count,
                blocked_reason: blocked_reason.clone(),
            }
        } else {
            // WorkerLiveness not populated yet, derive from known LaneState
            let pending_approvals = if is_awaiting_approval { 1 } else { 0 };
            WorkerLivenessDto {
                state: worker_state,
                app_server_alive: state.phase == Phase::Running,
                worker_pid: None,
                app_server_connection_generation: state.binding_epoch,
                last_heartbeat_at: None,
                heartbeat_age_ms: None,
                current_task_id: state.active_task.as_ref().map(|t| t.as_str().to_string()),
                active_turn_id: state.worker_turn.as_ref().map(|t| t.as_str().to_string()),
                last_event_at: None,
                last_progress_at: None,
                pending_approval_count: pending_approvals,
                blocked_reason: blocked_reason.clone(),
            }
        };

        // 3. ReportObservableState derivation based on Journal facts and stored envelopes
        let (report_available, report_id, report_state) =
            if let Some(ref rep) = state.pending_report {
                let rep_id_str = rep.message_id.as_str().to_string();
                // A report is stored and awaiting operator retrieval / acknowledgment
                (true, Some(rep_id_str), ReportObservableState::STORED)
            } else if state.last_acked_report.is_some()
                && state.phase != Phase::Running
                && state.phase != Phase::Dispatching
            {
                (false, None, ReportObservableState::ACKED)
            } else if state.phase == Phase::Running {
                (false, None, ReportObservableState::GENERATING)
            } else {
                (false, None, ReportObservableState::NOT_GENERATED)
            };

        // 4. NextExpectedAction deterministic decision
        let next_expected_action = if state.phase == Phase::Reconcile || blocked_reason.is_some() {
            NextExpectedAction::RECONCILE
        } else if state.phase == Phase::Stopped {
            NextExpectedAction::STOP
        } else if is_awaiting_approval {
            NextExpectedAction::HUMAN_APPROVAL
        } else if state.phase == Phase::Running
            || state.phase == Phase::Dispatching
            || state.phase == Phase::Accepted
        {
            NextExpectedAction::WAIT
        } else if state.phase == Phase::ReportReady {
            // Report is ready in memory/journal: supervisor should wake and fetch/ack
            NextExpectedAction::WAKE_SUPERVISOR
        } else if state.phase == Phase::WaitDecision {
            NextExpectedAction::WAKE_SUPERVISOR
        } else if state.phase == Phase::WaitTask || state.phase == Phase::Idle {
            NextExpectedAction::SUBMIT_NEXT_TASK
        } else {
            NextExpectedAction::UNKNOWN
        };

        Ok(LaneStatusDto {
            schema_version: 2,
            lane_id: state.lane_id.as_str().to_string(),
            phase: format!("{:?}", state.phase),
            binding_epoch: state.binding_epoch,
            active_task: state.active_task.as_ref().map(|t| t.as_str().to_string()),
            pending_report: state
                .pending_report
                .as_ref()
                .map(|r| r.message_id.as_str().to_string()),
            is_decision_required: state.last_report_was_decision_required,
            pause_requested: state.pause_requested,
            execution_substate: state.execution_substate.clone(),
            worker_liveness: liveness_dto,
            report_available,
            report_id,
            report_state,
            next_expected_action,
        })
    }

    /// Submit a task from supervisor (Write-capable tool)
    pub fn submit(&self, req: SubmitTaskRequest) -> Result<SubmitTaskResponse, String> {
        let lane_id = self.check_lane_allowed(&req.lane_id)?;

        // Validate payload JSON string
        if serde_json::from_str::<serde_json::Value>(&req.payload_json).is_err() {
            return Err("Invalid JSON payload".to_string());
        }

        let mut rt = self.runtime.lock().map_err(|e| e.to_string())?;
        let state = rt
            .get_state(&lane_id)
            .ok_or_else(|| "Lane not registered".to_string())?;

        let run_id = state
            .run_id
            .clone()
            .ok_or_else(|| "Run not started on lane".to_string())?;

        // Deterministic stable message_id based on task_id and epoch to support idempotent re-submission
        let msg_id = format!("msg-{}-epoch-{}", req.task_id, state.binding_epoch);
        let in_reply_to = req
            .in_reply_to
            .as_deref()
            .and_then(|s| MessageId::new(s).ok());

        let env = Envelope::new(
            lane_id.clone(),
            state.binding_epoch,
            run_id.clone(),
            MessageId::new(&msg_id).map_err(|e| format!("{:?}", e))?,
            TaskId::new(&req.task_id).map_err(|e| format!("{:?}", e))?,
            in_reply_to,
            crate::core::envelope::MessageKind::Task,
            req.payload_json.as_str(),
        );

        let event = if state.phase == crate::core::state::Phase::WaitDecision {
            crate::core::reducer::Event::DecisionResponseAccepted {
                lane_id,
                binding_epoch: state.binding_epoch,
                run_id,
                continuation_task: env,
            }
        } else {
            crate::core::reducer::Event::TaskReceived(env)
        };

        match rt.handle_event(event) {
            Ok(_) => Ok(SubmitTaskResponse {
                accepted: true,
                message_id: msg_id,
                error: None,
            }),
            Err(e) => Ok(SubmitTaskResponse {
                accepted: false,
                message_id: msg_id,
                error: Some(format!("{:?}", e)),
            }),
        }
    }

    /// Retrieve the pending report if available
    pub fn get_report(&self, lane_id_str: &str) -> Result<GetReportResponse, String> {
        let lane_id = self.check_lane_allowed(lane_id_str)?;
        let rt = self.runtime.lock().map_err(|e| e.to_string())?;
        let state = rt
            .get_state(&lane_id)
            .ok_or_else(|| "Lane not registered".to_string())?;

        if let Some(rep) = &state.pending_report {
            Ok(GetReportResponse {
                report_available: true,
                report_id: Some(rep.message_id.as_str().to_string()),
                task_id: Some(rep.task_id.as_str().to_string()),
                is_decision_required: state.last_report_was_decision_required,
                payload_utf8: Some(rep.payload_utf8.to_string()),
            })
        } else {
            Ok(GetReportResponse {
                report_available: false,
                report_id: None,
                task_id: None,
                is_decision_required: false,
                payload_utf8: None,
            })
        }
    }

    /// Ack report
    pub fn ack(&self, req: AckReportRequest) -> Result<AckReportResponse, String> {
        let lane_id = self.check_lane_allowed(&req.lane_id)?;
        let mut rt = self.runtime.lock().map_err(|e| e.to_string())?;
        let (run_id, epoch) = {
            let state = rt
                .get_state(&lane_id)
                .ok_or_else(|| "Lane not registered".to_string())?;
            (
                state
                    .run_id
                    .clone()
                    .ok_or_else(|| "Run not started on lane".to_string())?,
                state.binding_epoch,
            )
        };
        let rep_id = MessageId::new(&req.report_id).map_err(|e| format!("{:?}", e))?;

        let (new_state, _) = rt
            .handle_event(crate::core::reducer::Event::SupervisorAckReceived {
                lane_id,
                binding_epoch: epoch,
                run_id,
                report_id: rep_id,
            })
            .map_err(|e| format!("{:?}", e))?;

        Ok(AckReportResponse {
            acked: true,
            new_phase: format!("{:?}", new_state.phase),
        })
    }

    /// Graceful finish/stop run
    pub fn finish(&self, req: FinishRequest) -> Result<FinishResponse, String> {
        let lane_id = self.check_lane_allowed(&req.lane_id)?;
        let mut rt = self.runtime.lock().map_err(|e| e.to_string())?;
        let (new_state, _) = rt
            .handle_event(crate::core::reducer::Event::StopRequested { lane_id })
            .map_err(|e| format!("{:?}", e))?;

        Ok(FinishResponse {
            finished: true,
            new_phase: format!("{:?}", new_state.phase),
        })
    }

    /// Immediate interrupt of currently running task
    pub fn interrupt(&self, req: InterruptTaskRequest) -> Result<InterruptTaskResponse, String> {
        let lane_id = self.check_lane_allowed(&req.lane_id)?;
        let mut rt = self.runtime.lock().map_err(|e| e.to_string())?;
        let (current_phase, run_id_opt, epoch, active_task_opt, next_seq) = {
            let state = rt
                .get_state(&lane_id)
                .ok_or_else(|| "Lane not registered".to_string())?;
            (
                state.phase,
                state.run_id.clone(),
                state.binding_epoch,
                state.active_task.clone(),
                state.journal_seq + 1,
            )
        };

        let reason = req
            .reason
            .unwrap_or_else(|| "Task interrupted by supervisor".to_string());

        if current_phase == Phase::Running
            || current_phase == Phase::Dispatching
            || current_phase == Phase::Accepted
        {
            let run_id = run_id_opt.ok_or_else(|| "No active run on lane".to_string())?;
            let active_task =
                active_task_opt.ok_or_else(|| "No active task to interrupt".to_string())?;

            // 1. Move to Reconcile via DispatchUncertain
            let _ = rt
                .handle_event(crate::core::reducer::Event::DispatchUncertain {
                    lane_id: lane_id.clone(),
                    binding_epoch: epoch,
                    run_id: run_id.clone(),
                    task_id: active_task.clone(),
                    reason: reason.clone(),
                })
                .map_err(|e| format!("{:?}", e))?;

            // 2. Resolve Reconcile as TaskFailed with interrupted status
            let rep_env = Envelope::new(
                lane_id.clone(),
                epoch,
                run_id.clone(),
                MessageId::new(format!("rep-interrupt-{}", next_seq))
                    .map_err(|e| format!("{:?}", e))?,
                active_task,
                None,
                crate::core::envelope::MessageKind::Report,
                format!("{{\"status\":\"interrupted\",\"reason\":{:?}}}", reason).as_str(),
            );

            let _ = rt
                .handle_event(crate::core::reducer::Event::Reconciled {
                    lane_id: lane_id.clone(),
                    binding_epoch: epoch,
                    run_id: run_id.clone(),
                    outcome: crate::core::reducer::ReconcileOutcome::TaskFailed {
                        report: rep_env.clone(),
                    },
                })
                .map_err(|e| format!("{:?}", e))?;

            // 3. Immediately ACK the failure report so the lane smoothly returns to WaitTask ready for next task
            let (final_st, _) = rt
                .handle_event(crate::core::reducer::Event::SupervisorAckReceived {
                    lane_id,
                    binding_epoch: epoch,
                    run_id,
                    report_id: rep_env.message_id,
                })
                .map_err(|e| format!("{:?}", e))?;

            Ok(InterruptTaskResponse {
                interrupted: true,
                new_phase: format!("{:?}", final_st.phase),
                message: format!("Task interrupted and reconciled to {:?}", final_st.phase),
            })
        } else if current_phase == Phase::ReportReady || current_phase == Phase::WaitDecision {
            // Already finished or waiting for report/decision, return current phase
            Ok(InterruptTaskResponse {
                interrupted: false,
                new_phase: format!("{:?}", current_phase),
                message: format!(
                    "No running task to interrupt (current phase: {:?})",
                    current_phase
                ),
            })
        } else {
            Ok(InterruptTaskResponse {
                interrupted: false,
                new_phase: format!("{:?}", current_phase),
                message: format!("Lane is not in running state (phase: {:?})", current_phase),
            })
        }
    }

    /// Pause only suppresses new dispatches; it does not alter an active turn.
    pub fn pause(&self, lane_id_str: &str) -> Result<LaneStatusDto, String> {
        let lane_id = self.check_lane_allowed(lane_id_str)?;
        {
            let mut rt = self.runtime.lock().map_err(|e| e.to_string())?;
            rt.handle_event(crate::core::reducer::Event::PauseRequested { lane_id })
                .map_err(|e| format!("{:?}", e))?;
        }
        self.status(lane_id_str)
    }

    /// Resume is accepted only by the existing reducer's phase rules.
    pub fn resume(&self, lane_id_str: &str) -> Result<LaneStatusDto, String> {
        let lane_id = self.check_lane_allowed(lane_id_str)?;
        {
            let mut rt = self.runtime.lock().map_err(|e| e.to_string())?;
            rt.handle_event(crate::core::reducer::Event::ResumeRequested { lane_id })
                .map_err(|e| format!("{:?}", e))?;
        }
        self.status(lane_id_str)
    }

    /// Reconcile is deliberately observational here.  External execution
    /// evidence must be supplied through the existing typed recovery path;
    /// this tool must never guess or replay a side effect.
    pub fn reconcile(&self, lane_id_str: &str) -> Result<serde_json::Value, String> {
        let status = self.status(lane_id_str)?;
        Ok(serde_json::json!({
            "lane_id": status.lane_id,
            "phase": status.phase,
            "active_task": status.active_task,
            "active_turn_id": status.worker_liveness.active_turn_id,
            "worker_liveness": status.worker_liveness,
            "report_available": status.report_available,
            "next_expected_action": status.next_expected_action,
            "requires_external_evidence": status.phase == "Reconcile",
        }))
    }

    /// Return non-secret, mechanically derived diagnostics for operators.
    pub fn diagnose(&self, lane_id_str: &str) -> Result<serde_json::Value, String> {
        let status = self.status(lane_id_str)?;
        Ok(serde_json::json!({
            "lane_id": status.lane_id,
            "phase": status.phase,
            "worker_liveness": status.worker_liveness,
            "report_state": status.report_state,
            "next_expected_action": status.next_expected_action,
            "pause_requested": status.pause_requested,
        }))
    }

    /// Alerts are derived from persisted/observed state and contain no
    /// credentials or raw worker context.
    pub fn get_alerts(&self, lane_id_str: &str) -> Result<serde_json::Value, String> {
        let status = self.status(lane_id_str)?;
        let mut alerts = Vec::new();
        if status.phase == "Reconcile" {
            alerts.push("RECONCILE_REQUIRED");
        }
        if let Some(reason) = status.worker_liveness.blocked_reason.as_deref() {
            alerts.push(reason);
        }
        if status.worker_liveness.pending_approval_count > 0 {
            alerts.push("APPROVAL_REQUIRED");
        }
        Ok(serde_json::json!({
            "lane_id": status.lane_id,
            "alerts": alerts,
        }))
    }
}
