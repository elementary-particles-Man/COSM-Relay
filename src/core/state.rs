use super::envelope::Envelope;
use super::types::{LaneId, MessageId, RunId, TaskId, TurnId};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Phase {
    Idle,
    WaitTask,
    Accepted,
    Dispatching,
    Running,
    ReportReady,
    WaitDecision,
    Reconcile,
    Stopped,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ExecutionSubstate {
    Executing,
    AwaitingApproval {
        request_id: serde_json::Value,
        method: String,
        details: serde_json::Value,
        started_at_ms: i64,
    },
    ApprovalResponsePending,
    Reconciling,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerLiveness {
    pub app_server_alive: bool,
    #[serde(default)]
    pub worker_pid: Option<u32>,
    pub app_server_connection_generation: u64,
    pub execution_substate: ExecutionSubstate,
    pub active_task_id: Option<TaskId>,
    pub active_turn_id: Option<TurnId>,
    pub turn_started_at_ms: Option<i64>,
    pub last_event_type: Option<String>,
    pub last_event_at_ms: Option<i64>,
    pub last_progress_at_ms: Option<i64>,
    pub pending_approval_count: usize,
    pub awaiting_since_ms: Option<i64>,
    pub awaiting_duration_sec: Option<u64>,
    pub model_requested: Option<String>,
    pub model_observed: Option<String>,
    pub reasoning_effort_requested: Option<String>,
    pub reasoning_effort_observed: Option<String>,
    pub service_tier_requested: Option<String>,
    pub service_tier_observed: Option<String>,
    #[serde(default)]
    pub blocked_reason: Option<String>,
}

impl Default for WorkerLiveness {
    fn default() -> Self {
        Self {
            app_server_alive: false,
            worker_pid: None,
            app_server_connection_generation: 0,
            execution_substate: ExecutionSubstate::Executing,
            active_task_id: None,
            active_turn_id: None,
            turn_started_at_ms: None,
            last_event_type: None,
            last_event_at_ms: None,
            last_progress_at_ms: None,
            pending_approval_count: 0,
            awaiting_since_ms: None,
            awaiting_duration_sec: None,
            model_requested: None,
            model_observed: None,
            reasoning_effort_requested: None,
            reasoning_effort_observed: None,
            service_tier_requested: None,
            service_tier_observed: None,
            blocked_reason: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LaneState {
    pub lane_id: LaneId,
    pub binding_epoch: u64,
    pub phase: Phase,
    pub execution_substate: ExecutionSubstate,
    pub enabled: bool,
    pub pause_requested: bool,
    pub run_id: Option<RunId>,
    pub active_task: Option<TaskId>,
    pub active_task_envelope: Option<Envelope>,
    pub worker_turn: Option<TurnId>,
    pub pending_report: Option<Envelope>,
    pub last_acked_report: Option<MessageId>,
    pub last_report_was_decision_required: bool,
    pub journal_seq: u64,
    pub task_history: HashMap<TaskId, [u8; 32]>,
    #[serde(default)]
    pub worker_liveness: Option<WorkerLiveness>,
}

impl LaneState {
    pub fn new(lane_id: LaneId, binding_epoch: u64) -> Self {
        Self {
            lane_id,
            binding_epoch,
            phase: Phase::Idle,
            execution_substate: ExecutionSubstate::Executing,
            enabled: false,
            pause_requested: false,
            run_id: None,
            active_task: None,
            active_task_envelope: None,
            worker_turn: None,
            pending_report: None,
            last_acked_report: None,
            last_report_was_decision_required: false,
            journal_seq: 0,
            task_history: HashMap::new(),
            worker_liveness: None,
        }
    }
}
