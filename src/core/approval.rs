use crate::core::types::{LaneId, TaskId, TurnId};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingApprovalRequest {
    pub lane_id: LaneId,
    pub binding_epoch: u64,
    pub app_server_connection_generation: u64,
    pub task_id: TaskId,
    pub thread_id: String,
    pub turn_id: TurnId,
    pub request_id: Value,
    pub item_id: Option<String>,
    pub method: String,
    pub params: Value,
    pub observed_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ApprovalDecision {
    Accept,
    Decline,
    Cancel,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApprovalResolutionIntent {
    pub lane_id: LaneId,
    pub binding_epoch: u64,
    pub app_server_connection_generation: u64,
    pub task_id: TaskId,
    pub thread_id: String,
    pub turn_id: TurnId,
    pub request_id: Value,
    pub decision: ApprovalDecision,
    pub reason: Option<String>,
}
