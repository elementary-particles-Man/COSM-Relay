use crate::adapters::supervisor::SupervisorAdapter;
use crate::ipc::{IpcClient, IpcRequest};
use crate::monitor::{append_mcp_call, McpCallRecord};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::io::{BufRead, Write};
use std::path::PathBuf;
use std::sync::Arc;

#[derive(Debug, Serialize, Deserialize)]
pub struct McpJsonRpcRequest {
    pub jsonrpc: String,
    pub id: Option<Value>,
    pub method: String,
    pub params: Option<Value>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct McpJsonRpcResponse {
    pub jsonrpc: String,
    pub id: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<McpJsonRpcError>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct McpJsonRpcError {
    pub code: i64,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
}

fn submit_was_accepted(response: &McpJsonRpcResponse) -> bool {
    response
        .result
        .as_ref()
        .and_then(|result| result.get("content"))
        .and_then(|content| content.as_array())
        .and_then(|content| content.first())
        .and_then(|item| item.get("text"))
        .and_then(|text| text.as_str())
        .and_then(|text| {
            serde_json::from_str::<crate::adapters::supervisor::SubmitTaskResponse>(text).ok()
        })
        .map(|response| response.accepted)
        .unwrap_or(false)
}

pub struct SupervisorMcpServer {
    adapter: Arc<SupervisorAdapter>,
    state_dir: Option<PathBuf>,
}

impl SupervisorMcpServer {
    pub fn new(adapter: Arc<SupervisorAdapter>) -> Self {
        Self {
            adapter,
            state_dir: None,
        }
    }

    pub fn with_state_dir(adapter: Arc<SupervisorAdapter>, state_dir: PathBuf) -> Self {
        Self {
            adapter,
            state_dir: Some(state_dir),
        }
    }

    fn try_ipc(&self, lane_id: &str, req: IpcRequest) -> Option<McpJsonRpcResponse> {
        let state_dir = self.state_dir.as_ref()?;
        let socket_path = state_dir.join("ipc").join(format!("{}.sock", lane_id));
        if !socket_path.exists() {
            return None;
        }
        match IpcClient::send(&socket_path, req) {
            Ok(resp) => {
                if resp.success {
                    Some(McpJsonRpcResponse {
                        jsonrpc: "2.0".to_string(),
                        id: None,
                        result: Some(serde_json::json!({
                            "content": [{
                                "type": "text",
                                "text": serde_json::to_string(&resp.payload).unwrap_or_default()
                            }]
                        })),
                        error: None,
                    })
                } else {
                    Some(McpJsonRpcResponse {
                        jsonrpc: "2.0".to_string(),
                        id: None,
                        result: None,
                        error: Some(McpJsonRpcError {
                            code: -32000,
                            message: resp.error.unwrap_or_else(|| "IPC error".to_string()),
                            data: None,
                        }),
                    })
                }
            }
            Err(_) => None, // Daemon not actively listening or socket stale; fall back to local adapter
        }
    }

    pub fn handle_request(&self, req: McpJsonRpcRequest) -> McpJsonRpcResponse {
        let req_id = req.id.clone();
        match req.method.as_str() {
            "initialize" => {
                let result = serde_json::json!({
                    "protocolVersion": "2024-11-05",
                    "serverInfo": {
                        "name": "COSM-Relay-Supervisor-MCP",
                        "version": "0.1.0"
                    },
                    "capabilities": {
                        "tools": {
                            "listChanged": false
                        }
                    }
                });
                McpJsonRpcResponse {
                    jsonrpc: "2.0".to_string(),
                    id: req_id,
                    result: Some(result),
                    error: None,
                }
            }
            "tools/list" => {
                let tools = serde_json::json!({
                    "tools": [
                        {
                            "name": "status",
                            "description": "Query current phase, epoch, active task, and pause status for a registered lane (Read-only).",
                            "inputSchema": {
                                "type": "object",
                                "properties": {
                                    "lane_id": { "type": "string" }
                                },
                                "required": ["lane_id"]
                            }
                        },
                        {
                            "name": "submit",
                            "description": "Submit a task JSON payload to a registered lane (Write-capable).",
                            "inputSchema": {
                                "type": "object",
                                "properties": {
                                    "lane_id": { "type": "string" },
                                    "task_id": { "type": "string" },
                                    "payload_json": { "type": "string" },
                                    "in_reply_to": { "type": "string" },
                                    "caller": { "type": "string" },
                                    "conversation_id": { "type": "string" }
                                },
                                "required": ["lane_id", "task_id", "payload_json"]
                            }
                        },
                        {
                            "name": "get_report",
                            "description": "Retrieve the pending worker report for a registered lane (Read-only, preserves state).",
                            "inputSchema": {
                                "type": "object",
                                "properties": {
                                    "lane_id": { "type": "string" }
                                },
                                "required": ["lane_id"]
                            }
                        },
                        {
                            "name": "ack",
                            "description": "Acknowledge receipt of a completed or decision-required report (Write-capable).",
                            "inputSchema": {
                                "type": "object",
                                "properties": {
                                    "lane_id": { "type": "string" },
                                    "report_id": { "type": "string" }
                                },
                                "required": ["lane_id", "report_id"]
                            }
                        },
                        {
                            "name": "interrupt",
                            "description": "Immediately interrupt the currently running task on the specified lane and reconcile state (Write-capable).",
                            "inputSchema": {
                                "type": "object",
                                "properties": {
                                    "lane_id": { "type": "string" },
                                    "reason": { "type": "string" }
                                },
                                "required": ["lane_id"]
                            }
                        },
                        {
                            "name": "pause",
                            "description": "Pause new task dispatch for a lane without interrupting an active worker turn.",
                            "inputSchema": {
                                "type": "object",
                                "properties": { "lane_id": { "type": "string" } },
                                "required": ["lane_id"]
                            }
                        },
                        {
                            "name": "resume",
                            "description": "Resume dispatch after the reducer accepts the lane state.",
                            "inputSchema": {
                                "type": "object",
                                "properties": { "lane_id": { "type": "string" } },
                                "required": ["lane_id"]
                            }
                        },
                        {
                            "name": "cancel",
                            "description": "Cancel the active task through the existing interrupt and reconciliation path.",
                            "inputSchema": {
                                "type": "object",
                                "properties": {
                                    "lane_id": { "type": "string" },
                                    "reason": { "type": "string" }
                                },
                                "required": ["lane_id"]
                            }
                        },
                        {
                            "name": "reconcile",
                            "description": "Inspect uncertain execution evidence without replaying a side effect.",
                            "inputSchema": {
                                "type": "object",
                                "properties": { "lane_id": { "type": "string" } },
                                "required": ["lane_id"]
                            }
                        },
                        {
                            "name": "diagnose",
                            "description": "Return deterministic non-secret lane and worker diagnostics.",
                            "inputSchema": {
                                "type": "object",
                                "properties": { "lane_id": { "type": "string" } },
                                "required": ["lane_id"]
                            }
                        },
                        {
                            "name": "get_alerts",
                            "description": "Return mechanically derived alerts for the registered lane.",
                            "inputSchema": {
                                "type": "object",
                                "properties": { "lane_id": { "type": "string" } },
                                "required": ["lane_id"]
                            }
                        }
                    ]
                });
                McpJsonRpcResponse {
                    jsonrpc: "2.0".to_string(),
                    id: req_id,
                    result: Some(tools),
                    error: None,
                }
            }
            "tools/call" => {
                let params = req.params.unwrap_or(Value::Null);
                let tool_name = params.get("name").and_then(|v| v.as_str()).unwrap_or("");
                let args = params.get("arguments").cloned().unwrap_or(Value::Null);

                match tool_name {
                    "status" => {
                        let lane_id = args.get("lane_id").and_then(|v| v.as_str()).unwrap_or("");
                        if let Some(mut ipc_resp) = self.try_ipc(
                            lane_id,
                            IpcRequest::Status {
                                lane_id: Some(lane_id.to_string()),
                            },
                        ) {
                            ipc_resp.id = req_id;
                            return ipc_resp;
                        }
                        match self.adapter.status(lane_id) {
                            Ok(res) => McpJsonRpcResponse {
                                jsonrpc: "2.0".to_string(),
                                id: req_id,
                                result: Some(serde_json::json!({
                                    "content": [{
                                        "type": "text",
                                        "text": serde_json::to_string(&res).unwrap_or_default()
                                    }]
                                })),
                                error: None,
                            },
                            Err(e) => McpJsonRpcResponse {
                                jsonrpc: "2.0".to_string(),
                                id: req_id,
                                result: None,
                                error: Some(McpJsonRpcError {
                                    code: -32000,
                                    message: e,
                                    data: None,
                                }),
                            },
                        }
                    }
                    "submit" => {
                        let lane_id = args.get("lane_id").and_then(|v| v.as_str()).unwrap_or("");
                        let task_id = args.get("task_id").and_then(|v| v.as_str()).unwrap_or("");
                        let payload_json = args
                            .get("payload_json")
                            .and_then(|v| v.as_str())
                            .unwrap_or("");
                        let in_reply_to = args
                            .get("in_reply_to")
                            .and_then(|v| v.as_str())
                            .map(|s| s.to_string());
                        let caller = args
                            .get("caller")
                            .or_else(|| args.get("caller_id"))
                            .and_then(|v| v.as_str())
                            .map(ToOwned::to_owned);
                        let conversation_id = args
                            .get("conversation_id")
                            .and_then(|v| v.as_str())
                            .map(ToOwned::to_owned);

                        let response = if let Some(mut ipc_resp) = self.try_ipc(
                            lane_id,
                            IpcRequest::Submit {
                                lane_id: lane_id.to_string(),
                                task_id: task_id.to_string(),
                                payload_json: payload_json.to_string(),
                                in_reply_to: in_reply_to.clone(),
                            },
                        ) {
                            ipc_resp.id = req_id.clone();
                            ipc_resp
                        } else {
                            match self.adapter.submit(
                                crate::adapters::supervisor::SubmitTaskRequest {
                                    lane_id: lane_id.to_string(),
                                    task_id: task_id.to_string(),
                                    payload_json: payload_json.to_string(),
                                    in_reply_to,
                                },
                            ) {
                                Ok(res) => McpJsonRpcResponse {
                                    jsonrpc: "2.0".to_string(),
                                    id: req_id.clone(),
                                    result: Some(serde_json::json!({
                                        "content": [{
                                            "type": "text",
                                            "text": serde_json::to_string(&res).unwrap_or_default()
                                        }]
                                    })),
                                    error: None,
                                },
                                Err(e) => McpJsonRpcResponse {
                                    jsonrpc: "2.0".to_string(),
                                    id: req_id.clone(),
                                    result: None,
                                    error: Some(McpJsonRpcError {
                                        code: -32000,
                                        message: e,
                                        data: None,
                                    }),
                                },
                            }
                        };

                        if self.state_dir.is_some() && submit_was_accepted(&response) {
                            match McpCallRecord::new(lane_id, task_id, caller, conversation_id)
                                .and_then(|record| {
                                    append_mcp_call(
                                        self.state_dir.as_ref().expect("checked"),
                                        &record,
                                    )
                                }) {
                                Ok(()) => {}
                                Err(error) => eprintln!(
                                    "MCP submit accepted but call record was not written: {error}"
                                ),
                            }
                        }
                        response
                    }
                    "get_report" => {
                        let lane_id = args.get("lane_id").and_then(|v| v.as_str()).unwrap_or("");
                        if let Some(mut ipc_resp) = self.try_ipc(
                            lane_id,
                            IpcRequest::GetReport {
                                lane_id: lane_id.to_string(),
                            },
                        ) {
                            ipc_resp.id = req_id;
                            return ipc_resp;
                        }

                        match self.adapter.get_report(lane_id) {
                            Ok(res) => McpJsonRpcResponse {
                                jsonrpc: "2.0".to_string(),
                                id: req_id,
                                result: Some(serde_json::json!({
                                    "content": [{
                                        "type": "text",
                                        "text": serde_json::to_string(&res).unwrap_or_default()
                                    }]
                                })),
                                error: None,
                            },
                            Err(e) => McpJsonRpcResponse {
                                jsonrpc: "2.0".to_string(),
                                id: req_id,
                                result: None,
                                error: Some(McpJsonRpcError {
                                    code: -32000,
                                    message: e,
                                    data: None,
                                }),
                            },
                        }
                    }
                    "ack" => {
                        let lane_id = args.get("lane_id").and_then(|v| v.as_str()).unwrap_or("");
                        let report_id =
                            args.get("report_id").and_then(|v| v.as_str()).unwrap_or("");

                        if let Some(mut ipc_resp) = self.try_ipc(
                            lane_id,
                            IpcRequest::Ack {
                                lane_id: lane_id.to_string(),
                                report_id: report_id.to_string(),
                            },
                        ) {
                            ipc_resp.id = req_id;
                            return ipc_resp;
                        }

                        match self
                            .adapter
                            .ack(crate::adapters::supervisor::AckReportRequest {
                                lane_id: lane_id.to_string(),
                                report_id: report_id.to_string(),
                            }) {
                            Ok(res) => McpJsonRpcResponse {
                                jsonrpc: "2.0".to_string(),
                                id: req_id,
                                result: Some(serde_json::json!({
                                    "content": [{
                                        "type": "text",
                                        "text": serde_json::to_string(&res).unwrap_or_default()
                                    }]
                                })),
                                error: None,
                            },
                            Err(e) => McpJsonRpcResponse {
                                jsonrpc: "2.0".to_string(),
                                id: req_id,
                                result: None,
                                error: Some(McpJsonRpcError {
                                    code: -32000,
                                    message: e,
                                    data: None,
                                }),
                            },
                        }
                    }
                    "interrupt" => {
                        let lane_id = args.get("lane_id").and_then(|v| v.as_str()).unwrap_or("");
                        let reason = args
                            .get("reason")
                            .and_then(|v| v.as_str())
                            .map(|s| s.to_string());

                        if let Some(mut ipc_resp) = self.try_ipc(
                            lane_id,
                            IpcRequest::Interrupt {
                                lane_id: lane_id.to_string(),
                                reason: reason.clone(),
                            },
                        ) {
                            ipc_resp.id = req_id;
                            return ipc_resp;
                        }

                        match self.adapter.interrupt(
                            crate::adapters::supervisor::InterruptTaskRequest {
                                lane_id: lane_id.to_string(),
                                reason,
                            },
                        ) {
                            Ok(res) => McpJsonRpcResponse {
                                jsonrpc: "2.0".to_string(),
                                id: req_id,
                                result: Some(serde_json::json!({
                                    "content": [{
                                        "type": "text",
                                        "text": serde_json::to_string(&res).unwrap_or_default()
                                    }]
                                })),
                                error: None,
                            },
                            Err(e) => McpJsonRpcResponse {
                                jsonrpc: "2.0".to_string(),
                                id: req_id,
                                result: None,
                                error: Some(McpJsonRpcError {
                                    code: -32000,
                                    message: e,
                                    data: None,
                                }),
                            },
                        }
                    }
                    "cancel" => {
                        let lane_id = args.get("lane_id").and_then(|v| v.as_str()).unwrap_or("");
                        let reason = args
                            .get("reason")
                            .and_then(|v| v.as_str())
                            .map(|s| s.to_string())
                            .or_else(|| Some("Task cancelled by supervisor".to_string()));
                        match self.adapter.interrupt(
                            crate::adapters::supervisor::InterruptTaskRequest {
                                lane_id: lane_id.to_string(),
                                reason,
                            },
                        ) {
                            Ok(res) => McpJsonRpcResponse {
                                jsonrpc: "2.0".to_string(),
                                id: req_id,
                                result: Some(serde_json::json!({
                                    "content": [{
                                        "type": "text",
                                        "text": serde_json::to_string(&res).unwrap_or_default()
                                    }]
                                })),
                                error: None,
                            },
                            Err(e) => McpJsonRpcResponse {
                                jsonrpc: "2.0".to_string(),
                                id: req_id,
                                result: None,
                                error: Some(McpJsonRpcError {
                                    code: -32000,
                                    message: e,
                                    data: None,
                                }),
                            },
                        }
                    }
                    "pause" => {
                        let lane_id = args.get("lane_id").and_then(|v| v.as_str()).unwrap_or("");
                        if let Some(mut ipc_resp) = self.try_ipc(
                            lane_id,
                            IpcRequest::Pause {
                                lane_id: lane_id.to_string(),
                            },
                        ) {
                            ipc_resp.id = req_id;
                            return ipc_resp;
                        }
                        match self.adapter.pause(lane_id) {
                            Ok(res) => McpJsonRpcResponse {
                                jsonrpc: "2.0".to_string(),
                                id: req_id,
                                result: Some(serde_json::json!({
                                    "content": [{
                                        "type": "text",
                                        "text": serde_json::to_string(&res).unwrap_or_default()
                                    }]
                                })),
                                error: None,
                            },
                            Err(e) => McpJsonRpcResponse {
                                jsonrpc: "2.0".to_string(),
                                id: req_id,
                                result: None,
                                error: Some(McpJsonRpcError {
                                    code: -32000,
                                    message: e,
                                    data: None,
                                }),
                            },
                        }
                    }
                    "resume" => {
                        let lane_id = args.get("lane_id").and_then(|v| v.as_str()).unwrap_or("");
                        if let Some(mut ipc_resp) = self.try_ipc(
                            lane_id,
                            IpcRequest::Resume {
                                lane_id: lane_id.to_string(),
                            },
                        ) {
                            ipc_resp.id = req_id;
                            return ipc_resp;
                        }
                        match self.adapter.resume(lane_id) {
                            Ok(res) => McpJsonRpcResponse {
                                jsonrpc: "2.0".to_string(),
                                id: req_id,
                                result: Some(serde_json::json!({
                                    "content": [{
                                        "type": "text",
                                        "text": serde_json::to_string(&res).unwrap_or_default()
                                    }]
                                })),
                                error: None,
                            },
                            Err(e) => McpJsonRpcResponse {
                                jsonrpc: "2.0".to_string(),
                                id: req_id,
                                result: None,
                                error: Some(McpJsonRpcError {
                                    code: -32000,
                                    message: e,
                                    data: None,
                                }),
                            },
                        }
                    }
                    "reconcile" | "diagnose" | "get_alerts" => {
                        let lane_id = args.get("lane_id").and_then(|v| v.as_str()).unwrap_or("");
                        let ipc_request = match tool_name {
                            "reconcile" => IpcRequest::Reconcile {
                                lane_id: lane_id.to_string(),
                            },
                            "diagnose" => IpcRequest::Diagnose {
                                lane_id: lane_id.to_string(),
                            },
                            _ => IpcRequest::GetAlerts {
                                lane_id: lane_id.to_string(),
                            },
                        };
                        if let Some(mut ipc_resp) = self.try_ipc(lane_id, ipc_request) {
                            ipc_resp.id = req_id;
                            return ipc_resp;
                        }
                        let result = match tool_name {
                            "reconcile" => self.adapter.reconcile(lane_id),
                            "diagnose" => self.adapter.diagnose(lane_id),
                            _ => self.adapter.get_alerts(lane_id),
                        };
                        match result {
                            Ok(res) => McpJsonRpcResponse {
                                jsonrpc: "2.0".to_string(),
                                id: req_id,
                                result: Some(serde_json::json!({
                                    "content": [{
                                        "type": "text",
                                        "text": serde_json::to_string(&res).unwrap_or_default()
                                    }]
                                })),
                                error: None,
                            },
                            Err(e) => McpJsonRpcResponse {
                                jsonrpc: "2.0".to_string(),
                                id: req_id,
                                result: None,
                                error: Some(McpJsonRpcError {
                                    code: -32000,
                                    message: e,
                                    data: None,
                                }),
                            },
                        }
                    }
                    _ => McpJsonRpcResponse {
                        jsonrpc: "2.0".to_string(),
                        id: req_id,
                        result: None,
                        error: Some(McpJsonRpcError {
                            code: -32601,
                            message: format!("Method/tool not found: {}", tool_name),
                            data: None,
                        }),
                    },
                }
            }
            _ => McpJsonRpcResponse {
                jsonrpc: "2.0".to_string(),
                id: req_id,
                result: None,
                error: Some(McpJsonRpcError {
                    code: -32601,
                    message: format!("Method not found: {}", req.method),
                    data: None,
                }),
            },
        }
    }

    /// Process stdio lines from MCP client
    pub fn serve_stdio<R: BufRead, W: Write>(
        &self,
        mut reader: R,
        mut writer: W,
    ) -> std::io::Result<()> {
        let mut line = String::new();
        loop {
            line.clear();
            let bytes_read = reader.read_line(&mut line)?;
            if bytes_read == 0 {
                break;
            }
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            if let Ok(req) = serde_json::from_str::<McpJsonRpcRequest>(trimmed) {
                let resp = self.handle_request(req);
                let out_line = serde_json::to_string(&resp).map_err(|e| {
                    std::io::Error::new(std::io::ErrorKind::InvalidData, e.to_string())
                })?;
                writer.write_all(out_line.as_bytes())?;
                writer.write_all(b"\n")?;
                writer.flush()?;
            }
        }
        Ok(())
    }
}
