use cosm_relay::adapters::mcp_server::{McpJsonRpcRequest, SupervisorMcpServer};
use cosm_relay::adapters::supervisor::SupervisorAdapter;
use cosm_relay::core::*;
use cosm_relay::monitor::{latest_mcp_call, MCP_CALL_LOG_FILE};
use cosm_relay::runtime::{LaneConfig, RelayRuntime};
use std::fs;
use std::sync::{Arc, Mutex};

#[test]
fn test_supervisor_mcp_server_protocol() {
    let temp_dir = std::env::temp_dir().join(format!("tuff-mcp-test-{}", std::process::id()));
    let _ = fs::remove_dir_all(&temp_dir);
    fs::create_dir_all(&temp_dir).unwrap();

    let lane_id = LaneId::new("lane-mcp-01").unwrap();
    let epoch = 1;

    let mut runtime = RelayRuntime::new(&temp_dir);
    runtime
        .register_lane(LaneConfig {
            id: lane_id.clone(),
            repo_root: temp_dir.clone(),
            binding_epoch: epoch,
            worker_thread_id: None,
        })
        .unwrap();

    let runtime_arc = Arc::new(Mutex::new(runtime));
    let adapter = Arc::new(SupervisorAdapter::new(runtime_arc.clone(), lane_id.clone()));
    let server = SupervisorMcpServer::new(adapter);

    // 1. Initialize
    let init_req = McpJsonRpcRequest {
        jsonrpc: "2.0".to_string(),
        id: Some(serde_json::json!(1)),
        method: "initialize".to_string(),
        params: None,
    };
    let init_resp = server.handle_request(init_req);
    assert!(init_resp.result.is_some());
    let server_name = init_resp
        .result
        .unwrap()
        .get("serverInfo")
        .and_then(|s| s.get("name"))
        .and_then(|v| v.as_str())
        .unwrap()
        .to_string();
    assert_eq!(server_name, "COSM-Relay-Supervisor-MCP");

    // 2. Tools list
    let list_req = McpJsonRpcRequest {
        jsonrpc: "2.0".to_string(),
        id: Some(serde_json::json!(2)),
        method: "tools/list".to_string(),
        params: None,
    };
    let list_resp = server.handle_request(list_req);
    let tools = list_resp
        .result
        .unwrap()
        .get("tools")
        .and_then(|t| t.as_array())
        .cloned()
        .unwrap();
    let tool_names: std::collections::HashSet<_> = tools
        .iter()
        .filter_map(|tool| tool.get("name").and_then(|name| name.as_str()))
        .collect();
    for expected in [
        "status",
        "submit",
        "get_report",
        "ack",
        "pause",
        "resume",
        "interrupt",
        "cancel",
        "reconcile",
        "diagnose",
        "get_alerts",
    ] {
        assert!(tool_names.contains(expected), "missing MCP tool {expected}");
    }

    // 3. Status tool call
    let status_req = McpJsonRpcRequest {
        jsonrpc: "2.0".to_string(),
        id: Some(serde_json::json!(3)),
        method: "tools/call".to_string(),
        params: Some(serde_json::json!({
            "name": "status",
            "arguments": {
                "lane_id": "lane-mcp-01"
            }
        })),
    };
    let status_resp = server.handle_request(status_req);
    assert!(status_resp.result.is_some());

    // 4. Interrupt tool call
    let interrupt_req = McpJsonRpcRequest {
        jsonrpc: "2.0".to_string(),
        id: Some(serde_json::json!(4)),
        method: "tools/call".to_string(),
        params: Some(serde_json::json!({
            "name": "interrupt",
            "arguments": {
                "lane_id": "lane-mcp-01",
                "reason": "Test interrupt"
            }
        })),
    };
    let interrupt_resp = server.handle_request(interrupt_req);
    assert!(interrupt_resp.result.is_some());

    let _ = fs::remove_dir_all(&temp_dir);
}

#[test]
fn test_mcp_submit_records_task_and_conversation_without_payload() {
    let temp_dir =
        std::env::temp_dir().join(format!("cosm-mcp-record-test-{}", std::process::id()));
    let _ = fs::remove_dir_all(&temp_dir);
    fs::create_dir_all(&temp_dir).unwrap();

    let lane_id = LaneId::new("lane-mcp-record").unwrap();
    let mut runtime = RelayRuntime::new(&temp_dir);
    runtime
        .register_lane(LaneConfig {
            id: lane_id.clone(),
            repo_root: temp_dir.clone(),
            binding_epoch: 1,
            worker_thread_id: None,
        })
        .unwrap();
    runtime
        .handle_event(Event::StartRun {
            lane_id: lane_id.clone(),
            binding_epoch: 1,
            run_id: RunId::new("run-001").unwrap(),
        })
        .unwrap();

    let adapter = std::sync::Arc::new(SupervisorAdapter::new(
        std::sync::Arc::new(std::sync::Mutex::new(runtime)),
        lane_id.clone(),
    ));
    let server = SupervisorMcpServer::with_state_dir(adapter, temp_dir.clone());
    let response = server.handle_request(McpJsonRpcRequest {
        jsonrpc: "2.0".to_string(),
        id: Some(serde_json::json!(1)),
        method: "tools/call".to_string(),
        params: Some(serde_json::json!({
            "name": "submit",
            "arguments": {
                "lane_id": "lane-mcp-record",
                "task_id": "task-record-001",
                "payload_json": "{\"secret\":\"must-not-be-recorded\"}",
                "caller": "codex",
                "conversation_id": "conversation-001"
            }
        })),
    });

    assert!(
        response.error.is_none(),
        "submit failed: {:?}",
        response.error
    );
    let record = latest_mcp_call(&temp_dir, "lane-mcp-record", "task-record-001")
        .unwrap()
        .expect("accepted MCP submit must be recorded");
    assert_eq!(record.caller.as_deref(), Some("codex"));
    assert_eq!(record.conversation_id.as_deref(), Some("conversation-001"));
    let log = fs::read_to_string(temp_dir.join(MCP_CALL_LOG_FILE)).unwrap();
    assert!(!log.contains("must-not-be-recorded"));

    let _ = fs::remove_dir_all(&temp_dir);
}
