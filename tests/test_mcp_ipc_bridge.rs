use std::fs;
use std::sync::{Arc, Mutex};
use cosm_relay::adapters::mcp_server::{McpJsonRpcRequest, SupervisorMcpServer};
use cosm_relay::adapters::supervisor::SupervisorAdapter;
use cosm_relay::core::reducer::Event;
use cosm_relay::core::types::{LaneId, RunId};
use cosm_relay::ipc::{IpcRequest, IpcResponse, IpcServer};
use cosm_relay::runtime::{LaneConfig, RelayRuntime};

#[test]
fn test_mcp_ipc_bridge_to_live_daemon() {
    let temp_dir = std::env::temp_dir().join(format!("tuff-mcp-ipc-test-{}", std::process::id()));
    let _ = fs::remove_dir_all(&temp_dir);
    fs::create_dir_all(&temp_dir).unwrap();

    let lane_id = LaneId::new("poc-fastpath-007").unwrap();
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

    let runtime_arc = Arc::new(Mutex::new(runtime));
    let adapter = Arc::new(SupervisorAdapter::new(runtime_arc.clone(), lane_id.clone()));

    // Start live IPC server pretending to be the daemon process
    let ipc_socket = temp_dir.join("ipc").join("poc-fastpath-007.sock");
    let ad_clone = adapter.clone();
    let _ipc_server = IpcServer::start(ipc_socket.clone(), move |req| match req {
        IpcRequest::Status { lane_id } => {
            let target = lane_id.unwrap_or_else(|| "poc-fastpath-007".to_string());
            let st = ad_clone.status(&target).unwrap();
            IpcResponse {
                success: true,
                payload: serde_json::to_value(st).unwrap(),
                error: None,
            }
        }
        IpcRequest::Interrupt { lane_id, reason } => {
            let res = ad_clone
                .interrupt(cosm_relay::adapters::supervisor::InterruptTaskRequest {
                    lane_id,
                    reason,
                })
                .unwrap();
            IpcResponse {
                success: res.interrupted,
                payload: serde_json::to_value(res).unwrap(),
                error: None,
            }
        }
        _ => IpcResponse {
            success: false,
            payload: serde_json::Value::Null,
            error: Some("Unhandled".to_string()),
        },
    })
    .unwrap();

    // Now instantiate SupervisorMcpServer with state_dir, pointing to the live daemon socket
    // Adapter passed to McpServer is intentionally a dummy/uninitialized one to prove MCP uses IPC!
    let dummy_runtime = Arc::new(Mutex::new(RelayRuntime::new(
        temp_dir.join("dummy_not_used"),
    )));
    let dummy_adapter = Arc::new(SupervisorAdapter::new(dummy_runtime, lane_id.clone()));
    let mcp = SupervisorMcpServer::with_state_dir(dummy_adapter, temp_dir.clone());

    // 1. Check status via MCP: must talk over IPC to the live daemon and get WaitTask
    let status_req = McpJsonRpcRequest {
        jsonrpc: "2.0".to_string(),
        id: Some(serde_json::json!(1)),
        method: "tools/call".to_string(),
        params: Some(serde_json::json!({
            "name": "status",
            "arguments": {
                "lane_id": "poc-fastpath-007"
            }
        })),
    };

    let resp = mcp.handle_request(status_req);
    assert!(
        resp.error.is_none(),
        "MCP status request failed: {:?}",
        resp.error
    );
    let content_text = resp
        .result
        .unwrap()
        .get("content")
        .unwrap()
        .get(0)
        .unwrap()
        .get("text")
        .unwrap()
        .as_str()
        .unwrap()
        .to_string();
    assert!(
        content_text.contains("\"phase\":\"WaitTask\""),
        "Live daemon status must be returned"
    );

    let _ = fs::remove_dir_all(&temp_dir);
}
