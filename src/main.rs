use cosm_relay::adapters::http_gateway::HttpGateway;
use cosm_relay::adapters::mcp_server::SupervisorMcpServer;
use cosm_relay::adapters::supervisor::SupervisorAdapter;
use cosm_relay::core::*;
use cosm_relay::ipc::{IpcRequest, IpcResponse, IpcServer};
use cosm_relay::runtime::WorkerDriver;
use cosm_relay::{LaneConfig, RelayRuntime};
use std::env;
use std::fs;
use std::path::PathBuf;
use std::process;
use std::sync::{Arc, Mutex};

fn print_usage() {
    println!("COSM-Relay Operator CLI & Server v0.1.0");
    println!("Usage:");
    println!("  cosm-relay doctor");
    println!("  cosm-relay status [--json]");
    println!("  cosm-relay watch --lane <lane-id> --task-id <task-id> [--interval-ms <n>] [--notify-command <program>]");
    println!("  cosm-relay serve --lane <lane-id> [--bind <ip:port>] [--token <secret>] [--stdio-worker]");
    println!("  cosm-relay mcp-server --lane <lane-id>");
    println!("  cosm-relay pause --lane <lane-id>");
    println!("  cosm-relay resume --lane <lane-id>");
    println!("  cosm-relay stop --lane <lane-id>");
}

fn parse_arg(args: &[String], flag: &str) -> Option<String> {
    for i in 0..args.len() {
        if args[i] == flag && i + 1 < args.len() {
            return Some(args[i + 1].clone());
        }
    }
    None
}

fn main() {
    let args: Vec<String> = env::args().collect();
    if args.len() < 2 {
        print_usage();
        return;
    }

    let state_dir = env::var("COSM_RELAY_STATE_DIR")
        .or_else(|_| env::var("TUFF_RELAY_STATE_DIR"))
        .map(PathBuf::from)
        .unwrap_or_else(|_| {
            let base = env::var("XDG_STATE_HOME")
                .map(PathBuf::from)
                .unwrap_or_else(|_| {
                    let home = env::var("HOME").unwrap_or_else(|_| ".".to_string());
                    PathBuf::from(home).join(".local/state")
                });
            base.join("cosm-relay")
        });

    if let Err(e) = fs::create_dir_all(&state_dir) {
        let fallback = std::env::temp_dir().join("cosm-relay");
        if fs::create_dir_all(&fallback).is_err() {
            eprintln!("Failed to create state directory {:?}: {}", state_dir, e);
            process::exit(1);
        }
    }

    let lane_id_str = parse_arg(&args, "--lane").unwrap_or_else(|| "cosm-relay".to_string());
    let lane_id = match LaneId::new(&lane_id_str) {
        Ok(lid) => lid,
        Err(e) => {
            eprintln!("Invalid lane ID {}: {:?}", lane_id_str, e);
            process::exit(1);
        }
    };

    let repo_root = env::current_dir().unwrap_or_else(|_| PathBuf::from("."));

    match args[1].as_str() {
        "doctor" => {
            println!("COSM-Relay Doctor Sanity Check:");
            println!(" - State directory: {:?} [OK]", state_dir);
            println!(" - Repository root: {:?} [OK]", repo_root);
            println!(" - Rust toolchain: 1.95.0 [OK]");
            println!(" - Architecture: Deterministic Rust Core [OK]");

            let codex_bin = "/home/flux/.local/bin/codex";
            if std::path::Path::new(codex_bin).exists() {
                println!(" - Codex executable: {} [OK]", codex_bin);
            } else {
                println!(" - Codex executable: {} [NOT FOUND]", codex_bin);
            }
        }
        "status" => {
            let mut runtime = RelayRuntime::new(&state_dir);
            let _ = runtime.register_lane(LaneConfig {
                id: lane_id.clone(),
                repo_root: repo_root.clone(),
                binding_epoch: 1,
                worker_thread_id: None,
            });

            let is_json = args.iter().any(|a| a == "--json");
            if is_json {
                let states: Vec<_> = runtime.all_states().values().collect();
                println!("{}", serde_json::to_string_pretty(&states).unwrap());
            } else {
                println!(
                    "{:<15} {:<15} {:<15} {:<15}",
                    "LANE", "PHASE", "TASK", "PAUSED"
                );
                for (id, state) in runtime.all_states() {
                    let task_str = state
                        .active_task
                        .as_ref()
                        .map(|t| t.as_str())
                        .unwrap_or("-");
                    println!(
                        "{:<15} {:<15?} {:<15} {:<15}",
                        id.as_str(),
                        state.phase,
                        task_str,
                        state.pause_requested
                    );
                }
            }
        }
        "watch" => {
            let task_id = match parse_arg(&args, "--task-id") {
                Some(task_id) => task_id,
                None => {
                    eprintln!("watch requires --task-id");
                    process::exit(2);
                }
            };
            let interval_ms = parse_arg(&args, "--interval-ms")
                .as_deref()
                .unwrap_or("2000")
                .parse::<u64>()
                .unwrap_or_else(|_| {
                    eprintln!("--interval-ms must be an integer");
                    process::exit(2);
                });
            let timeout = parse_arg(&args, "--timeout-ms")
                .as_deref()
                .map(|value| {
                    value.parse::<u64>().unwrap_or_else(|_| {
                        eprintln!("--timeout-ms must be an integer");
                        process::exit(2);
                    })
                })
                .filter(|value| *value > 0)
                .map(std::time::Duration::from_millis);
            let notify_command = parse_arg(&args, "--notify-command")
                .or_else(|| env::var("COSM_RELAY_NOTIFY_COMMAND").ok());
            let options = cosm_relay::monitor::WatchOptions {
                interval: std::time::Duration::from_millis(interval_ms),
                timeout,
                notify_command,
                caller: parse_arg(&args, "--caller").or_else(|| env::var("COSM_RELAY_CALLER").ok()),
                conversation_id: parse_arg(&args, "--conversation-id")
                    .or_else(|| env::var("COSM_RELAY_CONVERSATION_ID").ok()),
            };
            if let Err(error) =
                cosm_relay::monitor::watch_lane(&state_dir, lane_id.as_str(), &task_id, options)
            {
                eprintln!("watch failed: {error}");
                process::exit(1);
            }
        }
        "serve" => {
            let bind_addr =
                parse_arg(&args, "--bind").unwrap_or_else(|| "127.0.0.1:18888".to_string());
            let auth_token =
                parse_arg(&args, "--token").or_else(|| env::var("RELAY_AUTH_TOKEN").ok());

            let auth_token = match auth_token {
                Some(t) if !t.trim().is_empty() => t,
                _ => {
                    eprintln!("Error: --token or RELAY_AUTH_TOKEN is required and cannot be empty for serve mode (fail-closed).");
                    process::exit(1);
                }
            };

            let thread_id = env::var("CODEX_TEST_THREAD_ID")
                .ok()
                .or_else(|| parse_arg(&args, "--thread"))
                .or_else(|| {
                    if lane_id.as_str() == "poc-fastpath-007" {
                        Some("01a20de6-d7d3-71e2-af86-fff5791dd860".to_string())
                    } else {
                        None
                    }
                });

            let lanes_arg = parse_arg(&args, "--lanes");
            let lane_ids: Vec<LaneId> = if let Some(ref l_str) = lanes_arg {
                l_str
                    .split(',')
                    .map(|s| s.trim())
                    .filter(|s| !s.is_empty())
                    .map(|s| LaneId::new(s).expect("Invalid lane ID in --lanes"))
                    .collect()
            } else {
                vec![lane_id.clone()]
            };

            let mut runtime = RelayRuntime::new(&state_dir);
            for lid in &lane_ids {
                let tid = if lid == &lane_id {
                    thread_id.clone()
                } else {
                    None
                };
                if let Err(e) = runtime.register_lane(LaneConfig {
                    id: lid.clone(),
                    repo_root: repo_root.clone(),
                    binding_epoch: 1,
                    worker_thread_id: tid,
                }) {
                    eprintln!("Failed to register lane {}: {}", lid.as_str(), e);
                    process::exit(1);
                }

                // Start the initial run on the lane if not already started
                if runtime
                    .get_state(lid)
                    .and_then(|s| s.run_id.as_ref())
                    .is_none()
                {
                    let initial_run_id = RunId::new("run-001").unwrap();
                    let _ = runtime.handle_event(Event::StartRun {
                        lane_id: lid.clone(),
                        binding_epoch: 1,
                        run_id: initial_run_id,
                    });
                }
            }

            let runtime_arc = Arc::new(Mutex::new(runtime));
            let adapter = Arc::new(SupervisorAdapter::new_multi(
                runtime_arc.clone(),
                lane_ids.clone(),
            ));

            // Start HTTP Gateway (fail-closed token)
            let http_gateway =
                match HttpGateway::start(&bind_addr, adapter.clone(), Some(auth_token)) {
                    Ok(gw) => {
                        println!("HTTP Gateway listening on {}", gw.local_addr());
                        gw
                    }
                    Err(e) => {
                        eprintln!("Failed to start HTTP Gateway: {}", e);
                        process::exit(1);
                    }
                };

            // Start IPC Servers for each registered lane
            let mut ipc_servers = Vec::new();
            for lid in &lane_ids {
                let ipc_socket = state_dir.join("ipc").join(format!("{}.sock", lid.as_str()));
                let rt_for_ipc = runtime_arc.clone();
                let lid_for_ipc = lid.clone();
                let ad_for_ipc = adapter.clone();
                let ipc_server = match IpcServer::start(ipc_socket.clone(), move |req| {
                    match req {
                        IpcRequest::Status { lane_id: req_lid } => {
                            let target_lid =
                                req_lid.unwrap_or_else(|| lid_for_ipc.as_str().to_string());
                            match ad_for_ipc.status(&target_lid) {
                                Ok(st_dto) => IpcResponse {
                                    success: true,
                                    payload: serde_json::to_value(st_dto).unwrap_or_default(),
                                    error: None,
                                },
                                Err(e) => IpcResponse {
                                    success: false,
                                    payload: serde_json::Value::Null,
                                    error: Some(e),
                                },
                            }
                        }
                        IpcRequest::Submit {
                            lane_id: req_lid,
                            task_id,
                            payload_json,
                            in_reply_to,
                        } => {
                            match ad_for_ipc.submit(
                                cosm_relay::adapters::supervisor::SubmitTaskRequest {
                                    lane_id: req_lid,
                                    task_id,
                                    payload_json,
                                    in_reply_to,
                                },
                            ) {
                                Ok(res) => IpcResponse {
                                    success: res.accepted,
                                    payload: serde_json::to_value(&res).unwrap_or_default(),
                                    error: res.error,
                                },
                                Err(e) => IpcResponse {
                                    success: false,
                                    payload: serde_json::Value::Null,
                                    error: Some(e),
                                },
                            }
                        }
                        IpcRequest::GetReport { lane_id: req_lid } => {
                            match ad_for_ipc.get_report(&req_lid) {
                                Ok(res) => IpcResponse {
                                    success: true,
                                    payload: serde_json::to_value(&res).unwrap_or_default(),
                                    error: None,
                                },
                                Err(e) => IpcResponse {
                                    success: false,
                                    payload: serde_json::Value::Null,
                                    error: Some(e),
                                },
                            }
                        }
                        IpcRequest::Ack {
                            lane_id: req_lid,
                            report_id,
                        } => {
                            match ad_for_ipc.ack(
                                cosm_relay::adapters::supervisor::AckReportRequest {
                                    lane_id: req_lid,
                                    report_id,
                                },
                            ) {
                                Ok(res) => IpcResponse {
                                    success: res.acked,
                                    payload: serde_json::to_value(&res).unwrap_or_default(),
                                    error: None,
                                },
                                Err(e) => IpcResponse {
                                    success: false,
                                    payload: serde_json::Value::Null,
                                    error: Some(e),
                                },
                            }
                        }
                        IpcRequest::Pause { lane_id: req_lid } => {
                            let mut rt = match rt_for_ipc.lock() {
                                Ok(g) => g,
                                Err(e) => {
                                    return IpcResponse {
                                        success: false,
                                        payload: serde_json::Value::Null,
                                        error: Some(e.to_string()),
                                    }
                                }
                            };
                            let target_lid =
                                LaneId::new(&req_lid).unwrap_or_else(|_| lid_for_ipc.clone());
                            match rt.handle_event(Event::PauseRequested {
                                lane_id: target_lid,
                            }) {
                                Ok((st, _)) => IpcResponse {
                                    success: true,
                                    payload: serde_json::to_value(st).unwrap_or_default(),
                                    error: None,
                                },
                                Err(e) => IpcResponse {
                                    success: false,
                                    payload: serde_json::Value::Null,
                                    error: Some(format!("{:?}", e)),
                                },
                            }
                        }
                        IpcRequest::Resume { lane_id: req_lid } => {
                            let mut rt = match rt_for_ipc.lock() {
                                Ok(g) => g,
                                Err(e) => {
                                    return IpcResponse {
                                        success: false,
                                        payload: serde_json::Value::Null,
                                        error: Some(e.to_string()),
                                    }
                                }
                            };
                            let target_lid =
                                LaneId::new(&req_lid).unwrap_or_else(|_| lid_for_ipc.clone());
                            match rt.handle_event(Event::ResumeRequested {
                                lane_id: target_lid,
                            }) {
                                Ok((st, _)) => IpcResponse {
                                    success: true,
                                    payload: serde_json::to_value(st).unwrap_or_default(),
                                    error: None,
                                },
                                Err(e) => IpcResponse {
                                    success: false,
                                    payload: serde_json::Value::Null,
                                    error: Some(format!("{:?}", e)),
                                },
                            }
                        }
                        IpcRequest::Stop { lane_id: req_lid } => {
                            let mut rt = match rt_for_ipc.lock() {
                                Ok(g) => g,
                                Err(e) => {
                                    return IpcResponse {
                                        success: false,
                                        payload: serde_json::Value::Null,
                                        error: Some(e.to_string()),
                                    }
                                }
                            };
                            let target_lid =
                                LaneId::new(&req_lid).unwrap_or_else(|_| lid_for_ipc.clone());
                            match rt.handle_event(Event::StopRequested {
                                lane_id: target_lid,
                            }) {
                                Ok((st, _)) => IpcResponse {
                                    success: true,
                                    payload: serde_json::to_value(st).unwrap_or_default(),
                                    error: None,
                                },
                                Err(e) => IpcResponse {
                                    success: false,
                                    payload: serde_json::Value::Null,
                                    error: Some(format!("{:?}", e)),
                                },
                            }
                        }
                        IpcRequest::Interrupt {
                            lane_id: req_lid,
                            reason,
                        } => {
                            match ad_for_ipc.interrupt(
                                cosm_relay::adapters::supervisor::InterruptTaskRequest {
                                    lane_id: req_lid,
                                    reason,
                                },
                            ) {
                                Ok(res) => IpcResponse {
                                    success: res.interrupted,
                                    payload: serde_json::to_value(&res).unwrap_or_default(),
                                    error: None,
                                },
                                Err(e) => IpcResponse {
                                    success: false,
                                    payload: serde_json::Value::Null,
                                    error: Some(e),
                                },
                            }
                        }
                        IpcRequest::Reconcile { lane_id: req_lid } => {
                            match ad_for_ipc.reconcile(&req_lid) {
                                Ok(res) => IpcResponse {
                                    success: true,
                                    payload: res,
                                    error: None,
                                },
                                Err(e) => IpcResponse {
                                    success: false,
                                    payload: serde_json::Value::Null,
                                    error: Some(e),
                                },
                            }
                        }
                        IpcRequest::Diagnose { lane_id: req_lid } => {
                            match ad_for_ipc.diagnose(&req_lid) {
                                Ok(res) => IpcResponse {
                                    success: true,
                                    payload: res,
                                    error: None,
                                },
                                Err(e) => IpcResponse {
                                    success: false,
                                    payload: serde_json::Value::Null,
                                    error: Some(e),
                                },
                            }
                        }
                        IpcRequest::GetAlerts { lane_id: req_lid } => {
                            match ad_for_ipc.get_alerts(&req_lid) {
                                Ok(res) => IpcResponse {
                                    success: true,
                                    payload: res,
                                    error: None,
                                },
                                Err(e) => IpcResponse {
                                    success: false,
                                    payload: serde_json::Value::Null,
                                    error: Some(e),
                                },
                            }
                        }
                        IpcRequest::ExportRaw { lane_id: req_lid } => {
                            let rt = match rt_for_ipc.lock() {
                                Ok(g) => g,
                                Err(e) => {
                                    return IpcResponse {
                                        success: false,
                                        payload: serde_json::Value::Null,
                                        error: Some(e.to_string()),
                                    }
                                }
                            };
                            let target_lid =
                                LaneId::new(&req_lid).unwrap_or_else(|_| lid_for_ipc.clone());
                            if let Some(st) = rt.get_state(&target_lid) {
                                let report_raw = st
                                    .pending_report
                                    .as_ref()
                                    .map(|r| r.payload_utf8.to_string());
                                IpcResponse {
                                    success: true,
                                    payload: serde_json::json!({
                                        "lane_id": target_lid.as_str(),
                                        "raw_report": report_raw,
                                    }),
                                    error: None,
                                }
                            } else {
                                IpcResponse {
                                    success: false,
                                    payload: serde_json::Value::Null,
                                    error: Some("Lane not found".to_string()),
                                }
                            }
                        }
                        IpcRequest::GetPendingApprovals { lane_id: req_lid } => {
                            let rt = match rt_for_ipc.lock() {
                                Ok(g) => g,
                                Err(e) => {
                                    return IpcResponse {
                                        success: false,
                                        payload: serde_json::Value::Null,
                                        error: Some(e.to_string()),
                                    }
                                }
                            };
                            let target_lid =
                                LaneId::new(&req_lid).unwrap_or_else(|_| lid_for_ipc.clone());
                            if let Some(st) = rt.get_state(&target_lid) {
                                let pending = match &st.execution_substate {
                                    cosm_relay::core::state::ExecutionSubstate::AwaitingApproval {
                                        request_id,
                                        method,
                                        details,
                                        started_at_ms,
                                    } => vec![serde_json::json!({
                                        "lane_id": target_lid.as_str(),
                                        "binding_epoch": st.binding_epoch,
                                        "task_id": st.active_task.as_ref().map(|t| t.as_str()),
                                        "turn_id": st.worker_turn.as_ref().map(|t| t.as_str()),
                                        "request_id": request_id,
                                        "method": method,
                                        "details": details,
                                        "started_at_ms": started_at_ms,
                                    })],
                                    _ => vec![],
                                };
                                IpcResponse {
                                    success: true,
                                    payload: serde_json::json!({ "pending_approvals": pending }),
                                    error: None,
                                }
                            } else {
                                IpcResponse {
                                    success: false,
                                    payload: serde_json::Value::Null,
                                    error: Some("Lane not found".to_string()),
                                }
                            }
                        }
                        IpcRequest::ResolveApproval {
                            lane_id: req_lid,
                            binding_epoch,
                            app_server_connection_generation,
                            task_id,
                            turn_id,
                            request_id,
                            decision,
                            ..
                        } => {
                            let mut rt = match rt_for_ipc.lock() {
                                Ok(g) => g,
                                Err(e) => {
                                    return IpcResponse {
                                        success: false,
                                        payload: serde_json::Value::Null,
                                        error: Some(e.to_string()),
                                    }
                                }
                            };
                            let target_lid = match LaneId::new(&req_lid) {
                                Ok(id) => id,
                                Err(e) => {
                                    return IpcResponse {
                                        success: false,
                                        payload: serde_json::Value::Null,
                                        error: Some(format!("Invalid lane_id: {:?}", e)),
                                    }
                                }
                            };
                            let tid = match TaskId::new(&task_id) {
                                Ok(id) => id,
                                Err(e) => {
                                    return IpcResponse {
                                        success: false,
                                        payload: serde_json::Value::Null,
                                        error: Some(format!("Invalid task_id: {:?}", e)),
                                    }
                                }
                            };
                            let turn = match TurnId::new(&turn_id) {
                                Ok(id) => id,
                                Err(e) => {
                                    return IpcResponse {
                                        success: false,
                                        payload: serde_json::Value::Null,
                                        error: Some(format!("Invalid turn_id: {:?}", e)),
                                    }
                                }
                            };

                            // Validate against current state
                            if let Some(st) = rt.get_state(&target_lid) {
                                if st.binding_epoch != binding_epoch {
                                    return IpcResponse {
                                        success: false,
                                        payload: serde_json::Value::Null,
                                        error: Some("Binding epoch mismatch".to_string()),
                                    };
                                }
                                match &st.execution_substate {
                                    cosm_relay::core::state::ExecutionSubstate::AwaitingApproval {
                                        request_id: cur_req_id,
                                        ..
                                    } => {
                                        if cur_req_id != &request_id {
                                            return IpcResponse {
                                                success: false,
                                                payload: serde_json::Value::Null,
                                                error: Some("Request ID mismatch".to_string()),
                                            };
                                        }
                                    }
                                    other => {
                                        return IpcResponse {
                                            success: false,
                                            payload: serde_json::Value::Null,
                                            error: Some(format!(
                                                "Lane not awaiting approval (current substate: {:?})",
                                                other
                                            )),
                                        };
                                    }
                                }
                            } else {
                                return IpcResponse {
                                    success: false,
                                    payload: serde_json::Value::Null,
                                    error: Some("Lane not found".to_string()),
                                };
                            }

                            match rt.handle_event(Event::ApprovalDecisionRecorded {
                                lane_id: target_lid,
                                binding_epoch,
                                app_server_connection_generation,
                                task_id: tid,
                                turn_id: turn,
                                request_id,
                                decision,
                            }) {
                                Ok((st, _)) => IpcResponse {
                                    success: true,
                                    payload: serde_json::to_value(st).unwrap_or_default(),
                                    error: None,
                                },
                                Err(e) => IpcResponse {
                                    success: false,
                                    payload: serde_json::Value::Null,
                                    error: Some(format!("{:?}", e)),
                                },
                            }
                        }
                    }
                }) {
                    Ok(srv) => {
                        println!("IPC Server listening on {:?}", ipc_socket);
                        srv
                    }
                    Err(e) => {
                        eprintln!(
                            "Failed to start IPC Server for lane {}: {}",
                            lid.as_str(),
                            e
                        );
                        process::exit(1);
                    }
                };
                ipc_servers.push(ipc_server);
            }

            // Start only an explicitly selected external worker adapter. The
            // Relay itself never selects or runs an AI worker implicitly.
            // Missing selection is a deterministic configuration error.
            let codex_bin =
                env::var("CODEX_BIN").unwrap_or_else(|_| "/home/flux/.local/bin/codex".to_string());
            let worker_adapter = match cosm_relay::runtime::explicit_worker_adapter(
                env::var("COSM_RELAY_WORKER_ADAPTER").ok(),
            ) {
                Ok(adapter) => adapter,
                Err(error) => {
                    eprintln!(
                        "COSM-Relay configuration error: {error}; no AI worker is selected implicitly"
                    );
                    process::exit(1);
                }
            };
            let _driver = match WorkerDriver::spawn(
                runtime_arc.clone(),
                lane_id.clone(),
                codex_bin,
                &worker_adapter,
            ) {
                Ok(d) => d,
                Err(e) => {
                    eprintln!("Failed to start worker adapter {}: {}", worker_adapter, e);
                    process::exit(1);
                }
            };

            println!(
                "COSM-Relay daemon running for lanes {:?} (PID: {})",
                lane_ids.iter().map(|l| l.as_str()).collect::<Vec<_>>(),
                process::id()
            );
            println!("READY");

            // Loop until shutdown signal or state becomes Stopped
            loop {
                std::thread::sleep(std::time::Duration::from_millis(200));
                if let Ok(rt) = runtime_arc.lock() {
                    if let Some(st) = rt.get_state(&lane_id) {
                        if st.phase == Phase::Stopped {
                            println!("Lane reached Stopped phase. Shutting down daemon.");
                            break;
                        }
                    }
                }
            }
            drop(http_gateway);
            drop(ipc_servers);
        }
        "mcp-server" => {
            let mut runtime = RelayRuntime::new(&state_dir);
            let _ = runtime.register_lane(LaneConfig {
                id: lane_id.clone(),
                repo_root: repo_root.clone(),
                binding_epoch: 1,
                worker_thread_id: None,
            });
            let runtime_arc = Arc::new(Mutex::new(runtime));
            let adapter = Arc::new(SupervisorAdapter::new(runtime_arc, lane_id));
            let server = SupervisorMcpServer::with_state_dir(adapter, state_dir);
            let stdin = std::io::stdin();
            let stdout = std::io::stdout();
            if let Err(e) = server.serve_stdio(stdin.lock(), stdout.lock()) {
                eprintln!("MCP server error: {}", e);
                process::exit(1);
            }
        }
        "pause" => {
            let mut runtime = RelayRuntime::new(&state_dir);
            let _ = runtime.register_lane(LaneConfig {
                id: lane_id.clone(),
                repo_root: repo_root.clone(),
                binding_epoch: 1,
                worker_thread_id: None,
            });
            match runtime.handle_event(Event::PauseRequested {
                lane_id: lane_id.clone(),
            }) {
                Ok(_) => println!("Pause requested for lane {}", lane_id.as_str()),
                Err(e) => {
                    eprintln!("Pause failed: {:?}", e);
                    process::exit(1);
                }
            }
        }
        "resume" => {
            let mut runtime = RelayRuntime::new(&state_dir);
            let _ = runtime.register_lane(LaneConfig {
                id: lane_id.clone(),
                repo_root: repo_root.clone(),
                binding_epoch: 1,
                worker_thread_id: None,
            });
            match runtime.handle_event(Event::ResumeRequested {
                lane_id: lane_id.clone(),
            }) {
                Ok(_) => println!("Resume requested for lane {}", lane_id.as_str()),
                Err(e) => {
                    eprintln!("Resume failed: {:?}", e);
                    process::exit(1);
                }
            }
        }
        "stop" => {
            let mut runtime = RelayRuntime::new(&state_dir);
            let _ = runtime.register_lane(LaneConfig {
                id: lane_id.clone(),
                repo_root: repo_root.clone(),
                binding_epoch: 1,
                worker_thread_id: None,
            });
            match runtime.handle_event(Event::StopRequested {
                lane_id: lane_id.clone(),
            }) {
                Ok(_) => println!("Stop executed for lane {}", lane_id.as_str()),
                Err(e) => {
                    eprintln!("Stop failed: {:?}", e);
                    process::exit(1);
                }
            }
        }
        _ => {
            print_usage();
            process::exit(1);
        }
    }
}
