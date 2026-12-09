use cosm_relay::adapters::supervisor::SupervisorAdapter;
use cosm_relay::core::reducer::Event;
use cosm_relay::core::{Envelope, MessageId, MessageKind, RunId, TaskId, TurnId};
use cosm_relay::ipc::{IpcRequest, IpcResponse, IpcServer};
use cosm_relay::monitor::{watch_lane, WatchOptions};
use cosm_relay::runtime::{LaneConfig, RelayRuntime};
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[test]
fn watch_reads_report_and_notifies_only_once() {
    let state_dir =
        std::env::temp_dir().join(format!("cosm-relay-watch-test-{}", std::process::id()));
    let _ = fs::remove_dir_all(&state_dir);
    fs::create_dir_all(&state_dir).unwrap();

    let lane_id = cosm_relay::core::LaneId::new("lane-watch").unwrap();
    let mut runtime = RelayRuntime::new(&state_dir);
    runtime
        .register_lane(LaneConfig {
            id: lane_id.clone(),
            repo_root: state_dir.clone(),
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
    let task = Envelope::new(
        lane_id.clone(),
        1,
        RunId::new("run-001").unwrap(),
        MessageId::new("msg-task").unwrap(),
        TaskId::new("task-watch-001").unwrap(),
        None,
        MessageKind::Task,
        "{}",
    );
    runtime
        .handle_event(Event::TaskReceived(task.clone()))
        .unwrap();
    runtime
        .handle_event(Event::DispatchIntentRecorded {
            lane_id: lane_id.clone(),
            binding_epoch: 1,
            run_id: RunId::new("run-001").unwrap(),
            task_id: TaskId::new("task-watch-001").unwrap(),
        })
        .unwrap();
    runtime
        .handle_event(Event::WorkerTurnBound {
            lane_id: lane_id.clone(),
            binding_epoch: 1,
            run_id: RunId::new("run-001").unwrap(),
            task_id: TaskId::new("task-watch-001").unwrap(),
            turn_id: TurnId::new("turn-watch-001").unwrap(),
        })
        .unwrap();
    let report = Envelope::new(
        lane_id.clone(),
        1,
        RunId::new("run-001").unwrap(),
        MessageId::new("msg-report").unwrap(),
        TaskId::new("task-watch-001").unwrap(),
        Some(MessageId::new("msg-task").unwrap()),
        MessageKind::Report,
        "{\"status\":\"COMPLETED\"}",
    );
    runtime
        .handle_event(Event::WorkerTurnCompleted {
            lane_id: lane_id.clone(),
            binding_epoch: 1,
            run_id: RunId::new("run-001").unwrap(),
            turn_id: TurnId::new("turn-watch-001").unwrap(),
            report_envelope: report,
        })
        .unwrap();

    let adapter = Arc::new(SupervisorAdapter::new(
        Arc::new(Mutex::new(runtime)),
        lane_id.clone(),
    ));
    let socket = state_dir.join("ipc").join("lane-watch.sock");
    let adapter_for_ipc = adapter.clone();
    let _server = IpcServer::start(socket, move |request| match request {
        IpcRequest::Status { lane_id } => {
            match adapter_for_ipc.status(lane_id.as_deref().unwrap_or("lane-watch")) {
                Ok(value) => IpcResponse {
                    success: true,
                    payload: serde_json::to_value(value).unwrap(),
                    error: None,
                },
                Err(error) => IpcResponse {
                    success: false,
                    payload: serde_json::Value::Null,
                    error: Some(error),
                },
            }
        }
        IpcRequest::GetReport { lane_id } => match adapter_for_ipc.get_report(&lane_id) {
            Ok(value) => IpcResponse {
                success: true,
                payload: serde_json::to_value(value).unwrap(),
                error: None,
            },
            Err(error) => IpcResponse {
                success: false,
                payload: serde_json::Value::Null,
                error: Some(error),
            },
        },
        _ => IpcResponse {
            success: false,
            payload: serde_json::Value::Null,
            error: Some("unsupported test request".to_string()),
        },
    })
    .unwrap();

    let notification_file = state_dir.join("notifications.txt");
    let command = state_dir.join("notify.sh");
    fs::write(
        &command,
        format!(
            "#!/bin/sh\nprintf '%s\\n' \"$COSM_RELAY_TASK_ID\" >> '{}'\n",
            notification_file.display()
        ),
    )
    .unwrap();
    fs::set_permissions(&command, fs::Permissions::from_mode(0o700)).unwrap();

    let options = WatchOptions {
        interval: Duration::from_millis(1),
        timeout: Some(Duration::from_secs(1)),
        notify_command: Some(command.to_string_lossy().into_owned()),
        caller: None,
        conversation_id: None,
    };
    watch_lane(&state_dir, "lane-watch", "task-watch-001", options.clone()).unwrap();
    watch_lane(&state_dir, "lane-watch", "task-watch-001", options).unwrap();

    assert_eq!(
        fs::read_to_string(notification_file)
            .unwrap()
            .lines()
            .count(),
        1
    );
    let _ = fs::remove_dir_all(state_dir);
}
