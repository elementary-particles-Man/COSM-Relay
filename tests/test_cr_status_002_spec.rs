use std::fs;
use std::sync::{Arc, Mutex};
use cosm_relay::adapters::supervisor::*;
use cosm_relay::core::envelope::{Envelope, MessageKind};
use cosm_relay::core::reducer::Event;
use cosm_relay::core::state::ExecutionSubstate;
use cosm_relay::core::types::{LaneId, MessageId, RunId, TaskId, TurnId};
use cosm_relay::runtime::{LaneConfig, RelayRuntime};

#[test]
fn test_cr_status_002_schema_and_worker_liveness_derivation() {
    let temp_dir = std::env::temp_dir().join(format!("tuff-cr-status-002-{}", std::process::id()));
    let _ = fs::remove_dir_all(&temp_dir);
    fs::create_dir_all(&temp_dir).unwrap();

    let lane_id = LaneId::new("poc-fastpath-007").unwrap();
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

    // 1. Start run
    {
        let mut rt = runtime_arc.lock().unwrap();
        let run_id = RunId::new("run-001").unwrap();
        rt.handle_event(Event::StartRun {
            lane_id: lane_id.clone(),
            binding_epoch: epoch,
            run_id,
        })
        .unwrap();
    }

    let adapter = SupervisorAdapter::new(runtime_arc.clone(), lane_id.clone());

    // 2. Initial state: WaitTask -> WorkerObservableState::WAITING, NextExpectedAction::SUBMIT_NEXT_TASK
    let st = adapter.status(lane_id.as_str()).unwrap();
    assert_eq!(st.schema_version, 2);
    assert_eq!(st.lane_id, "poc-fastpath-007");
    assert_eq!(st.phase, "WaitTask");
    assert_eq!(st.worker_liveness.state, WorkerObservableState::WAITING);
    assert_eq!(st.report_state, ReportObservableState::NOT_GENERATED);
    assert!(!st.report_available);
    assert_eq!(st.report_id, None);
    assert_eq!(
        st.next_expected_action,
        NextExpectedAction::SUBMIT_NEXT_TASK
    );
    assert_eq!(st.execution_substate, ExecutionSubstate::Executing);

    // 3. Task Received -> DispatchIntentRecorded -> WorkerTurnBound -> Phase::Running
    let task_id = TaskId::new("TASK-001").unwrap();
    let msg_id = MessageId::new("msg-001").unwrap();
    let run_id = RunId::new("run-001").unwrap();
    let turn_id = TurnId::new("turn-001").unwrap();

    let env = Envelope::new(
        lane_id.clone(),
        epoch,
        run_id.clone(),
        msg_id.clone(),
        task_id.clone(),
        None,
        MessageKind::Task,
        r#"{"action":"test"}"#,
    );

    {
        let mut rt = runtime_arc.lock().unwrap();
        rt.handle_event(Event::TaskReceived(env)).unwrap();
        rt.handle_event(Event::DispatchIntentRecorded {
            lane_id: lane_id.clone(),
            binding_epoch: epoch,
            run_id: run_id.clone(),
            task_id: task_id.clone(),
        })
        .unwrap();
        rt.handle_event(Event::WorkerTurnBound {
            lane_id: lane_id.clone(),
            binding_epoch: epoch,
            run_id: run_id.clone(),
            task_id: task_id.clone(),
            turn_id: turn_id.clone(),
        })
        .unwrap();
    }

    // Now in Running phase: WorkerObservableState::RUNNING, NextExpectedAction::WAIT
    let st = adapter.status(lane_id.as_str()).unwrap();
    assert_eq!(st.phase, "Running");
    assert_eq!(st.worker_liveness.state, WorkerObservableState::RUNNING);
    assert_eq!(
        st.worker_liveness.current_task_id,
        Some("TASK-001".to_string())
    );
    assert_eq!(
        st.worker_liveness.active_turn_id,
        Some("turn-001".to_string())
    );
    assert_eq!(st.report_state, ReportObservableState::GENERATING);
    assert!(!st.report_available);
    assert_eq!(st.next_expected_action, NextExpectedAction::WAIT);

    // 4. Approval Required transition
    {
        let mut rt = runtime_arc.lock().unwrap();
        rt.handle_event(Event::ServerRequestObserved {
            lane_id: lane_id.clone(),
            binding_epoch: epoch,
            app_server_connection_generation: 1,
            task_id: task_id.clone(),
            turn_id: turn_id.clone(),
            request_id: serde_json::json!(42),
            method: "item/fileChange/requestApproval".to_string(),
            params: serde_json::json!({"file": "test.txt"}),
        })
        .unwrap();
    }

    let st = adapter.status(lane_id.as_str()).unwrap();
    assert_eq!(
        st.worker_liveness.state,
        WorkerObservableState::APPROVAL_REQUIRED
    );
    assert_eq!(st.worker_liveness.pending_approval_count, 1);
    assert_eq!(st.next_expected_action, NextExpectedAction::HUMAN_APPROVAL);
    match st.execution_substate {
        ExecutionSubstate::AwaitingApproval {
            request_id, method, ..
        } => {
            assert_eq!(request_id, serde_json::json!(42));
            assert_eq!(method, "item/fileChange/requestApproval");
        }
        _ => panic!("Expected ExecutionSubstate::AwaitingApproval"),
    }

    // 5. WorkerTurnCompleted -> ReportReady phase
    let rep_msg_id = MessageId::new("rep-001").unwrap();
    let rep_env = Envelope::new(
        lane_id.clone(),
        epoch,
        run_id.clone(),
        rep_msg_id.clone(),
        task_id.clone(),
        Some(msg_id.clone()),
        MessageKind::Report,
        r#"{"result":"success"}"#,
    );

    {
        let mut rt = runtime_arc.lock().unwrap();
        rt.handle_event(Event::WorkerTurnCompleted {
            lane_id: lane_id.clone(),
            binding_epoch: epoch,
            run_id: run_id.clone(),
            turn_id: turn_id.clone(),
            report_envelope: rep_env,
        })
        .unwrap();
    }

    // Now ReportReady: WorkerObservableState::COMPLETED, report_state::STORED, next::WAKE_SUPERVISOR
    let st = adapter.status(lane_id.as_str()).unwrap();
    assert_eq!(st.phase, "ReportReady");
    assert_eq!(st.worker_liveness.state, WorkerObservableState::COMPLETED);
    assert!(st.report_available);
    assert_eq!(st.report_id, Some("rep-001".to_string()));
    assert_eq!(st.report_state, ReportObservableState::STORED);
    assert_eq!(st.next_expected_action, NextExpectedAction::WAKE_SUPERVISOR);

    // 6. Supervisor ACK via adapter -> Phase::WaitTask
    let ack_resp = adapter
        .ack(AckReportRequest {
            lane_id: lane_id.as_str().to_string(),
            report_id: "rep-001".to_string(),
        })
        .unwrap();
    assert!(ack_resp.acked);

    let st = adapter.status(lane_id.as_str()).unwrap();
    assert_eq!(st.phase, "WaitTask");
    assert_eq!(st.worker_liveness.state, WorkerObservableState::WAITING);
    assert!(!st.report_available);
    assert_eq!(st.report_state, ReportObservableState::ACKED);
    assert_eq!(
        st.next_expected_action,
        NextExpectedAction::SUBMIT_NEXT_TASK
    );

    // 7. Test JSON roundtrip and backwards compatibility
    let json_val = serde_json::to_value(&st).unwrap();
    assert_eq!(json_val["schema_version"], 2);
    assert_eq!(json_val["lane_id"], "poc-fastpath-007");
    assert_eq!(json_val["phase"], "WaitTask");
    assert_eq!(json_val["binding_epoch"], 1);
    assert_eq!(json_val["next_expected_action"], "SUBMIT_NEXT_TASK");
    assert_eq!(json_val["report_state"], "ACKED");
    assert_eq!(json_val["worker_liveness"]["state"], "WAITING");

    let _ = fs::remove_dir_all(&temp_dir);
}
