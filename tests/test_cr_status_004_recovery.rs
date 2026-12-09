use std::env;
use std::fs;
use std::sync::{Arc, Mutex};
use cosm_relay::adapters::supervisor::{
    InterruptTaskRequest, NextExpectedAction, SubmitTaskRequest, SupervisorAdapter,
};
use cosm_relay::core::types::LaneId;
use cosm_relay::runtime::{LaneConfig, RelayRuntime};

#[test]
fn test_cr_status_004_accepted_cancel_and_dispatch() {
    let temp_dir = std::env::temp_dir().join(format!("tuff-cr004-test-{}", std::process::id()));
    let _ = fs::remove_dir_all(&temp_dir);
    fs::create_dir_all(&temp_dir).unwrap();

    let lane_id = LaneId::new("poc-fastpath-007").unwrap();
    let thread_id = "01a20de6-d7d3-71e2-af86-fff5791dd860".to_string();

    let mut runtime = RelayRuntime::new(&temp_dir);
    runtime
        .register_lane(LaneConfig {
            id: lane_id.clone(),
            repo_root: env::current_dir().unwrap(),
            binding_epoch: 1,
            worker_thread_id: Some(thread_id),
        })
        .unwrap();

    // Start initial run
    let run_id = cosm_relay::core::types::RunId::new("run-001").unwrap();
    runtime
        .handle_event(cosm_relay::core::reducer::Event::StartRun {
            lane_id: lane_id.clone(),
            binding_epoch: 1,
            run_id,
        })
        .unwrap();

    let runtime_arc = Arc::new(Mutex::new(runtime));
    let adapter = SupervisorAdapter::new(runtime_arc.clone(), lane_id.clone());

    // 1. Initially WaitTask, next_expected_action should be SUBMIT_NEXT_TASK
    let st0 = adapter.status("poc-fastpath-007").unwrap();
    assert_eq!(st0.phase, "WaitTask");
    assert_eq!(st0.next_expected_action, NextExpectedAction::SUBMIT_NEXT_TASK);

    // 2. Submit a task without driver running yet -> enters Accepted
    let sub_res = adapter
        .submit(SubmitTaskRequest {
            lane_id: "poc-fastpath-007".to_string(),
            task_id: "TASK-RECOVERY-001".to_string(),
            payload_json: r#"{"test":"data"}"#.to_string(),
            in_reply_to: None,
        })
        .unwrap();
    assert!(sub_res.accepted);

    // In Accepted, next_expected_action must be WAIT (not UNKNOWN!)
    let st1 = adapter.status("poc-fastpath-007").unwrap();
    assert_eq!(st1.phase, "Accepted");
    assert_eq!(st1.next_expected_action, NextExpectedAction::WAIT);

    // 3. Test interrupt on Accepted task
    let int_res = adapter
        .interrupt(InterruptTaskRequest {
            lane_id: "poc-fastpath-007".to_string(),
            reason: Some("Test cancellation in Accepted phase".to_string()),
        })
        .unwrap();
    assert!(int_res.interrupted);
    assert_eq!(int_res.new_phase, "WaitTask");

    let st2 = adapter.status("poc-fastpath-007").unwrap();
    assert_eq!(st2.phase, "WaitTask");
    assert_eq!(st2.active_task, None);
    assert_eq!(st2.next_expected_action, NextExpectedAction::SUBMIT_NEXT_TASK);

    // Clean up
    let _ = fs::remove_dir_all(&temp_dir);
}
