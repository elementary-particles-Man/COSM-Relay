use std::fs;
use std::sync::{Arc, Mutex};
use cosm_relay::adapters::supervisor::*;
use cosm_relay::core::envelope::{Envelope, MessageKind};
use cosm_relay::core::reducer::Event;
use cosm_relay::core::types::{LaneId, MessageId, RunId, TaskId, TurnId};
use cosm_relay::runtime::{LaneConfig, RelayRuntime};

#[test]
fn test_cr_status_002_multi_round_and_multi_lane() {
    let temp_dir = std::env::temp_dir().join(format!("tuff-cr-multi-{}", std::process::id()));
    let _ = fs::remove_dir_all(&temp_dir);
    fs::create_dir_all(&temp_dir).unwrap();

    let mut runtime = RelayRuntime::new(&temp_dir);

    // Setup 2 distinct lanes: primary (poc-fastpath-007) and secondary (poc-agy-001)
    let lane1 = LaneId::new("poc-fastpath-007").unwrap();
    let lane2 = LaneId::new("poc-agy-001").unwrap();

    runtime
        .register_lane(LaneConfig {
            id: lane1.clone(),
            repo_root: temp_dir.clone(),
            binding_epoch: 1,
            worker_thread_id: None,
        })
        .unwrap();

    runtime
        .register_lane(LaneConfig {
            id: lane2.clone(),
            repo_root: temp_dir.clone(),
            binding_epoch: 1,
            worker_thread_id: None,
        })
        .unwrap();

    let runtime_arc = Arc::new(Mutex::new(runtime));

    // Start run on both lanes
    {
        let mut rt = runtime_arc.lock().unwrap();
        rt.handle_event(Event::StartRun {
            lane_id: lane1.clone(),
            binding_epoch: 1,
            run_id: RunId::new("run-001").unwrap(),
        })
        .unwrap();

        rt.handle_event(Event::StartRun {
            lane_id: lane2.clone(),
            binding_epoch: 1,
            run_id: RunId::new("run-002").unwrap(),
        })
        .unwrap();
    }

    let adapter1 = SupervisorAdapter::new(runtime_arc.clone(), lane1.clone());
    let adapter2 = SupervisorAdapter::new(runtime_arc.clone(), lane2.clone());

    // Execute 3 full rounds on lane1 without human intervention, testing deterministic status progression
    for round in 1..=3 {
        let task_id_str = format!("TASK-ROUND-{:03}", round);
        let task_id = TaskId::new(&task_id_str).unwrap();

        // Check status: ready for next task
        let st = adapter1.status(lane1.as_str()).unwrap();
        assert_eq!(st.phase, "WaitTask");
        assert_eq!(st.worker_liveness.state, WorkerObservableState::WAITING);
        assert_eq!(
            st.next_expected_action,
            NextExpectedAction::SUBMIT_NEXT_TASK
        );

        // 1. Submit
        let sub_res = adapter1
            .submit(SubmitTaskRequest {
                lane_id: lane1.as_str().to_string(),
                task_id: task_id_str.clone(),
                payload_json: r#"{"action":"execute"}"#.to_string(),
                in_reply_to: None,
            })
            .unwrap();
        assert!(sub_res.accepted);

        // 2. Dispatch and Bind worker
        let turn_id = TurnId::new(format!("turn-{:03}", round)).unwrap();
        {
            let mut rt = runtime_arc.lock().unwrap();
            rt.handle_event(Event::DispatchIntentRecorded {
                lane_id: lane1.clone(),
                binding_epoch: 1,
                run_id: RunId::new("run-001").unwrap(),
                task_id: task_id.clone(),
            })
            .unwrap();
            rt.handle_event(Event::WorkerTurnBound {
                lane_id: lane1.clone(),
                binding_epoch: 1,
                run_id: RunId::new("run-001").unwrap(),
                task_id: task_id.clone(),
                turn_id: turn_id.clone(),
            })
            .unwrap();
        }

        // Status during Running: BRG must suppress wakeup and wait
        let st = adapter1.status(lane1.as_str()).unwrap();
        assert_eq!(st.phase, "Running");
        assert_eq!(st.worker_liveness.state, WorkerObservableState::RUNNING);
        assert_eq!(
            st.worker_liveness.current_task_id,
            Some(task_id_str.clone())
        );
        assert_eq!(st.next_expected_action, NextExpectedAction::WAIT);

        // 3. Worker completes turn and stores report
        let rep_id_str = format!("rep-round-{:03}", round);
        let rep_env = Envelope::new(
            lane1.clone(),
            1,
            RunId::new("run-001").unwrap(),
            MessageId::new(&rep_id_str).unwrap(),
            task_id.clone(),
            None,
            MessageKind::Report,
            r#"{"output":"done"}"#,
        );

        {
            let mut rt = runtime_arc.lock().unwrap();
            rt.handle_event(Event::WorkerTurnCompleted {
                lane_id: lane1.clone(),
                binding_epoch: 1,
                run_id: RunId::new("run-001").unwrap(),
                turn_id: turn_id.clone(),
                report_envelope: rep_env,
            })
            .unwrap();
        }

        // Status after completion: BRG must observe ReportReady and WAKE_SUPERVISOR
        let st = adapter1.status(lane1.as_str()).unwrap();
        assert_eq!(st.phase, "ReportReady");
        assert_eq!(st.worker_liveness.state, WorkerObservableState::COMPLETED);
        assert!(st.report_available);
        assert_eq!(st.report_id, Some(rep_id_str.clone()));
        assert_eq!(st.report_state, ReportObservableState::STORED);
        assert_eq!(st.next_expected_action, NextExpectedAction::WAKE_SUPERVISOR);

        // 4. Supervisor gets report and ACKs
        let rep_info = adapter1.get_report(lane1.as_str()).unwrap();
        assert_eq!(rep_info.report_id, Some(rep_id_str.clone()));

        let ack_res = adapter1
            .ack(AckReportRequest {
                lane_id: lane1.as_str().to_string(),
                report_id: rep_id_str,
            })
            .unwrap();
        assert!(ack_res.acked);

        // 5. Test duplicate submission prevention
        let dup_submit = adapter1
            .submit(SubmitTaskRequest {
                lane_id: lane1.as_str().to_string(),
                task_id: task_id_str.clone(),
                payload_json: r#"{"action":"duplicate"}"#.to_string(),
                in_reply_to: None,
            })
            .unwrap();
        assert!(
            !dup_submit.accepted,
            "Duplicate task submission must not be accepted"
        );
        assert!(
            dup_submit.error.is_some(),
            "Rejection error must be returned for duplicate task"
        );

        // Verify isolation: lane2 remained untouched in WaitTask throughout
        let st2 = adapter2.status(lane2.as_str()).unwrap();
        assert_eq!(st2.phase, "WaitTask");
        assert_eq!(st2.worker_liveness.state, WorkerObservableState::WAITING);
        assert_eq!(st2.active_task, None);
    }

    let _ = fs::remove_dir_all(&temp_dir);
}
