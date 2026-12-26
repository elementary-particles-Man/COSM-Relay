use crate::adapters::codex::CodexAppServerClient;
use crate::adapters::photon::{PhotonAdapterError, PhotonHttpWorker};
use crate::core::envelope::Envelope;
use crate::core::reducer::{Event, ReduceError, SideEffect};
use crate::core::state::LaneState;
use crate::core::types::{LaneId, MessageId, RunId, TaskId, TurnId};
use crate::FileJournal;
use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct LaneConfig {
    pub id: LaneId,
    pub repo_root: PathBuf,
    pub binding_epoch: u64,
    pub worker_thread_id: Option<String>,
}

pub struct RelayRuntime {
    state_dir: PathBuf,
    lanes: HashMap<LaneId, LaneConfig>,
    states: HashMap<LaneId, LaneState>,
    journals: HashMap<LaneId, FileJournal>,
}

impl RelayRuntime {
    /// Dispatches an accepted task through a non-Codex worker adapter.
    ///
    /// PHOTON does not expose a resumable Codex thread id. The Relay still
    /// records the same durable dispatch/bind events and uses a deterministic
    /// local turn id so recovery and reporting keep the existing contract.
    pub fn begin_photon_worker_turn(
        &mut self,
        lane_id: &LaneId,
    ) -> Result<(TurnId, String, Envelope, TaskId, u64, RunId), String> {
        let state = self.get_state(lane_id).ok_or("Lane not found")?.clone();
        let active_task = state.active_task.ok_or("No active task on lane")?;
        let task_env = state
            .active_task_envelope
            .ok_or("No active task envelope on lane")?;
        let run_id = state.run_id.ok_or("No active run")?;
        let epoch = state.binding_epoch;

        self.handle_event(Event::DispatchIntentRecorded {
            lane_id: lane_id.clone(),
            binding_epoch: epoch,
            run_id: run_id.clone(),
            task_id: active_task.clone(),
        })
        .map_err(|e| format!("{:?}", e))?;

        let material = format!("photon:{}:{}", run_id.as_str(), active_task.as_str());
        let digest = Envelope::compute_sha256(&material);
        let suffix = digest
            .iter()
            .take(16)
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        let turn_id_str = format!("photon-{suffix}");
        let turn_id = TurnId::new(&turn_id_str).map_err(|e| format!("Invalid turn ID: {e}"))?;

        self.handle_event(Event::WorkerTurnBound {
            lane_id: lane_id.clone(),
            binding_epoch: epoch,
            run_id: run_id.clone(),
            task_id: active_task.clone(),
            turn_id: turn_id.clone(),
        })
        .map_err(|e| format!("{:?}", e))?;

        Ok((turn_id, turn_id_str, task_env, active_task, epoch, run_id))
    }

    pub fn new(state_dir: impl AsRef<Path>) -> Self {
        Self {
            state_dir: state_dir.as_ref().to_path_buf(),
            lanes: HashMap::new(),
            states: HashMap::new(),
            journals: HashMap::new(),
        }
    }

    pub fn register_lane(&mut self, config: LaneConfig) -> io::Result<()> {
        // Enforce normalized paths and prevent duplicate lane registration
        if self.lanes.contains_key(&config.id) {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                format!("Lane {} is already registered", config.id.as_str()),
            ));
        }

        // Validate repo root exists
        if !config.repo_root.exists() {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("Repo root {:?} does not exist", config.repo_root),
            ));
        }

        let journal = FileJournal::open(&self.state_dir, config.id.clone(), config.binding_epoch)?;
        let replayed_state = journal.replay_state()?;
        self.states.insert(config.id.clone(), replayed_state);
        self.journals.insert(config.id.clone(), journal);
        self.lanes.insert(config.id.clone(), config);
        Ok(())
    }

    pub fn get_state(&self, lane_id: &LaneId) -> Option<&LaneState> {
        self.states.get(lane_id)
    }

    pub fn all_states(&self) -> &HashMap<LaneId, LaneState> {
        &self.states
    }

    pub fn lane_config(&self, lane_id: &LaneId) -> Option<&LaneConfig> {
        self.lanes.get(lane_id)
    }

    pub fn handle_event(
        &mut self,
        event: Event,
    ) -> Result<(LaneState, Vec<SideEffect>), ReduceError> {
        let lane_id = match &event {
            Event::StartRun { lane_id, .. } => lane_id.clone(),
            Event::TaskReceived(env) => env.lane_id.clone(),
            Event::DispatchIntentRecorded { lane_id, .. } => lane_id.clone(),
            Event::WorkerTurnBound { lane_id, .. } => lane_id.clone(),
            Event::DispatchUncertain { lane_id, .. } => lane_id.clone(),
            Event::WorkerTurnCompleted { lane_id, .. } => lane_id.clone(),
            Event::WorkerTurnFailed { lane_id, .. } => lane_id.clone(),
            Event::WorkerOutcomeUncertain { lane_id, .. } => lane_id.clone(),
            Event::SupervisorAckReceived { lane_id, .. } => lane_id.clone(),
            Event::DecisionResponseAccepted { lane_id, .. } => lane_id.clone(),
            Event::PauseRequested { lane_id } => lane_id.clone(),
            Event::ResumeRequested { lane_id } => lane_id.clone(),
            Event::StopRequested { lane_id } => lane_id.clone(),
            Event::Reconciled { lane_id, .. } => lane_id.clone(),
            Event::ServerRequestObserved { lane_id, .. } => lane_id.clone(),
            Event::ApprovalDecisionRecorded { lane_id, .. } => lane_id.clone(),
            Event::ApprovalResponseIntent { lane_id, .. } => lane_id.clone(),
            Event::ApprovalResponseSent { lane_id, .. } => lane_id.clone(),
            Event::ServerRequestResolved { lane_id, .. } => lane_id.clone(),
        };

        let current_state = self.states.get(&lane_id).ok_or(ReduceError::LaneMismatch)?;

        let (new_state, effects) = crate::core::reducer::reduce(current_state, event)?;

        // Persist events before executing external effects
        if let Some(journal) = self.journals.get_mut(&lane_id) {
            for effect in &effects {
                if let SideEffect::PersistEvent(durable) = effect {
                    journal
                        .append(durable)
                        .map_err(|_| ReduceError::InvalidPhaseTransition {
                            current: new_state.phase,
                            attempted: "StorageFailure",
                        })?;
                }
            }
        }

        self.states.insert(lane_id, new_state.clone());
        Ok((new_state, effects))
    }

    /// Sets or updates the in-memory WorkerLiveness status for a lane.
    pub fn update_worker_liveness(
        &mut self,
        lane_id: &LaneId,
        liveness: crate::core::state::WorkerLiveness,
    ) {
        if let Some(state) = self.states.get_mut(lane_id) {
            state.worker_liveness = Some(liveness);
        }
    }
}

/// Inspects raw worker report text for explicit decision marker per TR-DD-001 §3.3.
/// Does not guess based on loose substrings. Looks for explicit JSON field `"status": "DECISION_REQUIRED"`
/// or exact uppercase token `DECISION_REQUIRED` at word boundaries/marker headers.
pub fn is_explicit_decision_required(report_text: &str) -> bool {
    // 1. Check if structured JSON with status == "DECISION_REQUIRED"
    if let Ok(v) = serde_json::from_str::<serde_json::Value>(report_text) {
        if let Some(st) = v.get("status").and_then(|s| s.as_str()) {
            if st == "DECISION_REQUIRED" {
                return true;
            }
        }
    }
    // 2. Check for explicit marker tokens (e.g. [DECISION_REQUIRED] or DECISION_REQUIRED: / ^DECISION_REQUIRED$)
    for line in report_text.lines() {
        let trimmed = line.trim();
        if trimmed == "DECISION_REQUIRED"
            || trimmed.starts_with("DECISION_REQUIRED:")
            || trimmed.starts_with("[DECISION_REQUIRED]")
            || trimmed.starts_with("## DECISION_REQUIRED")
        {
            return true;
        }
    }
    false
}

fn spawn_ready_codex(
    codex_bin_path: &str,
    worker_thread_id: Option<&str>,
) -> Result<CodexAppServerClient, crate::adapters::codex::CodexAdapterError> {
    let mut client = CodexAppServerClient::spawn(codex_bin_path)?;
    client.initialize()?;
    if let Some(thread_id) = worker_thread_id {
        client.thread_resume(thread_id)?;
    }
    Ok(client)
}

impl RelayRuntime {
    /// Dispatches active accepted task up to turn_start without holding runtime lock across turn completion wait.
    pub fn begin_worker_turn(
        &mut self,
        lane_id: &LaneId,
        codex_client: &mut CodexAppServerClient,
    ) -> Result<(TurnId, String, Envelope, TaskId, u64, RunId), String> {
        let state = self.get_state(lane_id).ok_or("Lane not found")?.clone();
        let active_task = state.active_task.ok_or("No active task on lane")?;
        let task_env = state
            .active_task_envelope
            .ok_or("No active task envelope on lane")?;
        let run_id = state.run_id.ok_or("No active run")?;
        let epoch = state.binding_epoch;

        // 1. Verify worker thread binding before recording dispatch intent
        let thread_id = match self
            .lane_config(lane_id)
            .and_then(|cfg| cfg.worker_thread_id.clone())
        {
            Some(tid) => tid,
            None => {
                let reason =
                    "No registered worker_thread_id for lane; cannot dispatch task".to_string();
                let _ = self.handle_event(Event::DispatchUncertain {
                    lane_id: lane_id.clone(),
                    binding_epoch: epoch,
                    run_id: run_id.clone(),
                    task_id: active_task,
                    reason: reason.clone(),
                });
                return Err(reason);
            }
        };

        // 2. Record dispatch intent
        self.handle_event(Event::DispatchIntentRecorded {
            lane_id: lane_id.clone(),
            binding_epoch: epoch,
            run_id: run_id.clone(),
            task_id: active_task.clone(),
        })
        .map_err(|e| format!("{:?}", e))?;

        // 3. Start turn on Codex
        let turn_id_str = match codex_client.turn_start(&thread_id, &task_env.payload_utf8) {
            Ok(tid) => tid,
            Err(e) => {
                let _ = self.handle_event(Event::DispatchUncertain {
                    lane_id: lane_id.clone(),
                    binding_epoch: epoch,
                    run_id: run_id.clone(),
                    task_id: active_task,
                    reason: format!("Failed to start turn on worker: {:?}", e),
                });
                return Err(format!("Codex turn_start error: {:?}", e));
            }
        };

        let turn_id = crate::core::types::TurnId::new(&turn_id_str)
            .map_err(|e| format!("Invalid turn ID from worker: {:?}", e))?;

        // 4. Bind worker turn in runtime
        self.handle_event(Event::WorkerTurnBound {
            lane_id: lane_id.clone(),
            binding_epoch: epoch,
            run_id: run_id.clone(),
            task_id: active_task.clone(),
            turn_id: turn_id.clone(),
        })
        .map_err(|e| format!("{:?}", e))?;

        Ok((turn_id, turn_id_str, task_env, active_task, epoch, run_id))
    }

    /// Complete worker turn after external RPC finished
    #[allow(clippy::too_many_arguments)]
    pub fn complete_worker_turn(
        &mut self,
        lane_id: &LaneId,
        turn_id: TurnId,
        turn_id_str: &str,
        task_env: &Envelope,
        active_task: TaskId,
        epoch: u64,
        run_id: RunId,
        report_text: &str,
    ) -> Result<(), String> {
        let report_msg_id = format!("rep-{}", turn_id_str);
        let is_decision = is_explicit_decision_required(report_text);
        let kind = if is_decision {
            crate::core::envelope::MessageKind::DecisionRequired
        } else {
            crate::core::envelope::MessageKind::Report
        };

        let rep_env = Envelope::new(
            lane_id.clone(),
            epoch,
            run_id.clone(),
            MessageId::new(&report_msg_id).map_err(|e| format!("{:?}", e))?,
            active_task,
            Some(task_env.message_id.clone()),
            kind,
            report_text,
        );

        self.handle_event(Event::WorkerTurnCompleted {
            lane_id: lane_id.clone(),
            binding_epoch: epoch,
            run_id,
            turn_id,
            report_envelope: rep_env,
        })
        .map_err(|e| format!("{:?}", e))?;

        Ok(())
    }

    /// Record worker turn uncertain outcome
    pub fn record_worker_uncertain(
        &mut self,
        lane_id: &LaneId,
        turn_id: TurnId,
        epoch: u64,
        run_id: RunId,
        reason: String,
    ) -> Result<(), String> {
        self.handle_event(Event::WorkerOutcomeUncertain {
            lane_id: lane_id.clone(),
            binding_epoch: epoch,
            run_id,
            turn_id,
            reason,
        })
        .map_err(|e| format!("{:?}", e))?;
        Ok(())
    }

    /// Record worker turn failed outcome
    #[allow(clippy::too_many_arguments)]
    pub fn record_worker_failed(
        &mut self,
        lane_id: &LaneId,
        turn_id: TurnId,
        turn_id_str: &str,
        task_env: &Envelope,
        active_task: TaskId,
        epoch: u64,
        run_id: RunId,
        err_msg: &str,
    ) -> Result<(), String> {
        let rep_env = Envelope::new(
            lane_id.clone(),
            epoch,
            run_id.clone(),
            MessageId::new(format!("rep-fail-{}", turn_id_str)).map_err(|e| format!("{:?}", e))?,
            active_task,
            Some(task_env.message_id.clone()),
            crate::core::envelope::MessageKind::Report,
            err_msg,
        );

        self.handle_event(Event::WorkerTurnFailed {
            lane_id: lane_id.clone(),
            binding_epoch: epoch,
            run_id,
            turn_id,
            failure_report_envelope: rep_env,
        })
        .map_err(|e| format!("{:?}", e))?;

        Ok(())
    }

    /// Process active dispatch side effect by invoking codex client turn using registered worker binding
    pub fn execute_dispatch_to_worker(
        &mut self,
        lane_id: &LaneId,
        codex_client: &mut CodexAppServerClient,
    ) -> Result<String, String> {
        let (turn_id, turn_id_str, task_env, active_task, epoch, run_id) =
            self.begin_worker_turn(lane_id, codex_client)?;

        // 4. Wait for turn completion
        let result = match codex_client.wait_turn_completion(&turn_id_str) {
            Ok(res) => res,
            Err(e) => {
                let _ = self.record_worker_uncertain(
                    lane_id,
                    turn_id,
                    epoch,
                    run_id,
                    format!("Worker turn completion uncertain: {:?}", e),
                );
                return Err(format!("Codex wait_turn_completion error: {:?}", e));
            }
        };

        self.complete_worker_turn(
            lane_id,
            turn_id,
            &turn_id_str,
            &task_env,
            active_task,
            epoch,
            run_id,
            &result.report_text,
        )?;

        Ok(result.report_text)
    }
}

/// Continuous Background Worker Driver for a registered Lane
pub struct LaneDriver {
    running: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

/// PHOTON-backed continuous worker driver. This is deliberately an adapter
/// boundary: inference stays in the existing PHOTON runtime, while Relay owns
/// task state, liveness, recovery, and report persistence.
pub struct PhotonLaneDriver {
    running: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl PhotonLaneDriver {
    pub fn spawn(runtime_arc: Arc<Mutex<RelayRuntime>>, lane_id: LaneId) -> std::io::Result<Self> {
        let mut worker = PhotonHttpWorker::spawn_from_env().map_err(photon_io_error)?;
        let running = Arc::new(AtomicBool::new(true));
        let running_clone = running.clone();

        let handle = thread::spawn(move || {
            let mut restart_attempts = 0u8;
            let mut next_restart_at = Instant::now();

            while running_clone.load(Ordering::Relaxed) {
                let phase = {
                    let rt = runtime_arc.lock().unwrap();
                    rt.get_state(&lane_id)
                        .map(|state| state.phase)
                        .unwrap_or(crate::core::state::Phase::Stopped)
                };

                if phase == crate::core::state::Phase::Stopped {
                    break;
                }

                if !worker.is_alive() && Instant::now() >= next_restart_at && restart_attempts < 3 {
                    match worker.start() {
                        Ok(()) => {
                            restart_attempts = 0;
                            next_restart_at = Instant::now();
                        }
                        Err(error) => {
                            restart_attempts = restart_attempts.saturating_add(1);
                            let backoff_seconds = 1u64 << restart_attempts.min(3);
                            next_restart_at = Instant::now() + Duration::from_secs(backoff_seconds);
                            eprintln!(
                                "PHOTON worker start/restart failed for lane {} (attempt {}/3): {}",
                                lane_id.as_str(),
                                restart_attempts,
                                error
                            );
                        }
                    }
                }

                let dispatch_setup = {
                    let mut rt = runtime_arc.lock().unwrap();
                    let should_dispatch = rt
                        .get_state(&lane_id)
                        .map(|state| {
                            state.phase == crate::core::state::Phase::Accepted
                                && !state.pause_requested
                        })
                        .unwrap_or(false);
                    if should_dispatch && worker.is_alive() {
                        match rt.begin_photon_worker_turn(&lane_id) {
                            Ok(setup) => Some(setup),
                            Err(error) => {
                                eprintln!(
                                    "Failed to dispatch PHOTON task for lane {}: {}",
                                    lane_id.as_str(),
                                    error
                                );
                                None
                            }
                        }
                    } else {
                        None
                    }
                };

                if let Some((turn_id, turn_id_str, task_env, active_task, epoch, run_id)) =
                    dispatch_setup
                {
                    let result = worker.complete(&task_env.payload_utf8);
                    let mut rt = runtime_arc.lock().unwrap();
                    match result {
                        Ok(report_text) => {
                            let _ = rt.complete_worker_turn(
                                &lane_id,
                                turn_id,
                                &turn_id_str,
                                &task_env,
                                active_task,
                                epoch,
                                run_id,
                                &report_text,
                            );
                        }
                        Err(PhotonAdapterError::Http { status, message }) => {
                            let _ = rt.record_worker_failed(
                                &lane_id,
                                turn_id,
                                &turn_id_str,
                                &task_env,
                                active_task,
                                epoch,
                                run_id,
                                &format!(
                                    "{{\"status\":\"failed\",\"backend\":\"photon\",\"http_status\":{},\"error\":{:?}}}",
                                    status, message
                                ),
                            );
                        }
                        Err(error) => {
                            let _ = rt.record_worker_uncertain(
                                &lane_id,
                                turn_id,
                                epoch,
                                run_id,
                                format!(
                                    "PHOTON worker outcome uncertain; reconciliation required: {}",
                                    error
                                ),
                            );
                        }
                    }
                } else {
                    let is_alive = worker.is_alive();
                    let now_ms = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map(|duration| duration.as_millis() as i64)
                        .unwrap_or(0);
                    let mut rt = runtime_arc.lock().unwrap();
                    let (substate, active_task, worker_turn) = rt
                        .get_state(&lane_id)
                        .map(|state| {
                            (
                                state.execution_substate.clone(),
                                state.active_task.clone(),
                                state.worker_turn.clone(),
                            )
                        })
                        .unwrap_or((crate::core::state::ExecutionSubstate::Executing, None, None));
                    rt.update_worker_liveness(
                        &lane_id,
                        crate::core::state::WorkerLiveness {
                            app_server_alive: is_alive,
                            worker_pid: worker.child_pid(),
                            app_server_connection_generation: worker.generation(),
                            execution_substate: substate,
                            active_task_id: active_task,
                            active_turn_id: worker_turn,
                            turn_started_at_ms: None,
                            last_event_type: Some("photon_heartbeat".to_string()),
                            last_event_at_ms: Some(now_ms),
                            last_progress_at_ms: Some(now_ms),
                            pending_approval_count: 0,
                            awaiting_since_ms: None,
                            awaiting_duration_sec: None,
                            model_requested: Some(worker.model_id().to_string()),
                            model_observed: Some(worker.model_id().to_string()),
                            reasoning_effort_requested: None,
                            reasoning_effort_observed: None,
                            service_tier_requested: None,
                            service_tier_observed: None,
                            blocked_reason: if is_alive {
                                None
                            } else if restart_attempts >= 3 {
                                Some("PHOTON worker restart attempts exhausted; reconcile or restart dispatcher".to_string())
                            } else {
                                Some("PHOTON worker is not alive; dispatcher is restarting".to_string())
                            },
                        },
                    );
                    thread::sleep(Duration::from_millis(200));
                }
            }
        });

        Ok(Self {
            running,
            handle: Some(handle),
        })
    }

    pub fn stop(&mut self) {
        self.running.store(false, Ordering::Relaxed);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

impl Drop for PhotonLaneDriver {
    fn drop(&mut self) {
        self.stop();
    }
}

pub enum WorkerDriver {
    Codex(LaneDriver),
    Photon(PhotonLaneDriver),
}

/// Resolve the worker boundary without selecting an inference backend.
///
/// The Relay is deterministic infrastructure. A worker is an external
/// execution endpoint and must be selected by an explicit deployment setting;
/// an unset setting must never silently choose an AI runtime.
pub fn explicit_worker_adapter(value: Option<String>) -> Result<String, &'static str> {
    match value {
        Some(adapter) if !adapter.trim().is_empty() => Ok(adapter),
        _ => Err("COSM_RELAY_WORKER_ADAPTER must be explicitly configured"),
    }
}

impl WorkerDriver {
    pub fn spawn(
        runtime_arc: Arc<Mutex<RelayRuntime>>,
        lane_id: LaneId,
        codex_bin_path: String,
        adapter: &str,
    ) -> std::io::Result<Self> {
        match adapter {
            "photon" | "photon_http" => {
                PhotonLaneDriver::spawn(runtime_arc, lane_id).map(Self::Photon)
            }
            "codex" | "codex_app_server" => {
                LaneDriver::spawn(runtime_arc, lane_id, codex_bin_path).map(Self::Codex)
            }
            other => Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("unknown worker adapter: {other}"),
            )),
        }
    }
}

fn photon_io_error(error: PhotonAdapterError) -> std::io::Error {
    std::io::Error::other(format!("PHOTON worker: {error}"))
}

impl LaneDriver {
    pub fn spawn(
        runtime_arc: Arc<Mutex<RelayRuntime>>,
        lane_id: LaneId,
        codex_bin_path: String,
    ) -> std::io::Result<Self> {
        let running = Arc::new(AtomicBool::new(true));
        let running_clone = running.clone();

        // Check if thread_id is configured
        let target_thread_id = {
            let rt = runtime_arc
                .lock()
                .map_err(|e| std::io::Error::other(e.to_string()))?;
            rt.lane_config(&lane_id)
                .and_then(|cfg| cfg.worker_thread_id.clone())
        };

        // Synchronously verify codex client spawn, initialization and thread_resume before returning READY.
        // The background loop below can replace this process after an abnormal exit.
        let codex_client = spawn_ready_codex(&codex_bin_path, target_thread_id.as_deref())
            .map_err(|e| {
                std::io::Error::new(
                    std::io::ErrorKind::NotFound,
                    format!("Failed to spawn codex client: {:?}", e),
                )
            })?;

        let handle = thread::spawn(move || {
            let mut codex_client = Some(codex_client);
            let mut connection_generation = 1u64;
            let mut restart_attempts = 0u8;
            let mut next_restart_at = Instant::now();
            while running_clone.load(Ordering::Relaxed) {
                let phase = {
                    let rt = runtime_arc.lock().unwrap();
                    rt.get_state(&lane_id)
                        .map(|st| st.phase)
                        .unwrap_or(crate::core::state::Phase::Stopped)
                };

                // A dead app-server must not be treated as a healthy worker.
                // Reconnect is safe for an idle/accepted task; an already
                // dispatched task remains subject to the existing reconcile
                // path and is never blindly replayed.
                if codex_client
                    .as_mut()
                    .map(|client| !client.is_alive())
                    .unwrap_or(true)
                    && phase != crate::core::state::Phase::Stopped
                    && Instant::now() >= next_restart_at
                    && restart_attempts < 3
                {
                    codex_client.take();
                    match spawn_ready_codex(&codex_bin_path, target_thread_id.as_deref()) {
                        Ok(client) => {
                            codex_client = Some(client);
                            connection_generation = connection_generation.saturating_add(1);
                            restart_attempts = 0;
                            next_restart_at = Instant::now();
                        }
                        Err(error) => {
                            restart_attempts = restart_attempts.saturating_add(1);
                            let backoff_seconds = 1u64 << restart_attempts.min(3);
                            next_restart_at = Instant::now() + Duration::from_secs(backoff_seconds);
                            eprintln!(
                                "Worker start/reconnect failed for lane {} (attempt {}/3): {:?}",
                                lane_id.as_str(),
                                restart_attempts,
                                error
                            );
                        }
                    }
                }

                let dispatch_setup = {
                    let mut rt = runtime_arc.lock().unwrap();
                    let should_dispatch = if let Some(st) = rt.get_state(&lane_id) {
                        st.phase == crate::core::state::Phase::Accepted && !st.pause_requested
                    } else {
                        false
                    };

                    if should_dispatch {
                        if let Some(client) = codex_client.as_mut() {
                            match rt.begin_worker_turn(&lane_id, client) {
                                Ok(setup) => Some(setup),
                                Err(e) => {
                                    eprintln!(
                                        "Failed to dispatch task for lane {}: {}",
                                        lane_id.as_str(),
                                        e
                                    );
                                    None
                                }
                            }
                        } else {
                            None
                        }
                    } else {
                        None
                    }
                };

                if let Some((turn_id, turn_id_str, task_env, active_task, epoch, run_id)) =
                    dispatch_setup
                {
                    // Wait for turn completion WITHOUT holding runtime_arc lock!
                    let result = codex_client
                        .as_mut()
                        .ok_or(crate::adapters::codex::CodexAdapterError::ProcessTerminated)
                        .and_then(|client| client.wait_turn_completion(&turn_id_str));

                    let mut rt = runtime_arc.lock().unwrap();
                    match result {
                        Ok(res) => {
                            let _ = rt.complete_worker_turn(
                                &lane_id,
                                turn_id,
                                &turn_id_str,
                                &task_env,
                                active_task,
                                epoch,
                                run_id,
                                &res.report_text,
                            );
                        }
                        Err(crate::adapters::codex::CodexAdapterError::TurnInterrupted {
                            ..
                        }) => {
                            let _ = rt.record_worker_failed(
                                &lane_id,
                                turn_id,
                                &turn_id_str,
                                &task_env,
                                active_task,
                                epoch,
                                run_id,
                                "{\"status\":\"interrupted\"}",
                            );
                        }
                        Err(crate::adapters::codex::CodexAdapterError::TurnFailed {
                            message,
                            ..
                        }) => {
                            let _ = rt.record_worker_failed(
                                &lane_id,
                                turn_id,
                                &turn_id_str,
                                &task_env,
                                active_task,
                                epoch,
                                run_id,
                                &format!("{{\"status\":\"failed\",\"error\":{:?}}}", message),
                            );
                        }
                        Err(e) => {
                            let _ = rt.record_worker_uncertain(
                                &lane_id,
                                turn_id,
                                epoch,
                                run_id,
                                format!("Worker turn completion uncertain: {:?}", e),
                            );
                        }
                    }
                } else {
                    // Update worker liveness with measured app_server status
                    let is_alive = codex_client
                        .as_mut()
                        .map(|client| client.is_alive())
                        .unwrap_or(false);
                    let now_ms = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map(|d| d.as_millis() as i64)
                        .unwrap_or(0);
                    {
                        let mut rt = runtime_arc.lock().unwrap();
                        let (_epoch, substate, active_task, worker_turn) =
                            if let Some(st) = rt.get_state(&lane_id) {
                                (
                                    st.binding_epoch,
                                    st.execution_substate.clone(),
                                    st.active_task.clone(),
                                    st.worker_turn.clone(),
                                )
                            } else {
                                (
                                    1,
                                    crate::core::state::ExecutionSubstate::Executing,
                                    None,
                                    None,
                                )
                            };

                        rt.update_worker_liveness(
                            &lane_id,
                            crate::core::state::WorkerLiveness {
                                app_server_alive: is_alive,
                                worker_pid: codex_client.as_ref().map(|client| client.child_pid()),
                                app_server_connection_generation: connection_generation,
                                execution_substate: substate,
                                active_task_id: active_task,
                                active_turn_id: worker_turn,
                                turn_started_at_ms: None,
                                last_event_type: Some("heartbeat".to_string()),
                                last_event_at_ms: Some(now_ms),
                                last_progress_at_ms: Some(now_ms),
                                pending_approval_count: 0,
                                awaiting_since_ms: None,
                                awaiting_duration_sec: None,
                                model_requested: None,
                                model_observed: None,
                                reasoning_effort_requested: None,
                                reasoning_effort_observed: None,
                                service_tier_requested: None,
                                service_tier_observed: None,
                                blocked_reason: if is_alive {
                                    None
                                } else if restart_attempts >= 3 {
                                    Some("Worker start/reconnect attempts exhausted; reconcile or restart dispatcher".to_string())
                                } else {
                                    Some("Worker process is not alive; dispatcher is reconnecting".to_string())
                                },
                            },
                        );
                    }
                    thread::sleep(Duration::from_millis(200));
                }
            }
        });

        Ok(Self {
            running,
            handle: Some(handle),
        })
    }

    pub fn stop(&mut self) {
        self.running.store(false, Ordering::Relaxed);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

impl Drop for LaneDriver {
    fn drop(&mut self) {
        self.stop();
    }
}

#[cfg(test)]
mod worker_adapter_tests {
    use super::explicit_worker_adapter;

    #[test]
    fn worker_adapter_requires_explicit_configuration() {
        assert!(explicit_worker_adapter(None).is_err());
        assert!(explicit_worker_adapter(Some("".to_string())).is_err());
        assert!(explicit_worker_adapter(Some("   ".to_string())).is_err());
    }

    #[test]
    fn worker_adapter_preserves_explicit_external_endpoint() {
        assert_eq!(
            explicit_worker_adapter(Some("photon_http".to_string())).unwrap(),
            "photon_http"
        );
        assert_eq!(
            explicit_worker_adapter(Some("codex_app_server".to_string())).unwrap(),
            "codex_app_server"
        );
    }
}
