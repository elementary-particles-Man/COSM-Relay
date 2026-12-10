use crate::adapters::supervisor::{GetReportResponse, LaneStatusDto};
use crate::core::envelope::Envelope;
use crate::core::types::{LaneId, TaskId};
use crate::ipc::{IpcClient, IpcRequest, IpcResponse};
use serde::{Deserialize, Serialize};
use std::env;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub const MCP_CALL_LOG_FILE: &str = "mcp-calls.jsonl";
pub const COMPLETION_NOTIFICATION_MESSAGE: &str =
    "MCPで投入した作業が完了したようなので、確認してください";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct McpCallRecord {
    pub schema_version: u8,
    pub recorded_at_ms: i64,
    pub lane_id: String,
    pub task_id: String,
    pub caller: Option<String>,
    pub conversation_id: Option<String>,
}

impl McpCallRecord {
    pub fn new(
        lane_id: &str,
        task_id: &str,
        caller: Option<String>,
        conversation_id: Option<String>,
    ) -> io::Result<Self> {
        LaneId::new(lane_id).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
        TaskId::new(task_id).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
        validate_label("caller", caller.as_deref())?;
        validate_label("conversation_id", conversation_id.as_deref())?;

        Ok(Self {
            schema_version: 1,
            recorded_at_ms: now_ms(),
            lane_id: lane_id.to_string(),
            task_id: task_id.to_string(),
            caller,
            conversation_id,
        })
    }
}

fn validate_label(name: &str, value: Option<&str>) -> io::Result<()> {
    if let Some(value) = value {
        if value.is_empty() || value.len() > 256 || value.chars().any(char::is_control) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("{name} must be 1..=256 non-control characters"),
            ));
        }
    }
    Ok(())
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}

pub fn append_mcp_call(state_dir: &Path, record: &McpCallRecord) -> io::Result<()> {
    fs::create_dir_all(state_dir)?;
    let path = state_dir.join(MCP_CALL_LOG_FILE);
    let mut file = OpenOptions::new().create(true).append(true).open(path)?;
    serde_json::to_writer(&mut file, record)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
    file.write_all(b"\n")?;
    file.flush()?;
    Ok(())
}

pub fn latest_mcp_call(
    state_dir: &Path,
    lane_id: &str,
    task_id: &str,
) -> io::Result<Option<McpCallRecord>> {
    let path = state_dir.join(MCP_CALL_LOG_FILE);
    let mut file = match File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    let mut contents = String::new();
    file.read_to_string(&mut contents)?;

    Ok(contents
        .lines()
        .filter_map(|line| serde_json::from_str::<McpCallRecord>(line).ok())
        .rfind(|record| record.lane_id == lane_id && record.task_id == task_id))
}

#[derive(Debug, Clone)]
pub struct WatchOptions {
    pub interval: Duration,
    pub timeout: Option<Duration>,
    pub notify_command: Option<String>,
    pub caller: Option<String>,
    pub conversation_id: Option<String>,
}

impl Default for WatchOptions {
    fn default() -> Self {
        Self {
            interval: Duration::from_secs(2),
            timeout: None,
            notify_command: None,
            caller: None,
            conversation_id: None,
        }
    }
}

pub fn watch_lane(
    state_dir: &Path,
    lane_id: &str,
    task_id: &str,
    options: WatchOptions,
) -> io::Result<()> {
    LaneId::new(lane_id).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
    TaskId::new(task_id).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
    if options.interval.is_zero() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "watch interval must be greater than zero",
        ));
    }
    validate_label("caller", options.caller.as_deref())?;
    validate_label("conversation_id", options.conversation_id.as_deref())?;

    let socket_path = state_dir.join("ipc").join(format!("{lane_id}.sock"));
    let started = Instant::now();
    let mut last_error = None;
    loop {
        match poll_once(&socket_path, lane_id, task_id) {
            Ok(Some((status, report))) => {
                if report_matches_task(&status, &report, task_id) {
                    let recorded = latest_mcp_call(state_dir, lane_id, task_id)?;
                    let caller = options
                        .caller
                        .clone()
                        .or_else(|| recorded.as_ref().and_then(|r| r.caller.clone()));
                    let conversation_id = options.conversation_id.clone().or_else(|| {
                        recorded
                            .as_ref()
                            .and_then(|record| record.conversation_id.clone())
                    });
                    let message = format_notification(
                        lane_id,
                        task_id,
                        &status,
                        &report,
                        caller.as_deref(),
                        conversation_id.as_deref(),
                    );
                    let emitted = emit_once(
                        state_dir,
                        lane_id,
                        task_id,
                        &message,
                        options.notify_command.as_deref(),
                        caller.as_deref(),
                        conversation_id.as_deref(),
                    )?;
                    if !emitted {
                        eprintln!(
                            "completion notification already emitted for lane={lane_id} task_id={task_id}"
                        );
                    }
                    return Ok(());
                }
            }
            Ok(None) => {}
            Err(error) => last_error = Some(error),
        }

        if options
            .timeout
            .is_some_and(|timeout| started.elapsed() >= timeout)
        {
            let detail = last_error
                .map(|error| format!(": {error}"))
                .unwrap_or_default();
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!("watch timeout waiting for report for task {task_id}{detail}"),
            ));
        }
        thread::sleep(options.interval);
    }
}

fn poll_once(
    socket_path: &Path,
    lane_id: &str,
    _task_id: &str,
) -> io::Result<Option<(LaneStatusDto, GetReportResponse)>> {
    let status = send_json(
        socket_path,
        IpcRequest::Status {
            lane_id: Some(lane_id.to_string()),
        },
    )?;
    if !status.success {
        return Err(io::Error::other(
            status
                .error
                .unwrap_or_else(|| "status IPC request failed".to_string()),
        ));
    }
    let status: LaneStatusDto = serde_json::from_value(status.payload)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error.to_string()))?;

    let report = send_json(
        socket_path,
        IpcRequest::GetReport {
            lane_id: lane_id.to_string(),
        },
    )?;
    if !report.success {
        return Err(io::Error::other(
            report
                .error
                .unwrap_or_else(|| "get_report IPC request failed".to_string()),
        ));
    }
    let report: GetReportResponse = serde_json::from_value(report.payload)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error.to_string()))?;
    Ok(Some((status, report)))
}

fn send_json(socket_path: &Path, request: IpcRequest) -> io::Result<IpcResponse> {
    IpcClient::send(socket_path, request)
}

fn report_matches_task(status: &LaneStatusDto, report: &GetReportResponse, task_id: &str) -> bool {
    if !report.report_available {
        return false;
    }
    if report.task_id.as_deref() == Some(task_id) {
        return true;
    }
    // Compatibility with a daemon built before GetReportResponse exposed task_id.
    report.task_id.is_none()
        && status.active_task.as_deref() == Some(task_id)
        && matches!(status.phase.as_str(), "ReportReady" | "WaitDecision")
}

fn notification_marker(state_dir: &Path, lane_id: &str, task_id: &str) -> PathBuf {
    let key = format!("{lane_id}\0{task_id}");
    let digest = Envelope::compute_sha256(&key);
    let digest_hex: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
    state_dir
        .join("notifications")
        .join(format!("{digest_hex}.notified"))
}

fn emit_once(
    state_dir: &Path,
    lane_id: &str,
    task_id: &str,
    message: &str,
    notify_command: Option<&str>,
    caller: Option<&str>,
    conversation_id: Option<&str>,
) -> io::Result<bool> {
    let marker = notification_marker(state_dir, lane_id, task_id);
    let parent = marker.parent().expect("notification marker has parent");
    fs::create_dir_all(parent)?;
    let mut marker_file = match OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&marker)
    {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => return Ok(false),
        Err(error) => return Err(error),
    };

    let result = if let Some(command) = notify_command {
        if command.trim().is_empty() {
            Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "notify command must not be empty",
            ))
        } else {
            let status = Command::new(command)
                .arg(message)
                .env("COSM_RELAY_LANE_ID", lane_id)
                .env("COSM_RELAY_TASK_ID", task_id)
                .env("COSM_RELAY_CALLER", caller.unwrap_or_default())
                .env(
                    "COSM_RELAY_CONVERSATION_ID",
                    conversation_id.unwrap_or_default(),
                )
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()?;
            if status.success() {
                Ok(())
            } else {
                Err(io::Error::other(format!(
                    "notify command exited with {status}"
                )))
            }
        }
    } else if let Some(conversation_id) = conversation_id {
        run_codex_queue_notifier(conversation_id, message)
    } else {
        Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "conversation_id is required for automatic completion notification",
        ))
    };

    match result {
        Ok(()) => {
            marker_file.write_all(format!("notified_at_ms={}\n", now_ms()).as_bytes())?;
            marker_file.flush()?;
            Ok(true)
        }
        Err(error) => {
            let _ = fs::remove_file(marker);
            Err(error)
        }
    }
}

fn format_notification(
    _lane_id: &str,
    _task_id: &str,
    _status: &LaneStatusDto,
    _report: &GetReportResponse,
    _caller: Option<&str>,
    _conversation_id: Option<&str>,
) -> String {
    COMPLETION_NOTIFICATION_MESSAGE.to_string()
}

fn codex_binary() -> String {
    if let Ok(value) = env::var("COSM_RELAY_CODEX_BIN") {
        if !value.trim().is_empty() {
            return value;
        }
    }
    const DEFAULT_CODEX: &str = "/home/flux/.local/bin/codex";
    if Path::new(DEFAULT_CODEX).is_file() {
        DEFAULT_CODEX.to_string()
    } else {
        "codex".to_string()
    }
}

fn codex_queue_arguments(conversation_id: &str, message: &str) -> Vec<String> {
    vec![
        "queue".to_string(),
        "--thread".to_string(),
        conversation_id.to_string(),
        "--message".to_string(),
        message.to_string(),
        "--resume".to_string(),
    ]
}

fn run_codex_queue_notifier(conversation_id: &str, message: &str) -> io::Result<()> {
    run_codex_queue_notifier_with_binary(&codex_binary(), conversation_id, message)
}

fn run_codex_queue_notifier_with_binary(
    binary: &str,
    conversation_id: &str,
    message: &str,
) -> io::Result<()> {
    let status = Command::new(binary)
        .args(codex_queue_arguments(conversation_id, message))
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()?;
    if status.success() {
        Ok(())
    } else {
        Err(io::Error::other(format!(
            "codex queue notifier exited with {status}"
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn call_record_does_not_store_task_payload() {
        let state_dir = std::env::temp_dir().join(format!(
            "cosm-relay-monitor-record-{}-{}",
            std::process::id(),
            now_ms()
        ));
        let record = McpCallRecord::new(
            "lane-test",
            "task-test",
            Some("codex".to_string()),
            Some("conversation-test".to_string()),
        )
        .unwrap();
        append_mcp_call(&state_dir, &record).unwrap();
        let log = fs::read_to_string(state_dir.join(MCP_CALL_LOG_FILE)).unwrap();
        assert!(log.contains("task-test"));
        assert!(log.contains("conversation-test"));
        assert!(!log.contains("payload"));
        let latest = latest_mcp_call(&state_dir, "lane-test", "task-test").unwrap();
        assert_eq!(latest, Some(record));
        let _ = fs::remove_dir_all(state_dir);
    }

    #[test]
    fn codex_queue_notifier_uses_conversation_and_exact_message() {
        let state_dir = std::env::temp_dir().join(format!(
            "cosm-relay-codex-notifier-{}-{}",
            std::process::id(),
            now_ms()
        ));
        fs::create_dir_all(&state_dir).unwrap();
        let log_path = state_dir.join("args.txt");
        let binary = state_dir.join("codex");
        fs::write(
            &binary,
            format!(
                "#!/bin/sh\nprintf '%s\\n' \"$@\" > '{}'\n",
                log_path.display()
            ),
        )
        .unwrap();
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&binary, fs::Permissions::from_mode(0o700)).unwrap();

        run_codex_queue_notifier_with_binary(
            binary.to_str().unwrap(),
            "conversation-001",
            COMPLETION_NOTIFICATION_MESSAGE,
        )
        .unwrap();
        let args: Vec<_> = fs::read_to_string(log_path)
            .unwrap()
            .lines()
            .map(str::to_string)
            .collect();
        assert_eq!(
            args,
            vec![
                "queue",
                "--thread",
                "conversation-001",
                "--message",
                COMPLETION_NOTIFICATION_MESSAGE,
                "--resume"
            ]
        );
        let _ = fs::remove_dir_all(state_dir);
    }

    #[test]
    fn missing_conversation_id_fails_closed_without_marker() {
        let state_dir = std::env::temp_dir().join(format!(
            "cosm-relay-missing-conversation-{}-{}",
            std::process::id(),
            now_ms()
        ));
        fs::create_dir_all(&state_dir).unwrap();

        let result = emit_once(
            &state_dir,
            "lane-missing-conversation",
            "task-missing-conversation",
            COMPLETION_NOTIFICATION_MESSAGE,
            None,
            Some("codex"),
            None,
        );

        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::InvalidInput);
        assert!(!notification_marker(
            &state_dir,
            "lane-missing-conversation",
            "task-missing-conversation"
        )
        .exists());
        let _ = fs::remove_dir_all(state_dir);
    }
}
