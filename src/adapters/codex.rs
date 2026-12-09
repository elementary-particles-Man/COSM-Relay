use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::io::{BufRead, BufReader, Write};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum TurnExecutionStatus {
    Completed,
    Interrupted,
    Failed,
    InProgress,
    Unknown(String),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TurnResult {
    pub turn_id: String,
    pub status: TurnExecutionStatus,
    pub report_text: String,
    pub raw_response: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerRequestMessage {
    pub id: Value, // numeric or string JSON-RPC id
    pub method: String,
    pub params: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NotificationMessage {
    pub method: String,
    pub params: Value,
}

#[derive(Debug)]
pub enum CodexAdapterError {
    Io(std::io::Error),
    Json(serde_json::Error),
    Rpc { code: i64, message: String },
    ProcessTerminated,
    MissingField(String),
    TurnFailed { turn_id: String, message: String },
    TurnInterrupted { turn_id: String },
    Timeout(String),
    Internal(String),
}

impl fmt::Display for CodexAdapterError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CodexAdapterError::Io(e) => write!(f, "I/O error: {}", e),
            CodexAdapterError::Json(e) => write!(f, "JSON error: {}", e),
            CodexAdapterError::Rpc { code, message } => {
                write!(f, "RPC error (code {}): {}", code, message)
            }
            CodexAdapterError::ProcessTerminated => write!(f, "Process terminated prematurely"),
            CodexAdapterError::MissingField(field) => {
                write!(f, "Missing expected field in response: {}", field)
            }
            CodexAdapterError::TurnFailed { turn_id, message } => {
                write!(f, "Turn {} failed: {}", turn_id, message)
            }
            CodexAdapterError::TurnInterrupted { turn_id } => {
                write!(f, "Turn {} was interrupted", turn_id)
            }
            CodexAdapterError::Timeout(msg) => write!(f, "Timeout: {}", msg),
            CodexAdapterError::Internal(msg) => write!(f, "Internal error: {}", msg),
        }
    }
}

impl std::error::Error for CodexAdapterError {}

impl From<std::io::Error> for CodexAdapterError {
    fn from(err: std::io::Error) -> Self {
        CodexAdapterError::Io(err)
    }
}

impl From<serde_json::Error> for CodexAdapterError {
    fn from(err: serde_json::Error) -> Self {
        CodexAdapterError::Json(err)
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct JsonRpcRequest<T> {
    jsonrpc: String,
    id: Value,
    method: String,
    params: T,
}

#[derive(Debug, Serialize, Deserialize)]
struct JsonRpcNotification<T> {
    jsonrpc: String,
    method: String,
    params: T,
}

type PendingResponseSender = Sender<Result<Value, CodexAdapterError>>;
type PendingResponsesMap = Arc<Mutex<HashMap<String, PendingResponseSender>>>;

pub const MAX_PENDING_SERVER_REQUESTS: usize = 256;
pub const MAX_PENDING_NOTIFICATIONS: usize = 1024;

/// Codex App Server client with a unified background reader thread.
/// Handles client requests, server-initiated requests, and notifications deterministically without interleaving.
pub struct CodexAppServerClient {
    child: Child,
    stdin: Arc<Mutex<ChildStdin>>,
    next_id: AtomicU64,
    running: Arc<AtomicBool>,
    reader_handle: Option<JoinHandle<()>>,
    queue_overflow: Arc<AtomicBool>,

    // Channels & queues
    pending_responses: PendingResponsesMap,
    server_requests_queue: Arc<Mutex<VecDeque<ServerRequestMessage>>>,
    server_requests_notifier: Arc<Mutex<Vec<Sender<ServerRequestMessage>>>>,
    #[allow(dead_code)]
    notifications_queue: Arc<Mutex<VecDeque<NotificationMessage>>>,
    notifications_notifier: Arc<Mutex<Vec<Sender<NotificationMessage>>>>,
}

impl CodexAppServerClient {
    pub fn spawn(executable_path: &str) -> Result<Self, CodexAdapterError> {
        let mut child = Command::new(executable_path)
            .arg("app-server")
            .arg("--stdio")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()?;

        let stdin = child.stdin.take().ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::BrokenPipe, "Failed to capture stdin")
        })?;
        let stdout = child.stdout.take().ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::BrokenPipe, "Failed to capture stdout")
        })?;

        let stdin_arc = Arc::new(Mutex::new(stdin));
        let running = Arc::new(AtomicBool::new(true));
        let running_clone = running.clone();
        let queue_overflow = Arc::new(AtomicBool::new(false));
        let queue_overflow_clone = queue_overflow.clone();

        let pending_responses: PendingResponsesMap = Arc::new(Mutex::new(HashMap::new()));
        let pending_responses_clone = pending_responses.clone();

        let server_requests_queue: Arc<Mutex<VecDeque<ServerRequestMessage>>> =
            Arc::new(Mutex::new(VecDeque::new()));
        let server_requests_queue_clone = server_requests_queue.clone();

        let server_requests_notifier: Arc<Mutex<Vec<Sender<ServerRequestMessage>>>> =
            Arc::new(Mutex::new(Vec::new()));
        let server_requests_notifier_clone = server_requests_notifier.clone();

        let notifications_queue: Arc<Mutex<VecDeque<NotificationMessage>>> =
            Arc::new(Mutex::new(VecDeque::new()));
        let notifications_queue_clone = notifications_queue.clone();

        let notifications_notifier: Arc<Mutex<Vec<Sender<NotificationMessage>>>> =
            Arc::new(Mutex::new(Vec::new()));
        let notifications_notifier_clone = notifications_notifier.clone();

        let reader_handle = thread::spawn(move || {
            let mut reader = BufReader::new(stdout);
            let mut line_buf = String::new();

            while running_clone.load(Ordering::Relaxed) {
                line_buf.clear();
                match reader.read_line(&mut line_buf) {
                    Ok(0) => {
                        // EOF
                        break;
                    }
                    Ok(_) => {
                        let trimmed = line_buf.trim();
                        if trimmed.is_empty() {
                            continue;
                        }

                        let val: Value = match serde_json::from_str(trimmed) {
                            Ok(v) => v,
                            Err(_) => {
                                // Non-json line (e.g. log output), ignore
                                continue;
                            }
                        };

                        let id_val = val.get("id").cloned();
                        let method_val = val
                            .get("method")
                            .and_then(|v| v.as_str())
                            .map(|s| s.to_string());

                        // Classification:
                        // 1. Response to client request: has id AND (result is present OR error is present) AND method is None
                        // 2. Server-initiated request: has id AND method is present
                        // 3. Notification: id is None AND method is present
                        if let Some(id) = id_val {
                            if let Some(method) = method_val {
                                // Server-initiated request!
                                let sreq = ServerRequestMessage {
                                    id,
                                    method,
                                    params: val.get("params").cloned().unwrap_or(Value::Null),
                                };

                                {
                                    let mut q = server_requests_queue_clone.lock().unwrap();
                                    if q.len() >= MAX_PENDING_SERVER_REQUESTS {
                                        // P0-01-C3: Never silently drop essential approval/turn events!
                                        // Flag communication error and refuse overflow
                                        queue_overflow_clone.store(true, Ordering::SeqCst);
                                    } else {
                                        q.push_back(sreq.clone());
                                    }
                                }

                                {
                                    let mut notifs = server_requests_notifier_clone.lock().unwrap();
                                    notifs.retain(|tx| tx.send(sreq.clone()).is_ok());
                                }
                            } else {
                                // Client request response!
                                let id_str = match &id {
                                    Value::Number(n) => n.to_string(),
                                    Value::String(s) => s.clone(),
                                    _ => id.to_string(),
                                };

                                let tx_opt = {
                                    let mut map = pending_responses_clone.lock().unwrap();
                                    map.remove(&id_str)
                                };

                                if let Some(tx) = tx_opt {
                                    if let Some(err_val) = val.get("error") {
                                        let code = err_val
                                            .get("code")
                                            .and_then(|c| c.as_i64())
                                            .unwrap_or(-1);
                                        let msg = err_val
                                            .get("message")
                                            .and_then(|m| m.as_str())
                                            .unwrap_or("unknown error")
                                            .to_string();
                                        let _ = tx.send(Err(CodexAdapterError::Rpc {
                                            code,
                                            message: msg,
                                        }));
                                    } else {
                                        let res = val.get("result").cloned().unwrap_or(Value::Null);
                                        let _ = tx.send(Ok(res));
                                    }
                                }
                            }
                        } else if let Some(method) = method_val {
                            // Notification!
                            let notif = NotificationMessage {
                                method,
                                params: val.get("params").cloned().unwrap_or(Value::Null),
                            };

                            {
                                let mut q = notifications_queue_clone.lock().unwrap();
                                if q.len() >= MAX_PENDING_NOTIFICATIONS {
                                    // P0-01-C3: Never silently drop essential events!
                                    queue_overflow_clone.store(true, Ordering::SeqCst);
                                } else {
                                    q.push_back(notif.clone());
                                }
                            }

                            {
                                let mut notifs = notifications_notifier_clone.lock().unwrap();
                                notifs.retain(|tx| tx.send(notif.clone()).is_ok());
                            }
                        }
                    }
                    Err(_) => {
                        break;
                    }
                }
            }
        });

        Ok(Self {
            child,
            stdin: stdin_arc,
            next_id: AtomicU64::new(1),
            running,
            reader_handle: Some(reader_handle),
            pending_responses,
            server_requests_queue,
            server_requests_notifier,
            notifications_queue,
            notifications_notifier,
            queue_overflow,
        })
    }

    pub fn is_alive(&mut self) -> bool {
        matches!(self.child.try_wait(), Ok(None))
    }

    pub fn child_pid(&self) -> u32 {
        self.child.id()
    }

    pub fn has_queue_overflow(&self) -> bool {
        self.queue_overflow.load(Ordering::SeqCst)
    }

    fn next_request_id(&self) -> u64 {
        self.next_id.fetch_add(1, Ordering::SeqCst)
    }

    pub fn pop_server_request(&self) -> Option<ServerRequestMessage> {
        let mut q = self.server_requests_queue.lock().unwrap();
        q.pop_front()
    }

    pub fn pending_server_requests(&self) -> Vec<ServerRequestMessage> {
        let q = self.server_requests_queue.lock().unwrap();
        q.iter().cloned().collect()
    }

    pub fn subscribe_server_requests(&self) -> Receiver<ServerRequestMessage> {
        let (tx, rx) = channel();
        let mut notifs = self.server_requests_notifier.lock().unwrap();
        notifs.push(tx);
        rx
    }

    pub fn subscribe_notifications(&self) -> Receiver<NotificationMessage> {
        let (tx, rx) = channel();
        let mut notifs = self.notifications_notifier.lock().unwrap();
        notifs.push(tx);
        rx
    }

    pub fn send_response(&self, id: &Value, result: Value) -> Result<(), CodexAdapterError> {
        let resp = serde_json::json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": result
        });
        let line = serde_json::to_string(&resp)?;
        let mut stdin = self.stdin.lock().unwrap();
        stdin.write_all(line.as_bytes())?;
        stdin.write_all(b"\n")?;
        stdin.flush()?;
        Ok(())
    }

    pub fn send_error_response(
        &self,
        id: &Value,
        code: i64,
        message: &str,
    ) -> Result<(), CodexAdapterError> {
        let resp = serde_json::json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": {
                "code": code,
                "message": message
            }
        });
        let line = serde_json::to_string(&resp)?;
        let mut stdin = self.stdin.lock().unwrap();
        stdin.write_all(line.as_bytes())?;
        stdin.write_all(b"\n")?;
        stdin.flush()?;
        Ok(())
    }

    pub fn send_request<P: Serialize, R: for<'de> Deserialize<'de>>(
        &mut self,
        method: &str,
        params: P,
    ) -> Result<R, CodexAdapterError> {
        let req_id_num = self.next_request_id();
        let id_val = Value::Number(req_id_num.into());
        let id_str = req_id_num.to_string();

        let (tx, rx) = channel();
        {
            let mut map = self.pending_responses.lock().unwrap();
            map.insert(id_str.clone(), tx);
        }

        let req = JsonRpcRequest {
            jsonrpc: "2.0".to_string(),
            id: id_val,
            method: method.to_string(),
            params,
        };
        let line = serde_json::to_string(&req)?;

        {
            let mut stdin = self.stdin.lock().unwrap();
            stdin.write_all(line.as_bytes())?;
            stdin.write_all(b"\n")?;
            stdin.flush()?;
        }

        match rx.recv_timeout(Duration::from_secs(60)) {
            Ok(Ok(val)) => {
                let res: R = serde_json::from_value(val)?;
                Ok(res)
            }
            Ok(Err(e)) => Err(e),
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                let mut map = self.pending_responses.lock().unwrap();
                map.remove(&id_str);
                Err(CodexAdapterError::Timeout(format!(
                    "Request {} timed out",
                    method
                )))
            }
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                let mut map = self.pending_responses.lock().unwrap();
                map.remove(&id_str);
                Err(CodexAdapterError::ProcessTerminated)
            }
        }
    }

    pub fn send_notification<P: Serialize>(
        &mut self,
        method: &str,
        params: P,
    ) -> Result<(), CodexAdapterError> {
        let notif = JsonRpcNotification {
            jsonrpc: "2.0".to_string(),
            method: method.to_string(),
            params,
        };
        let line = serde_json::to_string(&notif)?;
        let mut stdin = self.stdin.lock().unwrap();
        stdin.write_all(line.as_bytes())?;
        stdin.write_all(b"\n")?;
        stdin.flush()?;
        Ok(())
    }

    pub fn initialize(&mut self) -> Result<Value, CodexAdapterError> {
        let res: Value = self.send_request(
            "initialize",
            serde_json::json!({
                "clientInfo": {
                    "name": "COSM-Relay",
                    "version": "0.1.0"
                },
                "capabilities": {}
            }),
        )?;
        self.send_notification("initialized", serde_json::json!({}))?;
        Ok(res)
    }

    pub fn thread_start(&mut self, cwd: &str) -> Result<String, CodexAdapterError> {
        let res: Value = self.send_request(
            "thread/start",
            serde_json::json!({
                "cwd": cwd
            }),
        )?;
        let thread_id = res
            .get("thread")
            .and_then(|t| t.get("id"))
            .and_then(|v| v.as_str())
            .or_else(|| res.get("threadId").and_then(|v| v.as_str()))
            .ok_or_else(|| CodexAdapterError::MissingField("thread.id / threadId".to_string()))?;
        Ok(thread_id.to_string())
    }

    pub fn thread_resume(&mut self, thread_id: &str) -> Result<Value, CodexAdapterError> {
        let res: Value = self.send_request(
            "thread/resume",
            serde_json::json!({
                "threadId": thread_id,
                "excludeTurns": true
            }),
        )?;
        Ok(res)
    }

    pub fn thread_read(&mut self, thread_id: &str) -> Result<Value, CodexAdapterError> {
        let res: Value = self.send_request(
            "thread/read",
            serde_json::json!({
                "threadId": thread_id,
                "includeTurns": false
            }),
        )?;
        Ok(res)
    }

    pub fn turn_start(
        &mut self,
        thread_id: &str,
        prompt: &str,
    ) -> Result<String, CodexAdapterError> {
        let res: Value = self.send_request(
            "turn/start",
            serde_json::json!({
                "threadId": thread_id,
                "input": [{
                    "type": "text",
                    "text": prompt
                }]
            }),
        )?;
        let turn_id = res
            .get("turn")
            .and_then(|t| t.get("id"))
            .and_then(|v| v.as_str())
            .or_else(|| res.get("turnId").and_then(|v| v.as_str()))
            .ok_or_else(|| CodexAdapterError::MissingField("turn.id / turnId".to_string()))?;
        Ok(turn_id.to_string())
    }

    pub fn turn_interrupt(
        &mut self,
        thread_id: &str,
        turn_id: &str,
    ) -> Result<(), CodexAdapterError> {
        let _: Value = self.send_request(
            "turn/interrupt",
            serde_json::json!({
                "threadId": thread_id,
                "turnId": turn_id
            }),
        )?;
        Ok(())
    }

    /// Reads events until `turn/completed` for target `turn_id` is encountered.
    /// Uses receiver subscriptions for non-blocking notification handling while allowing Server Requests to be serviced concurrently.
    pub fn wait_turn_completion(
        &mut self,
        target_turn_id: &str,
    ) -> Result<TurnResult, CodexAdapterError> {
        let notif_rx = self.subscribe_notifications();
        let mut collected_text = String::new();

        loop {
            // Check if process exited or queue overflow occurred
            if !self.is_alive() {
                return Err(CodexAdapterError::ProcessTerminated);
            }
            if self.queue_overflow.load(Ordering::SeqCst) {
                return Err(CodexAdapterError::Internal(
                    "Queue overflow: essential events cannot be buffered, entering Reconcile"
                        .to_string(),
                ));
            }

            match notif_rx.recv_timeout(Duration::from_millis(200)) {
                Ok(notif) => {
                    let method = notif.method.as_str();
                    let params = &notif.params;

                    if method == "item/added" || method == "item/completed" {
                        if let Some(item) = params.get("item") {
                            let item_type = item.get("type").and_then(|v| v.as_str());
                            if item_type == Some("agent_message")
                                || item_type == Some("agentMessage")
                            {
                                if let Some(text) = item.get("text").and_then(|v| v.as_str()) {
                                    if !text.is_empty() {
                                        collected_text = text.to_string();
                                    }
                                }
                            }
                        }
                    } else if method == "turn/completed" {
                        let turn_obj = params.get("turn");
                        let turn_id = turn_obj
                            .and_then(|t| t.get("id"))
                            .and_then(|v| v.as_str())
                            .or_else(|| params.get("turnId").and_then(|v| v.as_str()));

                        if turn_id == Some(target_turn_id) {
                            let status_str = turn_obj
                                .and_then(|t| t.get("status"))
                                .and_then(|v| v.as_str())
                                .unwrap_or("completed");

                            let status = match status_str {
                                "completed" => TurnExecutionStatus::Completed,
                                "interrupted" => TurnExecutionStatus::Interrupted,
                                "failed" => TurnExecutionStatus::Failed,
                                "inProgress" => TurnExecutionStatus::InProgress,
                                other => TurnExecutionStatus::Unknown(other.to_string()),
                            };

                            match status {
                                TurnExecutionStatus::Completed => {
                                    return Ok(TurnResult {
                                        turn_id: target_turn_id.to_string(),
                                        status,
                                        report_text: collected_text,
                                        raw_response: params.clone(),
                                    });
                                }
                                TurnExecutionStatus::Interrupted => {
                                    return Err(CodexAdapterError::TurnInterrupted {
                                        turn_id: target_turn_id.to_string(),
                                    });
                                }
                                TurnExecutionStatus::Failed => {
                                    return Err(CodexAdapterError::TurnFailed {
                                        turn_id: target_turn_id.to_string(),
                                        message: format!("{:?}", params),
                                    });
                                }
                                _ => {}
                            }
                        }
                    }
                }
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                    // tick, check if child still alive
                    continue;
                }
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                    return Err(CodexAdapterError::ProcessTerminated);
                }
            }
        }
    }
}

impl Drop for CodexAppServerClient {
    fn drop(&mut self) {
        self.running.store(false, Ordering::Relaxed);
        let _ = self.child.kill();
        let _ = self.child.wait();
        if let Some(h) = self.reader_handle.take() {
            let _ = h.join();
        }
    }
}
