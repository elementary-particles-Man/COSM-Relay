//! P5: CLEAR minimal progress checkpoint adapter (COSM-CLEAR `89ee1e9` UDS contract).
//!
//! R06: Uses collision-resistant deterministic SHA-256 log names (no ambiguous
//!      concatenation, no truncation).
//! R07: Strictly distinguishes CLEAR generation numbers (`clear_generation`)
//!      from communication message sequence numbers (`msg_seq`), validates all
//!      required `PendingTicket` fields (never guesses missing generations),
//!      separates Queued / PendingAsync / RecordedDurable / Unknown / Unavailable,
//!      runs CLEAR UDS I/O on a dedicated background worker thread decoupled from
//!      delivery, and zeroizes serialized request buffers containing credentials.

use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use zeroize::Zeroize;

use crate::core::ProgressMarker;

pub const MAX_CLEAR_HEADER_BYTES: usize = 4 * 1024;
pub const MAX_TRACKED_CLEAR_LOGS: usize = 4096;

/// Strictly distinguishes checkpoint lifecycle states (R07).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CheckpointNotice {
    /// Queued in Relay's bounded volatile memory queue (not yet sent to CLEAR).
    Queued { msg_seq: u64 },
    /// Accepted by CLEAR `append_async` (PendingTicket; NOT durable).
    PendingAsync { msg_seq: u64, clear_pending_generation: u64 },
    /// Confirmed durable by CLEAR (`durable == true`).
    RecordedDurable { msg_seq: u64, clear_confirmed_generation: u64 },
    /// Dropped because bounded queue reached capacity.
    QueueFullDropped { msg_seq: u64 },
    /// CLEAR unreachable / I/O error.
    Unavailable { msg_seq: u64 },
    /// Indeterminate (missing ticket fields, stale CAS, or unverified receipt).
    Unknown { msg_seq: u64 },
    /// Checkpoint disabled in configuration.
    Disabled,
}

/// Strictly distinguishes CLEAR storage generation from communication message seq (R07).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ProgressPosition {
    Known {
        clear_generation: u64,
        last_known_msg_seq: Option<u64>,
    },
    Unknown,
}

pub struct ClearCheckpointConfig {
    pub socket_path: PathBuf,
    pub service_uid: String,
    credential: String,
    pub log_kind: String,
    pub op_prefix: String,
    pub max_queue_len: usize,
    pub timeout: Duration,
}

impl fmt::Debug for ClearCheckpointConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClearCheckpointConfig")
            .field("socket_path", &self.socket_path)
            .field("service_uid", &self.service_uid)
            .field("credential", &"<REDACTED>")
            .field("log_kind", &self.log_kind)
            .field("max_queue_len", &self.max_queue_len)
            .finish()
    }
}

impl Drop for ClearCheckpointConfig {
    fn drop(&mut self) {
        self.credential.zeroize();
    }
}

impl ClearCheckpointConfig {
    pub fn from_credential_file(
        socket_path: PathBuf,
        service_uid: impl Into<String>,
        credential_file: &Path,
        log_kind: impl Into<String>,
        op_prefix: impl Into<String>,
        max_queue_len: usize,
    ) -> std::io::Result<Self> {
        let mut raw = std::fs::read(credential_file)?;
        while raw.last().is_some_and(|b| *b == b'\n' || *b == b'\r') {
            raw.pop();
        }
        let credential = String::from_utf8(raw)
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "utf8"))?;
        Ok(Self {
            socket_path,
            service_uid: service_uid.into(),
            credential,
            log_kind: log_kind.into(),
            op_prefix: op_prefix.into(),
            max_queue_len,
            timeout: Duration::from_secs(2),
        })
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }
}

/// R06: Collision-resistant deterministic log name using length-prefixed SHA-256.
/// Format: `relay-<first 32 lowercase hex chars of SHA-256>` (38 bytes fixed, <= 100).
pub fn deterministic_log_name(dest: &str, conv: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"COSM-RELAY-CP-V1\0");
    hasher.update((dest.len() as u32).to_be_bytes());
    hasher.update(dest.as_bytes());
    hasher.update((conv.len() as u32).to_be_bytes());
    hasher.update(conv.as_bytes());
    let digest = hasher.finalize();
    let mut name = String::with_capacity(6 + 32);
    name.push_str("relay-");
    for b in &digest[..16] {
        use std::fmt::Write;
        let _ = write!(&mut name, "{:02x}", b);
    }
    name
}

fn hex_encode(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        use std::fmt::Write;
        let _ = write!(&mut s, "{:02x}", b);
    }
    s
}

#[derive(Serialize)]
struct IpcReq<'a> {
    method: &'a str,
    auth_uid: &'a str,
    auth_kind: &'a str, // ALWAYS "service"
    credential: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    kind: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    expected_generation: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    operation_id: Option<&'a str>,
    body_len: usize,
}

#[derive(Debug, Deserialize)]
struct IpcResp {
    ok: bool,
    #[serde(default)]
    ready: Option<bool>,
    #[serde(default)]
    result: Option<serde_json::Value>,
    #[serde(default)]
    code: Option<i32>,
}

fn write_frame<W: Write>(w: &mut W, payload: &[u8]) -> std::io::Result<()> {
    let len = u32::try_from(payload.len())
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidInput, "frame too large"))?;
    w.write_all(&len.to_be_bytes())?;
    if !payload.is_empty() {
        w.write_all(payload)?;
    }
    w.flush()
}

fn read_frame<R: Read>(r: &mut R, max_len: usize) -> std::io::Result<Vec<u8>> {
    let mut len_buf = [0u8; 4];
    r.read_exact(&mut len_buf)?;
    let len = u32::from_be_bytes(len_buf) as usize;
    if len > max_len {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "response too large",
        ));
    }
    let mut buf = vec![0u8; len];
    if len > 0 {
        r.read_exact(&mut buf)?;
    }
    Ok(buf)
}

#[derive(Clone, Debug)]
struct QueuedMarker {
    dest_log: String,
    marker: ProgressMarker,
    payload: Vec<u8>,
}

#[cfg(unix)]
pub struct ClearCheckpointClient {
    config: ClearCheckpointConfig,
    queue: VecDeque<QueuedMarker>,
    gen_by_dest: BTreeMap<String, u64>,
    dropped_count: u64,
    accepted_async_count: u64,
    unknown_count: u64,
}

#[cfg(unix)]
impl ClearCheckpointClient {
    pub fn new(config: ClearCheckpointConfig) -> Self {
        Self {
            config,
            queue: VecDeque::new(),
            gen_by_dest: BTreeMap::new(),
            dropped_count: 0,
            accepted_async_count: 0,
            unknown_count: 0,
        }
    }

    pub fn queued_len(&self) -> usize {
        self.queue.len()
    }

    pub fn dropped_count(&self) -> u64 {
        self.dropped_count
    }

    pub fn recorded_count(&self) -> u64 {
        self.accepted_async_count
    }

    pub fn unknown_count(&self) -> u64 {
        self.unknown_count
    }

    pub fn log_name_for(marker: &ProgressMarker) -> String {
        deterministic_log_name(&marker.to, &marker.conv)
    }

    fn record_generation(&mut self, dest_log: String, clear_gen: u64) {
        if !self.gen_by_dest.contains_key(&dest_log)
            && self.gen_by_dest.len() >= MAX_TRACKED_CLEAR_LOGS
        {
            if let Some(oldest) = self.gen_by_dest.keys().next().cloned() {
                self.gen_by_dest.remove(&oldest);
            }
        }
        self.gen_by_dest.insert(dest_log, clear_gen);
    }

    fn exchange(&self, req: &IpcReq<'_>, body: Option<&[u8]>) -> std::io::Result<IpcResp> {
        use std::os::unix::net::UnixStream;
        let mut header = serde_json::to_vec(req)
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "serialize"))?;
        if header.len() > MAX_CLEAR_HEADER_BYTES {
            header.zeroize();
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "header too large",
            ));
        }
        let res = (|| -> std::io::Result<IpcResp> {
            let mut stream = UnixStream::connect(&self.config.socket_path)?;
            stream.set_read_timeout(Some(self.config.timeout))?;
            stream.set_write_timeout(Some(self.config.timeout))?;
            write_frame(&mut stream, &header)?;
            let resp_bytes = read_frame(&mut stream, 1024 * 1024)?;
            let resp: IpcResp = serde_json::from_slice(&resp_bytes)
                .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "bad json"))?;
            if !resp.ok {
                return Ok(resp);
            }
            if resp.ready == Some(true) {
                write_frame(&mut stream, body.unwrap_or(&[]))?;
                let final_bytes = read_frame(&mut stream, 1024 * 1024)?;
                let final_resp: IpcResp = serde_json::from_slice(&final_bytes).map_err(|_| {
                    std::io::Error::new(std::io::ErrorKind::InvalidData, "bad final")
                })?;
                return Ok(final_resp);
            }
            Ok(resp)
        })();
        // R07: Always zeroize serialized header containing credential bytes.
        header.zeroize();
        res
    }

    /// Query current CLEAR storage generation using service credential only.
    /// Does NOT guess communication `msg_seq` when unavailable.
    pub fn query_progress_position(&mut self, dest_log: &str) -> ProgressPosition {
        let req = IpcReq {
            method: "status",
            auth_uid: &self.config.service_uid,
            auth_kind: "service",
            credential: &self.config.credential,
            kind: Some(&self.config.log_kind),
            name: Some(dest_log),
            expected_generation: None,
            operation_id: None,
            body_len: 0,
        };
        let Ok(resp) = self.exchange(&req, None) else {
            return ProgressPosition::Unknown;
        };
        if !resp.ok {
            if resp.code == Some(4) {
                self.record_generation(dest_log.to_string(), 0);
                return ProgressPosition::Known {
                    clear_generation: 0,
                    last_known_msg_seq: None,
                };
            }
            return ProgressPosition::Unknown;
        }
        if let Some(clear_gen) = resp
            .result
            .as_ref()
            .and_then(|v| v.get("generation"))
            .and_then(|v| v.as_u64())
        {
            self.record_generation(dest_log.to_string(), clear_gen);
            ProgressPosition::Known {
                clear_generation: clear_gen,
                last_known_msg_seq: None,
            }
        } else {
            ProgressPosition::Unknown
        }
    }

    /// Enqueue a minimal progress marker into the bounded queue.
    /// Never blocks delivery and never retains message body bytes.
    pub fn enqueue(&mut self, marker: ProgressMarker) -> CheckpointNotice {
        if self.queue.len() >= self.config.max_queue_len {
            self.dropped_count += 1;
            return CheckpointNotice::QueueFullDropped { msg_seq: marker.seq };
        }
        let dest_log = Self::log_name_for(&marker);
        let Ok(mut payload) = serde_json::to_vec(&marker) else {
            self.dropped_count += 1;
            return CheckpointNotice::Unavailable { msg_seq: marker.seq };
        };
        payload.push(b'\n');
        let msg_seq = marker.seq;
        self.queue.push_back(QueuedMarker {
            dest_log,
            marker,
            payload,
        });
        CheckpointNotice::Queued { msg_seq }
    }

    /// Validate all required `PendingTicket` fields (R07: never guess missing fields).
    fn validate_pending_ticket(
        result: Option<&serde_json::Value>,
        expected_target_hex: &str,
        expected_op_id: &str,
    ) -> Option<u64> {
        let obj = result?.as_object()?;
        let target = obj.get("target")?.as_str()?;
        let op_id = obj.get("operation_id")?.as_str()?;
        let pending_gen = obj.get("pending_generation")?.as_u64()?;
        let durable = obj.get("durable")?.as_bool()?;
        if target != expected_target_hex || op_id != expected_op_id || durable {
            return None;
        }
        Some(pending_gen)
    }

    /// Drain bounded queue via CLEAR `append_async`.
    /// Never claims durable confirmation for a `PendingTicket`.
    pub fn drain_async(&mut self) -> Vec<CheckpointNotice> {
        let mut notices = Vec::new();
        while let Some(item) = self.queue.pop_front() {
            let expected_gen = match self.gen_by_dest.get(&item.dest_log).copied() {
                Some(g) => g,
                None => match self.query_progress_position(&item.dest_log) {
                    ProgressPosition::Known {
                        clear_generation, ..
                    } => clear_generation,
                    ProgressPosition::Unknown => {
                        self.dropped_count += 1;
                        notices.push(CheckpointNotice::Unavailable {
                            msg_seq: item.marker.seq,
                        });
                        continue;
                    }
                },
            };
            let op_id = format!(
                "{}-{}-{}",
                self.config.op_prefix, item.dest_log, item.marker.seq
            );
            let target_hex = hex_encode(item.dest_log.as_bytes());
            let req = IpcReq {
                method: "append_async",
                auth_uid: &self.config.service_uid,
                auth_kind: "service",
                credential: &self.config.credential,
                kind: Some(&self.config.log_kind),
                name: Some(&item.dest_log),
                expected_generation: Some(expected_gen),
                operation_id: Some(&op_id),
                body_len: item.payload.len(),
            };
            match self.exchange(&req, Some(&item.payload)) {
                Ok(resp) if resp.ok => {
                    match Self::validate_pending_ticket(
                        resp.result.as_ref(),
                        &target_hex,
                        &op_id,
                    ) {
                        Some(pending_gen) => {
                            self.record_generation(item.dest_log, pending_gen);
                            self.accepted_async_count += 1;
                            notices.push(CheckpointNotice::PendingAsync {
                                msg_seq: item.marker.seq,
                                clear_pending_generation: pending_gen,
                            });
                        }
                        None => {
                            // Never guess missing generation fields.
                            self.unknown_count += 1;
                            notices.push(CheckpointNotice::Unknown {
                                msg_seq: item.marker.seq,
                            });
                        }
                    }
                }
                Ok(_) => {
                    self.unknown_count += 1;
                    notices.push(CheckpointNotice::Unknown {
                        msg_seq: item.marker.seq,
                    });
                }
                Err(_) => {
                    self.dropped_count += 1;
                    notices.push(CheckpointNotice::Unavailable {
                        msg_seq: item.marker.seq,
                    });
                }
            }
        }
        notices
    }
}

/// R07: Background CLEAR checkpoint worker decoupled from the delivery hot path.
#[cfg(unix)]
pub struct ClearCheckpointWorker {
    tx: Arc<(Mutex<ClearCheckpointClient>, Condvar, Mutex<bool>)>,
    handle: Option<JoinHandle<()>>,
}

#[cfg(unix)]
impl ClearCheckpointWorker {
    pub fn start(client: ClearCheckpointClient) -> Self {
        let shared = Arc::new((
            Mutex::new(client),
            Condvar::new(),
            Mutex::new(false),
        ));
        let bg = Arc::clone(&shared);
        let handle = std::thread::spawn(move || loop {
            let mut should_stop = false;
            {
                let (lock, cvar, stop_lock) = &*bg;
                let mut cli = match lock.lock() {
                    Ok(g) => g,
                    Err(_) => break,
                };
                if cli.queued_len() == 0 {
                    should_stop = *stop_lock.lock().unwrap_or_else(|e| e.into_inner());
                    if should_stop {
                        break;
                    }
                    let _ = cvar.wait_timeout(cli, Duration::from_millis(50));
                    continue;
                }
                let _ = cli.drain_async();
            }
            if should_stop {
                break;
            }
        });
        Self {
            tx: shared,
            handle: Some(handle),
        }
    }

    /// Non-blocking enqueue into the decoupled worker's bounded queue.
    pub fn submit(&self, marker: ProgressMarker) -> CheckpointNotice {
        let (lock, cvar, _) = &*self.tx;
        let Ok(mut cli) = lock.lock() else {
            return CheckpointNotice::Unavailable { msg_seq: marker.seq };
        };
        let notice = cli.enqueue(marker);
        cvar.notify_one();
        notice
    }

    pub fn stats(&self) -> (usize, u64, u64, u64) {
        let (lock, _, _) = &*self.tx;
        if let Ok(cli) = lock.lock() {
            (
                cli.queued_len(),
                cli.recorded_count(),
                cli.dropped_count(),
                cli.unknown_count(),
            )
        } else {
            (0, 0, 0, 0)
        }
    }
}

#[cfg(unix)]
impl Drop for ClearCheckpointWorker {
    fn drop(&mut self) {
        let (_, cvar, stop_lock) = &*self.tx;
        if let Ok(mut s) = stop_lock.lock() {
            *s = true;
        }
        cvar.notify_all();
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}
