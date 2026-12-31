//! P5: CLEAR minimal progress checkpoint adapter (COSM-CLEAR `89ee1e9` UDS contract).
//!
//! - Sends ONLY minimal `ProgressMarker` JSON (NO message body, NO credentials, NO nickname).
//! - Uses ONLY `service` credential (never abuses admin credentials).
//! - Credential fields are redacted in `Debug` and zeroized on drop.
//! - Bounded checkpoint queue: if queue is full, CLEAR is down, or recording fails,
//!   delivery continues uninterrupted and a `CheckpointNotice` is returned.
//! - `PendingTicket` (`durable: false`) is NEVER treated as durable confirmation.
//! - Individual receipt unavailability is reported as `Unknown`.

use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use zeroize::Zeroize;

use crate::core::ProgressMarker;

pub const MAX_CLEAR_HEADER_BYTES: usize = 4 * 1024;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CheckpointNotice {
    RecordedDurable { seq: u64, confirmed_generation: u64 },
    PendingAsync { seq: u64, pending_generation: u64 },
    QueueFullDropped { seq: u64 },
    Unavailable { seq: u64 },
    Unknown { seq: u64 },
    Disabled,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ProgressPosition {
    Known { generation: u64 },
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
    recorded_count: u64,
}

#[cfg(unix)]
impl ClearCheckpointClient {
    pub fn new(config: ClearCheckpointConfig) -> Self {
        Self {
            config,
            queue: VecDeque::new(),
            gen_by_dest: BTreeMap::new(),
            dropped_count: 0,
            recorded_count: 0,
        }
    }

    pub fn queued_len(&self) -> usize {
        self.queue.len()
    }

    pub fn dropped_count(&self) -> u64 {
        self.dropped_count
    }

    pub fn recorded_count(&self) -> u64 {
        self.recorded_count
    }

    fn log_name_for(marker: &ProgressMarker) -> String {
        // Per-destination, per-conversation minimal progress log name (<= 100 bytes).
        let raw = format!("relay-{}-{}", marker.to, marker.conv);
        if raw.len() <= 100 {
            raw
        } else {
            raw[..100].to_string()
        }
    }

    fn exchange(&self, req: &IpcReq<'_>, body: Option<&[u8]>) -> std::io::Result<IpcResp> {
        use std::os::unix::net::UnixStream;
        let header = serde_json::to_vec(req)
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "serialize"))?;
        if header.len() > MAX_CLEAR_HEADER_BYTES {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "header too large",
            ));
        }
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
            let final_resp: IpcResp = serde_json::from_slice(&final_bytes)
                .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "bad final"))?;
            return Ok(final_resp);
        }
        Ok(resp)
    }

    /// Query current progress position using service credential only.
    /// Returns `Unknown` if service-scoped read is unavailable or CLEAR is down.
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
                self.gen_by_dest.insert(dest_log.to_string(), 0);
                return ProgressPosition::Known { generation: 0 };
            }
            return ProgressPosition::Unknown;
        }
        if let Some(gen) = resp
            .result
            .as_ref()
            .and_then(|v| v.get("generation"))
            .and_then(|v| v.as_u64())
        {
            self.gen_by_dest.insert(dest_log.to_string(), gen);
            ProgressPosition::Known { generation: gen }
        } else {
            ProgressPosition::Unknown
        }
    }

    /// Enqueue a minimal progress marker into the bounded queue.
    /// Never blocks delivery indefinitely and never retains message body bytes.
    pub fn enqueue(&mut self, marker: ProgressMarker) -> CheckpointNotice {
        if self.queue.len() >= self.config.max_queue_len {
            self.dropped_count += 1;
            return CheckpointNotice::QueueFullDropped { seq: marker.seq };
        }
        let dest_log = Self::log_name_for(&marker);
        let Ok(mut payload) = serde_json::to_vec(&marker) else {
            self.dropped_count += 1;
            return CheckpointNotice::Unavailable { seq: marker.seq };
        };
        payload.push(b'\n');
        let seq = marker.seq;
        self.queue.push_back(QueuedMarker {
            dest_log,
            marker,
            payload,
        });
        CheckpointNotice::PendingAsync {
            seq,
            pending_generation: 0,
        }
    }

    /// Drain bounded queue via CLEAR `append_async` (non-durable ticket).
    /// Returns per-item notices; never claims durable confirmation for a PendingTicket.
    pub fn drain_async(&mut self) -> Vec<CheckpointNotice> {
        let mut notices = Vec::new();
        while let Some(item) = self.queue.pop_front() {
            let expected_gen = match self.gen_by_dest.get(&item.dest_log).copied() {
                Some(g) => g,
                None => match self.query_progress_position(&item.dest_log) {
                    ProgressPosition::Known { generation } => generation,
                    ProgressPosition::Unknown => {
                        self.dropped_count += 1;
                        notices.push(CheckpointNotice::Unavailable { seq: item.marker.seq });
                        continue;
                    }
                },
            };
            let op_id = format!("{}-{}-{}", self.config.op_prefix, item.marker.conv, item.marker.seq);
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
                    let pending_gen = resp
                        .result
                        .as_ref()
                        .and_then(|v| v.get("pending_generation"))
                        .and_then(|v| v.as_u64())
                        .unwrap_or(expected_gen + 1);
                    self.gen_by_dest.insert(item.dest_log, pending_gen);
                    // PendingTicket is NOT durable confirmation.
                    notices.push(CheckpointNotice::PendingAsync {
                        seq: item.marker.seq,
                        pending_generation: pending_gen,
                    });
                    self.recorded_count += 1;
                }
                Ok(_) => {
                    notices.push(CheckpointNotice::Unknown { seq: item.marker.seq });
                }
                Err(_) => {
                    self.dropped_count += 1;
                    notices.push(CheckpointNotice::Unavailable { seq: item.marker.seq });
                }
            }
        }
        notices
    }
}
