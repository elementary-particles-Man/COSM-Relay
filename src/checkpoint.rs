//! P5: CLEAR minimal progress checkpoint adapter (COSM-CLEAR `89ee1e9` UDS contract).
//!
//! IMPLEMENT-003 §1:
//! - Lock separation: `ClearCheckpointWorker` holds the queue mutex ONLY during
//!   enqueue/dequeue. External CLEAR UDS I/O runs completely unlocked so a slow or
//!   unresponsive CLEAR never stalls delivery.
//! - Boot-unique `operation_id` prefix prevents reuse across Relay restarts.
//! - `PendingTicket.target` verified against `COSM-CLEAR/src/lib.rs` `CanonicalId::hex()`
//!   (`hex_encode(&self.name)`).
//! - Processing results and drop/unknown/unavailable counters are retained and inspectable.

use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    Arc, Condvar, Mutex,
};
use std::thread::JoinHandle;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use zeroize::Zeroize;

use crate::core::ProgressMarker;

pub const MAX_CLEAR_HEADER_BYTES: usize = 4 * 1024;
pub const MAX_CLEAR_RESP_BYTES: usize = 64 * 1024;
pub const MAX_TRACKED_CLEAR_LOGS: usize = 4096;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CheckpointNotice {
    Queued { msg_seq: u64 },
    PendingAsync { msg_seq: u64, clear_pending_generation: u64 },
    RecordedDurable { msg_seq: u64, clear_confirmed_generation: u64 },
    QueueFullDropped { msg_seq: u64 },
    Unavailable { msg_seq: u64 },
    Unknown { msg_seq: u64 },
    Disabled,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckpointStats {
    pub queued: usize,
    pub accepted_async: u64,
    pub dropped: u64,
    pub unknown: u64,
    pub unavailable: u64,
}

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

fn generate_boot_prefix(base: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let pid = std::process::id();
    format!("{}-{}-{:x}", base, pid, nanos & 0xffff_ffff_ffff)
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
        let base_prefix = op_prefix.into();
        Ok(Self {
            socket_path,
            service_uid: service_uid.into(),
            credential,
            log_kind: log_kind.into(),
            op_prefix: generate_boot_prefix(&base_prefix),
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
    gen_by_dest: BTreeMap<String, u64>,
    op_seq: u64,
    pub dropped_count: u64,
    pub accepted_async_count: u64,
    pub unknown_count: u64,
    pub unavailable_count: u64,
}

#[cfg(unix)]
impl ClearCheckpointClient {
    pub fn new(config: ClearCheckpointConfig) -> Self {
        Self {
            config,
            gen_by_dest: BTreeMap::new(),
            op_seq: 0,
            dropped_count: 0,
            accepted_async_count: 0,
            unknown_count: 0,
            unavailable_count: 0,
        }
    }

    pub fn max_queue_len(&self) -> usize {
        self.config.max_queue_len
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
            let resp_bytes = read_frame(&mut stream, MAX_CLEAR_RESP_BYTES)?;
            let resp: IpcResp = serde_json::from_slice(&resp_bytes)
                .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "bad json"))?;
            if !resp.ok {
                return Ok(resp);
            }
            if resp.ready == Some(true) {
                write_frame(&mut stream, body.unwrap_or(&[]))?;
                let final_bytes = read_frame(&mut stream, MAX_CLEAR_RESP_BYTES)?;
                let final_resp: IpcResp = serde_json::from_slice(&final_bytes).map_err(|_| {
                    std::io::Error::new(std::io::ErrorKind::InvalidData, "bad final")
                })?;
                return Ok(final_resp);
            }
            Ok(resp)
        })();
        header.zeroize();
        res
    }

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

    fn send_one(&mut self, item: QueuedMarker) -> CheckpointNotice {
        let expected_gen = match self.gen_by_dest.get(&item.dest_log).copied() {
            Some(g) => g,
            None => match self.query_progress_position(&item.dest_log) {
                ProgressPosition::Known {
                    clear_generation, ..
                } => clear_generation,
                ProgressPosition::Unknown => {
                    self.unavailable_count += 1;
                    return CheckpointNotice::Unavailable {
                        msg_seq: item.marker.seq,
                    };
                }
            },
        };
        self.op_seq = self.op_seq.saturating_add(1);
        let op_id = format!("{}-{}", self.config.op_prefix, self.op_seq);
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
                match Self::validate_pending_ticket(resp.result.as_ref(), &target_hex, &op_id) {
                    Some(pending_gen) => {
                        self.record_generation(item.dest_log, pending_gen);
                        self.accepted_async_count += 1;
                        CheckpointNotice::PendingAsync {
                            msg_seq: item.marker.seq,
                            clear_pending_generation: pending_gen,
                        }
                    }
                    None => {
                        self.unknown_count += 1;
                        CheckpointNotice::Unknown {
                            msg_seq: item.marker.seq,
                        }
                    }
                }
            }
            Ok(_) => {
                self.unknown_count += 1;
                CheckpointNotice::Unknown {
                    msg_seq: item.marker.seq,
                }
            }
            Err(_) => {
                self.unavailable_count += 1;
                CheckpointNotice::Unavailable {
                    msg_seq: item.marker.seq,
                }
            }
        }
    }
}

/// Lock-separated background CLEAR checkpoint worker.
///
/// The queue mutex is held ONLY during enqueue/dequeue. External CLEAR UDS I/O
/// runs strictly outside any lock, so delivery never waits on CLEAR.
#[cfg(unix)]
pub struct ClearCheckpointWorker {
    queue: Arc<(Mutex<VecDeque<QueuedMarker>>, Condvar)>,
    max_queue_len: usize,
    stop: Arc<AtomicBool>,
    accepted_async: Arc<AtomicU64>,
    dropped: Arc<AtomicU64>,
    unknown: Arc<AtomicU64>,
    unavailable: Arc<AtomicU64>,
    last_notice: Arc<Mutex<Option<CheckpointNotice>>>,
    handle: Option<JoinHandle<()>>,
}

#[cfg(unix)]
impl ClearCheckpointWorker {
    pub fn start(mut client: ClearCheckpointClient) -> Self {
        let max_queue_len = client.max_queue_len();
        let queue = Arc::new((Mutex::new(VecDeque::new()), Condvar::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let accepted_async = Arc::new(AtomicU64::new(0));
        let dropped = Arc::new(AtomicU64::new(0));
        let unknown = Arc::new(AtomicU64::new(0));
        let unavailable = Arc::new(AtomicU64::new(0));
        let last_notice = Arc::new(Mutex::new(None));

        let q_bg = Arc::clone(&queue);
        let stop_bg = Arc::clone(&stop);
        let acc_bg = Arc::clone(&accepted_async);
        let unk_bg = Arc::clone(&unknown);
        let unav_bg = Arc::clone(&unavailable);
        let last_bg = Arc::clone(&last_notice);

        let handle = std::thread::spawn(move || loop {
            // 1. Acquire lock ONLY to pop one item.
            let next_item = {
                let (lock, cvar) = &*q_bg;
                let mut q = match lock.lock() {
                    Ok(g) => g,
                    Err(_) => break,
                };
                if q.is_empty() {
                    if stop_bg.load(Ordering::SeqCst) {
                        break;
                    }
                    let _ = cvar.wait_timeout(q, Duration::from_millis(50));
                    continue;
                }
                q.pop_front()
            };
            // 2. Perform external CLEAR UDS I/O completely UNLOCKED.
            if let Some(item) = next_item {
                let notice = client.send_one(item);
                match &notice {
                    CheckpointNotice::PendingAsync { .. } => {
                        acc_bg.fetch_add(1, Ordering::SeqCst);
                    }
                    CheckpointNotice::Unknown { .. } => {
                        unk_bg.fetch_add(1, Ordering::SeqCst);
                    }
                    CheckpointNotice::Unavailable { .. } => {
                        unav_bg.fetch_add(1, Ordering::SeqCst);
                    }
                    _ => {}
                }
                if let Ok(mut ln) = last_bg.lock() {
                    *ln = Some(notice);
                }
            }
        });

        Self {
            queue,
            max_queue_len,
            stop,
            accepted_async,
            dropped,
            unknown,
            unavailable,
            last_notice,
            handle: Some(handle),
        }
    }

    /// Non-blocking enqueue: holds the queue mutex only for the in-memory push.
    pub fn submit(&self, marker: ProgressMarker) -> CheckpointNotice {
        let dest_log = ClearCheckpointClient::log_name_for(&marker);
        let Ok(mut payload) = serde_json::to_vec(&marker) else {
            self.unavailable.fetch_add(1, Ordering::SeqCst);
            return CheckpointNotice::Unavailable { msg_seq: marker.seq };
        };
        payload.push(b'\n');
        let msg_seq = marker.seq;

        let (lock, cvar) = &*self.queue;
        let Ok(mut q) = lock.lock() else {
            self.unavailable.fetch_add(1, Ordering::SeqCst);
            return CheckpointNotice::Unavailable { msg_seq };
        };
        if q.len() >= self.max_queue_len {
            self.dropped.fetch_add(1, Ordering::SeqCst);
            return CheckpointNotice::QueueFullDropped { msg_seq };
        }
        q.push_back(QueuedMarker {
            dest_log,
            marker,
            payload,
        });
        cvar.notify_one();
        CheckpointNotice::Queued { msg_seq }
    }

    pub fn stats(&self) -> CheckpointStats {
        let queued = self.queue.0.lock().map(|q| q.len()).unwrap_or(0);
        CheckpointStats {
            queued,
            accepted_async: self.accepted_async.load(Ordering::SeqCst),
            dropped: self.dropped.load(Ordering::SeqCst),
            unknown: self.unknown.load(Ordering::SeqCst),
            unavailable: self.unavailable.load(Ordering::SeqCst),
        }
    }

    pub fn last_notice(&self) -> Option<CheckpointNotice> {
        self.last_notice.lock().ok().and_then(|g| g.clone())
    }
}

#[cfg(unix)]
impl Drop for ClearCheckpointWorker {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        self.queue.1.notify_all();
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}
