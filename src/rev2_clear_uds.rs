//! Real COSM-CLEAR Linux UDS adapter (Rev.2 §3.4 / COSM-CLEAR Rev.3 contract).
//!
//! Frame format (matching COSM-CLEAR commit 1735031e08f3251c9a185997ff4ffb70da3bbdb4):
//!   [u32 BE length][payload bytes]
//!
//! Sequence:
//!   1. Send JSON request header frame (max 4 KiB).
//!   2. Receive response header frame.
//!   3. For `append` with body_len > 0, wait for `{"ok":true,"ready":true}`
//!      before sending the raw opaque record bytes verbatim.
//!   4. Receive final JSON response frame and verify real Receipt fields
//!      (instance, target, operation_id, confirmed_generation, added_bytes, durable).
//!
//! No dependency on `core-dbd`, `TUFF-DB`, or any COSM-CLEAR Rust crate.

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::rev2_clear::{ClearAck, ClearSink};

pub const MAX_CLEAR_HEADER_BYTES: usize = 4 * 1024;
pub const MAX_CLEAR_BODY_BYTES: usize = 64 * 1024 * 1024;

#[derive(Clone, Debug)]
pub struct ClearUdsConfig {
    pub socket_path: PathBuf,
    pub auth_uid: String,
    pub auth_kind: String, // "service" (default for Relay)
    credential: String,
    pub log_kind: String, // "mcp" or "process"
    pub log_name: String,
    pub op_prefix: String,
    pub timeout: Duration,
}

impl Drop for ClearUdsConfig {
    fn drop(&mut self) {
        zeroize_string(&mut self.credential);
    }
}

fn zeroize_string(s: &mut String) {
    // Safety: overwriting UTF-8 bytes with ASCII NUL preserves valid UTF-8.
    let bytes = unsafe { s.as_bytes_mut() };
    for b in bytes.iter_mut() {
        unsafe { std::ptr::write_volatile(b, 0) };
    }
    std::sync::atomic::compiler_fence(std::sync::atomic::Ordering::SeqCst);
}

impl ClearUdsConfig {
    pub fn from_credential_file(
        socket_path: PathBuf,
        auth_uid: impl Into<String>,
        credential_file: &Path,
        log_kind: impl Into<String>,
        log_name: impl Into<String>,
        op_prefix: impl Into<String>,
    ) -> std::io::Result<Self> {
        let mut raw = std::fs::read(credential_file)?;
        while raw.last().is_some_and(|b| *b == b'\n' || *b == b'\r') {
            raw.pop();
        }
        let credential = String::from_utf8(raw)
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "utf8"))?;
        Ok(Self {
            socket_path,
            auth_uid: auth_uid.into(),
            auth_kind: "service".to_string(),
            credential,
            log_kind: log_kind.into(),
            log_name: log_name.into(),
            op_prefix: op_prefix.into(),
            timeout: Duration::from_secs(10),
        })
    }

    pub fn with_auth_kind(mut self, kind: impl Into<String>) -> Self {
        self.auth_kind = kind.into();
        self
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    pub fn target_hex(&self) -> String {
        self.log_name
            .as_bytes()
            .iter()
            .map(|b| format!("{:02x}", b))
            .collect()
    }
}

#[derive(Serialize)]
struct ClearIpcRequest<'a> {
    method: &'a str,
    auth_uid: &'a str,
    auth_kind: &'a str,
    credential: &'a str,
    kind: &'a str,
    name: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    expected_generation: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    operation_id: Option<&'a str>,
    body_len: usize,
}

#[derive(Debug, Deserialize)]
struct ClearIpcResponse {
    ok: bool,
    #[serde(default)]
    ready: Option<bool>,
    #[serde(default)]
    result: Option<serde_json::Value>,
    #[serde(default)]
    code: Option<i32>,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
pub struct ClearReceipt {
    pub instance: String,
    pub target: String,
    pub operation_id: String,
    pub confirmed_generation: u64,
    pub added_bytes: Option<u64>,
    pub durable: bool,
}

#[derive(Clone, Debug)]
struct PendingOpMeta {
    operation_id: String,
    expected_generation: u64,
    record_len: usize,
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
            "response frame too large",
        ));
    }
    let mut buf = vec![0u8; len];
    if len > 0 {
        r.read_exact(&mut buf)?;
    }
    Ok(buf)
}

#[cfg(unix)]
pub struct ClearUdsSink {
    config: ClearUdsConfig,
    target_hex: String,
    expected_instance: Option<String>,
    current_generation: u64,
    generation_initialized: bool,
    pending_ops: BTreeMap<u64, PendingOpMeta>,
    last_receipt: Option<ClearReceipt>,
}

#[cfg(unix)]
impl ClearUdsSink {
    pub fn new(config: ClearUdsConfig) -> Self {
        let target_hex = config.target_hex();
        Self {
            config,
            target_hex,
            expected_instance: None,
            current_generation: 0,
            generation_initialized: false,
            pending_ops: BTreeMap::new(),
            last_receipt: None,
        }
    }

    pub fn current_generation(&self) -> u64 {
        self.current_generation
    }

    pub fn expected_instance(&self) -> Option<&str> {
        self.expected_instance.as_deref()
    }

    pub fn last_receipt(&self) -> Option<&ClearReceipt> {
        self.last_receipt.as_ref()
    }

    fn exchange(
        &self,
        req: &ClearIpcRequest<'_>,
        body: Option<&[u8]>,
    ) -> std::io::Result<ClearIpcResponse> {
        use std::os::unix::net::UnixStream;
        let header = serde_json::to_vec(req)
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "serialize"))?;
        if header.len() > MAX_CLEAR_HEADER_BYTES {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "header exceeds 4 KiB",
            ));
        }
        let mut stream = UnixStream::connect(&self.config.socket_path)?;
        stream.set_read_timeout(Some(self.config.timeout))?;
        stream.set_write_timeout(Some(self.config.timeout))?;

        write_frame(&mut stream, &header)?;
        let resp_bytes = read_frame(&mut stream, 1024 * 1024)?;
        let resp: ClearIpcResponse = serde_json::from_slice(&resp_bytes)
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "bad json"))?;
        if !resp.ok {
            return Ok(resp);
        }
        if resp.ready == Some(true) {
            let payload = body.unwrap_or(&[]);
            if payload.len() > MAX_CLEAR_BODY_BYTES {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "body exceeds 64 MiB",
                ));
            }
            write_frame(&mut stream, payload)?;
            let final_bytes = read_frame(&mut stream, 1024 * 1024)?;
            let final_resp: ClearIpcResponse = serde_json::from_slice(&final_bytes)
                .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "bad final json"))?;
            return Ok(final_resp);
        }
        Ok(resp)
    }

    /// Query current generation from CLEAR via `status`.
    /// A NotFound (code 4) response means the log does not yet exist (generation 0).
    pub fn sync_generation(&mut self) -> Result<u64, ClearAck> {
        let req = ClearIpcRequest {
            method: "status",
            auth_uid: &self.config.auth_uid,
            auth_kind: &self.config.auth_kind,
            credential: &self.config.credential,
            kind: &self.config.log_kind,
            name: &self.config.log_name,
            expected_generation: None,
            operation_id: None,
            body_len: 0,
        };
        let resp = match self.exchange(&req, None) {
            Ok(r) => r,
            Err(_) => return Err(ClearAck::Unknown),
        };
        if !resp.ok {
            return match resp.code {
                Some(4) => {
                    self.current_generation = 0;
                    self.generation_initialized = true;
                    Ok(0)
                }
                Some(3) | Some(6) | Some(7) | Some(10) => Err(ClearAck::Failed),
                _ => Err(ClearAck::Unknown),
            };
        }
        let gen = resp
            .result
            .as_ref()
            .and_then(|v| v.get("generation"))
            .and_then(|v| v.as_u64())
            .ok_or(ClearAck::Unknown)?;
        self.current_generation = gen;
        self.generation_initialized = true;
        Ok(gen)
    }

    fn verify_receipt(
        &mut self,
        receipt: ClearReceipt,
        expected_op_id: &str,
        expected_gen: u64,
        expected_added: Option<u64>,
    ) -> bool {
        if !receipt.durable {
            return false;
        }
        if receipt.target != self.target_hex {
            return false;
        }
        if receipt.operation_id != expected_op_id {
            return false;
        }
        if receipt.confirmed_generation != expected_gen {
            return false;
        }
        if let Some(added) = expected_added {
            if receipt.added_bytes != Some(added) {
                return false;
            }
        }
        if let Some(ref inst) = self.expected_instance {
            if &receipt.instance != inst {
                return false;
            }
        } else {
            self.expected_instance = Some(receipt.instance.clone());
        }
        self.current_generation = receipt.confirmed_generation;
        self.last_receipt = Some(receipt);
        true
    }
}

#[cfg(unix)]
impl ClearSink for ClearUdsSink {
    fn submit(&mut self, seq: u64, record: &[u8]) -> ClearAck {
        if record.len() > MAX_CLEAR_BODY_BYTES {
            return ClearAck::Failed;
        }
        if !self.generation_initialized {
            if let Err(ack) = self.sync_generation() {
                return ack;
            }
        }
        let op_id = self
            .pending_ops
            .get(&seq)
            .map(|m| m.operation_id.clone())
            .unwrap_or_else(|| format!("{}-seq-{}", self.config.op_prefix, seq));
        let expected_gen = self.current_generation;
        let next_gen = match expected_gen.checked_add(1) {
            Some(g) => g,
            None => return ClearAck::Failed,
        };
        self.pending_ops.insert(
            seq,
            PendingOpMeta {
                operation_id: op_id.clone(),
                expected_generation: expected_gen,
                record_len: record.len(),
            },
        );

        let req = ClearIpcRequest {
            method: "append",
            auth_uid: &self.config.auth_uid,
            auth_kind: &self.config.auth_kind,
            credential: &self.config.credential,
            kind: &self.config.log_kind,
            name: &self.config.log_name,
            expected_generation: Some(expected_gen),
            operation_id: Some(&op_id),
            body_len: record.len(),
        };
        let resp = match self.exchange(&req, Some(record)) {
            Ok(r) => r,
            Err(_) => return ClearAck::Unknown,
        };
        if resp.ok {
            let Some(val) = resp.result else {
                return ClearAck::Unknown;
            };
            let Ok(receipt) = serde_json::from_value::<ClearReceipt>(val) else {
                return ClearAck::Unknown;
            };
            if self.verify_receipt(receipt, &op_id, next_gen, Some(record.len() as u64)) {
                self.pending_ops.remove(&seq);
                ClearAck::Confirmed
            } else {
                ClearAck::Unknown
            }
        } else {
            match resp.code {
                // ALREADY_COMMITTED: confirm ONLY via receipt query matching exact metadata
                Some(12) => self.query(seq),
                // UNKNOWN_COMMIT or STALE: never blindly resubmit
                Some(8) | Some(9) => ClearAck::Unknown,
                // Deterministic pre-commit rejection
                Some(2) | Some(3) | Some(5) | Some(6) | Some(7) | Some(10) => {
                    self.pending_ops.remove(&seq);
                    ClearAck::Failed
                }
                _ => ClearAck::Unknown,
            }
        }
    }

    fn query(&mut self, seq: u64) -> ClearAck {
        let Some(meta) = self.pending_ops.get(&seq).cloned() else {
            return ClearAck::Unknown;
        };
        let expected_gen = match meta.expected_generation.checked_add(1) {
            Some(g) => g,
            None => return ClearAck::Unknown,
        };
        let req = ClearIpcRequest {
            method: "receipt",
            auth_uid: &self.config.auth_uid,
            auth_kind: &self.config.auth_kind,
            credential: &self.config.credential,
            kind: &self.config.log_kind,
            name: &self.config.log_name,
            expected_generation: None,
            operation_id: Some(&meta.operation_id),
            body_len: 0,
        };
        let resp = match self.exchange(&req, None) {
            Ok(r) => r,
            Err(_) => return ClearAck::Unknown,
        };
        if !resp.ok {
            return ClearAck::Unknown;
        }
        let Some(val) = resp.result else {
            return ClearAck::Unknown;
        };
        let Ok(receipt) = serde_json::from_value::<ClearReceipt>(val) else {
            return ClearAck::Unknown;
        };
        if self.verify_receipt(
            receipt,
            &meta.operation_id,
            expected_gen,
            Some(meta.record_len as u64),
        ) {
            self.pending_ops.remove(&seq);
            ClearAck::Confirmed
        } else {
            ClearAck::Unknown
        }
    }
}
