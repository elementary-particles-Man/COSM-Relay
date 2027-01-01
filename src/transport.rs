//! P3: COSM-Relay unified transport layer:
//! - Streamable HTTP MCP endpoint (routed strictly via configured `mcp.endpoint`)
//! - JSON-RPC 2.0 / TCP bidirectional transport adapter (backward-compatible)
//!
//! Both protocols share `RelaySharedState` and `dispatch_relay_method` directly
//! (single source of truth for `DeliveryKernel`, `PresenceRegistry`,
//! `RouteEntry`, `mailboxes`, `MlaStaging`, `ClearCheckpointWorker`, and `relay/sync`).

use std::collections::{BTreeMap, VecDeque};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::{
    atomic::{AtomicU64, AtomicUsize, Ordering},
    Arc, Mutex,
};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use crate::checkpoint::{CheckpointNotice, ClearCheckpointWorker};
use crate::core::{validate_langp_frame, DeliveryKernel, DeliveryOutcome, Direction};
use crate::gate::{LanGate, SubjectIdentity};
use crate::mcp_http::{handle_mcp_http_connection, is_http_prefix};
use crate::presence::{PresenceNotification, PresenceRegistry};
use crate::runtime::MAX_TRACKED_CONVS;
use crate::service_directory::ServiceDirectory;
use crate::staging::{LangTmpfsPort, MlaStaging};

pub const MAX_LINE_BYTES: usize = 128 * 1024;
pub const DEFAULT_MAX_CONNS: usize = 64;
pub const MAX_TRACKED_ROUTES: usize = 1024;
pub const MAX_MCP_INBOX_ITEMS: usize = 64;
pub const MAX_ACKED_TX_HISTORY: usize = 2048;
pub const DEFAULT_RECV_LIMIT: usize = 10;
pub const MAX_RECV_LIMIT: usize = 32;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RelayRpcRequest {
    pub jsonrpc: String,
    pub method: String,
    #[serde(default)]
    pub params: serde_json::Value,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DeliveryParams {
    pub conv: String,
    pub msg: String,
    pub from: String,
    pub to: String,
    pub frame_base64: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DeliveryReply {
    pub jsonrpc: String,
    pub ok: bool,
    pub outcome: DeliveryOutcome,
    #[serde(default)]
    pub frame_len: usize,
    #[serde(default)]
    pub seq: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub staging_release_error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub checkpoint_state: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delivery_stage: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub received_confirmed: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delivery_id: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum DeliveryTxState {
    Accepted,
    Fetched,
    Unknown,
    Delivered,
    Expired,
}

/// Metadata entry for a LangP frame waiting in MLA tmpfs for an MCP-pull recipient.
/// The frame body itself lives ONLY inside `MlaStaging` (no separate RAM/disk copy).
#[derive(Clone, Debug)]
pub(crate) struct McpInboxEntry {
    pub(crate) conv: String,
    pub(crate) msg: String,
    pub(crate) from: String,
    pub(crate) to: String,
    pub(crate) frame_len: usize,
    pub(crate) seq: u64,
    pub(crate) tx_id: String,
    pub(crate) state: DeliveryTxState,
}

/// Metadata-only record of committed (`Delivered`) or explicitly expired (`Expired`) deliveries.
/// NEVER stores message bodies.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct FinishedTxMeta {
    pub(crate) delivery_id: String,
    pub(crate) conv: String,
    pub(crate) msg: String,
    pub(crate) from: String,
    pub(crate) to: String,
    pub(crate) frame_len: usize,
    pub(crate) seq: u64,
    pub(crate) state: DeliveryTxState,
    pub(crate) outcome: DeliveryOutcome,
    pub(crate) released: bool,
    pub(crate) release_error: Option<String>,
}

pub(crate) struct FinishedTxLedger {
    pub(crate) map: BTreeMap<String, FinishedTxMeta>,
    pub(crate) order: VecDeque<String>,
    /// Metadata-only tracker for TCP deliveries whose ACK was lost (`Unknown`).
    /// Bodies remain inside MLA tmpfs until explicit resolution or `relay/expire`.
    pub(crate) uncommitted_tcp: BTreeMap<String, McpInboxEntry>,
}

impl FinishedTxLedger {
    pub(crate) fn new() -> Self {
        Self {
            map: BTreeMap::new(),
            order: VecDeque::new(),
            uncommitted_tcp: BTreeMap::new(),
        }
    }

    pub(crate) fn insert(&mut self, meta: FinishedTxMeta) {
        let key = meta.delivery_id.clone();
        if !self.map.contains_key(&key) {
            if self.order.len() >= MAX_ACKED_TX_HISTORY {
                if let Some(oldest) = self.order.pop_front() {
                    self.map.remove(&oldest);
                }
            }
            self.order.push_back(key.clone());
        }
        self.map.insert(key, meta);
    }

    pub(crate) fn track_unknown_tcp(&mut self, entry: McpInboxEntry) {
        if self.uncommitted_tcp.len() >= MAX_ACKED_TX_HISTORY {
            if let Some(oldest) = self.uncommitted_tcp.keys().next().cloned() {
                self.uncommitted_tcp.remove(&oldest);
            }
        }
        self.uncommitted_tcp.insert(entry.tx_id.clone(), entry);
    }
}

#[derive(Clone, Debug)]
pub(crate) struct McpInboxQueue {
    pub(crate) owner_session: String,
    pub(crate) items: VecDeque<McpInboxEntry>,
}

#[derive(Clone, Debug)]
pub(crate) struct RouteEntry {
    addr: SocketAddr,
    owner_session: Option<String>,
    is_static: bool,
}

pub(crate) type SubjectSlot = Arc<Mutex<Option<String>>>;

pub(crate) struct McpSessionEntry {
    pub(crate) subject_slot: SubjectSlot,
    pub(crate) last_active: Instant,
    pub(crate) in_flight_ops: usize,
}

pub struct RelaySharedState<P: LangTmpfsPort + 'static> {
    pub(crate) presence: Mutex<PresenceRegistry>,
    pub(crate) routes: Mutex<BTreeMap<String, RouteEntry>>,
    pub(crate) mailboxes: Mutex<BTreeMap<String, Vec<PresenceNotification>>>,
    pub(crate) last_seq: Mutex<BTreeMap<(String, String), u64>>,
    pub(crate) kernel: Mutex<DeliveryKernel>,
    pub(crate) gate: Arc<LanGate>,
    pub(crate) tx_gen: AtomicU64,
    pub(crate) session_gen: AtomicU64,
    pub(crate) boot_epoch: u64,
    pub(crate) staging: Option<Arc<MlaStaging<P>>>,
    #[cfg(unix)]
    pub(crate) checkpoint_worker: Option<Arc<ClearCheckpointWorker>>,
    pub(crate) forward_timeout: Duration,
    pub(crate) mcp_endpoint: String,
    pub(crate) mcp_public_url: String,
    pub(crate) mcp_session_idle_timeout: Duration,
    pub(crate) mcp_sessions: Mutex<BTreeMap<String, McpSessionEntry>>,
    pub(crate) mcp_inboxes: Mutex<BTreeMap<String, McpInboxQueue>>,
    pub(crate) finished_tx: Mutex<FinishedTxLedger>,
    pub(crate) service_directory: Arc<ServiceDirectory>,
}

impl<P: LangTmpfsPort + 'static> RelaySharedState<P> {
    pub(crate) fn next_session_id(&self, prefix: &str) -> String {
        format!(
            "{}-{:x}-{}",
            prefix,
            self.boot_epoch,
            self.session_gen.fetch_add(1, Ordering::SeqCst)
        )
    }
}

pub fn encode_b64(data: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(data.len().div_ceil(3) * 4);
    for chunk in data.chunks(3) {
        let b0 = chunk[0];
        let b1 = *chunk.get(1).unwrap_or(&0);
        let b2 = *chunk.get(2).unwrap_or(&0);
        out.push(TABLE[(b0 >> 2) as usize] as char);
        out.push(TABLE[(((b0 & 0x03) << 4) | (b1 >> 4)) as usize] as char);
        out.push(if chunk.len() > 1 {
            TABLE[(((b1 & 0x0f) << 2) | (b2 >> 6)) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[(b2 & 0x3f) as usize] as char
        } else {
            '='
        });
    }
    out
}

pub fn decode_b64(input: &str) -> Result<Vec<u8>, &'static str> {
    fn val(b: u8) -> Result<u8, &'static str> {
        match b {
            b'A'..=b'Z' => Ok(b - b'A'),
            b'a'..=b'z' => Ok(b - b'a' + 26),
            b'0'..=b'9' => Ok(b - b'0' + 52),
            b'+' => Ok(62),
            b'/' => Ok(63),
            _ => Err("invalid_base64_char"),
        }
    }
    let bytes: Vec<u8> = input
        .bytes()
        .filter(|b| !b.is_ascii_whitespace())
        .collect();
    if !bytes.len().is_multiple_of(4) {
        return Err("invalid_base64_length");
    }
    let mut out = Vec::with_capacity(bytes.len() / 4 * 3);
    for chunk in bytes.chunks(4) {
        let a = val(chunk[0])?;
        let b = val(chunk[1])?;
        out.push((a << 2) | (b >> 4));
        if chunk[2] != b'=' {
            let c = val(chunk[2])?;
            out.push(((b & 0x0f) << 4) | (c >> 2));
            if chunk[3] != b'=' {
                let d = val(chunk[3])?;
                out.push(((c & 0x03) << 6) | d);
            }
        }
    }
    Ok(out)
}

pub fn send_frame_tcp(
    dest: SocketAddr,
    conv: &str,
    msg: &str,
    from: &str,
    to: &str,
    frame: &[u8],
    timeout: Duration,
) -> DeliveryOutcome {
    let Ok(mut stream) = TcpStream::connect_timeout(&dest, timeout) else {
        return DeliveryOutcome::NotDelivered;
    };
    let _ = stream.set_read_timeout(Some(timeout));
    let _ = stream.set_write_timeout(Some(timeout));

    let req = serde_json::json!({
        "jsonrpc": "2.0",
        "method": "relay/deliver",
        "params": {
            "conv": conv,
            "msg": msg,
            "from": from,
            "to": to,
            "frame_base64": encode_b64(frame),
        }
    });
    let Ok(mut line) = serde_json::to_vec(&req) else {
        return DeliveryOutcome::NotDelivered;
    };
    line.push(b'\n');

    if stream.write_all(&line).is_err() || stream.flush().is_err() {
        return DeliveryOutcome::Unknown;
    }

    let mut reader = BufReader::new(stream);
    let mut reply_buf = Vec::new();
    match reader
        .by_ref()
        .take(MAX_LINE_BYTES as u64)
        .read_until(b'\n', &mut reply_buf)
    {
        Ok(0) | Err(_) => DeliveryOutcome::Unknown,
        Ok(_) => match serde_json::from_slice::<DeliveryReply>(&reply_buf) {
            Ok(rep) if rep.ok && rep.frame_len == frame.len() => rep.outcome,
            _ => DeliveryOutcome::Unknown,
        },
    }
}

pub(crate) fn release_session<P: LangTmpfsPort + 'static>(
    state: &RelaySharedState<P>,
    session_id: &str,
    subject_id: Option<&str>,
) {
    release_session_with_reason(state, session_id, subject_id, "left");
}

pub(crate) fn release_session_with_reason<P: LangTmpfsPort + 'static>(
    state: &RelaySharedState<P>,
    session_id: &str,
    subject_id: Option<&str>,
    reason: &str,
) {
    let mut left_actor: Option<(String, String)> = None;
    if let Ok(mut p) = state.presence.lock() {
        let sid_subj = p.subject_id_of(session_id);
        let sid_nick = p.effective_nickname(session_id);
        if p.disconnect(session_id) {
            if let (Some(subj), Some(nick)) = (sid_subj, sid_nick) {
                if !p.has_subject(&subj) {
                    left_actor = Some((subj, nick));
                }
            }
        }
    }
    if let Some((ref subj, ref nick)) = left_actor {
        let notices = state
            .presence
            .lock()
            .map(|p| p.lifecycle_notices(subj, nick, reason))
            .unwrap_or_default();
        deliver_notice_to_mailboxes(&state.mailboxes, &notices);
    }
    if let Ok(mut rm) = state.routes.lock() {
        rm.retain(|_, entry| entry.owner_session.as_deref() != Some(session_id));
    }
    // Detach session ownership from any MCP-pull inbox WITHOUT releasing uncommitted
    // MLA tmpfs frames. Session lifetime is decoupled from uncommitted delivery lifetime;
    // only explicit `relay/ack` or explicit `relay/expire` releases uncommitted bodies.
    if let Ok(mut inboxes) = state.mcp_inboxes.lock() {
        for q in inboxes.values_mut() {
            if q.owner_session == session_id {
                q.owner_session.clear();
            }
        }
    }
    if let Some(subj) = subject_id {
        if let Ok(mut nb) = state.mailboxes.lock() {
            nb.remove(subj);
        }
    }
}

/// RAII guard for TCP sessions: releases presence, dynamic routes, and notice mailbox.
struct SessionGuard<P: LangTmpfsPort + 'static> {
    state: Arc<RelaySharedState<P>>,
    session_id: String,
    subject_id: Arc<Mutex<Option<String>>>,
}

impl<P: LangTmpfsPort + 'static> Drop for SessionGuard<P> {
    fn drop(&mut self) {
        let subj = self.subject_id.lock().ok().and_then(|g| g.clone());
        release_session(&self.state, &self.session_id, subj.as_deref());
    }
}

pub struct ProductServerConfig {
    pub bind_addr: SocketAddr,
    pub gate: Arc<LanGate>,
    pub routes: BTreeMap<String, SocketAddr>,
    pub max_conns: usize,
    pub max_in_flight_bytes: usize,
    pub forward_timeout: Duration,
    pub mcp_endpoint: String,
    pub mcp_public_url: String,
    pub mcp_session_idle_timeout: Duration,
    pub service_directory: Arc<ServiceDirectory>,
}

pub(crate) fn reap_expired_mcp_sessions<P: LangTmpfsPort + 'static>(
    state: &RelaySharedState<P>,
) -> usize {
    let now = Instant::now();
    let expired: Vec<(String, Option<String>)> = {
        let Ok(mut sessions) = state.mcp_sessions.lock() else {
            return 0;
        };
        let to_remove: Vec<String> = sessions
            .iter()
            .filter(|(_, entry)| {
                entry.in_flight_ops == 0
                    && now.duration_since(entry.last_active) >= state.mcp_session_idle_timeout
            })
            .map(|(sid, _)| sid.clone())
            .collect();
        let mut out = Vec::with_capacity(to_remove.len());
        for sid in to_remove {
            if let Some(entry) = sessions.remove(&sid) {
                let subj = entry.subject_slot.lock().ok().and_then(|g| g.clone());
                out.push((sid, subj));
            }
        }
        out
    };
    let count = expired.len();
    for (sid, subj) in expired {
        release_session_with_reason(state, &sid, subj.as_deref(), "expired");
    }
    count
}

fn deliver_notice_to_mailboxes(
    mailboxes: &Mutex<BTreeMap<String, Vec<PresenceNotification>>>,
    notices: &[PresenceNotification],
) {
    if notices.is_empty() {
        return;
    }
    if let Ok(mut mb) = mailboxes.lock() {
        for n in notices {
            let entry = mb.entry(n.target_subject_id.clone()).or_default();
            if entry.len() < 64 {
                entry.push(n.clone());
            }
        }
    }
}

fn roster_members<P: LangTmpfsPort + 'static>(
    state: &RelaySharedState<P>,
) -> Vec<crate::presence::PresenceMemberView> {
    let tcp_keys: std::collections::BTreeSet<String> = state
        .routes
        .lock()
        .map(|rm| rm.keys().cloned().collect())
        .unwrap_or_default();
    let mcp_keys: std::collections::BTreeSet<String> = state
        .mcp_inboxes
        .lock()
        .map(|im| im.keys().cloned().collect())
        .unwrap_or_default();
    state
        .presence
        .lock()
        .map(|p| p.list_members(|subj| tcp_keys.contains(subj) || mcp_keys.contains(subj)))
        .unwrap_or_default()
}

/// Single unified product dispatcher shared by both TCP JSON-RPC 2.0 and
/// Streamable HTTP MCP `tools/call`.
pub(crate) fn dispatch_relay_method<P: LangTmpfsPort + 'static>(
    state: &Arc<RelaySharedState<P>>,
    session_id: &str,
    subj_slot: &Arc<Mutex<Option<String>>>,
    method: &str,
    params: &serde_json::Value,
) -> serde_json::Value {
    match method {
        "relay/register" => {
            let subj = params
                .get("subject_id")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            if subj.is_empty() {
                return serde_json::json!({"jsonrpc":"2.0","ok":false,"error":"missing_subject_id"});
            }
            let mut route_err: Option<&'static str> = None;
            if let Some(ep) = params.get("endpoint").and_then(|v| v.as_str()) {
                match ep.parse::<SocketAddr>() {
                    Ok(addr) => {
                        if !state.gate.allow_peer(addr.ip()) {
                            route_err = Some("route_gate_denied");
                        } else if let Ok(mut rm) = state.routes.lock() {
                            if let Some(existing) = rm.get(&subj) {
                                if existing.is_static
                                    || existing.owner_session.as_deref() != Some(session_id)
                                {
                                    route_err = Some("route_conflict");
                                } else {
                                    rm.insert(
                                        subj.clone(),
                                        RouteEntry {
                                            addr,
                                            owner_session: Some(session_id.to_string()),
                                            is_static: false,
                                        },
                                    );
                                }
                            } else if rm.len() < MAX_TRACKED_ROUTES {
                                rm.insert(
                                    subj.clone(),
                                    RouteEntry {
                                        addr,
                                        owner_session: Some(session_id.to_string()),
                                        is_static: false,
                                    },
                                );
                            } else {
                                route_err = Some("route_table_full");
                            }
                        }
                    }
                    Err(_) => route_err = Some("invalid_endpoint"),
                }
            }
            if let Some(err) = route_err {
                return serde_json::json!({"jsonrpc":"2.0","ok":false,"error":err});
            }
            // If no TCP endpoint is provided, register as an MCP-pull deliverable subject.
            let has_endpoint = params.get("endpoint").and_then(|v| v.as_str()).is_some();
            if !has_endpoint && state.staging.is_some() {
                if let Ok(mut inboxes) = state.mcp_inboxes.lock() {
                    let entry = inboxes.entry(subj.clone()).or_insert_with(|| McpInboxQueue {
                        owner_session: session_id.to_string(),
                        items: VecDeque::new(),
                    });
                    entry.owner_session = session_id.to_string();
                }
            }
            let nick = params
                .get("nickname")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string());
            let op_label = params
                .get("operator_label")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string());
            if let Ok(mut sl) = subj_slot.lock() {
                *sl = Some(subj.clone());
            }
            let identity = SubjectIdentity::SelfDeclared(subj.clone());
            let (notices, eff_nick, snap, joined_notices) = state
                .presence
                .lock()
                .map(|mut p| {
                    let already_present = p.has_subject(&subj);
                    let n = p.connect(session_id.to_string(), &identity, nick, op_label);
                    let en = p.effective_nickname(session_id);
                    let s = p.snapshot();
                    let j = if !already_present {
                        p.lifecycle_notices(&subj, en.as_deref().unwrap_or(&subj), "joined")
                    } else {
                        Vec::new()
                    };
                    (n, en, s, j)
                })
                .unwrap_or_default();
            deliver_notice_to_mailboxes(&state.mailboxes, &notices);
            deliver_notice_to_mailboxes(&state.mailboxes, &joined_notices);
            let members = roster_members(state);
            serde_json::json!({
                "jsonrpc": "2.0",
                "ok": true,
                "session_id": session_id,
                "verified": false,
                "nickname": eff_nick,
                "notices": notices,
                "presence": snap,
                "members": members,
            })
        }
        "relay/roster" => {
            let snap = state
                .presence
                .lock()
                .map(|p| p.snapshot())
                .unwrap_or_default();
            let members = roster_members(state);
            serde_json::json!({
                "jsonrpc": "2.0",
                "ok": true,
                "presence": snap,
                "members": members,
            })
        }
        "relay/recv" => {
            // Non-destructive fetch (IMPLEMENT-007):
            // - Does NOT remove items from the queue.
            // - Does NOT release MLA tmpfs staging bodies.
            // - Marks fetched items as `Fetched` (NOT `Delivered`).
            // - Commit happens exclusively on explicit `relay/ack`.
            let subj_opt = subj_slot.lock().ok().and_then(|g| g.clone());
            let Some(subj) = subj_opt else {
                return serde_json::json!({"jsonrpc":"2.0","ok":false,"error":"subject_not_registered"});
            };
            let max_items = params
                .get("max_items")
                .and_then(|v| v.as_u64())
                .map(|v| (v as usize).clamp(1, MAX_RECV_LIMIT))
                .unwrap_or(DEFAULT_RECV_LIMIT);
            let snapshot: Vec<McpInboxEntry> = if let Ok(mut inboxes) = state.mcp_inboxes.lock() {
                if let Some(q) = inboxes.get_mut(&subj) {
                    if q.owner_session != session_id {
                        return serde_json::json!({"jsonrpc":"2.0","ok":false,"error":"not_inbox_owner"});
                    }
                    let mut out = Vec::with_capacity(q.items.len().min(max_items));
                    for item in q.items.iter_mut().take(max_items) {
                        item.state = DeliveryTxState::Fetched;
                        out.push(item.clone());
                    }
                    out
                } else {
                    Vec::new()
                }
            } else {
                Vec::new()
            };
            let mut messages = Vec::with_capacity(snapshot.len());
            let mut errors = Vec::new();
            for item in snapshot {
                let frame_res = state
                    .staging
                    .as_ref()
                    .ok_or_else(|| "mla_not_configured".to_string())
                    .and_then(|mla| {
                        mla.read_tx(&item.tx_id, item.frame_len as u64)
                            .map_err(|e| format!("{:?}", e))
                    });
                match frame_res {
                    Ok(raw) => {
                        messages.push(serde_json::json!({
                            "delivery_id": item.tx_id,
                            "conv": item.conv,
                            "msg": item.msg,
                            "from": item.from,
                            "to": item.to,
                            "frame_len": raw.len(),
                            "seq": item.seq,
                            "state": "Fetched",
                            "frame_base64": encode_b64(&raw),
                            "received_confirmed": false,
                        }));
                    }
                    Err(err) => {
                        errors.push(format!("read_error:{}:{}", item.tx_id, err));
                    }
                }
            }
            serde_json::json!({
                "jsonrpc": "2.0",
                "ok": true,
                "messages": messages,
                "received_confirmed": false,
                "delivery_stage": "fetched_uncommitted",
                "errors": errors,
            })
        }
        "relay/ack" => {
            let subj_opt = subj_slot.lock().ok().and_then(|g| g.clone());
            let Some(subj) = subj_opt else {
                return serde_json::json!({"jsonrpc":"2.0","ok":false,"error":"subject_not_registered"});
            };
            let delivery_id = params
                .get("delivery_id")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .trim();
            if delivery_id.is_empty() {
                return serde_json::json!({"jsonrpc":"2.0","ok":false,"error":"missing_delivery_id"});
            }

            // Atomic lock order: ALWAYS `mcp_inboxes` -> `finished_tx`.
            // Zero visibility gap between queue removal and ledger insertion.
            let ack_result = {
                let Ok(mut inboxes) = state.mcp_inboxes.lock() else {
                    return serde_json::json!({"jsonrpc":"2.0","ok":false,"error":"inbox_lock_failed"});
                };
                let Ok(mut fin) = state.finished_tx.lock() else {
                    return serde_json::json!({"jsonrpc":"2.0","ok":false,"error":"ledger_lock_failed"});
                };

                // 1. Check already finished ledger (idempotency & accurate release reporting).
                if let Some(meta) = fin.map.get(delivery_id) {
                    if meta.to != subj {
                        return serde_json::json!({
                            "jsonrpc": "2.0",
                            "ok": false,
                            "error": "forbidden_not_recipient"
                        });
                    }
                    return match meta.state {
                        DeliveryTxState::Delivered => serde_json::json!({
                            "jsonrpc": "2.0",
                            "ok": true,
                            "idempotent": true,
                            "delivery_id": meta.delivery_id,
                            "conv": meta.conv,
                            "msg": meta.msg,
                            "seq": meta.seq,
                            "outcome": DeliveryOutcome::Delivered,
                            "state": "Delivered",
                            "received_confirmed": true,
                            "released": meta.released,
                            "body_retained": !meta.released,
                            "staging_release_error": meta.release_error,
                        }),
                        DeliveryTxState::Expired => serde_json::json!({
                            "jsonrpc": "2.0",
                            "ok": false,
                            "error": "delivery_expired",
                            "delivery_id": meta.delivery_id,
                            "outcome": DeliveryOutcome::NotDelivered,
                            "state": "Expired",
                            "received_confirmed": false,
                            "released": meta.released,
                            "body_retained": !meta.released,
                            "staging_release_error": meta.release_error,
                        }),
                        _ => serde_json::json!({"jsonrpc":"2.0","ok":false,"error":"invalid_state"}),
                    };
                }

                // 2. Locate pending delivery in MCP inboxes and verify recipient + active session.
                let mut found: Option<Result<McpInboxEntry, &'static str>> = None;
                for (dest_subj, q) in inboxes.iter_mut() {
                    if let Some(pos) = q.items.iter().position(|it| it.tx_id == delivery_id) {
                        if dest_subj != &subj {
                            found = Some(Err("forbidden_not_recipient"));
                        } else if q.owner_session != session_id {
                            found = Some(Err("stale_or_detached_session"));
                        } else {
                            let item = q.items.remove(pos).unwrap();
                            found = Some(Ok(item));
                        }
                        break;
                    }
                }
                let item = match found.unwrap_or(Err("delivery_not_found")) {
                    Ok(it) => it,
                    Err(err) => {
                        return serde_json::json!({
                            "jsonrpc": "2.0",
                            "ok": false,
                            "error": err,
                            "delivery_id": delivery_id,
                        });
                    }
                };

                // 3. Release MLA tmpfs once & record exact release outcome atomically under both locks.
                let release_err = state
                    .staging
                    .as_ref()
                    .and_then(|mla| mla.release_tx(&item.tx_id).err())
                    .map(|e| format!("{:?}", e));
                let released = release_err.is_none();
                fin.insert(FinishedTxMeta {
                    delivery_id: item.tx_id.clone(),
                    conv: item.conv.clone(),
                    msg: item.msg.clone(),
                    from: item.from.clone(),
                    to: item.to.clone(),
                    frame_len: item.frame_len,
                    seq: item.seq,
                    state: DeliveryTxState::Delivered,
                    outcome: DeliveryOutcome::Delivered,
                    released,
                    release_error: release_err.clone(),
                });
                (item, released, release_err)
            };
            let (item, released, release_err) = ack_result;

            if let Ok(mut m) = state.last_seq.lock() {
                let key = (item.to.clone(), item.conv.clone());
                if !m.contains_key(&key) && m.len() >= MAX_TRACKED_CONVS {
                    if let Some(oldest) = m.keys().next().cloned() {
                        m.remove(&oldest);
                    }
                }
                m.insert(key, item.seq);
            }
            #[cfg(unix)]
            let cp_state = state.checkpoint_worker.as_ref().map(|worker| {
                let marker = crate::core::ProgressMarker {
                    v: 1,
                    conv: item.conv.clone(),
                    msg: item.msg.clone(),
                    seq: item.seq,
                    dir: Direction::Outbound,
                    from: item.from.clone(),
                    to: item.to.clone(),
                    state: DeliveryOutcome::Delivered,
                    frame_len: item.frame_len,
                };
                match worker.submit(marker) {
                    CheckpointNotice::Queued { .. } => "queued".to_string(),
                    CheckpointNotice::QueueFullDropped { .. } => "queue_full_dropped".to_string(),
                    CheckpointNotice::Unavailable { .. } => "unavailable".to_string(),
                    _ => "other".to_string(),
                }
            });
            #[cfg(not(unix))]
            let cp_state: Option<String> = None;

            serde_json::json!({
                "jsonrpc": "2.0",
                "ok": true,
                "idempotent": false,
                "delivery_id": item.tx_id,
                "conv": item.conv,
                "msg": item.msg,
                "seq": item.seq,
                "outcome": DeliveryOutcome::Delivered,
                "state": "Delivered",
                "received_confirmed": true,
                "released": released,
                "body_retained": !released,
                "staging_release_error": release_err,
                "checkpoint_state": cp_state,
            })
        }
        "relay/expire" => {
            let delivery_id = params
                .get("delivery_id")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .trim();
            if delivery_id.is_empty() {
                return serde_json::json!({"jsonrpc":"2.0","ok":false,"error":"missing_delivery_id"});
            }
            // Atomic lock order: ALWAYS `mcp_inboxes` -> `finished_tx`.
            let Ok(mut inboxes) = state.mcp_inboxes.lock() else {
                return serde_json::json!({"jsonrpc":"2.0","ok":false,"error":"inbox_lock_failed"});
            };
            let Ok(mut fin) = state.finished_tx.lock() else {
                return serde_json::json!({"jsonrpc":"2.0","ok":false,"error":"ledger_lock_failed"});
            };
            let mut found = None;
            for q in inboxes.values_mut() {
                if let Some(pos) = q.items.iter().position(|it| it.tx_id == delivery_id) {
                    found = q.items.remove(pos);
                    break;
                }
            }
            if found.is_none() {
                found = fin.uncommitted_tcp.remove(delivery_id);
            }
            let Some(item) = found else {
                return serde_json::json!({
                    "jsonrpc": "2.0",
                    "ok": false,
                    "error": "delivery_not_found_or_finished",
                    "delivery_id": delivery_id,
                });
            };
            let release_err = state
                .staging
                .as_ref()
                .and_then(|mla| mla.release_tx(&item.tx_id).err())
                .map(|e| format!("{:?}", e));
            let released = release_err.is_none();
            fin.insert(FinishedTxMeta {
                delivery_id: item.tx_id.clone(),
                conv: item.conv.clone(),
                msg: item.msg.clone(),
                from: item.from.clone(),
                to: item.to.clone(),
                frame_len: item.frame_len,
                seq: item.seq,
                state: DeliveryTxState::Expired,
                outcome: DeliveryOutcome::NotDelivered,
                released,
                release_error: release_err.clone(),
            });
            serde_json::json!({
                "jsonrpc": "2.0",
                "ok": true,
                "delivery_id": item.tx_id,
                "outcome": DeliveryOutcome::NotDelivered,
                "state": "Expired",
                "released": released,
                "body_retained": !released,
                "staging_release_error": release_err,
            })
        }
        "relay/tx_status" => {
            let delivery_id = params
                .get("delivery_id")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .trim();
            if delivery_id.is_empty() {
                return serde_json::json!({"jsonrpc":"2.0","ok":false,"error":"missing_delivery_id"});
            }
            // Atomic snapshot lock order: ALWAYS `mcp_inboxes` -> `finished_tx`.
            let Ok(inboxes) = state.mcp_inboxes.lock() else {
                return serde_json::json!({"jsonrpc":"2.0","ok":false,"error":"inbox_lock_failed"});
            };
            let Ok(fin) = state.finished_tx.lock() else {
                return serde_json::json!({"jsonrpc":"2.0","ok":false,"error":"ledger_lock_failed"});
            };
            if let Some(meta) = fin.map.get(delivery_id) {
                return serde_json::json!({
                    "jsonrpc": "2.0",
                    "ok": true,
                    "delivery_id": meta.delivery_id,
                    "conv": meta.conv,
                    "msg": meta.msg,
                    "from": meta.from,
                    "to": meta.to,
                    "seq": meta.seq,
                    "outcome": meta.outcome,
                    "state": meta.state,
                    "released": meta.released,
                    "body_retained": !meta.released,
                    "staging_release_error": meta.release_error,
                });
            }
            if let Some(item) = fin.uncommitted_tcp.get(delivery_id) {
                return serde_json::json!({
                    "jsonrpc": "2.0",
                    "ok": true,
                    "delivery_id": item.tx_id,
                    "conv": item.conv,
                    "msg": item.msg,
                    "from": item.from,
                    "to": item.to,
                    "seq": item.seq,
                    "outcome": DeliveryOutcome::Unknown,
                    "state": item.state,
                    "released": false,
                    "body_retained": true,
                });
            }
            for q in inboxes.values() {
                if let Some(item) = q.items.iter().find(|it| it.tx_id == delivery_id) {
                    return serde_json::json!({
                        "jsonrpc": "2.0",
                        "ok": true,
                        "delivery_id": item.tx_id,
                        "conv": item.conv,
                        "msg": item.msg,
                        "from": item.from,
                        "to": item.to,
                        "seq": item.seq,
                        "outcome": DeliveryOutcome::Accepted,
                        "state": item.state,
                        "released": false,
                        "body_retained": true,
                    });
                }
            }
            serde_json::json!({
                "jsonrpc": "2.0",
                "ok": true,
                "delivery_id": delivery_id,
                "state": "NotFound",
                "body_retained": false,
            })
        }
        "relay/nickname" => {
            let nick = params
                .get("nickname")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string());
            let (notices, eff_nick) = state
                .presence
                .lock()
                .map(|mut p| {
                    let n = p.update_nickname(session_id, nick, None);
                    let en = p.effective_nickname(session_id);
                    (n, en)
                })
                .unwrap_or_default();
            deliver_notice_to_mailboxes(&state.mailboxes, &notices);
            serde_json::json!({
                "jsonrpc": "2.0",
                "ok": true,
                "nickname": eff_nick,
                "notices": notices,
            })
        }
        "relay/poll_notices" => {
            let subj_opt = subj_slot.lock().ok().and_then(|g| g.clone());
            let my_notices = subj_opt
                .and_then(|s| state.mailboxes.lock().ok().and_then(|mut mb| mb.remove(&s)))
                .unwrap_or_default();
            serde_json::json!({
                "jsonrpc": "2.0",
                "ok": true,
                "notices": my_notices,
            })
        }
        "relay/sync" => {
            let dest = params.get("to").and_then(|v| v.as_str()).unwrap_or("");
            let conv = params.get("conv").and_then(|v| v.as_str()).unwrap_or("");
            let peer_known = params
                .get("peer_known_seq")
                .and_then(|v| v.as_u64())
                .unwrap_or(0);
            let remembered = state
                .last_seq
                .lock()
                .ok()
                .and_then(|m| m.get(&(dest.to_string(), conv.to_string())).copied());
            let suggested = match remembered {
                Some(r) => peer_known.min(r).saturating_add(1),
                None => peer_known.saturating_add(1),
            };
            serde_json::json!({
                "jsonrpc": "2.0",
                "ok": true,
                "conv": conv,
                "peer_known_seq": peer_known,
                "relay_remembered_seq": remembered,
                "suggested_resume_seq": suggested,
                "auto_resend": false,
            })
        }
        "relay/status" => {
            let snap = state
                .presence
                .lock()
                .map(|p| p.snapshot())
                .unwrap_or_default();
            let cur_inflight = state
                .kernel
                .lock()
                .map(|k| k.in_flight_bytes())
                .unwrap_or(0);
            let route_count = state.routes.lock().map(|r| r.len()).unwrap_or(0);
            let mla_status = state.staging.as_ref().map(|s| {
                let st = s.status();
                serde_json::json!({
                    "capacity_bytes": st.capacity_bytes,
                    "used_bytes": st.used_bytes,
                    "allocation_count": st.allocation_count,
                    "is_tmpfs": st.is_tmpfs,
                })
            });
            #[cfg(unix)]
            let cp_stats = state.checkpoint_worker.as_ref().map(|w| w.stats());
            #[cfg(not(unix))]
            let cp_stats: Option<()> = None;
            let mcp_session_count = state.mcp_sessions.lock().map(|m| m.len()).unwrap_or(0);
            serde_json::json!({
                "jsonrpc": "2.0",
                "ok": true,
                "mcp_endpoint": state.mcp_endpoint,
                "mcp_public_url": state.mcp_public_url,
                "mcp_sessions": mcp_session_count,
                "presence": snap,
                "routes": route_count,
                "in_flight_bytes": cur_inflight,
                "mla": mla_status,
                "checkpoint": cp_stats,
            })
        }
        "relay/deliver" => {
            let Ok(dparams) = serde_json::from_value::<DeliveryParams>(params.clone()) else {
                return serde_json::json!({"jsonrpc":"2.0","ok":false,"outcome":"NotDelivered","error":"bad_params"});
            };
            let Ok(frame) = decode_b64(&dparams.frame_base64) else {
                return serde_json::json!({"jsonrpc":"2.0","ok":false,"outcome":"NotDelivered","error":"bad_base64"});
            };
            if validate_langp_frame(&frame).is_err() {
                return serde_json::json!({"jsonrpc":"2.0","ok":false,"outcome":"NotDelivered","error":"invalid_langp_frame"});
            }
            let dest_addr = state
                .routes
                .lock()
                .ok()
                .and_then(|rm| rm.get(&dparams.to).map(|e| e.addr));
            let Some(target_addr) = dest_addr else {
                // Check if destination is a registered MCP-pull subject (body stored in MLA tmpfs).
                let has_mcp_inbox = state
                    .mcp_inboxes
                    .lock()
                    .ok()
                    .is_some_and(|im| im.contains_key(&dparams.to));
                if has_mcp_inbox {
                    let Some(ref mla) = state.staging else {
                        return serde_json::to_value(DeliveryReply {
                            jsonrpc: "2.0".into(),
                            ok: false,
                            outcome: DeliveryOutcome::NotDelivered,
                            frame_len: frame.len(),
                            seq: 0,
                            error: Some("mla_not_configured".into()),
                            staging_release_error: None,
                            checkpoint_state: None,
                            delivery_stage: None,
                            received_confirmed: Some(false),
                            delivery_id: None,
                        })
                        .unwrap();
                    };
                    let seq = state.tx_gen.fetch_add(1, Ordering::SeqCst);
                    let tx_id = format!("tx-{:x}-{}", state.boot_epoch, seq);
                    if let Err(err) = mla.stage_tx(&tx_id, &frame) {
                        return serde_json::to_value(DeliveryReply {
                            jsonrpc: "2.0".into(),
                            ok: false,
                            outcome: DeliveryOutcome::NotDelivered,
                            frame_len: frame.len(),
                            seq: 0,
                            error: Some(format!("mla_stage_error:{:?}", err)),
                            staging_release_error: None,
                            checkpoint_state: None,
                            delivery_stage: None,
                            received_confirmed: Some(false),
                            delivery_id: None,
                        })
                        .unwrap();
                    }
                    let enqueue_res = if let Ok(mut inboxes) = state.mcp_inboxes.lock() {
                        if let Some(q) = inboxes.get_mut(&dparams.to) {
                            if q.items.len() >= MAX_MCP_INBOX_ITEMS {
                                Err("inbox_full")
                            } else {
                                q.items.push_back(McpInboxEntry {
                                    conv: dparams.conv.clone(),
                                    msg: dparams.msg.clone(),
                                    from: dparams.from.clone(),
                                    to: dparams.to.clone(),
                                    frame_len: frame.len(),
                                    seq,
                                    tx_id: tx_id.clone(),
                                    state: DeliveryTxState::Accepted,
                                });
                                Ok(())
                            }
                        } else {
                            Err("unknown_destination")
                        }
                    } else {
                        Err("inbox_lock_failed")
                    };
                    if let Err(err) = enqueue_res {
                        let _ = mla.release_tx(&tx_id);
                        return serde_json::to_value(DeliveryReply {
                            jsonrpc: "2.0".into(),
                            ok: false,
                            outcome: DeliveryOutcome::NotDelivered,
                            frame_len: frame.len(),
                            seq: 0,
                            error: Some(err.into()),
                            staging_release_error: None,
                            checkpoint_state: None,
                            delivery_stage: None,
                            received_confirmed: Some(false),
                            delivery_id: None,
                        })
                        .unwrap();
                    }
                    return serde_json::to_value(DeliveryReply {
                        jsonrpc: "2.0".into(),
                        ok: true,
                        outcome: DeliveryOutcome::Accepted,
                        frame_len: frame.len(),
                        seq,
                        error: None,
                        staging_release_error: None,
                        checkpoint_state: None,
                        delivery_stage: Some("queued_for_mcp_pull".into()),
                        received_confirmed: Some(false),
                        delivery_id: Some(tx_id),
                    })
                    .unwrap();
                }
                return serde_json::to_value(DeliveryReply {
                    jsonrpc: "2.0".into(),
                    ok: false,
                    outcome: DeliveryOutcome::NotDelivered,
                    frame_len: frame.len(),
                    seq: 0,
                    error: Some("unknown_destination".into()),
                    staging_release_error: None,
                    checkpoint_state: None,
                    delivery_stage: None,
                    received_confirmed: Some(false),
                    delivery_id: None,
                })
                .unwrap();
            };

            let tx_id = format!(
                "tx-{:x}-{}",
                state.boot_epoch,
                state.tx_gen.fetch_add(1, Ordering::SeqCst)
            );
            if let Some(ref mla) = state.staging {
                if let Err(err) = mla.stage_tx(&tx_id, &frame) {
                    return serde_json::to_value(DeliveryReply {
                        jsonrpc: "2.0".into(),
                        ok: false,
                        outcome: DeliveryOutcome::NotDelivered,
                        frame_len: frame.len(),
                        seq: 0,
                        error: Some(format!("mla_stage_error:{:?}", err)),
                        staging_release_error: None,
                        checkpoint_state: None,
                        delivery_stage: None,
                        received_confirmed: Some(false),
                        delivery_id: None,
                    })
                    .unwrap();
                }
            }

            let fwd_timeout = state.forward_timeout;
            let deliver_res = {
                let mut k = DeliveryKernel::new(usize::MAX);
                k.deliver_once(
                    &dparams.conv,
                    &dparams.msg,
                    &dparams.from,
                    &dparams.to,
                    &frame,
                    |_to, f| {
                        send_frame_tcp(
                            target_addr,
                            &dparams.conv,
                            &dparams.msg,
                            &dparams.from,
                            &dparams.to,
                            f,
                            fwd_timeout,
                        )
                    },
                )
            };

            let Ok(mut receipt) = deliver_res else {
                return serde_json::json!({"jsonrpc":"2.0","ok":false,"outcome":"NotDelivered","error":"kernel_error"});
            };
            let seq = state.tx_gen.load(Ordering::SeqCst);
            receipt.seq = seq;

            // IMPLEMENT-007-A: Never release uncommitted MLA tmpfs bodies when outcome is Unknown.
            let release_err = match receipt.outcome {
                DeliveryOutcome::Delivered => {
                    let err = state
                        .staging
                        .as_ref()
                        .and_then(|mla| mla.release_tx(&tx_id).err())
                        .map(|e| format!("{:?}", e));
                    if let Ok(mut fin) = state.finished_tx.lock() {
                        fin.insert(FinishedTxMeta {
                            delivery_id: tx_id.clone(),
                            conv: dparams.conv.clone(),
                            msg: dparams.msg.clone(),
                            from: dparams.from.clone(),
                            to: dparams.to.clone(),
                            frame_len: frame.len(),
                            seq,
                            state: DeliveryTxState::Delivered,
                            outcome: DeliveryOutcome::Delivered,
                            released: err.is_none(),
                            release_error: err.clone(),
                        });
                    }
                    err
                }
                DeliveryOutcome::NotDelivered => {
                    let err = state
                        .staging
                        .as_ref()
                        .and_then(|mla| mla.release_tx(&tx_id).err())
                        .map(|e| format!("{:?}", e));
                    if let Ok(mut fin) = state.finished_tx.lock() {
                        fin.insert(FinishedTxMeta {
                            delivery_id: tx_id.clone(),
                            conv: dparams.conv.clone(),
                            msg: dparams.msg.clone(),
                            from: dparams.from.clone(),
                            to: dparams.to.clone(),
                            frame_len: frame.len(),
                            seq,
                            state: DeliveryTxState::Expired,
                            outcome: DeliveryOutcome::NotDelivered,
                            released: err.is_none(),
                            release_error: err.clone(),
                        });
                    }
                    err
                }
                DeliveryOutcome::Unknown | DeliveryOutcome::Accepted => {
                    // Retain body in MLA tmpfs for state reconciliation or explicit expire.
                    if let Ok(mut fin) = state.finished_tx.lock() {
                        fin.track_unknown_tcp(McpInboxEntry {
                            conv: dparams.conv.clone(),
                            msg: dparams.msg.clone(),
                            from: dparams.from.clone(),
                            to: dparams.to.clone(),
                            frame_len: frame.len(),
                            seq,
                            tx_id: tx_id.clone(),
                            state: DeliveryTxState::Unknown,
                        });
                    }
                    None
                }
            };

            if receipt.outcome == DeliveryOutcome::Delivered {
                if let Ok(mut m) = state.last_seq.lock() {
                    let key = (dparams.to.clone(), dparams.conv.clone());
                    if !m.contains_key(&key) && m.len() >= MAX_TRACKED_CONVS {
                        if let Some(oldest) = m.keys().next().cloned() {
                            m.remove(&oldest);
                        }
                    }
                    m.insert(key, seq);
                }
            }

            #[cfg(unix)]
            let cp_state = state.checkpoint_worker.as_ref().map(|worker| {
                match worker.submit(receipt.to_progress_marker(Direction::Outbound)) {
                    CheckpointNotice::Queued { .. } => "queued".to_string(),
                    CheckpointNotice::QueueFullDropped { .. } => "queue_full_dropped".to_string(),
                    CheckpointNotice::Unavailable { .. } => "unavailable".to_string(),
                    _ => "other".to_string(),
                }
            });
            #[cfg(not(unix))]
            let cp_state: Option<String> = None;

            let delivered = receipt.outcome == DeliveryOutcome::Delivered;
            serde_json::to_value(DeliveryReply {
                jsonrpc: "2.0".into(),
                ok: delivered,
                outcome: receipt.outcome,
                frame_len: frame.len(),
                seq,
                error: None,
                staging_release_error: release_err,
                checkpoint_state: cp_state,
                delivery_stage: Some(if delivered { "delivered_tcp" } else { "unconfirmed" }.into()),
                received_confirmed: Some(delivered),
                delivery_id: Some(tx_id),
            })
            .unwrap()
        }
        _ => serde_json::json!({"jsonrpc":"2.0","ok":false,"error":"unknown_method"}),
    }
}

pub fn run_product_server<P: LangTmpfsPort + 'static>(
    cfg: ProductServerConfig,
    staging: Option<Arc<MlaStaging<P>>>,
    #[cfg(unix)] checkpoint_worker: Option<Arc<ClearCheckpointWorker>>,
) -> std::io::Result<()> {
    let listener = TcpListener::bind(cfg.bind_addr)?;
    let bound = listener.local_addr()?;
    println!(
        "cosm-relay listening on {} (LAN profile, mcp_endpoint={}, mla_enabled={})",
        bound,
        cfg.mcp_endpoint,
        staging.is_some()
    );

    let boot_epoch = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);

    let static_routes: BTreeMap<String, RouteEntry> = cfg
        .routes
        .into_iter()
        .map(|(k, addr)| {
            (
                k,
                RouteEntry {
                    addr,
                    owner_session: None,
                    is_static: true,
                },
            )
        })
        .collect();

    let state = Arc::new(RelaySharedState {
        presence: Mutex::new(PresenceRegistry::new()),
        routes: Mutex::new(static_routes),
        mailboxes: Mutex::new(BTreeMap::new()),
        last_seq: Mutex::new(BTreeMap::new()),
        kernel: Mutex::new(DeliveryKernel::new(cfg.max_in_flight_bytes)),
        gate: cfg.gate,
        tx_gen: AtomicU64::new(1),
        session_gen: AtomicU64::new(1),
        boot_epoch,
        staging,
        #[cfg(unix)]
        checkpoint_worker,
        forward_timeout: cfg.forward_timeout,
        mcp_endpoint: cfg.mcp_endpoint,
        mcp_public_url: cfg.mcp_public_url,
        mcp_session_idle_timeout: cfg.mcp_session_idle_timeout,
        mcp_sessions: Mutex::new(BTreeMap::new()),
        mcp_inboxes: Mutex::new(BTreeMap::new()),
        finished_tx: Mutex::new(FinishedTxLedger::new()),
        service_directory: cfg.service_directory,
    });

    // Background idle-session reaper (skips sessions with in_flight_ops > 0).
    let reaper_state = Arc::clone(&state);
    let reap_interval = (state.mcp_session_idle_timeout / 2)
        .clamp(Duration::from_millis(100), Duration::from_secs(1));
    std::thread::spawn(move || loop {
        std::thread::sleep(reap_interval);
        let _ = reap_expired_mcp_sessions(&reaper_state);
    });

    let active_conns = Arc::new(AtomicUsize::new(0));

    for incoming in listener.incoming() {
        let Ok(mut stream) = incoming else { continue };
        let Ok(peer) = stream.peer_addr() else { continue };
        if !state.gate.allow_peer(peer.ip()) {
            let _ = stream.write_all(
                b"{\"jsonrpc\":\"2.0\",\"ok\":false,\"error\":\"gate_denied\"}\n",
            );
            continue;
        }
        let prev = active_conns.fetch_add(1, Ordering::SeqCst);
        if prev >= cfg.max_conns {
            active_conns.fetch_sub(1, Ordering::SeqCst);
            let _ = stream.write_all(
                b"{\"jsonrpc\":\"2.0\",\"ok\":false,\"error\":\"max_conns_exceeded\"}\n",
            );
            continue;
        }

        let state_cl = Arc::clone(&state);
        let active_cl = Arc::clone(&active_conns);

        std::thread::spawn(move || {
            let _ = stream.set_read_timeout(Some(Duration::from_secs(30)));
            let _ = stream.set_write_timeout(Some(Duration::from_secs(10)));

            // Peek first byte to demultiplex Streamable HTTP MCP vs TCP JSON-RPC 2.0 lines
            let mut first = [0u8; 1];
            match stream.peek(&mut first) {
                Ok(1) if is_http_prefix(&first) => {
                    handle_mcp_http_connection(stream, state_cl);
                    active_cl.fetch_sub(1, Ordering::SeqCst);
                    return;
                }
                Ok(0) | Err(_) => {
                    active_cl.fetch_sub(1, Ordering::SeqCst);
                    return;
                }
                _ => {}
            }

            let session_id = state_cl.next_session_id("tcp");
            let subj_slot = Arc::new(Mutex::new(None::<String>));
            let _guard = SessionGuard {
                state: Arc::clone(&state_cl),
                session_id: session_id.clone(),
                subject_id: Arc::clone(&subj_slot),
            };

            let Ok(reader_stream) = stream.try_clone() else {
                active_cl.fetch_sub(1, Ordering::SeqCst);
                return;
            };
            let mut reader = BufReader::new(reader_stream);

            loop {
                let mut line = Vec::new();
                match reader
                    .by_ref()
                    .take(MAX_LINE_BYTES as u64)
                    .read_until(b'\n', &mut line)
                {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {}
                }
                if line.len() >= MAX_LINE_BYTES && !line.ends_with(b"\n") {
                    let _ = stream.write_all(
                        b"{\"jsonrpc\":\"2.0\",\"ok\":false,\"error\":\"line_too_large\"}\n",
                    );
                    break;
                }
                let Ok(req) = serde_json::from_slice::<RelayRpcRequest>(&line) else {
                    let _ = stream.write_all(
                        b"{\"jsonrpc\":\"2.0\",\"ok\":false,\"error\":\"invalid_json\"}\n",
                    );
                    continue;
                };

                let reply_json = dispatch_relay_method(
                    &state_cl,
                    &session_id,
                    &subj_slot,
                    &req.method,
                    &req.params,
                );
                if let Ok(mut b) = serde_json::to_vec(&reply_json) {
                    b.push(b'\n');
                    if stream.write_all(&b).is_err() {
                        break;
                    }
                }
            }
            active_cl.fetch_sub(1, Ordering::SeqCst);
        });
    }
    Ok(())
}

pub fn spawn_peer_receiver(
    bind_addr: SocketAddr,
    gate: Arc<LanGate>,
    on_frame: Arc<dyn Fn(DeliveryParams, Vec<u8>) + Send + Sync>,
) -> std::io::Result<(SocketAddr, std::thread::JoinHandle<()>)> {
    let listener = TcpListener::bind(bind_addr)?;
    let local_addr = listener.local_addr()?;
    let handle = std::thread::spawn(move || {
        for incoming in listener.incoming() {
            let Ok(mut stream) = incoming else { continue };
            let Ok(peer) = stream.peer_addr() else { continue };
            if !gate.allow_peer(peer.ip()) {
                continue;
            }
            let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
            let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));
            let on_cl = Arc::clone(&on_frame);
            std::thread::spawn(move || {
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut line = Vec::new();
                if reader
                    .by_ref()
                    .take(MAX_LINE_BYTES as u64)
                    .read_until(b'\n', &mut line)
                    .is_err()
                    || line.is_empty()
                {
                    return;
                }
                if let Ok(req) = serde_json::from_slice::<RelayRpcRequest>(&line) {
                    if req.method == "relay/deliver" {
                        if let Ok(params) = serde_json::from_value::<DeliveryParams>(req.params) {
                            if let Ok(raw) = decode_b64(&params.frame_base64) {
                                if validate_langp_frame(&raw).is_ok() {
                                    let len = raw.len();
                                    on_cl(params, raw);
                                    let rep = DeliveryReply {
                                        jsonrpc: "2.0".into(),
                                        ok: true,
                                        outcome: DeliveryOutcome::Delivered,
                                        frame_len: len,
                                        seq: 0,
                                        error: None,
                                        staging_release_error: None,
                                        checkpoint_state: None,
                                        delivery_stage: None,
                                        received_confirmed: Some(true),
                                        delivery_id: None,
                                    };
                                    if let Ok(mut b) = serde_json::to_vec(&rep) {
                                        b.push(b'\n');
                                        let _ = stream.write_all(&b);
                                    }
                                    return;
                                }
                            }
                        }
                    }
                }
                let _ = stream.write_all(
                    b"{\"jsonrpc\":\"2.0\",\"ok\":false,\"outcome\":\"NotDelivered\"}\n",
                );
            });
        }
    });
    Ok((local_addr, handle))
}
