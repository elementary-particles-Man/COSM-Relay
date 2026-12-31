//! P3: COSM-Relay JSON-RPC 2.0 / TCP bidirectional transport adapter.
//!
//! Contract note (R03): This module implements the COSM-Relay JSON-RPC 2.0/TCP
//! framing adapter carrying opaque LangP frames inside `params.frame_base64`.
//! It is NOT claimed to be the official MCP STDIO/Streamable-HTTP transport.
//!
//! R02: The product Relay server forwards each frame to the explicitly routed
//!      destination address and returns `Delivered` ONLY when the destination
//!      acknowledges receipt with matching `frame_len`.
//! R04: RAII `SessionGuard` guarantees `PresenceRegistry::disconnect` on clean
//!      close, error, or timeout.
//! R05: Supports `relay/register` and `relay/nickname` with duplicate-nickname
//!      notices (no forced rename, no rejection).
//! R09: Bounds concurrent connections (`max_conns`) and line sizes (`MAX_LINE_BYTES`).

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::{
    atomic::{AtomicU64, AtomicUsize, Ordering},
    Arc, Mutex,
};
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::checkpoint::{CheckpointNotice, ClearCheckpointWorker};
use crate::core::{validate_langp_frame, DeliveryOutcome, Direction, ProgressMarker};
use crate::gate::{LanGate, SubjectIdentity};
use crate::presence::{PresenceNotification, PresenceRegistry};
use crate::staging::{LangTmpfsPort, MlaStaging};

pub const MAX_LINE_BYTES: usize = 128 * 1024;
pub const DEFAULT_MAX_CONNS: usize = 64;
pub const MAX_TRACKED_ROUTES: usize = 1024;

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

pub fn decode_b64(input: &str) -> Result<Vec<u8>, ()> {
    let mut vals = Vec::with_capacity(input.len());
    for &c in input.as_bytes() {
        let v = match c {
            b'A'..=b'Z' => c - b'A',
            b'a'..=b'z' => c - b'a' + 26,
            b'0'..=b'9' => c - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            b'=' => break,
            b'\r' | b'\n' | b' ' => continue,
            _ => return Err(()),
        };
        vals.push(v);
    }
    let mut out = Vec::with_capacity(vals.len() * 3 / 4);
    for chunk in vals.chunks(4) {
        let n = chunk.len();
        if n < 2 {
            return Err(());
        }
        let v0 = chunk[0];
        let v1 = chunk[1];
        out.push((v0 << 2) | (v1 >> 4));
        if n > 2 {
            let v2 = chunk[2];
            out.push(((v1 & 0x0f) << 4) | (v2 >> 2));
            if n > 3 {
                let v3 = chunk[3];
                out.push(((v2 & 0x03) << 6) | v3);
            }
        }
    }
    Ok(out)
}

/// Forward one opaque LangP frame over TCP to an explicit destination endpoint.
pub fn send_frame_tcp(
    addr: SocketAddr,
    conv: &str,
    msg: &str,
    from: &str,
    to: &str,
    frame: &[u8],
    timeout: Duration,
) -> DeliveryOutcome {
    let Ok(mut stream) = TcpStream::connect_timeout(&addr, timeout) else {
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
    let mut reply_line = String::new();
    match reader.read_line(&mut reply_line) {
        Ok(0) | Err(_) => DeliveryOutcome::Unknown,
        Ok(_) => match serde_json::from_str::<DeliveryReply>(reply_line.trim()) {
            Ok(rep) if rep.ok && rep.frame_len == frame.len() => rep.outcome,
            _ => DeliveryOutcome::Unknown,
        },
    }
}

/// R04: RAII guard guaranteeing session release from `PresenceRegistry` on any exit.
struct SessionGuard {
    presence: Arc<Mutex<PresenceRegistry>>,
    session_id: String,
}

impl Drop for SessionGuard {
    fn drop(&mut self) {
        if let Ok(mut p) = self.presence.lock() {
            p.disconnect(&self.session_id);
        }
    }
}

pub struct ProductServerConfig {
    pub bind_addr: SocketAddr,
    pub gate: Arc<LanGate>,
    pub routes: BTreeMap<String, SocketAddr>,
    pub max_conns: usize,
    pub max_in_flight_bytes: usize,
    pub forward_timeout: Duration,
}

/// R01/R02/R04/R05/R09: Full product Relay server wiring gate, presence, routes,
/// MLA tmpfs staging, and decoupled CLEAR checkpoint worker.
pub fn run_product_server<P: LangTmpfsPort + 'static>(
    cfg: ProductServerConfig,
    staging: Option<Arc<MlaStaging<P>>>,
    #[cfg(unix)] checkpoint_worker: Option<Arc<ClearCheckpointWorker>>,
) -> std::io::Result<()> {
    let listener = TcpListener::bind(cfg.bind_addr)?;
    let bound = listener.local_addr()?;
    println!("cosm-relay listening on {} (LAN profile)", bound);

    let presence = Arc::new(Mutex::new(PresenceRegistry::new()));
    let routes = Arc::new(Mutex::new(cfg.routes));
    let active_conns = Arc::new(AtomicUsize::new(0));
    let in_flight_bytes = Arc::new(AtomicUsize::new(0));
    let seq_gen = Arc::new(AtomicU64::new(1));
    let tx_gen = Arc::new(AtomicU64::new(1));
    let session_gen = Arc::new(AtomicU64::new(1));

    for incoming in listener.incoming() {
        let Ok(mut stream) = incoming else { continue };
        let Ok(peer) = stream.peer_addr() else { continue };
        if !cfg.gate.allow_peer(peer.ip()) {
            let _ = stream.write_all(
                b"{\"jsonrpc\":\"2.0\",\"ok\":false,\"error\":\"gate_denied\"}\n",
            );
            continue;
        }
        // R09: Enforce bounded concurrent connections (prevents unbounded thread spawn).
        let prev = active_conns.fetch_add(1, Ordering::SeqCst);
        if prev >= cfg.max_conns {
            active_conns.fetch_sub(1, Ordering::SeqCst);
            let _ = stream.write_all(
                b"{\"jsonrpc\":\"2.0\",\"ok\":false,\"error\":\"max_conns_exceeded\"}\n",
            );
            continue;
        }

        let session_id = format!("sess-{}", session_gen.fetch_add(1, Ordering::SeqCst));
        let pres_cl = Arc::clone(&presence);
        let routes_cl = Arc::clone(&routes);
        let active_cl = Arc::clone(&active_conns);
        let inflight_cl = Arc::clone(&in_flight_bytes);
        let seq_cl = Arc::clone(&seq_gen);
        let tx_cl = Arc::clone(&tx_gen);
        let staging_cl = staging.clone();
        #[cfg(unix)]
        let cp_cl = checkpoint_worker.clone();
        let max_inflight = cfg.max_in_flight_bytes;
        let fwd_timeout = cfg.forward_timeout;

        std::thread::spawn(move || {
            let _guard = SessionGuard {
                presence: Arc::clone(&pres_cl),
                session_id: session_id.clone(),
            };
            let _ = stream.set_read_timeout(Some(Duration::from_secs(30)));
            let _ = stream.set_write_timeout(Some(Duration::from_secs(10)));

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

                let reply_json: serde_json::Value = match req.method.as_str() {
                    "relay/register" => {
                        let subj = req
                            .params
                            .get("subject_id")
                            .and_then(|v| v.as_str())
                            .unwrap_or("")
                            .to_string();
                        if subj.is_empty() {
                            serde_json::json!({"jsonrpc":"2.0","ok":false,"error":"missing_subject_id"})
                        } else {
                            let nick = req
                                .params
                                .get("nickname")
                                .and_then(|v| v.as_str())
                                .map(|s| s.to_string());
                            let op_label = req
                                .params
                                .get("operator_label")
                                .and_then(|v| v.as_str())
                                .map(|s| s.to_string());
                            // Optional explicit delivery route for this subject
                            if let Some(ep) = req.params.get("endpoint").and_then(|v| v.as_str()) {
                                if let Ok(addr) = ep.parse::<SocketAddr>() {
                                    if let Ok(mut rm) = routes_cl.lock() {
                                        if rm.len() < MAX_TRACKED_ROUTES || rm.contains_key(&subj) {
                                            rm.insert(subj.clone(), addr);
                                        }
                                    }
                                }
                            }
                            // Self-declared ONLY (never falsely promoted to Verified).
                            let identity = SubjectIdentity::SelfDeclared(subj);
                            let (notices, eff_nick, snap) = pres_cl
                                .lock()
                                .map(|mut p| {
                                    let n: Vec<PresenceNotification> =
                                        p.connect(session_id.clone(), &identity, nick, op_label);
                                    let en = p.effective_nickname(&session_id);
                                    let s = p.snapshot();
                                    (n, en, s)
                                })
                                .unwrap_or_default();
                            serde_json::json!({
                                "jsonrpc": "2.0",
                                "ok": true,
                                "session_id": session_id,
                                "verified": false,
                                "nickname": eff_nick,
                                "notices": notices,
                                "presence": snap,
                            })
                        }
                    }
                    "relay/nickname" => {
                        let nick = req
                            .params
                            .get("nickname")
                            .and_then(|v| v.as_str())
                            .map(|s| s.to_string());
                        let (notices, eff_nick) = pres_cl
                            .lock()
                            .map(|mut p| {
                                let n = p.update_nickname(&session_id, nick, None);
                                let en = p.effective_nickname(&session_id);
                                (n, en)
                            })
                            .unwrap_or_default();
                        serde_json::json!({
                            "jsonrpc": "2.0",
                            "ok": true,
                            "nickname": eff_nick,
                            "notices": notices,
                        })
                    }
                    "relay/status" => {
                        let snap = pres_cl
                            .lock()
                            .map(|p| p.snapshot())
                            .unwrap_or_default();
                        let cur_inflight = inflight_cl.load(Ordering::SeqCst);
                        let mla_status = staging_cl.as_ref().map(|s| {
                            let st = s.status();
                            serde_json::json!({
                                "capacity_bytes": st.capacity_bytes,
                                "used_bytes": st.used_bytes,
                                "allocation_count": st.allocation_count,
                                "is_tmpfs": st.is_tmpfs,
                            })
                        });
                        serde_json::json!({
                            "jsonrpc": "2.0",
                            "ok": true,
                            "presence": snap,
                            "in_flight_bytes": cur_inflight,
                            "mla": mla_status,
                        })
                    }
                    "relay/deliver" => {
                        let parsed: Result<DeliveryParams, _> =
                            serde_json::from_value(req.params.clone());
                        let Ok(params) = parsed else {
                            let _ = stream.write_all(
                                b"{\"jsonrpc\":\"2.0\",\"ok\":false,\"outcome\":\"NotDelivered\",\"error\":\"bad_params\"}\n",
                            );
                            continue;
                        };
                        let Ok(frame) = decode_b64(&params.frame_base64) else {
                            let _ = stream.write_all(
                                b"{\"jsonrpc\":\"2.0\",\"ok\":false,\"outcome\":\"NotDelivered\",\"error\":\"bad_base64\"}\n",
                            );
                            continue;
                        };
                        if validate_langp_frame(&frame).is_err() {
                            let _ = stream.write_all(
                                b"{\"jsonrpc\":\"2.0\",\"ok\":false,\"outcome\":\"NotDelivered\",\"error\":\"invalid_langp_frame\"}\n",
                            );
                            continue;
                        }

                        // R02: Look up explicit destination route. Never fake Delivered!
                        let dest_addr = routes_cl
                            .lock()
                            .ok()
                            .and_then(|rm| rm.get(&params.to).copied());
                        let Some(target_addr) = dest_addr else {
                            let rep = DeliveryReply {
                                jsonrpc: "2.0".into(),
                                ok: false,
                                outcome: DeliveryOutcome::NotDelivered,
                                frame_len: frame.len(),
                                seq: 0,
                                error: Some("unknown_destination".into()),
                                staging_release_error: None,
                                checkpoint_state: None,
                            };
                            if let Ok(mut b) = serde_json::to_vec(&rep) {
                                b.push(b'\n');
                                let _ = stream.write_all(&b);
                            }
                            continue;
                        };

                        // R09: Enforce bounded in-flight byte budget.
                        let cur = inflight_cl.fetch_add(frame.len(), Ordering::SeqCst);
                        if cur.saturating_add(frame.len()) > max_inflight {
                            inflight_cl.fetch_sub(frame.len(), Ordering::SeqCst);
                            let rep = DeliveryReply {
                                jsonrpc: "2.0".into(),
                                ok: false,
                                outcome: DeliveryOutcome::NotDelivered,
                                frame_len: frame.len(),
                                seq: 0,
                                error: Some("in_flight_capacity_exceeded".into()),
                                staging_release_error: None,
                                checkpoint_state: None,
                            };
                            if let Ok(mut b) = serde_json::to_vec(&rep) {
                                b.push(b'\n');
                                let _ = stream.write_all(&b);
                            }
                            continue;
                        }

                        // Stage in real MLA tmpfs if configured.
                        let tx_id = format!("tx-{}", tx_cl.fetch_add(1, Ordering::SeqCst));
                        let mut staged_ok = true;
                        if let Some(ref mla) = staging_cl {
                            if mla.stage_tx(&tx_id, &frame).is_err() {
                                staged_ok = false;
                            }
                        }
                        if !staged_ok {
                            inflight_cl.fetch_sub(frame.len(), Ordering::SeqCst);
                            let rep = DeliveryReply {
                                jsonrpc: "2.0".into(),
                                ok: false,
                                outcome: DeliveryOutcome::NotDelivered,
                                frame_len: frame.len(),
                                seq: 0,
                                error: Some("mla_capacity_exceeded".into()),
                                staging_release_error: None,
                                checkpoint_state: None,
                            };
                            if let Ok(mut b) = serde_json::to_vec(&rep) {
                                b.push(b'\n');
                                let _ = stream.write_all(&b);
                            }
                            continue;
                        }

                        // Forward verbatim to actual destination WITHOUT holding any global lock!
                        let outcome = send_frame_tcp(
                            target_addr,
                            &params.conv,
                            &params.msg,
                            &params.from,
                            &params.to,
                            &frame,
                            fwd_timeout,
                        );

                        // P3: Release MLA immediately — never hold body for CLEAR ack!
                        let release_err = staging_cl
                            .as_ref()
                            .and_then(|mla| mla.release_tx(&tx_id).err())
                            .map(|e| e.to_string());
                        inflight_cl.fetch_sub(frame.len(), Ordering::SeqCst);

                        let seq = seq_cl.fetch_add(1, Ordering::SeqCst);

                        // Submit minimal progress marker to decoupled CLEAR worker.
                        #[cfg(unix)]
                        let cp_state = cp_cl.as_ref().map(|worker| {
                            let marker = ProgressMarker {
                                v: 1,
                                conv: params.conv.clone(),
                                msg: params.msg.clone(),
                                seq,
                                dir: Direction::Outbound,
                                from: params.from.clone(),
                                to: params.to.clone(),
                                state: outcome,
                                frame_len: frame.len(),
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

                        let rep = DeliveryReply {
                            jsonrpc: "2.0".into(),
                            ok: outcome == DeliveryOutcome::Delivered,
                            outcome,
                            frame_len: frame.len(),
                            seq,
                            error: None,
                            staging_release_error: release_err,
                            checkpoint_state: cp_state,
                        };
                        serde_json::to_value(rep).unwrap()
                    }
                    _ => serde_json::json!({"jsonrpc":"2.0","ok":false,"error":"unknown_method"}),
                };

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

/// Helper TCP receiver server for independent peer processes and tests.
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
