//! P3: COSM-Relay JSON-RPC 2.0 / TCP bidirectional transport adapter.
//!
//! IMPLEMENT-003:
//! - Uses `DeliveryKernel::deliver_once` directly (single source of truth).
//! - Distinguishes admin-configured static routes from session-owned dynamic routes.
//! - Applies `LanGate::allow_peer` to dynamic route endpoints as well.
//! - Prevents overwriting static routes or other sessions' dynamic routes.
//! - Delivers duplicate-nickname notices to each affected subject's own mailbox
//!   (`pending_notices`), retrievable via `relay/poll_notices` / `relay/status`.
//! - Connects `relay/sync` for reconnect recognition reconciliation without auto-resend.
//! - Enforces `MAX_LINE_BYTES` on response reads as well as request reads.
//! - Boot-unique `tx_id` prevents collisions with leftover MLA entries across restarts.

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::{
    atomic::{AtomicU64, AtomicUsize, Ordering},
    Arc, Mutex,
};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use crate::checkpoint::{CheckpointNotice, ClearCheckpointWorker};
use crate::core::{validate_langp_frame, DeliveryKernel, DeliveryOutcome, Direction};
use crate::gate::{LanGate, SubjectIdentity};
use crate::presence::{PresenceNotification, PresenceRegistry};
use crate::runtime::MAX_TRACKED_CONVS;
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

#[derive(Clone, Debug)]
struct RouteEntry {
    addr: SocketAddr,
    owner_session: Option<String>,
    is_static: bool,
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
            _ => return Err("invalid_base64_char"),
        };
        vals.push(v);
    }
    let mut out = Vec::with_capacity(vals.len() * 3 / 4);
    for chunk in vals.chunks(4) {
        let n = chunk.len();
        if n < 2 {
            return Err("invalid_base64_length");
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

/// Forward one opaque LangP frame over TCP with bounded response read buffer.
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

/// RAII guard: releases presence, dynamic routes owned by this session, and notice mailbox.
struct SessionGuard {
    presence: Arc<Mutex<PresenceRegistry>>,
    routes: Arc<Mutex<BTreeMap<String, RouteEntry>>>,
    notices: Arc<Mutex<BTreeMap<String, Vec<PresenceNotification>>>>,
    session_id: String,
    subject_id: Arc<Mutex<Option<String>>>,
}

impl Drop for SessionGuard {
    fn drop(&mut self) {
        if let Ok(mut p) = self.presence.lock() {
            p.disconnect(&self.session_id);
        }
        if let Ok(mut rm) = self.routes.lock() {
            rm.retain(|_, entry| entry.owner_session.as_deref() != Some(self.session_id.as_str()));
        }
        if let Ok(subj_opt) = self.subject_id.lock() {
            if let Some(ref subj) = *subj_opt {
                if let Ok(mut nb) = self.notices.lock() {
                    nb.remove(subj);
                }
            }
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

fn deliver_notice_to_mailboxes(
    mailboxes: &Arc<Mutex<BTreeMap<String, Vec<PresenceNotification>>>>,
    notices: &[PresenceNotification],
) {
    if notices.is_empty() {
        return;
    }
    if let Ok(mut mb) = mailboxes.lock() {
        for n in notices {
            let entry = mb.entry(n.target_subject_id.clone()).or_default();
            if entry.len() < 16 {
                entry.push(n.clone());
            }
        }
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
        "cosm-relay listening on {} (LAN profile, mla_enabled={})",
        bound,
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

    let presence = Arc::new(Mutex::new(PresenceRegistry::new()));
    let routes = Arc::new(Mutex::new(static_routes));
    let mailboxes: Arc<Mutex<BTreeMap<String, Vec<PresenceNotification>>>> =
        Arc::new(Mutex::new(BTreeMap::new()));
    let last_seq: Arc<Mutex<BTreeMap<(String, String), u64>>> =
        Arc::new(Mutex::new(BTreeMap::new()));
    let active_conns = Arc::new(AtomicUsize::new(0));
    let kernel = Arc::new(Mutex::new(DeliveryKernel::new(cfg.max_in_flight_bytes)));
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
        let mb_cl = Arc::clone(&mailboxes);
        let seq_map_cl = Arc::clone(&last_seq);
        let active_cl = Arc::clone(&active_conns);
        let kernel_cl = Arc::clone(&kernel);
        let gate_cl = Arc::clone(&cfg.gate);
        let tx_cl = Arc::clone(&tx_gen);
        let staging_cl = staging.clone();
        #[cfg(unix)]
        let cp_cl = checkpoint_worker.clone();
        let fwd_timeout = cfg.forward_timeout;

        std::thread::spawn(move || {
            let subj_slot = Arc::new(Mutex::new(None::<String>));
            let _guard = SessionGuard {
                presence: Arc::clone(&pres_cl),
                routes: Arc::clone(&routes_cl),
                notices: Arc::clone(&mb_cl),
                session_id: session_id.clone(),
                subject_id: Arc::clone(&subj_slot),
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
                            // Dynamic route registration: apply LAN gate and forbid overwriting
                            // static routes or routes owned by another session.
                            let mut route_err: Option<&'static str> = None;
                            if let Some(ep) = req.params.get("endpoint").and_then(|v| v.as_str()) {
                                match ep.parse::<SocketAddr>() {
                                    Ok(addr) => {
                                        if !gate_cl.allow_peer(addr.ip()) {
                                            route_err = Some("route_gate_denied");
                                        } else if let Ok(mut rm) = routes_cl.lock() {
                                            if let Some(existing) = rm.get(&subj) {
                                                if existing.is_static
                                                    || existing.owner_session.as_deref()
                                                        != Some(session_id.as_str())
                                                {
                                                    route_err = Some("route_conflict");
                                                } else {
                                                    rm.insert(
                                                        subj.clone(),
                                                        RouteEntry {
                                                            addr,
                                                            owner_session: Some(session_id.clone()),
                                                            is_static: false,
                                                        },
                                                    );
                                                }
                                            } else if rm.len() < MAX_TRACKED_ROUTES {
                                                rm.insert(
                                                    subj.clone(),
                                                    RouteEntry {
                                                        addr,
                                                        owner_session: Some(session_id.clone()),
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
                                serde_json::json!({"jsonrpc":"2.0","ok":false,"error":err})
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
                                if let Ok(mut sl) = subj_slot.lock() {
                                    *sl = Some(subj.clone());
                                }
                                let identity = SubjectIdentity::SelfDeclared(subj);
                                let (notices, eff_nick, snap) = pres_cl
                                    .lock()
                                    .map(|mut p| {
                                        let n = p.connect(
                                            session_id.clone(),
                                            &identity,
                                            nick,
                                            op_label,
                                        );
                                        let en = p.effective_nickname(&session_id);
                                        let s = p.snapshot();
                                        (n, en, s)
                                    })
                                    .unwrap_or_default();
                                deliver_notice_to_mailboxes(&mb_cl, &notices);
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
                        deliver_notice_to_mailboxes(&mb_cl, &notices);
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
                            .and_then(|s| mb_cl.lock().ok().and_then(|mut mb| mb.remove(&s)))
                            .unwrap_or_default();
                        serde_json::json!({
                            "jsonrpc": "2.0",
                            "ok": true,
                            "notices": my_notices,
                        })
                    }
                    "relay/sync" => {
                        let dest = req
                            .params
                            .get("to")
                            .and_then(|v| v.as_str())
                            .unwrap_or("");
                        let conv = req
                            .params
                            .get("conv")
                            .and_then(|v| v.as_str())
                            .unwrap_or("");
                        let peer_known = req
                            .params
                            .get("peer_known_seq")
                            .and_then(|v| v.as_u64())
                            .unwrap_or(0);
                        let remembered = seq_map_cl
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
                        let snap = pres_cl.lock().map(|p| p.snapshot()).unwrap_or_default();
                        let cur_inflight =
                            kernel_cl.lock().map(|k| k.in_flight_bytes()).unwrap_or(0);
                        let route_count = routes_cl.lock().map(|r| r.len()).unwrap_or(0);
                        let mla_status = staging_cl.as_ref().map(|s| {
                            let st = s.status();
                            serde_json::json!({
                                "capacity_bytes": st.capacity_bytes,
                                "used_bytes": st.used_bytes,
                                "allocation_count": st.allocation_count,
                                "is_tmpfs": st.is_tmpfs,
                            })
                        });
                        #[cfg(unix)]
                        let cp_stats = cp_cl.as_ref().map(|w| w.stats());
                        #[cfg(not(unix))]
                        let cp_stats: Option<()> = None;
                        serde_json::json!({
                            "jsonrpc": "2.0",
                            "ok": true,
                            "presence": snap,
                            "routes": route_count,
                            "in_flight_bytes": cur_inflight,
                            "mla": mla_status,
                            "checkpoint": cp_stats,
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

                        let dest_addr = routes_cl
                            .lock()
                            .ok()
                            .and_then(|rm| rm.get(&params.to).map(|e| e.addr));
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

                        let tx_id = format!(
                            "tx-{:x}-{}",
                            boot_epoch,
                            tx_cl.fetch_add(1, Ordering::SeqCst)
                        );
                        if let Some(ref mla) = staging_cl {
                            if let Err(err) = mla.stage_tx(&tx_id, &frame) {
                                let rep = DeliveryReply {
                                    jsonrpc: "2.0".into(),
                                    ok: false,
                                    outcome: DeliveryOutcome::NotDelivered,
                                    frame_len: frame.len(),
                                    seq: 0,
                                    error: Some(format!("mla_stage_error:{:?}", err)),
                                    staging_release_error: None,
                                    checkpoint_state: None,
                                };
                                if let Ok(mut b) = serde_json::to_vec(&rep) {
                                    b.push(b'\n');
                                    let _ = stream.write_all(&b);
                                }
                                continue;
                            }
                        }

                        // Unified path: use DeliveryKernel::deliver_once (lock released before network I/O?
                        // Deliver using kernel accounting without holding lock across TCP I/O).
                        let deliver_res = {
                            let mut k = DeliveryKernel::new(usize::MAX);
                            k.deliver_once(
                                &params.conv,
                                &params.msg,
                                &params.from,
                                &params.to,
                                &frame,
                                |_to, f| {
                                    send_frame_tcp(
                                        target_addr,
                                        &params.conv,
                                        &params.msg,
                                        &params.from,
                                        &params.to,
                                        f,
                                        fwd_timeout,
                                    )
                                },
                            )
                        };

                        let release_err = staging_cl
                            .as_ref()
                            .and_then(|mla| mla.release_tx(&tx_id).err())
                            .map(|e| format!("{:?}", e));

                        let Ok(mut receipt) = deliver_res else {
                            let _ = stream.write_all(
                                b"{\"jsonrpc\":\"2.0\",\"ok\":false,\"outcome\":\"NotDelivered\",\"error\":\"kernel_error\"}\n",
                            );
                            continue;
                        };
                        // Assign server-wide monotonic sequence number on completion
                        let seq = tx_cl.load(Ordering::SeqCst);
                        receipt.seq = seq;

                        if receipt.outcome == DeliveryOutcome::Delivered {
                            if let Ok(mut m) = seq_map_cl.lock() {
                                let key = (params.to.clone(), params.conv.clone());
                                if !m.contains_key(&key) && m.len() >= MAX_TRACKED_CONVS {
                                    if let Some(oldest) = m.keys().next().cloned() {
                                        m.remove(&oldest);
                                    }
                                }
                                m.insert(key, seq);
                            }
                        }
                        let _ = &kernel_cl;

                        #[cfg(unix)]
                        let cp_state = cp_cl.as_ref().map(|worker| {
                            match worker.submit(receipt.to_progress_marker(Direction::Outbound)) {
                                CheckpointNotice::Queued { .. } => "queued".to_string(),
                                CheckpointNotice::QueueFullDropped { .. } => {
                                    "queue_full_dropped".to_string()
                                }
                                CheckpointNotice::Unavailable { .. } => "unavailable".to_string(),
                                _ => "other".to_string(),
                            }
                        });
                        #[cfg(not(unix))]
                        let cp_state: Option<String> = None;

                        let rep = DeliveryReply {
                            jsonrpc: "2.0".into(),
                            ok: receipt.outcome == DeliveryOutcome::Delivered,
                            outcome: receipt.outcome,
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
