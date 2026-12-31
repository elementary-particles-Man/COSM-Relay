//! Streamable HTTP MCP server endpoint (MCP 2025-03-26) for COSM-Relay.
//!
//! Session lifecycle policy (IMPLEMENT-004):
//! - `initialize` is the only valid path to create an MCP session.
//! - `tools/call` (and post-init notifications) with missing, unknown, or expired
//!   `Mcp-Session-Id` are rejected explicitly (`404 Not Found`) without creating a session.
//! - Active operations increment `in_flight_ops` via RAII `McpOpGuard` so idle
//!   expiration never tears down an in-flight delivery.
//! - When an `Origin` header is present, its host must resolve to loopback or an
//!   address permitted by `LanGate`; disallowed origins receive `403 Forbidden`.
//! - `DELETE` releases idle sessions cleanly and returns `409 Conflict` if an
//!   operation is currently in flight.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{IpAddr, TcpStream};
use std::sync::Arc;
use std::time::{Duration, Instant};

use cosm_langp::{FRAME_HEADER_LEN, F_CONT, F_ENC, F_LAST};
use serde_json::{json, Value};

use crate::gate::LanGate;
use crate::staging::LangTmpfsPort;
use crate::transport::{
    dispatch_relay_method, release_session, McpSessionEntry, RelaySharedState, SubjectSlot,
    MAX_LINE_BYTES,
};

pub const MCP_PROTOCOL_VERSION: &str = "2025-03-26";
pub const MAX_HTTP_HEADER_BYTES: usize = 16 * 1024;
pub const MAX_HTTP_HEADERS: usize = 64;
pub const MAX_MCP_SESSIONS: usize = 1024;

pub fn is_http_prefix(first: &[u8]) -> bool {
    matches!(first.first(), Some(b'P' | b'G' | b'D' | b'O' | b'H'))
}

fn origin_allowed(origin: &str, gate: &LanGate) -> bool {
    let trimmed = origin.trim();
    if trimmed.is_empty() || trimmed == "null" {
        return false;
    }
    let after_scheme = match trimmed.split_once("://") {
        Some((scheme, rest)) if scheme == "http" || scheme == "https" => rest,
        _ => return false,
    };
    let authority = after_scheme.split('/').next().unwrap_or(after_scheme);
    let host = if let Some(stripped) = authority.strip_prefix('[') {
        match stripped.split_once(']') {
            Some((ipv6, _)) => ipv6,
            None => return false,
        }
    } else {
        authority.split(':').next().unwrap_or(authority)
    };
    if host.eq_ignore_ascii_case("localhost") {
        return true;
    }
    if let Ok(ip) = host.parse::<IpAddr>() {
        return gate.allow_peer(ip);
    }
    false
}

fn write_http_response(
    stream: &mut TcpStream,
    status: &str,
    content_type: Option<&str>,
    session_id: Option<&str>,
    extra_headers: &[(&str, &str)],
    body: &[u8],
) {
    let mut head = format!(
        "HTTP/1.1 {}\r\nContent-Length: {}\r\nConnection: close\r\nAccess-Control-Allow-Origin: *\r\nAccess-Control-Allow-Methods: POST, DELETE, OPTIONS\r\nAccess-Control-Allow-Headers: Content-Type, Mcp-Session-Id, MCP-Protocol-Version\r\nAccess-Control-Expose-Headers: Mcp-Session-Id\r\n",
        status,
        body.len()
    );
    if let Some(ct) = content_type {
        head.push_str(&format!("Content-Type: {}\r\n", ct));
    }
    if let Some(sid) = session_id {
        head.push_str(&format!("Mcp-Session-Id: {}\r\n", sid));
    }
    for (k, v) in extra_headers {
        head.push_str(&format!("{}: {}\r\n", k, v));
    }
    head.push_str("\r\n");
    let _ = stream.write_all(head.as_bytes());
    if !body.is_empty() {
        let _ = stream.write_all(body);
    }
    let _ = stream.flush();
}

fn write_jsonrpc_http(stream: &mut TcpStream, status: &str, session_id: Option<&str>, val: &Value) {
    if let Ok(body) = serde_json::to_vec(val) {
        write_http_response(
            stream,
            status,
            Some("application/json"),
            session_id,
            &[],
            &body,
        );
    } else {
        write_http_response(stream, "500 Internal Server Error", None, session_id, &[], b"");
    }
}

fn mcp_tools_list() -> Value {
    json!({
        "tools": [
            {
                "name": "relay_register",
                "description": "Register subject identity, preferred nickname, and optional LAN dynamic route endpoint.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "subject_id": { "type": "string" },
                        "nickname": { "type": "string" },
                        "operator_label": { "type": "string" },
                        "endpoint": { "type": "string", "description": "Optional IP:PORT reachable within allowed LAN CIDRs" }
                    },
                    "required": ["subject_id"]
                }
            },
            {
                "name": "relay_nickname",
                "description": "Update preferred nickname for the current MCP session (self-declared priority, notifies duplicates).",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "nickname": { "type": "string" }
                    }
                }
            },
            {
                "name": "relay_poll_notices",
                "description": "Retrieve pending volatile notices (duplicate nickname, join, leave, expire) for this session's subject.",
                "inputSchema": {
                    "type": "object",
                    "properties": {}
                }
            },
            {
                "name": "relay_roster",
                "description": "Roll-call: list all currently connected subjects with subject_id, nickname, verified, and deliverable status (TCP and MCP-pull treated uniformly).",
                "inputSchema": {
                    "type": "object",
                    "properties": {}
                }
            },
            {
                "name": "relay_recv",
                "description": "Non-destructive pull of uncommitted LangP frames addressed to this MCP session's subject from MLA tmpfs. Does NOT commit or release the body; call relay_ack to commit.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "max_items": { "type": "integer", "minimum": 1, "maximum": 32 }
                    }
                }
            },
            {
                "name": "relay_ack",
                "description": "Explicitly acknowledge receipt of a delivery_id to commit it as Delivered and release its MLA tmpfs staging area (idempotent).",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "delivery_id": { "type": "string" }
                    },
                    "required": ["delivery_id"]
                }
            },
            {
                "name": "relay_tx_status",
                "description": "Query delivery transaction state (Accepted, Fetched, Delivered, Expired, or NotFound) without exposing message bodies.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "delivery_id": { "type": "string" }
                    },
                    "required": ["delivery_id"]
                }
            },
            {
                "name": "relay_expire",
                "description": "Explicitly expire an uncommitted delivery as NotDelivered and release its MLA tmpfs staging area.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "delivery_id": { "type": "string" }
                    },
                    "required": ["delivery_id"]
                }
            },
            {
                "name": "relay_deliver",
                "description": "Deliver a LangP frame verbatim to an explicit destination via the unified DeliveryKernel/MLA/CLEAR path.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "conv": { "type": "string" },
                        "msg": { "type": "string" },
                        "from": { "type": "string" },
                        "to": { "type": "string" },
                        "frame_base64": { "type": "string" }
                    },
                    "required": ["conv", "msg", "from", "to", "frame_base64"]
                }
            },
            {
                "name": "relay_sync",
                "description": "Reconnect recognition reconciliation (never auto-resends).",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "to": { "type": "string" },
                        "conv": { "type": "string" },
                        "peer_known_seq": { "type": "integer", "minimum": 0 }
                    },
                    "required": ["to", "conv", "peer_known_seq"]
                }
            },
            {
                "name": "relay_status",
                "description": "Return volatile presence snapshot, route count, MLA tmpfs status, and CLEAR checkpoint stats.",
                "inputSchema": {
                    "type": "object",
                    "properties": {}
                }
            },
            {
                "name": "relay_service_register",
                "description": "Register a volatile service location in the bounded Service Directory (requires authorized principal and credential).",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "service_id": { "type": "string" },
                        "url": { "type": "string" },
                        "transport": { "type": "string" },
                        "scope": { "type": "string", "enum": ["lan_direct", "public_https"] },
                        "principal": { "type": "string" },
                        "credential": { "type": "string" },
                        "boot_generation": { "type": "integer", "minimum": 1 },
                        "source_generation": { "type": "integer", "minimum": 1 },
                        "ttl_secs": { "type": "integer", "minimum": 1 },
                        "fingerprint": { "type": "string" },
                        "instance_label": { "type": "string" },
                        "expected_relay_instance_id": { "type": "string" }
                    },
                    "required": ["service_id", "url", "principal", "credential", "source_generation", "expected_relay_instance_id"]
                }
            },
            {
                "name": "relay_service_update",
                "description": "Update an existing service location with monotonic (boot_generation, source_generation).",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "service_id": { "type": "string" },
                        "url": { "type": "string" },
                        "transport": { "type": "string" },
                        "scope": { "type": "string", "enum": ["lan_direct", "public_https"] },
                        "principal": { "type": "string" },
                        "credential": { "type": "string" },
                        "boot_generation": { "type": "integer", "minimum": 1 },
                        "source_generation": { "type": "integer", "minimum": 1 },
                        "ttl_secs": { "type": "integer", "minimum": 1 },
                        "fingerprint": { "type": "string" },
                        "instance_label": { "type": "string" },
                        "expected_relay_instance_id": { "type": "string" }
                    },
                    "required": ["service_id", "url", "principal", "credential", "source_generation", "expected_relay_instance_id"]
                }
            },
            {
                "name": "relay_service_resolve",
                "description": "Resolve a logical service ID from the volatile Service Directory (Registered != Reachable).",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "service_id": { "type": "string" },
                        "scope": { "type": "string", "enum": ["lan_direct", "public_https"] }
                    },
                    "required": ["service_id"]
                }
            },
            {
                "name": "relay_service_list",
                "description": "List all service records in the volatile Service Directory.",
                "inputSchema": {
                    "type": "object",
                    "properties": {}
                }
            },
            {
                "name": "relay_service_changes",
                "description": "Retrieve Service Directory changes strictly after since_generation.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "since_generation": { "type": "integer", "minimum": 0 },
                        "relay_instance_id": { "type": "string" }
                    },
                    "required": ["relay_instance_id", "since_generation"]
                }
            }
        ]
    })
}

enum ToolDispatch {
    Relay(&'static str),
    ServiceDirRegister,
    ServiceDirUpdate,
    ServiceDirResolve,
    ServiceDirList,
    ServiceDirChanges,
}

fn tool_name_to_dispatch(name: &str) -> Option<ToolDispatch> {
    match name {
        "relay_register" => Some(ToolDispatch::Relay("relay/register")),
        "relay_nickname" => Some(ToolDispatch::Relay("relay/nickname")),
        "relay_poll_notices" => Some(ToolDispatch::Relay("relay/poll_notices")),
        "relay_roster" => Some(ToolDispatch::Relay("relay/roster")),
        "relay_recv" => Some(ToolDispatch::Relay("relay/recv")),
        "relay_ack" => Some(ToolDispatch::Relay("relay/ack")),
        "relay_tx_status" => Some(ToolDispatch::Relay("relay/tx_status")),
        "relay_expire" => Some(ToolDispatch::Relay("relay/expire")),
        "relay_deliver" => Some(ToolDispatch::Relay("relay/deliver")),
        "relay_sync" => Some(ToolDispatch::Relay("relay/sync")),
        "relay_status" => Some(ToolDispatch::Relay("relay/status")),
        "relay_service_register" => Some(ToolDispatch::ServiceDirRegister),
        "relay_service_update" => Some(ToolDispatch::ServiceDirUpdate),
        "relay_service_resolve" => Some(ToolDispatch::ServiceDirResolve),
        "relay_service_list" => Some(ToolDispatch::ServiceDirList),
        "relay_service_changes" => Some(ToolDispatch::ServiceDirChanges),
        _ => None,
    }
}

/// RAII guard protecting an active MCP operation from idle expiration.
struct McpOpGuard<P: LangTmpfsPort + 'static> {
    state: Arc<RelaySharedState<P>>,
    session_id: String,
}

impl<P: LangTmpfsPort + 'static> Drop for McpOpGuard<P> {
    fn drop(&mut self) {
        if let Ok(mut sessions) = self.state.mcp_sessions.lock() {
            if let Some(entry) = sessions.get_mut(&self.session_id) {
                entry.in_flight_ops = entry.in_flight_ops.saturating_sub(1);
                entry.last_active = Instant::now();
            }
        }
    }
}

fn create_session<P: LangTmpfsPort + 'static>(
    state: &Arc<RelaySharedState<P>>,
) -> Result<String, &'static str> {
    let mut sessions = state
        .mcp_sessions
        .lock()
        .map_err(|_| "session_lock_failed")?;
    if sessions.len() >= MAX_MCP_SESSIONS {
        return Err("max_sessions_exceeded");
    }
    let sid = state.next_session_id("mcp");
    sessions.insert(
        sid.clone(),
        McpSessionEntry {
            subject_slot: SubjectSlot::default(),
            last_active: Instant::now(),
            in_flight_ops: 0,
        },
    );
    Ok(sid)
}

fn acquire_session_op<P: LangTmpfsPort + 'static>(
    state: &Arc<RelaySharedState<P>>,
    sid: Option<&str>,
) -> Result<(String, SubjectSlot, McpOpGuard<P>), &'static str> {
    let Some(sid) = sid else {
        return Err("missing_mcp_session_id");
    };
    let mut sessions = state
        .mcp_sessions
        .lock()
        .map_err(|_| "session_lock_failed")?;
    let Some(entry) = sessions.get_mut(sid) else {
        return Err("session_not_found_or_expired");
    };
    entry.last_active = Instant::now();
    entry.in_flight_ops = entry.in_flight_ops.saturating_add(1);
    let slot = Arc::clone(&entry.subject_slot);
    Ok((
        sid.to_string(),
        slot,
        McpOpGuard {
            state: Arc::clone(state),
            session_id: sid.to_string(),
        },
    ))
}

fn touch_session<P: LangTmpfsPort + 'static>(
    state: &Arc<RelaySharedState<P>>,
    sid: Option<&str>,
) -> Result<(), &'static str> {
    let Some(sid) = sid else {
        return Err("missing_mcp_session_id");
    };
    let mut sessions = state
        .mcp_sessions
        .lock()
        .map_err(|_| "session_lock_failed")?;
    let Some(entry) = sessions.get_mut(sid) else {
        return Err("session_not_found_or_expired");
    };
    entry.last_active = Instant::now();
    Ok(())
}

pub fn handle_mcp_http_connection<P: LangTmpfsPort + 'static>(
    mut stream: TcpStream,
    state: Arc<RelaySharedState<P>>,
) {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(15)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(10)));

    let Ok(reader_stream) = stream.try_clone() else {
        return;
    };
    let mut reader = BufReader::new(reader_stream);

    // 1. Request line
    let mut req_line = String::new();
    match reader
        .by_ref()
        .take(MAX_HTTP_HEADER_BYTES as u64)
        .read_line(&mut req_line)
    {
        Ok(0) | Err(_) => return,
        Ok(_) => {}
    }
    let parts: Vec<&str> = req_line.split_whitespace().collect();
    if parts.len() < 2 {
        write_http_response(
            &mut stream,
            "400 Bad Request",
            Some("text/plain"),
            None,
            &[],
            b"bad request line\n",
        );
        return;
    }
    let http_method = parts[0];
    let raw_target = parts[1];
    let path = raw_target.split('?').next().unwrap_or(raw_target);

    // 2. Headers (bounded)
    let mut header_bytes = req_line.len();
    let mut content_length: usize = 0;
    let mut session_header: Option<String> = None;
    let mut origin_header: Option<String> = None;
    let mut header_count: usize = 0;

    loop {
        let mut hline = String::new();
        match reader
            .by_ref()
            .take((MAX_HTTP_HEADER_BYTES.saturating_sub(header_bytes)) as u64)
            .read_line(&mut hline)
        {
            Ok(0) | Err(_) => {
                write_http_response(
                    &mut stream,
                    "400 Bad Request",
                    Some("text/plain"),
                    None,
                    &[],
                    b"incomplete headers\n",
                );
                return;
            }
            Ok(n) => {
                header_bytes += n;
                if header_bytes >= MAX_HTTP_HEADER_BYTES {
                    write_http_response(
                        &mut stream,
                        "431 Request Header Fields Too Large",
                        None,
                        None,
                        &[],
                        b"",
                    );
                    return;
                }
            }
        }
        if hline == "\r\n" || hline == "\n" {
            break;
        }
        header_count += 1;
        if header_count > MAX_HTTP_HEADERS {
            write_http_response(
                &mut stream,
                "431 Request Header Fields Too Large",
                None,
                None,
                &[],
                b"",
            );
            return;
        }
        if let Some((k, v)) = hline.split_once(':') {
            let key = k.trim().to_ascii_lowercase();
            let val = v.trim();
            match key.as_str() {
                "content-length" => match val.parse::<usize>() {
                    Ok(len) if len <= MAX_LINE_BYTES => content_length = len,
                    Ok(_) => {
                        write_http_response(
                            &mut stream,
                            "413 Payload Too Large",
                            None,
                            None,
                            &[],
                            b"",
                        );
                        return;
                    }
                    Err(_) => {
                        write_http_response(&mut stream, "400 Bad Request", None, None, &[], b"");
                        return;
                    }
                },
                "mcp-session-id" if !val.is_empty() && val.len() <= 128 => {
                    session_header = Some(val.to_string());
                }
                "origin" => {
                    origin_header = Some(val.to_string());
                }
                _ => {}
            }
        }
    }

    // 2.5. Liveness & LangP capability healthcheck (no auth, no secrets, read-only)
    if (path == "/health" || path == "/healthz") && (http_method == "GET" || http_method == "HEAD")
    {
        #[cfg(unix)]
        let clear_configured = state.checkpoint_worker.is_some();
        #[cfg(not(unix))]
        let clear_configured = false;

        let payload = json!({
            "ok": true,
            "service": "cosm-relay",
            "version": env!("CARGO_PKG_VERSION"),
            "profile": "lan",
            "relay_instance_id": state.service_directory.relay_instance_id(),
            "mcp_endpoint": state.mcp_endpoint,
            "mcp_protocol_version": MCP_PROTOCOL_VERSION,
            "reachability_note": "liveness_and_spec_only",
            "langp": {
                "version": "phase0",
                "header_len": FRAME_HEADER_LEN,
                "wire_format": "TOKEN:u8 | FLAGS:u8 | LEN:u16be | PAYLOAD",
                "max_frame_bytes": FRAME_HEADER_LEN + (u16::MAX as usize),
                "flags": {
                    "F_CONT": F_CONT,
                    "F_LAST": F_LAST,
                    "F_ENC": F_ENC
                }
            },
            "service_directory_enabled": state.service_directory.is_enabled(),
            "mla_tmpfs_enabled": state.staging.is_some(),
            "clear_configured": clear_configured
        });
        if http_method == "HEAD" {
            write_http_response(&mut stream, "200 OK", Some("application/json"), None, &[], b"");
        } else {
            write_jsonrpc_http(&mut stream, "200 OK", None, &payload);
        }
        return;
    }

    // 3. Enforce configured `mcp.endpoint` strictly
    if path != state.mcp_endpoint {
        write_http_response(
            &mut stream,
            "404 Not Found",
            Some("application/json"),
            None,
            &[],
            format!(
                "{{\"error\":\"endpoint_not_found\",\"expected\":\"{}\"}}\n",
                state.mcp_endpoint
            )
            .as_bytes(),
        );
        return;
    }

    // 4. Origin validation (MCP Streamable HTTP DNS rebinding protection)
    if let Some(ref origin) = origin_header {
        if !origin_allowed(origin, &state.gate) {
            write_http_response(
                &mut stream,
                "403 Forbidden",
                Some("application/json"),
                None,
                &[],
                b"{\"error\":\"origin_not_allowed\"}\n",
            );
            return;
        }
    }

    match http_method {
        "OPTIONS" => {
            write_http_response(
                &mut stream,
                "204 No Content",
                None,
                None,
                &[("Allow", "POST, DELETE, OPTIONS")],
                b"",
            );
        }
        "GET" | "HEAD" => {
            write_http_response(
                &mut stream,
                "405 Method Not Allowed",
                Some("text/plain"),
                None,
                &[("Allow", "POST, DELETE, OPTIONS")],
                b"SSE stream not offered; use POST\n",
            );
        }
        "DELETE" => {
            let Some(ref sid) = session_header else {
                write_http_response(
                    &mut stream,
                    "400 Bad Request",
                    Some("application/json"),
                    None,
                    &[],
                    b"{\"error\":\"missing_mcp_session_id\"}\n",
                );
                return;
            };
            let removed = {
                let Ok(mut sessions) = state.mcp_sessions.lock() else {
                    write_http_response(&mut stream, "500 Internal Server Error", None, None, &[], b"");
                    return;
                };
                match sessions.get(sid) {
                    None => Err("session_not_found"),
                    Some(entry) if entry.in_flight_ops > 0 => Err("session_busy"),
                    Some(_) => Ok(sessions.remove(sid).unwrap()),
                }
            };
            match removed {
                Ok(entry) => {
                    let subj_opt = entry.subject_slot.lock().ok().and_then(|g| g.clone());
                    release_session(&state, sid, subj_opt.as_deref());
                    write_http_response(
                        &mut stream,
                        "200 OK",
                        Some("application/json"),
                        None,
                        &[],
                        b"{\"ok\":true}\n",
                    );
                }
                Err("session_busy") => {
                    write_http_response(
                        &mut stream,
                        "409 Conflict",
                        Some("application/json"),
                        None,
                        &[],
                        b"{\"error\":\"session_has_in_flight_ops\"}\n",
                    );
                }
                Err(_) => {
                    write_http_response(
                        &mut stream,
                        "404 Not Found",
                        Some("application/json"),
                        None,
                        &[],
                        b"{\"error\":\"session_not_found_or_expired\"}\n",
                    );
                }
            }
        }
        "POST" => {
            let mut body = vec![0u8; content_length];
            if content_length > 0 && reader.read_exact(&mut body).is_err() {
                write_http_response(&mut stream, "400 Bad Request", None, None, &[], b"");
                return;
            }
            let Ok(req) = serde_json::from_slice::<Value>(&body) else {
                let err = json!({
                    "jsonrpc": "2.0",
                    "id": Value::Null,
                    "error": { "code": -32700, "message": "Parse error" }
                });
                write_jsonrpc_http(&mut stream, "400 Bad Request", None, &err);
                return;
            };

            let id = req.get("id").cloned();
            let method = req.get("method").and_then(|v| v.as_str()).unwrap_or("");
            let params = req.get("params").cloned().unwrap_or_else(|| json!({}));

            match method {
                "initialize" => {
                    let sid = match create_session(&state) {
                        Ok(s) => s,
                        Err(e) => {
                            let err = json!({
                                "jsonrpc": "2.0",
                                "id": id.unwrap_or(Value::Null),
                                "error": { "code": -32000, "message": e }
                            });
                            write_jsonrpc_http(&mut stream, "503 Service Unavailable", None, &err);
                            return;
                        }
                    };
                    let resp = json!({
                        "jsonrpc": "2.0",
                        "id": id.unwrap_or(Value::Null),
                        "result": {
                            "protocolVersion": MCP_PROTOCOL_VERSION,
                            "capabilities": {
                                "tools": { "listChanged": false }
                            },
                            "serverInfo": {
                                "name": "cosm-relay",
                                "version": env!("CARGO_PKG_VERSION")
                            },
                            "instructions": format!(
                                "COSM-Relay Streamable HTTP MCP endpoint ({}) on LAN profile.",
                                state.mcp_public_url
                            )
                        }
                    });
                    write_jsonrpc_http(&mut stream, "200 OK", Some(&sid), &resp);
                }
                "notifications/initialized" => {
                    if let Err(e) = touch_session(&state, session_header.as_deref()) {
                        let err = json!({
                            "jsonrpc": "2.0",
                            "id": Value::Null,
                            "error": { "code": -32001, "message": e }
                        });
                        write_jsonrpc_http(&mut stream, "404 Not Found", None, &err);
                        return;
                    }
                    write_http_response(
                        &mut stream,
                        "202 Accepted",
                        None,
                        session_header.as_deref(),
                        &[],
                        b"",
                    );
                }
                m if m.starts_with("notifications/") && id.is_none() => {
                    if session_header.is_some()
                        && touch_session(&state, session_header.as_deref()).is_err()
                    {
                        let err = json!({
                            "jsonrpc": "2.0",
                            "id": Value::Null,
                            "error": { "code": -32001, "message": "session_not_found_or_expired" }
                        });
                        write_jsonrpc_http(&mut stream, "404 Not Found", None, &err);
                        return;
                    }
                    write_http_response(
                        &mut stream,
                        "202 Accepted",
                        None,
                        session_header.as_deref(),
                        &[],
                        b"",
                    );
                }
                "ping" => {
                    if session_header.is_some() {
                        if let Err(e) = touch_session(&state, session_header.as_deref()) {
                            let err = json!({
                                "jsonrpc": "2.0",
                                "id": id.unwrap_or(Value::Null),
                                "error": { "code": -32001, "message": e }
                            });
                            write_jsonrpc_http(&mut stream, "404 Not Found", None, &err);
                            return;
                        }
                    }
                    let resp = json!({
                        "jsonrpc": "2.0",
                        "id": id.unwrap_or(Value::Null),
                        "result": {}
                    });
                    write_jsonrpc_http(&mut stream, "200 OK", session_header.as_deref(), &resp);
                }
                "tools/list" => {
                    if let Err(e) = touch_session(&state, session_header.as_deref()) {
                        let err = json!({
                            "jsonrpc": "2.0",
                            "id": id.unwrap_or(Value::Null),
                            "error": { "code": -32001, "message": e }
                        });
                        write_jsonrpc_http(&mut stream, "404 Not Found", None, &err);
                        return;
                    }
                    let resp = json!({
                        "jsonrpc": "2.0",
                        "id": id.unwrap_or(Value::Null),
                        "result": mcp_tools_list()
                    });
                    write_jsonrpc_http(&mut stream, "200 OK", session_header.as_deref(), &resp);
                }
                "tools/call" => {
                    let tool_name = params.get("name").and_then(|v| v.as_str()).unwrap_or("");
                    let args = params.get("arguments").cloned().unwrap_or_else(|| json!({}));
                    let Some(target) = tool_name_to_dispatch(tool_name) else {
                        let err = json!({
                            "jsonrpc": "2.0",
                            "id": id.unwrap_or(Value::Null),
                            "error": { "code": -32602, "message": format!("unknown tool '{}'", tool_name) }
                        });
                        write_jsonrpc_http(&mut stream, "200 OK", session_header.as_deref(), &err);
                        return;
                    };
                    // Strictly require an initialized, live session (never auto-create).
                    let (sid, subj_slot, _op_guard) =
                        match acquire_session_op(&state, session_header.as_deref()) {
                            Ok(v) => v,
                            Err(e) => {
                                let err = json!({
                                    "jsonrpc": "2.0",
                                    "id": id.unwrap_or(Value::Null),
                                    "error": { "code": -32001, "message": e }
                                });
                                write_jsonrpc_http(&mut stream, "404 Not Found", None, &err);
                                return;
                            }
                        };
                    let inner = match target {
                        ToolDispatch::Relay(relay_method) => {
                            dispatch_relay_method(&state, &sid, &subj_slot, relay_method, &args)
                        }
                        ToolDispatch::ServiceDirRegister => {
                            state.service_directory.register_or_update(&args, false)
                        }
                        ToolDispatch::ServiceDirUpdate => {
                            state.service_directory.register_or_update(&args, true)
                        }
                        ToolDispatch::ServiceDirResolve => state.service_directory.resolve(&args),
                        ToolDispatch::ServiceDirList => state.service_directory.list(),
                        ToolDispatch::ServiceDirChanges => state.service_directory.changes(&args),
                    };
                    let is_err = !inner.get("ok").and_then(|v| v.as_bool()).unwrap_or(false);
                    let text = serde_json::to_string(&inner).unwrap_or_else(|_| "{}".into());
                    let resp = json!({
                        "jsonrpc": "2.0",
                        "id": id.unwrap_or(Value::Null),
                        "result": {
                            "content": [{ "type": "text", "text": text }],
                            "isError": is_err
                        }
                    });
                    write_jsonrpc_http(&mut stream, "200 OK", Some(&sid), &resp);
                }
                _ => {
                    let err = json!({
                        "jsonrpc": "2.0",
                        "id": id.unwrap_or(Value::Null),
                        "error": { "code": -32601, "message": format!("method not found: '{}'", method) }
                    });
                    write_jsonrpc_http(&mut stream, "200 OK", session_header.as_deref(), &err);
                }
            }
        }
        _ => {
            write_http_response(
                &mut stream,
                "405 Method Not Allowed",
                None,
                None,
                &[("Allow", "POST, DELETE, OPTIONS")],
                b"",
            );
        }
    }
}
