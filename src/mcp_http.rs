//! Streamable HTTP MCP server endpoint (MCP 2025-03-26) for COSM-Relay.
//!
//! Runs on the same LAN listener (`0.0.0.0:18100`) as the TCP JSON-RPC 2.0
//! delivery transport. HTTP requests are routed strictly against the configured
//! `mcp.endpoint` (default `/mcp`); mismatches return `404 Not Found`.
//!
//! All `tools/call` operations dispatch directly into the unified
//! `transport::dispatch_relay_method` path (single source of truth for
//! `DeliveryKernel`, `PresenceRegistry`, `RouteEntry`, `MlaStaging`,
//! `ClearCheckpointWorker`, and `relay/sync`).

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{json, Value};

use crate::staging::LangTmpfsPort;
use crate::transport::{
    dispatch_relay_method, release_session, RelaySharedState, SubjectSlot, MAX_LINE_BYTES,
};

pub const MCP_PROTOCOL_VERSION: &str = "2025-03-26";
pub const MAX_HTTP_HEADER_BYTES: usize = 16 * 1024;
pub const MAX_HTTP_HEADERS: usize = 64;
pub const MAX_MCP_SESSIONS: usize = 1024;

pub fn is_http_prefix(first: &[u8]) -> bool {
    matches!(first.first(), Some(b'P' | b'G' | b'D' | b'O' | b'H'))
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
                "description": "Retrieve pending volatile notices (e.g. duplicate nickname notices) for this session's subject.",
                "inputSchema": {
                    "type": "object",
                    "properties": {}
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
            }
        ]
    })
}

fn tool_name_to_method(name: &str) -> Option<&'static str> {
    match name {
        "relay_register" => Some("relay/register"),
        "relay_nickname" => Some("relay/nickname"),
        "relay_poll_notices" => Some("relay/poll_notices"),
        "relay_deliver" => Some("relay/deliver"),
        "relay_sync" => Some("relay/sync"),
        "relay_status" => Some("relay/status"),
        _ => None,
    }
}

fn get_or_create_session<P: LangTmpfsPort + 'static>(
    state: &Arc<RelaySharedState<P>>,
    requested_sid: Option<&str>,
    allow_create: bool,
) -> Result<(String, SubjectSlot), &'static str> {
    let mut sessions = state
        .mcp_sessions
        .lock()
        .map_err(|_| "session_lock_failed")?;
    if let Some(sid) = requested_sid {
        if let Some(slot) = sessions.get(sid) {
            return Ok((sid.to_string(), Arc::clone(slot)));
        }
        if !allow_create {
            return Err("session_not_found");
        }
    }
    if !allow_create {
        return Err("missing_session_id");
    }
    if sessions.len() >= MAX_MCP_SESSIONS {
        return Err("max_sessions_exceeded");
    }
    let sid = requested_sid
        .filter(|s| !s.is_empty() && s.len() <= 128)
        .map(|s| s.to_string())
        .unwrap_or_else(|| state.next_session_id("mcp"));
    let slot = SubjectSlot::default();
    sessions.insert(sid.clone(), Arc::clone(&slot));
    Ok((sid, slot))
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
        write_http_response(&mut stream, "400 Bad Request", Some("text/plain"), None, &[], b"bad request line\n");
        return;
    }
    let http_method = parts[0];
    let raw_target = parts[1];
    let path = raw_target.split('?').next().unwrap_or(raw_target);

    // 2. Headers (bounded)
    let mut header_bytes = req_line.len();
    let mut content_length: usize = 0;
    let mut session_header: Option<String> = None;
    let mut header_count: usize = 0;

    loop {
        let mut hline = String::new();
        match reader
            .by_ref()
            .take((MAX_HTTP_HEADER_BYTES.saturating_sub(header_bytes)) as u64)
            .read_line(&mut hline)
        {
            Ok(0) | Err(_) => {
                write_http_response(&mut stream, "400 Bad Request", Some("text/plain"), None, &[], b"incomplete headers\n");
                return;
            }
            Ok(n) => {
                header_bytes += n;
                if header_bytes >= MAX_HTTP_HEADER_BYTES {
                    write_http_response(&mut stream, "431 Request Header Fields Too Large", None, None, &[], b"");
                    return;
                }
            }
        }
        if hline == "\r\n" || hline == "\n" {
            break;
        }
        header_count += 1;
        if header_count > MAX_HTTP_HEADERS {
            write_http_response(&mut stream, "431 Request Header Fields Too Large", None, None, &[], b"");
            return;
        }
        if let Some((k, v)) = hline.split_once(':') {
            let key = k.trim().to_ascii_lowercase();
            let val = v.trim();
            match key.as_str() {
                "content-length" => match val.parse::<usize>() {
                    Ok(len) if len <= MAX_LINE_BYTES => content_length = len,
                    Ok(_) => {
                        write_http_response(&mut stream, "413 Payload Too Large", None, None, &[], b"");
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
                _ => {}
            }
        }
    }

    // 3. Enforce configured `mcp.endpoint` strictly
    if path != state.mcp_endpoint {
        write_http_response(
            &mut stream,
            "404 Not Found",
            Some("application/json"),
            None,
            &[],
            format!("{{\"error\":\"endpoint_not_found\",\"expected\":\"{}\"}}\n", state.mcp_endpoint).as_bytes(),
        );
        return;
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
            // Streamable HTTP allows returning 405 when SSE stream is not offered.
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
            if let Some(ref sid) = session_header {
                let subj_opt = state
                    .mcp_sessions
                    .lock()
                    .ok()
                    .and_then(|mut m| m.remove(sid))
                    .and_then(|slot| slot.lock().ok().and_then(|g| g.clone()));
                release_session(&state, sid, subj_opt.as_deref());
                write_http_response(&mut stream, "200 OK", Some("application/json"), None, &[], b"{\"ok\":true}\n");
            } else {
                write_http_response(
                    &mut stream,
                    "400 Bad Request",
                    Some("application/json"),
                    None,
                    &[],
                    b"{\"error\":\"missing_mcp_session_id\"}\n",
                );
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
                    let (sid, _slot) =
                        match get_or_create_session(&state, session_header.as_deref(), true) {
                            Ok(v) => v,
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
                                "version": "0.2.0"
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
                    write_http_response(&mut stream, "202 Accepted", None, session_header.as_deref(), &[], b"");
                }
                m if m.starts_with("notifications/") && id.is_none() => {
                    write_http_response(&mut stream, "202 Accepted", None, session_header.as_deref(), &[], b"");
                }
                "ping" => {
                    let resp = json!({
                        "jsonrpc": "2.0",
                        "id": id.unwrap_or(Value::Null),
                        "result": {}
                    });
                    write_jsonrpc_http(&mut stream, "200 OK", session_header.as_deref(), &resp);
                }
                "tools/list" => {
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
                    let Some(relay_method) = tool_name_to_method(tool_name) else {
                        let err = json!({
                            "jsonrpc": "2.0",
                            "id": id.unwrap_or(Value::Null),
                            "error": { "code": -32602, "message": format!("unknown tool '{}'", tool_name) }
                        });
                        write_jsonrpc_http(&mut stream, "200 OK", session_header.as_deref(), &err);
                        return;
                    };
                    let (sid, subj_slot) = match get_or_create_session(
                        &state,
                        session_header.as_deref(),
                        true,
                    ) {
                        Ok(v) => v,
                        Err(e) => {
                            let err = json!({
                                "jsonrpc": "2.0",
                                "id": id.unwrap_or(Value::Null),
                                "error": { "code": -32000, "message": e }
                            });
                            write_jsonrpc_http(&mut stream, "400 Bad Request", None, &err);
                            return;
                        }
                    };
                    let inner = dispatch_relay_method(&state, &sid, &subj_slot, relay_method, &args);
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
