//! P3: Real bidirectional MCP/LangP TCP transport adapter.
//!
//! - Uses JSON-RPC 2.0 envelope for MCP framing, keeping opaque LangP bytes
//!   strictly separate inside `params.frame_base64`.
//! - Both local loopback and trusted LAN peers share the same state machine.
//! - Applies per-connection read/write timeouts so slow destinations do not
//!   stall unrelated deliveries.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::core::DeliveryOutcome;
use crate::gate::{LanGate, SubjectIdentity};
use crate::presence::{PresenceNotification, PresenceRegistry};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct McpDeliveryEnvelope {
    pub jsonrpc: String,
    pub method: String,
    pub params: McpDeliveryParams,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct McpDeliveryParams {
    pub conv: String,
    pub msg: String,
    pub from: String,
    pub to: String,
    pub frame_base64: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct McpDeliveryReply {
    pub jsonrpc: String,
    pub ok: bool,
    pub outcome: DeliveryOutcome,
    #[serde(default)]
    pub frame_len: usize,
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

/// Send one MCP JSON-RPC delivery envelope over TCP with explicit timeout.
pub fn send_mcp_frame_tcp(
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

    let env = McpDeliveryEnvelope {
        jsonrpc: "2.0".into(),
        method: "relay/deliver".into(),
        params: McpDeliveryParams {
            conv: conv.to_string(),
            msg: msg.to_string(),
            from: from.to_string(),
            to: to.to_string(),
            frame_base64: encode_b64(frame),
        },
    };
    let Ok(mut line) = serde_json::to_vec(&env) else {
        return DeliveryOutcome::NotDelivered;
    };
    line.push(b'\n');

    if stream.write_all(&line).is_err() || stream.flush().is_err() {
        // Bytes may have been partially sent; outcome is Unknown (no auto-resend).
        return DeliveryOutcome::Unknown;
    }

    let mut reader = BufReader::new(stream);
    let mut reply_line = String::new();
    match reader.read_line(&mut reply_line) {
        Ok(0) | Err(_) => DeliveryOutcome::Unknown,
        Ok(_) => match serde_json::from_str::<McpDeliveryReply>(reply_line.trim()) {
            Ok(rep) if rep.ok && rep.frame_len == frame.len() => rep.outcome,
            _ => DeliveryOutcome::Unknown,
        },
    }
}

/// Start a simple LAN-gated MCP receiver server for testing and local peer routing.
pub fn spawn_gated_tcp_server(
    bind_addr: SocketAddr,
    gate: Arc<LanGate>,
    presence: Arc<Mutex<PresenceRegistry>>,
    on_frame: Arc<dyn Fn(McpDeliveryParams, Vec<u8>) + Send + Sync>,
) -> std::io::Result<(SocketAddr, std::thread::JoinHandle<()>)> {
    let listener = TcpListener::bind(bind_addr)?;
    let local_addr = listener.local_addr()?;
    let handle = std::thread::spawn(move || {
        for incoming in listener.incoming() {
            let Ok(mut stream) = incoming else { continue };
            let Ok(peer) = stream.peer_addr() else { continue };
            if !gate.allow_peer(peer.ip()) {
                let _ = stream.write_all(b"{\"jsonrpc\":\"2.0\",\"ok\":false,\"error\":\"gate_denied\"}\n");
                continue;
            }
            let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
            let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));
            let on_frame_cl = Arc::clone(&on_frame);
            let pres_cl = Arc::clone(&presence);
            std::thread::spawn(move || {
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut line = Vec::new();
                if reader.by_ref().take(128 * 1024).read_until(b'\n', &mut line).is_err()
                    || line.is_empty()
                {
                    return;
                }
                if let Ok(env) = serde_json::from_slice::<McpDeliveryEnvelope>(&line) {
                    if env.method == "relay/deliver" {
                        if let Ok(raw_frame) = decode_b64(&env.params.frame_base64) {
                            if crate::core::validate_langp_frame(&raw_frame).is_ok() {
                                let len = raw_frame.len();
                                let from_id = SubjectIdentity::SelfDeclared(env.params.from.clone());
                                let _notices: Vec<PresenceNotification> = pres_cl
                                    .lock()
                                    .map(|mut p| {
                                        p.connect(
                                            format!("{}:{}", peer, env.params.from),
                                            &from_id,
                                            None,
                                            None,
                                        )
                                    })
                                    .unwrap_or_default();
                                on_frame_cl(env.params, raw_frame);
                                let reply = McpDeliveryReply {
                                    jsonrpc: "2.0".into(),
                                    ok: true,
                                    outcome: DeliveryOutcome::Delivered,
                                    frame_len: len,
                                };
                                if let Ok(mut b) = serde_json::to_vec(&reply) {
                                    b.push(b'\n');
                                    let _ = stream.write_all(&b);
                                }
                                return;
                            }
                        }
                    }
                }
                let _ = stream.write_all(b"{\"jsonrpc\":\"2.0\",\"ok\":false,\"outcome\":\"NotDelivered\"}\n");
            });
        }
    });
    Ok((local_addr, handle))
}
