//! Rev.2 P2: MCP JSON-RPC interface carrying opaque LangP frames.
//!
//! The frame is transported as base64 in the JSON envelope; the MCP layer
//! never interprets LangP payloads. Delivery outcomes map to deterministic
//! JSON-RPC error codes, mirroring the Rev.1 HTTP error taxonomy
//! (Capacity / OutcomeUnknown / Protocol) without inheriting its async stack.

use crate::langp_delivery::{DeliveryCore, DeliveryError, DeliveryOutcome, Transport};
use serde_json::{json, Value};

pub const METHOD_DELIVER: &str = "relay.deliver";
pub const METHOD_CLEAR_ACK: &str = "relay.clear_ack";

pub const ERR_INVALID_PARAMS: i64 = -32602;
pub const ERR_INVALID_FRAME: i64 = -32602;
pub const ERR_CAPACITY: i64 = -32001;
pub const ERR_OUTCOME_UNKNOWN: i64 = -32002;
pub const ERR_NOT_DELIVERED: i64 = -32003;
pub const ERR_METHOD_NOT_FOUND: i64 = -32601;

fn b64_encode(data: &[u8]) -> String {
    const ALPHABET: &[u8; 64] =
        b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for chunk in data.chunks(3) {
        let b = [chunk[0], *chunk.get(1).unwrap_or(&0), *chunk.get(2).unwrap_or(&0)];
        out.push(ALPHABET[(b[0] >> 2) as usize] as char);
        out.push(ALPHABET[(((b[0] & 0x3f) << 4 | b[1] >> 4) & 0x3f) as usize] as char);
        out.push(if chunk.len() > 1 {
            ALPHABET[((b[1] & 0x0f) << 2 | b[2] >> 6) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            ALPHABET[(b[2] & 0x3f) as usize] as char
        } else {
            '='
        });
    }
    out
}

fn b64_decode(input: &str) -> Option<Vec<u8>> {
    let mut vals = Vec::new();
    for c in input.trim().as_bytes() {
        let v = match c {
            b'A'..=b'Z' => *c - b'A',
            b'a'..=b'z' => *c - b'a' + 26,
            b'0'..=b'9' => *c - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            b'=' => break,
            _ => return None,
        };
        vals.push(v);
    }
    if vals.len() % 4 == 1 {
        return None;
    }
    let mut out = Vec::new();
    for chunk in vals.chunks(4) {
        let n = chunk.len();
        let v0 = chunk[0];
        let v1 = *chunk.get(1).unwrap_or(&0);
        let v2 = *chunk.get(2).unwrap_or(&0);
        let v3 = *chunk.get(3).unwrap_or(&0);
        out.push(((v0 << 2) | (v1 >> 4)) as u8);
        if n > 2 {
            out.push((((v1 & 0x0f) << 4) | (v2 >> 2)) as u8);
        }
        if n > 3 {
            out.push((((v2 & 0x03) << 6) | v3) as u8);
        }
    }
    Some(out)
}

pub struct McpDeliveryHandler<T: Transport> {
    core: DeliveryCore<T>,
}

impl<T: Transport> McpDeliveryHandler<T> {
    pub fn new(core: DeliveryCore<T>) -> Self {
        Self { core }
    }

    pub fn handle(&mut self, request: &Value) -> Value {
        let id = request.get("id").cloned().unwrap_or(Value::Null);
        let method = request.get("method").and_then(Value::as_str).unwrap_or("");
        let params = request.get("params").cloned().unwrap_or_else(|| json!({}));

        let result = match method {
            METHOD_DELIVER => self.deliver(&id, &params),
            METHOD_CLEAR_ACK => self.clear_ack(&id, &params),
            _ => Err((ERR_METHOD_NOT_FOUND, "method not found")),
        };

        match result {
            Ok(value) => json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": value,
            }),
            Err((code, message)) => json!({
                "jsonrpc": "2.0",
                "id": id,
                "error": { "code": code, "message": message },
            }),
        }
    }

    fn deliver(&mut self, _id: &Value, params: &Value) -> Result<Value, (i64, &'static str)> {
        let from = params.get("from").and_then(Value::as_str).ok_or((ERR_INVALID_PARAMS, "from required"))?;
        let to = params.get("to").and_then(Value::as_str).ok_or((ERR_INVALID_PARAMS, "to required"))?;
        let encoded = params.get("frame_base64").and_then(Value::as_str)
            .ok_or((ERR_INVALID_PARAMS, "frame_base64 required"))?;
        let frame = b64_decode(encoded).ok_or((ERR_INVALID_PARAMS, "invalid base64"))?;

        let seq = self
            .core
            .deliver(from, to, &frame)
            .map_err(|e| match e {
                DeliveryError::InvalidFrame => (ERR_INVALID_FRAME, "invalid LangP frame"),
                DeliveryError::CapacityExceeded => (ERR_CAPACITY, "capacity exceeded"),
            })?;

        let state = self
            .core
            .records()
            .last()
            .map(|r| r.state)
            .unwrap_or(crate::langp_delivery::DeliveryState::DeliveredUnrecorded);
        let outcome = match state {
            crate::langp_delivery::DeliveryState::DeliveredUnrecorded => DeliveryOutcome::Delivered,
            crate::langp_delivery::DeliveryState::NotDelivered => DeliveryOutcome::NotDelivered,
            crate::langp_delivery::DeliveryState::Unknown => DeliveryOutcome::Unknown,
            _ => DeliveryOutcome::Delivered,
        };
        if matches!(outcome, DeliveryOutcome::Unknown) {
            return Err((ERR_OUTCOME_UNKNOWN, "delivery outcome unknown; not resent"));
        }
        if matches!(outcome, DeliveryOutcome::NotDelivered) {
            return Err((ERR_NOT_DELIVERED, "not delivered"));
        }
        Ok(json!({
            "seq": seq,
            "status": "delivered",
            "frame_base64": b64_encode(&frame),
        }))
    }

    fn clear_ack(&mut self, _id: &Value, params: &Value) -> Result<Value, (i64, &'static str)> {
        let seq = params.get("seq").and_then(Value::as_u64).ok_or((ERR_INVALID_PARAMS, "seq required"))?;
        if self.core.clear_ack(seq) {
            Ok(json!({ "seq": seq, "status": "recorded" }))
        } else {
            Err((ERR_INVALID_PARAMS, "no unrecorded delivered record for seq"))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::langp_delivery::{DeliveryConfig, DeliveryCore, Transport};
    use cosm_langp::encode_phase0_frame;

    struct OkTransport;
    impl Transport for OkTransport {
        fn send(&mut self, _d: &str, _f: &[u8]) -> DeliveryOutcome {
            DeliveryOutcome::Delivered
        }
    }

    #[test]
    fn mcp_deliver_roundtrip_preserves_frame() {
        let frame = encode_phase0_frame(0x08, 0, b"hello").unwrap();
        let mut handler = McpDeliveryHandler::new(DeliveryCore::new(
            DeliveryConfig { max_pending_bytes: 1024 },
            OkTransport,
        ));
        let req = json!({
            "jsonrpc": "2.0", "id": 1, "method": METHOD_DELIVER,
            "params": { "from": "a", "to": "b", "frame_base64": b64_encode(&frame) }
        });
        let resp = handler.handle(&req);
        assert_eq!(resp["result"]["status"], "delivered");
        assert_eq!(resp["result"]["frame_base64"], b64_encode(&frame));
        let ack = json!({
            "jsonrpc": "2.0", "id": 2, "method": METHOD_CLEAR_ACK,
            "params": { "seq": 0 }
        });
        assert_eq!(handler.handle(&ack)["result"]["status"], "recorded");
    }
}
