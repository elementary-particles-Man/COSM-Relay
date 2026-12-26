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
pub const ERR_CLEAR_EVIDENCE_REQUIRED: i64 = -32004;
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
        if from.is_empty() || to.is_empty() {
            return Err((ERR_INVALID_PARAMS, "from and to must be non-empty"));
        }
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

        let record = self
            .core
            .records()
            .iter()
            .find(|r| r.seq == seq)
            .ok_or((ERR_NOT_DELIVERED, "record not found for seq"))?;

        let (delivery_state, record_state, outcome) = match record.state {
            crate::langp_delivery::DeliveryState::DeliveredUnrecorded => {
                ("delivered", "unrecorded", DeliveryOutcome::Delivered)
            }
            crate::langp_delivery::DeliveryState::Pending => {
                ("pending", "unrecorded", DeliveryOutcome::Unknown)
            }
            crate::langp_delivery::DeliveryState::Recorded => {
                ("delivered", "recorded", DeliveryOutcome::Delivered)
            }
            crate::langp_delivery::DeliveryState::NotDelivered => {
                ("not_delivered", "unrecorded", DeliveryOutcome::NotDelivered)
            }
            crate::langp_delivery::DeliveryState::Unknown => {
                ("unknown", "unknown", DeliveryOutcome::Unknown)
            }
        };
        if matches!(outcome, DeliveryOutcome::Unknown) {
            return Err((ERR_OUTCOME_UNKNOWN, "delivery outcome unknown; not resent"));
        }
        if matches!(outcome, DeliveryOutcome::NotDelivered) {
            return Err((ERR_NOT_DELIVERED, "not delivered"));
        }
        let correlation_id = params
            .get("correlation_id")
            .and_then(Value::as_str)
            .map(|s| s.to_string())
            .unwrap_or_else(|| format!("seq-{}", seq));
        Ok(json!({
            "seq": seq,
            "status": "delivered",
            "delivery_state": delivery_state,
            "record_state": record_state,
            "correlation_id": correlation_id,
            "frame_base64": b64_encode(&frame),
        }))
    }

    fn clear_ack(&mut self, _id: &Value, params: &Value) -> Result<Value, (i64, &'static str)> {
        let seq = params.get("seq").and_then(Value::as_u64).ok_or((ERR_INVALID_PARAMS, "seq required"))?;
        let evidence_id = params
            .get("evidence_id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(|s| s.to_string())
            .or_else(|| {
                params
                    .get("receipt_id")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .map(|s| s.to_string())
            });
        let clear_state = params.get("clear_state").and_then(Value::as_str).unwrap_or("");
        let evidence_id = match evidence_id {
            Some(v) if clear_state == "confirmed" => v,
            _ => {
                return Err((
                    ERR_CLEAR_EVIDENCE_REQUIRED,
                    "clear evidence required: non-empty evidence_id/receipt_id and clear_state confirmed",
                ))
            }
        };
        if self.core.clear_ack(seq) {
            Ok(json!({
                "seq": seq,
                "status": "recorded",
                "delivery_state": "delivered",
                "record_state": "recorded",
                "evidence_id": evidence_id,
            }))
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

    struct UnknownTransport {
        calls: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    }
    impl Transport for UnknownTransport {
        fn send(&mut self, _d: &str, _f: &[u8]) -> DeliveryOutcome {
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            DeliveryOutcome::Unknown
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
        assert_eq!(resp["result"]["delivery_state"], "delivered");
        assert_eq!(resp["result"]["record_state"], "unrecorded");
        assert_eq!(resp["result"]["correlation_id"], "seq-0");

        // Evidence-less clear_ack must be rejected and leave record unrecorded.
        let ack_no_evidence = json!({
            "jsonrpc": "2.0", "id": 2, "method": METHOD_CLEAR_ACK,
            "params": { "seq": 0 }
        });
        let resp_no_evidence = handler.handle(&ack_no_evidence);
        assert_eq!(resp_no_evidence["error"]["code"], ERR_CLEAR_EVIDENCE_REQUIRED);
        assert!(resp_no_evidence["result"].is_null());

        // Empty evidence / wrong clear_state also rejected.
        let ack_bad_state = json!({
            "jsonrpc": "2.0", "id": 3, "method": METHOD_CLEAR_ACK,
            "params": { "seq": 0, "evidence_id": "ev-1", "clear_state": "pending" }
        });
        assert_eq!(handler.handle(&ack_bad_state)["error"]["code"], ERR_CLEAR_EVIDENCE_REQUIRED);

        // With evidence and confirmed state, record is finalized and released.
        let ack = json!({
            "jsonrpc": "2.0", "id": 4, "method": METHOD_CLEAR_ACK,
            "params": { "seq": 0, "evidence_id": "ev-1", "clear_state": "confirmed" }
        });
        let resp_ack = handler.handle(&ack);
        assert_eq!(resp_ack["result"]["status"], "recorded");
        assert_eq!(resp_ack["result"]["delivery_state"], "delivered");
        assert_eq!(resp_ack["result"]["record_state"], "recorded");
        assert_eq!(resp_ack["result"]["evidence_id"], "ev-1");
    }

    #[test]
    fn unknown_delivery_returns_unknown_error_without_resend() {
        let frame = encode_phase0_frame(0x08, 0, b"hello").unwrap();
        let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut handler = McpDeliveryHandler::new(DeliveryCore::new(
            DeliveryConfig { max_pending_bytes: 1024 },
            UnknownTransport { calls: std::sync::Arc::clone(&calls) },
        ));
        let req = json!({
            "jsonrpc": "2.0", "id": 1, "method": METHOD_DELIVER,
            "params": { "from": "a", "to": "b", "frame_base64": b64_encode(&frame) }
        });
        let resp = handler.handle(&req);
        assert_eq!(resp["error"]["code"], ERR_OUTCOME_UNKNOWN);
        assert!(resp["result"].is_null());
        // No resend: exactly one transport call.
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    }
}
