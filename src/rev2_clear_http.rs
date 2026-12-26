//! Real CLEAR `core-dbd` HTTP transport (std-only, synchronous).
//!
//! Posts to `POST /dbd/commit` with a JSON `CommitRequest`.
//! Confirmation requires explicit commit evidence in the response body;
//! a bare HTTP 200 is never treated as confirmed.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::time::Duration;

use crate::rev2_clear::ClearAck;

pub struct ClearHttpSink {
    host: String,
    port: u16,
    timeout: Duration,
    allow_unapproved_core_dbd: bool,
}

impl ClearHttpSink {
    pub fn new(host: &str, port: u16) -> Self {
        Self {
            host: host.to_string(),
            port,
            timeout: Duration::from_secs(5),
            allow_unapproved_core_dbd: false,
        }
    }

    pub fn with_unapproved_core_dbd(mut self, allow: bool) -> Self {
        self.allow_unapproved_core_dbd = allow;
        self
    }

    pub fn parse_clear_commit_response(status: u16, expected_seq: u64, body: &str) -> ClearAck {
        if status != 200 {
            return ClearAck::Failed;
        }
        let Ok(value) = serde_json::from_str::<serde_json::Value>(body) else {
            return ClearAck::Unknown;
        };
        let Some(obj) = value.as_object() else {
            return ClearAck::Unknown;
        };
        let status_ok = matches!(obj.get("status").and_then(|v| v.as_str()), Some("confirmed") | Some("committed"));
        let seq_ok = obj.get("seq").and_then(|v| v.as_u64()) == Some(expected_seq);
        let receipt_ok = obj
            .get("receipt_id")
            .and_then(|v| v.as_str())
            .is_some_and(|s| !s.is_empty());
        if status_ok && seq_ok && receipt_ok {
            ClearAck::Confirmed
        } else {
            ClearAck::Unknown
        }
    }

    fn post_commit(&self, expected_seq: u64, payload: &str) -> ClearAck {
        let addr = format!("{}:{}", self.host, self.port);
        let Ok(mut stream) = TcpStream::connect(&addr) else {
            return ClearAck::Unknown;
        };
        if stream.set_read_timeout(Some(self.timeout)).is_err()
            || stream.set_write_timeout(Some(self.timeout)).is_err()
        {
            return ClearAck::Unknown;
        }
        let req = format!(
            "POST /dbd/commit HTTP/1.1\r\nHost: {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            addr,
            payload.len(),
            payload
        );
        if stream.write_all(req.as_bytes()).is_err() {
            return ClearAck::Unknown;
        }
        let mut reader = BufReader::new(stream);
        let mut status_line = String::new();
        let n = match reader.read_line(&mut status_line) {
            Ok(n) => n,
            Err(_) => return ClearAck::Unknown,
        };
        if n == 0 {
            return ClearAck::Unknown;
        }
        let Some(status_str) = status_line.split_whitespace().nth(1) else {
            return ClearAck::Unknown;
        };
        let Ok(status) = status_str.parse::<u16>() else {
            return ClearAck::Unknown;
        };
        let mut content_length: Option<usize> = None;
        loop {
            let mut line = String::new();
            let n = match reader.read_line(&mut line) {
                Ok(n) => n,
                Err(_) => return ClearAck::Unknown,
            };
            if n == 0 {
                return ClearAck::Unknown;
            }
            if line == "\r\n" || line == "\n" {
                break;
            }
            if let Some((name, value)) = line.split_once(':') {
                if name.trim().eq_ignore_ascii_case("content-length") {
                    if let Ok(parsed) = value.trim().parse::<usize>() {
                        content_length = Some(parsed);
                    }
                }
            }
        }
        let body_bytes: Vec<u8> = match content_length {
            Some(len) => {
                let mut buf = vec![0u8; len];
                if reader.read_exact(&mut buf).is_err() {
                    return ClearAck::Unknown;
                }
                buf
            }
            None => {
                let mut buf = Vec::new();
                if reader.read_to_end(&mut buf).is_err() {
                    return ClearAck::Unknown;
                }
                buf
            }
        };
        let body = String::from_utf8_lossy(&body_bytes);
        Self::parse_clear_commit_response(status, expected_seq, &body)
    }
}

impl crate::rev2_clear::ClearSink for ClearHttpSink {
    fn submit(&mut self, seq: u64, record: &[u8]) -> ClearAck {
        if !self.allow_unapproved_core_dbd {
            return ClearAck::Failed;
        }
        let payload = format!(
            "{{\"entry\":{{\"seq\":{},\"bytes_base64\":\"{}\"}}}}",
            seq,
            encode_b64(record)
        );
        self.post_commit(seq, &payload)
    }
}

fn encode_b64(data: &[u8]) -> String {
    const ALPHABET: &[u8; 64] =
        b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for chunk in data.chunks(3) {
        let b = [chunk[0], *chunk.get(1).unwrap_or(&0), *chunk.get(2).unwrap_or(&0)];
        out.push(ALPHABET[(b[0] >> 2) as usize] as char);
        out.push(ALPHABET[(((b[0] & 0x3f) << 4 | b[1] >> 4) & 0x3f) as usize] as char);
        out.push(if chunk.len() > 1 {
            ALPHABET[(((b[1] & 0x0f) << 2 | b[2] >> 6) & 0x3f) as usize] as char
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rev2_clear::{ClearLedger, ClearSink};
    use std::net::TcpListener;

    #[test]
    fn default_product_path_blocks_unapproved_core_dbd() {
        let mut sink = ClearHttpSink::new("127.0.0.1", 1);
        assert_eq!(sink.submit(1, b"frame"), ClearAck::Failed);
    }

    #[test]
    fn bare_http_200_is_not_confirmed() {
        assert_eq!(
            ClearHttpSink::parse_clear_commit_response(200, 1, "\"accepted\""),
            ClearAck::Unknown
        );
    }

    #[test]
    fn valid_commit_evidence_confirms() {
        assert_eq!(
            ClearHttpSink::parse_clear_commit_response(
                200,
                1,
                r#"{"status":"confirmed","seq":1,"receipt_id":"r-1"}"#
            ),
            ClearAck::Confirmed
        );
    }

    #[test]
    fn mismatched_seq_is_unknown() {
        assert_eq!(
            ClearHttpSink::parse_clear_commit_response(
                200,
                1,
                r#"{"status":"confirmed","seq":2,"receipt_id":"r-1"}"#
            ),
            ClearAck::Unknown
        );
    }

    #[test]
    fn clear_http_sink_unreachable_is_unknown_not_redelivered() {
        let mut ledger = ClearLedger::new(
            ClearHttpSink::new("127.0.0.1", 1).with_unapproved_core_dbd(true),
        );
        assert_eq!(ledger.record(1, b"frame"), ClearAck::Unknown);
        assert_eq!(ledger.pending().len(), 1);
    }

    #[test]
    fn clear_http_sink_against_local_mock() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = std::thread::spawn(move || {
            for _ in 0..1 {
                let (mut stream, _) = listener.accept().unwrap();
                let mut buf = Vec::new();
                let mut chunk = [0u8; 4096];
                loop {
                    let n = stream.read(&mut chunk).unwrap();
                    buf.extend_from_slice(&chunk[..n]);
                    if buf.windows(4).any(|w| w == b"\r\n\r\n") || n == 0 {
                        break;
                    }
                }
                let body = r#"{"status":"confirmed","seq":1,"receipt_id":"r-1"}"#;
                stream
                    .write_all(
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{}",
                            body.len(),
                            body
                        )
                        .as_bytes(),
                    )
                    .unwrap();
            }
        });
        let mut sink = ClearHttpSink::new(&addr.ip().to_string(), addr.port())
            .with_unapproved_core_dbd(true);
        assert_eq!(sink.submit(1, b"frame"), ClearAck::Confirmed);
        handle.join().unwrap();
    }
}
