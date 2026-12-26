//! Real CLEAR `core-dbd` HTTP transport (std-only, synchronous).
//!
//! Posts to `POST /dbd/commit` with a JSON `CommitRequest`. A 200
//! response maps to `ClearAck::Confirmed`; anything else is held as
//! `Failed`/`Unknown` and never triggers redelivery.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::time::Duration;

use crate::rev2_clear::ClearAck;

pub struct ClearHttpSink {
    host: String,
    port: u16,
    timeout: Duration,
}

impl ClearHttpSink {
    pub fn new(host: &str, port: u16) -> Self {
        Self {
            host: host.to_string(),
            port,
            timeout: Duration::from_secs(5),
        }
    }

    fn post_commit(&self, payload: &str) -> ClearAck {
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
        if reader.read_line(&mut status_line).is_err() {
            return ClearAck::Unknown;
        }
        match status_line.split_whitespace().nth(1) {
            Some("200") => ClearAck::Confirmed,
            Some(_) => ClearAck::Failed,
            None => ClearAck::Unknown,
        }
    }
}

impl crate::rev2_clear::ClearSink for ClearHttpSink {
    fn submit(&mut self, seq: u64, record: &[u8]) -> ClearAck {
        let payload = format!(
            "{{\"entry\":{{\"seq\":{},\"bytes_base64\":\"{}\"}}}}",
            seq,
            encode_b64(record)
        );
        self.post_commit(&payload)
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
    use std::io::Read as _;
    use std::net::TcpListener;

    #[test]
    fn clear_http_sink_against_local_mock() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = std::thread::spawn(move || {
            for _ in 0..1 {
                let (mut stream, _) = listener.accept().unwrap();
                let mut buf = Vec::new();
                // Read until the end of the request headers.
                let mut chunk = [0u8; 4096];
                loop {
                    let n = stream.read(&mut chunk).unwrap();
                    buf.extend_from_slice(&chunk[..n]);
                    if buf.windows(4).any(|w| w == b"\r\n\r\n") || n == 0 {
                        break;
                    }
                }
                stream
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\n\"accepted\"")
                    .unwrap();
            }
        });
        let mut sink = ClearHttpSink::new(&addr.ip().to_string(), addr.port());
        assert_eq!(sink.submit(1, b"frame"), ClearAck::Confirmed);
        handle.join().unwrap();
    }

    #[test]
    fn clear_http_sink_unreachable_is_unknown_not_redelivered() {
        let mut ledger = ClearLedger::new(ClearHttpSink::new("127.0.0.1", 1));
        assert_eq!(ledger.record(1, b"frame"), ClearAck::Unknown);
        assert_eq!(ledger.pending().len(), 1);
    }
}
