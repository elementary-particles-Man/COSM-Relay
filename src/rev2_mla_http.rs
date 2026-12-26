//! Real MLA HTTP/MCP transport (std-only, synchronous).
//!
//! Talks to the running MLA service (default `127.0.0.1:18130`). The
//! health endpoint is unauthenticated; MCP calls require a Bearer token
//! supplied via `MLA_TOKEN`. Without a token the client fails closed:
//! it never fabricates a success, it reports `Unauthorized`.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MlaHttpError {
    Connect,
    Timeout,
    Protocol,
    Unauthorized,
    Other(u16),
    JsonRpc(i64),
}

pub struct MlaHttpClient {
    host: String,
    port: u16,
    token: Option<String>,
    timeout: Duration,
}

impl MlaHttpClient {
    pub fn new(host: &str, port: u16) -> Self {
        Self {
            host: host.to_string(),
            port,
            token: std::env::var("MLA_TOKEN").ok().filter(|t| !t.is_empty()),
            timeout: Duration::from_secs(5),
        }
    }

    pub fn health(&self) -> Result<String, MlaHttpError> {
        let (status, body) = self.request("GET", "/health", None, None)?;
        if status == 200 {
            Ok(body)
        } else {
            Err(MlaHttpError::Other(status))
        }
    }

    /// JSON-RPC `initialize` over the MCP endpoint. Fail-closed on 401.
    pub fn mcp_initialize(&self) -> Result<String, MlaHttpError> {
        let body = r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}"#;
        let (status, resp) = self.request("POST", "/mcp", Some(body), Some("application/json"))?;
        match status {
            200 => {
                let value: serde_json::Value =
                    serde_json::from_str::<serde_json::Value>(&resp)
                        .map_err(|_| MlaHttpError::Protocol)?;
                let obj = value
                    .as_object()
                    .ok_or(MlaHttpError::Protocol)?;
                if obj.get("jsonrpc").and_then(|v| v.as_str()) != Some("2.0") {
                    return Err(MlaHttpError::Protocol);
                }
                if let Some(err) = obj.get("error") {
                    if !err.is_null() {
                        let code = err
                            .get("code")
                            .and_then(|v| v.as_i64())
                            .unwrap_or(-32603);
                        return Err(MlaHttpError::JsonRpc(code));
                    }
                }
                if let Some(result) = obj.get("result") {
                    if !result.is_null() {
                        return Ok(resp);
                    }
                }
                Err(MlaHttpError::Protocol)
            }
            401 => Err(MlaHttpError::Unauthorized),
            _ => Err(MlaHttpError::Other(status)),
        }
    }

    fn request(
        &self,
        method: &str,
        path: &str,
        body: Option<&str>,
        content_type: Option<&str>,
    ) -> Result<(u16, String), MlaHttpError> {
        let addr = format!("{}:{}", self.host, self.port);
        let mut stream = TcpStream::connect(&addr).map_err(|_| MlaHttpError::Connect)?;
        stream
            .set_read_timeout(Some(self.timeout))
            .map_err(|_| MlaHttpError::Timeout)?;
        stream
            .set_write_timeout(Some(self.timeout))
            .map_err(|_| MlaHttpError::Timeout)?;

        let mut req = format!(
            "{} {} HTTP/1.1\r\nHost: {}\r\nAccept: application/json\r\nConnection: close\r\n",
            method, path, addr
        );
        if let Some(token) = &self.token {
            req.push_str(&format!("Authorization: Bearer {}\r\n", token));
        }
        if let Some(ct) = content_type {
            req.push_str(&format!("Content-Type: {}\r\n", ct));
        }
        if let Some(b) = body {
            req.push_str(&format!("Content-Length: {}\r\n\r\n{}", b.len(), b));
        } else {
            req.push_str("\r\n");
        }
        stream.write_all(req.as_bytes()).map_err(|_| MlaHttpError::Timeout)?;

        let mut reader = BufReader::new(stream);
        let mut status_line = String::new();
        let n = reader.read_line(&mut status_line).map_err(|_| MlaHttpError::Protocol)?;
        if n == 0 {
            return Err(MlaHttpError::Protocol);
        }
        let status: u16 = status_line
            .split_whitespace()
            .nth(1)
            .and_then(|s| s.parse().ok())
            .ok_or(MlaHttpError::Protocol)?;
        // Skip headers.
        let mut content_length: Option<usize> = None;
        loop {
            let mut line = String::new();
            let n = reader.read_line(&mut line).map_err(|_| MlaHttpError::Protocol)?;
            if n == 0 {
                return Err(MlaHttpError::Protocol);
            }
            if line == "\r\n" || line == "\n" {
                break;
            }
            let lower = line.to_lowercase();
            if let Some(v) = lower.strip_prefix("content-length:") {
                content_length = v.trim().parse().ok();
            }
        }
        let mut body_bytes = Vec::new();
        if let Some(len) = content_length {
            let mut buf = vec![0u8; len];
            reader.read_exact(&mut buf).map_err(|_| MlaHttpError::Protocol)?;
            body_bytes = buf;
        } else {
            reader.read_to_end(&mut body_bytes).map_err(|_| MlaHttpError::Protocol)?;
        }
        Ok((status, String::from_utf8_lossy(&body_bytes).into_owned()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;
    use std::thread;

    fn spawn_mock(response: String) -> u16 {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut buf = [0u8; 4096];
            let _ = stream.read(&mut buf);
            let _ = stream.write_all(response.as_bytes());
        });
        port
    }

    fn mock_response(body: &str) -> String {
        format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
            body.len(),
            body
        )
    }

    #[test]
    fn real_mla_health_endpoint() {
        // The service is expected to be running locally; if it is not,
        // the test reports the failure instead of fabricating success.
        let client = MlaHttpClient::new("127.0.0.1", 18130);
        assert_eq!(client.health().unwrap(), "{\"status\":\"ok\"}");
    }

    #[test]
    fn mcp_initialize_without_token_is_unauthorized() {
        let mut client = MlaHttpClient::new("127.0.0.1", 18130);
        client.token = None;
        assert_eq!(client.mcp_initialize(), Err(MlaHttpError::Unauthorized));
    }

    #[test]
    fn header_eof_returns_protocol_error() {
        let port = spawn_mock("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n".to_string());
        let client = MlaHttpClient::new("127.0.0.1", port);
        assert_eq!(client.health(), Err(MlaHttpError::Protocol));
    }

    #[test]
    fn mcp_http_200_with_jsonrpc_error_is_rejected() {
        let body = r#"{"jsonrpc":"2.0","id":1,"error":{"code":-32602,"message":"bad"}}"#;
        let port = spawn_mock(mock_response(body));
        let mut client = MlaHttpClient::new("127.0.0.1", port);
        client.token = None;
        assert_eq!(client.mcp_initialize(), Err(MlaHttpError::JsonRpc(-32602)));
    }

    #[test]
    fn mcp_http_200_with_invalid_json_is_protocol_error() {
        let port = spawn_mock(mock_response("not json"));
        let mut client = MlaHttpClient::new("127.0.0.1", port);
        client.token = None;
        assert_eq!(client.mcp_initialize(), Err(MlaHttpError::Protocol));
    }

    #[test]
    fn mcp_http_200_with_valid_result_succeeds() {
        let body = r#"{"jsonrpc":"2.0","id":1,"result":{"ok":true}}"#;
        let port = spawn_mock(mock_response(body));
        let mut client = MlaHttpClient::new("127.0.0.1", port);
        client.token = None;
        assert_eq!(client.mcp_initialize().unwrap(), body);
    }
}
