use serde_json::Value;
use std::fmt;
use std::io::{Read, Write};
use std::net::{Shutdown, TcpStream, ToSocketAddrs};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

#[derive(Debug)]
pub enum PhotonAdapterError {
    Io(std::io::Error),
    Json(serde_json::Error),
    InvalidUrl(String),
    Http { status: u16, message: String },
    InvalidResponse(String),
    ProcessTerminated,
    Timeout(String),
}

impl fmt::Display for PhotonAdapterError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => write!(f, "I/O error: {error}"),
            Self::Json(error) => write!(f, "JSON error: {error}"),
            Self::InvalidUrl(url) => write!(f, "invalid loopback worker URL: {url}"),
            Self::Http { status, message } => write!(f, "worker HTTP {status}: {message}"),
            Self::InvalidResponse(message) => {
                write!(f, "invalid PHOTON worker response: {message}")
            }
            Self::ProcessTerminated => write!(f, "PHOTON worker process terminated"),
            Self::Timeout(message) => write!(f, "PHOTON worker timeout: {message}"),
        }
    }
}

impl std::error::Error for PhotonAdapterError {}

impl From<std::io::Error> for PhotonAdapterError {
    fn from(error: std::io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<serde_json::Error> for PhotonAdapterError {
    fn from(error: serde_json::Error) -> Self {
        Self::Json(error)
    }
}

#[derive(Debug)]
pub struct PhotonHttpWorker {
    host: String,
    port: u16,
    model_id: String,
    launcher: Option<PathBuf>,
    child: Option<Child>,
    external: bool,
    external_pid: Option<u32>,
    generation: u64,
}

impl PhotonHttpWorker {
    pub fn spawn_from_env() -> Result<Self, PhotonAdapterError> {
        let base_url = std::env::var("COSM_RELAY_PHOTON_URL")
            .unwrap_or_else(|_| "http://127.0.0.1:18082".to_string());
        let (host, port) = parse_loopback_url(&base_url)?;
        let external = std::env::var("COSM_RELAY_PHOTON_EXTERNAL")
            .map(|value| matches!(value.as_str(), "1" | "true" | "TRUE"))
            .unwrap_or(false);
        let launcher = std::env::var_os("COSM_RELAY_PHOTON_LAUNCHER").map(PathBuf::from);
        if !external {
            let launcher = launcher.as_ref().ok_or_else(|| {
                PhotonAdapterError::InvalidUrl("COSM_RELAY_PHOTON_LAUNCHER is unset".to_string())
            })?;
            if !launcher.is_file() {
                return Err(PhotonAdapterError::InvalidUrl(format!(
                    "PHOTON launcher does not exist: {}",
                    launcher.display()
                )));
            }
        }
        let mut worker = Self {
            host,
            port,
            model_id: std::env::var("COSM_RELAY_PHOTON_MODEL_ID")
                .unwrap_or_else(|_| "photon-rust-worker".to_string()),
            launcher,
            child: None,
            external,
            external_pid: None,
            generation: 0,
        };
        if worker.external {
            worker.refresh_external_health()?;
        } else {
            worker.start()?;
        }
        Ok(worker)
    }

    pub fn start(&mut self) -> Result<(), PhotonAdapterError> {
        if self.external {
            return self.refresh_external_health();
        }
        if self
            .child
            .as_mut()
            .is_some_and(|child| child.try_wait().ok().flatten().is_none())
        {
            return Ok(());
        }
        if self.child.is_some() {
            self.child = None;
        }
        if self.get_json("/health").is_ok() {
            return Err(PhotonAdapterError::InvalidResponse(
                "PHOTON endpoint is already occupied; refusing to adopt an unowned process"
                    .to_string(),
            ));
        }

        let launcher = self.launcher.as_ref().ok_or_else(|| {
            PhotonAdapterError::InvalidUrl("PHOTON launcher is unavailable".to_string())
        })?;
        let child = Command::new(launcher)
            .env("PHOTON_HOST", &self.host)
            .env("PHOTON_PORT", self.port.to_string())
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()?;
        self.child = Some(child);
        let deadline = Instant::now() + Duration::from_secs(180);
        loop {
            if self
                .child
                .as_mut()
                .is_some_and(|process| process.try_wait().ok().flatten().is_some())
            {
                return Err(PhotonAdapterError::ProcessTerminated);
            }
            match self.get_json("/health") {
                Ok(value) if value.get("status").and_then(Value::as_str) == Some("ready") => {
                    self.generation = self.generation.saturating_add(1);
                    return Ok(());
                }
                Ok(_) | Err(_) => {}
            }
            if Instant::now() >= deadline {
                return Err(PhotonAdapterError::Timeout(
                    "worker did not become ready".to_string(),
                ));
            }
            std::thread::sleep(Duration::from_millis(250));
        }
    }

    pub fn restart(&mut self) -> Result<(), PhotonAdapterError> {
        self.stop()?;
        self.start()
    }

    pub fn stop(&mut self) -> Result<(), PhotonAdapterError> {
        if let Some(mut child) = self.child.take() {
            if child.try_wait()?.is_none() {
                child.kill()?;
                child.wait()?;
            }
        }
        Ok(())
    }

    pub fn is_alive(&mut self) -> bool {
        if self.external {
            return self.refresh_external_health().is_ok();
        }
        if let Some(child) = self.child.as_mut() {
            return child.try_wait().ok().flatten().is_none();
        }
        false
    }

    pub fn child_pid(&self) -> Option<u32> {
        self.child.as_ref().map(Child::id).or(self.external_pid)
    }

    pub fn generation(&self) -> u64 {
        self.generation
    }

    pub fn model_id(&self) -> &str {
        &self.model_id
    }

    fn refresh_external_health(&mut self) -> Result<(), PhotonAdapterError> {
        let health = self.get_json("/health")?;
        if health.get("status").and_then(Value::as_str) != Some("ready") {
            return Err(PhotonAdapterError::InvalidResponse(
                "external PHOTON worker is not ready".to_string(),
            ));
        }
        self.external_pid = health
            .get("pid")
            .and_then(Value::as_u64)
            .and_then(|pid| u32::try_from(pid).ok());
        if let Some(generation) = health.get("generation").and_then(Value::as_u64) {
            self.generation = generation;
        } else if self.generation == 0 {
            self.generation = 1;
        }
        Ok(())
    }

    pub fn complete(&mut self, payload_utf8: &str) -> Result<String, PhotonAdapterError> {
        if !self.is_alive() {
            return Err(PhotonAdapterError::ProcessTerminated);
        }
        let request = serde_json::json!({
            "model": self.model_id,
            "messages": [{"role": "user", "content": payload_utf8}],
            "max_tokens": 256,
            "temperature": 0,
            "top_p": 1,
            "stream": false,
        });
        let response = self.post_json("/v1/chat/completions", &request)?;
        let content = response
            .get("choices")
            .and_then(Value::as_array)
            .and_then(|choices| choices.first())
            .and_then(|choice| choice.get("message"))
            .and_then(|message| message.get("content"))
            .and_then(Value::as_str)
            .ok_or_else(|| {
                PhotonAdapterError::InvalidResponse(
                    "missing choices[0].message.content".to_string(),
                )
            })?;
        if content.trim().is_empty() {
            return Err(PhotonAdapterError::InvalidResponse(
                "empty worker report".to_string(),
            ));
        }
        Ok(content.to_string())
    }

    fn get_json(&self, path: &str) -> Result<Value, PhotonAdapterError> {
        self.request("GET", path, None)
    }

    fn post_json(&self, path: &str, value: &Value) -> Result<Value, PhotonAdapterError> {
        self.request("POST", path, Some(value))
    }

    fn request(
        &self,
        method: &str,
        path: &str,
        value: Option<&Value>,
    ) -> Result<Value, PhotonAdapterError> {
        let address = format!("{}:{}", self.host, self.port);
        let mut stream = TcpStream::connect_timeout(
            &address
                .to_socket_addrs()?
                .next()
                .ok_or_else(|| PhotonAdapterError::InvalidUrl(address.clone()))?,
            Duration::from_secs(2),
        )?;
        stream.set_read_timeout(Some(Duration::from_secs(120)))?;
        stream.set_write_timeout(Some(Duration::from_secs(5)))?;
        let body = value.map(serde_json::to_vec).transpose()?;
        let mut request = format!(
            "{method} {path} HTTP/1.0\r\nHost: {}\r\nConnection: close\r\nAccept: application/json\r\n",
            self.host
        );
        if let Some(ref body) = body {
            request.push_str("Content-Type: application/json\r\n");
            request.push_str(&format!("Content-Length: {}\r\n", body.len()));
        }
        request.push_str("\r\n");
        stream.write_all(request.as_bytes())?;
        if let Some(body) = body {
            stream.write_all(&body)?;
        }
        stream.shutdown(Shutdown::Write)?;
        let mut response = Vec::new();
        stream.read_to_end(&mut response)?;
        let separator = response
            .windows(4)
            .position(|window| window == b"\r\n\r\n")
            .ok_or_else(|| {
                PhotonAdapterError::InvalidResponse("missing HTTP header boundary".to_string())
            })?;
        let header = std::str::from_utf8(&response[..separator]).map_err(|_| {
            PhotonAdapterError::InvalidResponse("HTTP header is not UTF-8".to_string())
        })?;
        let status = header
            .lines()
            .next()
            .and_then(|line| line.split_whitespace().nth(1))
            .and_then(|code| code.parse::<u16>().ok())
            .ok_or_else(|| {
                PhotonAdapterError::InvalidResponse("missing HTTP status".to_string())
            })?;
        let body = &response[separator + 4..];
        let value: Value = serde_json::from_slice(body)?;
        if !(200..300).contains(&status) {
            let message = value
                .get("error")
                .and_then(|error| error.get("message"))
                .and_then(Value::as_str)
                .unwrap_or("worker request failed")
                .to_string();
            return Err(PhotonAdapterError::Http { status, message });
        }
        Ok(value)
    }
}

impl Drop for PhotonHttpWorker {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}

fn parse_loopback_url(url: &str) -> Result<(String, u16), PhotonAdapterError> {
    let rest = url
        .strip_prefix("http://")
        .ok_or_else(|| PhotonAdapterError::InvalidUrl(url.to_string()))?;
    let authority = rest.split('/').next().unwrap_or_default();
    let (host, port) = authority
        .rsplit_once(':')
        .ok_or_else(|| PhotonAdapterError::InvalidUrl(url.to_string()))?;
    if host != "127.0.0.1" && host != "localhost" {
        return Err(PhotonAdapterError::InvalidUrl(url.to_string()));
    }
    let port = port
        .parse::<u16>()
        .map_err(|_| PhotonAdapterError::InvalidUrl(url.to_string()))?;
    Ok((host.to_string(), port))
}
