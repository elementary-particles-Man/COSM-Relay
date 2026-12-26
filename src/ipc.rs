use serde::{Deserialize, Serialize};
use std::fs;
use std::io::{BufRead, BufReader, Write};
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
#[cfg(unix)]
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum IpcRequest {
    Status {
        lane_id: Option<String>,
    },
    Submit {
        lane_id: String,
        task_id: String,
        payload_json: String,
        in_reply_to: Option<String>,
    },
    GetReport {
        lane_id: String,
    },
    Ack {
        lane_id: String,
        report_id: String,
    },
    Pause {
        lane_id: String,
    },
    Resume {
        lane_id: String,
    },
    Stop {
        lane_id: String,
    },
    Interrupt {
        lane_id: String,
        reason: Option<String>,
    },
    Reconcile {
        lane_id: String,
    },
    Diagnose {
        lane_id: String,
    },
    GetAlerts {
        lane_id: String,
    },
    ExportRaw {
        lane_id: String,
    },
    GetPendingApprovals {
        lane_id: String,
    },
    ResolveApproval {
        lane_id: String,
        binding_epoch: u64,
        app_server_connection_generation: u64,
        task_id: String,
        turn_id: String,
        request_id: serde_json::Value,
        decision: crate::core::approval::ApprovalDecision,
        reason: Option<String>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IpcResponse {
    pub success: bool,
    pub payload: serde_json::Value,
    pub error: Option<String>,
}

pub struct IpcServer {
    socket_path: PathBuf,
    running: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

#[cfg(unix)]
impl IpcServer {
    pub fn start<H>(socket_path: PathBuf, handler: H) -> std::io::Result<Self>
    where
        H: Fn(IpcRequest) -> IpcResponse + Send + Sync + 'static,
    {
        if let Some(parent) = socket_path.parent() {
            fs::create_dir_all(parent)?;
            // Enforce 0700 permissions on IPC directory
            let perms = fs::Permissions::from_mode(0o700);
            let _ = fs::set_permissions(parent, perms);
        }

        // Safety check: if socket exists, test if a live process is listening
        if socket_path.exists() {
            if UnixStream::connect(&socket_path).is_ok() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::AddrInUse,
                    format!(
                        "IPC socket {:?} is actively in use by another process",
                        socket_path
                    ),
                ));
            }
            // Stale socket, remove it
            let _ = fs::remove_file(&socket_path);
        }

        let listener = UnixListener::bind(&socket_path)?;
        listener.set_nonblocking(true)?;

        // Enforce 0600 on the socket file
        let socket_perms = fs::Permissions::from_mode(0o600);
        let _ = fs::set_permissions(&socket_path, socket_perms);

        let running = Arc::new(AtomicBool::new(true));
        let running_clone = running.clone();
        let handler_arc = Arc::new(handler);

        let handle = thread::spawn(move || {
            while running_clone.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        let h = handler_arc.clone();
                        thread::spawn(move || {
                            let mut reader = BufReader::new(&stream);
                            let mut line = String::new();
                            if reader.read_line(&mut line).is_ok() {
                                let trimmed = line.trim();
                                if let Ok(req) = serde_json::from_str::<IpcRequest>(trimmed) {
                                    let resp = h(req);
                                    if let Ok(resp_json) = serde_json::to_string(&resp) {
                                        let mut writer = &stream;
                                        let _ = writer.write_all(resp_json.as_bytes());
                                        let _ = writer.write_all(b"\n");
                                        let _ = writer.flush();
                                    }
                                }
                            }
                        });
                    }
                    Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(std::time::Duration::from_millis(50));
                    }
                    Err(_) => {
                        break;
                    }
                }
            }
        });

        Ok(Self {
            socket_path,
            running,
            handle: Some(handle),
        })
    }

    pub fn stop(&mut self) {
        self.running.store(false, Ordering::Relaxed);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
        if self.socket_path.exists() {
            let _ = fs::remove_file(&self.socket_path);
        }
    }
}

#[cfg(unix)]
impl Drop for IpcServer {
    fn drop(&mut self) {
        self.stop();
    }
}

/// Windows / non-Unix IPC transport using loopback TCP + endpoint descriptor file.
/// Writes `127.0.0.1:<port>` into `socket_path` and cleans it up on `stop`/`Drop`.
#[cfg(not(unix))]
impl IpcServer {
    pub fn start<H>(socket_path: PathBuf, handler: H) -> std::io::Result<Self>
    where
        H: Fn(IpcRequest) -> IpcResponse + Send + Sync + 'static,
    {
        use std::net::{SocketAddr, TcpListener, TcpStream};
        use std::time::Duration;

        if let Some(parent) = socket_path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)?;
            }
        }

        if socket_path.exists() {
            let content = fs::read_to_string(&socket_path).unwrap_or_default();
            let alive = content
                .trim()
                .parse::<SocketAddr>()
                .map(|addr| TcpStream::connect_timeout(&addr, Duration::from_millis(200)).is_ok())
                .unwrap_or(false);
            if alive {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::AddrInUse,
                    "IPC endpoint already in use",
                ));
            }
            let _ = fs::remove_file(&socket_path);
        }

        let listener = TcpListener::bind("127.0.0.1:0")?;
        listener.set_nonblocking(true)?;
        let addr = listener.local_addr()?;
        fs::write(&socket_path, addr.to_string())?;

        let running = Arc::new(AtomicBool::new(true));
        let running_clone = Arc::clone(&running);
        let handler_arc = Arc::new(handler);

        let handle = thread::spawn(move || {
            while running_clone.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        let h = Arc::clone(&handler_arc);
                        thread::spawn(move || {
                            let Ok(mut writer) = stream.try_clone() else {
                                return;
                            };
                            let mut reader = BufReader::new(stream);
                            let mut line = String::new();
                            if let Ok(n) = reader.read_line(&mut line) {
                                if n > 0 {
                                    if let Ok(req) = serde_json::from_str::<IpcRequest>(line.trim()) {
                                        let resp = h(req);
                                        if let Ok(json) = serde_json::to_string(&resp) {
                                            let _ = writer.write_all(json.as_bytes());
                                            let _ = writer.write_all(b"\n");
                                            let _ = writer.flush();
                                        }
                                    }
                                }
                            }
                        });
                    }
                    Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(50));
                    }
                    Err(_) => {
                        break;
                    }
                }
            }
        });

        Ok(Self {
            socket_path,
            running,
            handle: Some(handle),
        })
    }

    pub fn stop(&mut self) {
        self.running.store(false, Ordering::Relaxed);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
        let _ = fs::remove_file(&self.socket_path);
    }
}

#[cfg(not(unix))]
impl Drop for IpcServer {
    fn drop(&mut self) {
        self.stop();
    }
}

pub struct IpcClient;

#[cfg(unix)]
impl IpcClient {
    pub fn send(socket_path: &Path, req: IpcRequest) -> std::io::Result<IpcResponse> {
        let mut stream = UnixStream::connect(socket_path)?;
        let line = serde_json::to_string(&req)?;
        stream.write_all(line.as_bytes())?;
        stream.write_all(b"\n")?;
        stream.flush()?;

        let mut reader = BufReader::new(stream);
        let mut resp_line = String::new();
        reader.read_line(&mut resp_line)?;
        let resp: IpcResponse = serde_json::from_str(resp_line.trim())
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e.to_string()))?;
        Ok(resp)
    }
}

#[cfg(not(unix))]
impl IpcClient {
    pub fn send(socket_path: &Path, req: IpcRequest) -> std::io::Result<IpcResponse> {
        use std::net::TcpStream;

        let content = fs::read_to_string(socket_path)?;
        let addr = content.trim();
        let mut stream = TcpStream::connect(addr)?;
        let json = serde_json::to_string(&req)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
        stream.write_all(json.as_bytes())?;
        stream.write_all(b"\n")?;
        stream.flush()?;
        let mut reader = BufReader::new(stream);
        let mut line = String::new();
        reader.read_line(&mut line)?;
        serde_json::from_str::<IpcResponse>(line.trim())
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))
    }
}
