use std::env;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use cosm_relay::checkpoint::{ClearCheckpointClient, ClearCheckpointConfig, ClearCheckpointWorker};
use cosm_relay::config::{RelayConfig, DEFAULT_CONFIG_PATH};
use cosm_relay::gate::LanGate;
use cosm_relay::service_directory::ServiceDirectory;
use cosm_relay::staging::MlaStaging;
use cosm_relay::transport::{run_product_server, ProductServerConfig};

fn arg_value(args: &[String], key: &str) -> Option<String> {
    args.iter()
        .position(|a| a == key)
        .and_then(|i| args.get(i + 1).cloned())
}

fn arg_values(args: &[String], key: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut i = 0;
    while i < args.len() {
        if args[i] == key {
            if let Some(v) = args.get(i + 1) {
                out.push(v.clone());
                i += 2;
                continue;
            }
        }
        i += 1;
    }
    out
}

fn has_flag(args: &[String], key: &str) -> bool {
    args.iter().any(|a| a == key)
}

fn main() {
    let args: Vec<String> = env::args().skip(1).collect();
    if args.is_empty() || args[0] == "--help" || args[0] == "-h" || args[0] == "version" {
        println!("cosm-relay 0.2.0 (Rev.3.1 LAN-first profile)");
        println!(
            "Usage: cosm-relay serve [--config <PATH>] [--listen <IP:PORT>] [--profile lan] [--allow-cidr <CIDR>] [--route <NAME=IP:PORT> ...] [--mla-root <PATH>] [--mla-capacity <BYTES>] [--clear-socket <PATH> --clear-svc-uid <UID> --clear-svc-cred-file <FILE>] [--max-conns <N>] [--max-in-flight-bytes <BYTES>] [--forward-timeout-ms <MS>]"
        );
        println!("Defaults: config={} listen=0.0.0.0:18100 mla_url=http://0.0.0.0:18000 profile=lan", DEFAULT_CONFIG_PATH);
        return;
    }

    match args[0].as_str() {
        "serve" => {
            let mut cfg = if let Some(cfg_path) = arg_value(&args, "--config") {
                RelayConfig::load_from_path(Path::new(&cfg_path)).unwrap_or_else(|e| {
                    eprintln!("config error (no automatic fallback): {}", e);
                    std::process::exit(2);
                })
            } else if has_flag(&args, "--config") {
                eprintln!("config error: --config requires a file path");
                std::process::exit(2);
            } else if Path::new(DEFAULT_CONFIG_PATH).exists() {
                RelayConfig::load_from_path(Path::new(DEFAULT_CONFIG_PATH)).unwrap_or_else(|e| {
                    eprintln!("default config error (no automatic fallback): {}", e);
                    std::process::exit(2);
                })
            } else {
                RelayConfig::default_lan()
            };

            if let Some(profile) = arg_value(&args, "--profile") {
                cfg.profile = profile;
            }
            if let Some(listen_s) = arg_value(&args, "--listen") {
                let addr: SocketAddr = listen_s.parse().unwrap_or_else(|e| {
                    eprintln!("invalid --listen address '{}': {}", listen_s, e);
                    std::process::exit(2);
                });
                cfg.listen_addr = addr.ip().to_string();
                cfg.listen_port = addr.port();
            }
            if let Some(cidr_s) = arg_value(&args, "--allow-cidr") {
                cfg.allow_cidrs = vec![cidr_s];
            }
            for r in arg_values(&args, "--route") {
                if let Some((name, addr_s)) = r.split_once('=') {
                    let _: SocketAddr = addr_s.parse().unwrap_or_else(|e| {
                        eprintln!("invalid --route address '{}': {}", r, e);
                        std::process::exit(2);
                    });
                    cfg.static_routes.insert(name.to_string(), addr_s.to_string());
                } else {
                    eprintln!("invalid --route format (expected NAME=IP:PORT): {}", r);
                    std::process::exit(2);
                }
            }
            if let Some(v) = arg_value(&args, "--max-conns") {
                cfg.limits.max_conns = v.parse().unwrap_or_else(|e| {
                    eprintln!("invalid --max-conns '{}': {}", v, e);
                    std::process::exit(2);
                });
            }
            if let Some(v) = arg_value(&args, "--max-in-flight-bytes") {
                cfg.limits.max_in_flight_bytes = v.parse().unwrap_or_else(|e| {
                    eprintln!("invalid --max-in-flight-bytes '{}': {}", v, e);
                    std::process::exit(2);
                });
            }
            if let Some(v) = arg_value(&args, "--forward-timeout-ms") {
                cfg.forward_timeout_ms = v.parse().unwrap_or_else(|e| {
                    eprintln!("invalid --forward-timeout-ms '{}': {}", v, e);
                    std::process::exit(2);
                });
            }
            if let Some(root) = arg_value(&args, "--mla-root") {
                cfg.mla.root = Some(root);
            }
            if let Some(cap_s) = arg_value(&args, "--mla-capacity") {
                cfg.mla.capacity_bytes = cap_s.parse().unwrap_or_else(|e| {
                    eprintln!("invalid --mla-capacity '{}': {}", cap_s, e);
                    std::process::exit(2);
                });
            }
            if let Some(sock) = arg_value(&args, "--clear-socket") {
                cfg.clear.socket = Some(sock);
            }
            if let Some(uid) = arg_value(&args, "--clear-svc-uid") {
                cfg.clear.service_uid = Some(uid);
            }
            if let Some(cred) = arg_value(&args, "--clear-svc-cred-file") {
                cfg.clear.credential_file = Some(cred);
            }

            // Final validation after any CLI overrides (never downgrades to loopback or lan).
            if let Err(e) = cfg.validate() {
                eprintln!("config validation error (no automatic fallback): {}", e);
                std::process::exit(2);
            }

            let listen_addr = cfg.listen_socket_addr().unwrap_or_else(|e| {
                eprintln!("{}", e);
                std::process::exit(2);
            });
            let cidrs = cfg.parsed_allow_cidrs().unwrap_or_else(|e| {
                eprintln!("{}", e);
                std::process::exit(2);
            });
            let gate = Arc::new(LanGate::with_allowed_cidrs(cidrs));
            let routes = cfg.parsed_static_routes().unwrap_or_else(|e| {
                eprintln!("{}", e);
                std::process::exit(2);
            });

            let service_directory = Arc::new(
                ServiceDirectory::from_config(&cfg.service_directory).unwrap_or_else(|e| {
                    eprintln!("service_directory config error: {}", e);
                    std::process::exit(2);
                }),
            );

            eprintln!(
                "cosm-relay starting: profile={} listen={} mcp_endpoint={} mcp_session_idle_timeout_secs={} service_directory_enabled={} mla_root={:?} clear_configured={} [info-only: mcp_url={}{} mla_url={}]",
                cfg.profile,
                listen_addr,
                cfg.mcp.endpoint,
                cfg.mcp.session_idle_timeout_secs,
                service_directory.is_enabled(),
                cfg.mla.root,
                cfg.clear.socket.is_some(),
                cfg.mcp.url,
                cfg.mcp.endpoint,
                cfg.mla.url
            );

            // Wire real CLEAR background checkpoint worker if configured.
            #[cfg(unix)]
            let checkpoint_worker = if let (Some(sock), Some(uid), Some(cred_file)) = (
                cfg.clear.socket.clone(),
                cfg.clear.service_uid.clone(),
                cfg.clear.credential_file.clone(),
            ) {
                let clear_cfg = ClearCheckpointConfig::from_credential_file(
                    PathBuf::from(sock),
                    uid,
                    &PathBuf::from(cred_file),
                    &cfg.clear.kind,
                    &cfg.clear.namespace,
                    cfg.clear.queue_capacity,
                )
                .unwrap_or_else(|e| {
                    eprintln!("failed to load CLEAR service credential file: {}", e);
                    std::process::exit(2);
                });
                Some(Arc::new(ClearCheckpointWorker::start(
                    ClearCheckpointClient::new(clear_cfg),
                )))
            } else {
                None
            };

            let srv_cfg = ProductServerConfig {
                bind_addr: listen_addr,
                gate,
                routes,
                max_conns: cfg.limits.max_conns,
                max_in_flight_bytes: cfg.limits.max_in_flight_bytes,
                forward_timeout: Duration::from_millis(cfg.forward_timeout_ms),
                mcp_endpoint: cfg.mcp.endpoint.clone(),
                mcp_public_url: format!("{}{}", cfg.mcp.url, cfg.mcp.endpoint),
                mcp_session_idle_timeout: Duration::from_secs(cfg.mcp.session_idle_timeout_secs),
                service_directory,
            };

            #[cfg(feature = "mla-tmpfs-core")]
            {
                let staging = cfg.mla.root.clone().map(|root| {
                    let root_path = PathBuf::from(&root);
                    if let Err(e) = std::fs::create_dir_all(&root_path) {
                        eprintln!("failed to create MLA tmpfs root '{}': {}", root, e);
                        std::process::exit(1);
                    }
                    let mla = memlib2ai_core::lang_tmpfs::LangTmpfs::new(
                        root_path,
                        cfg.mla.capacity_bytes,
                        "cosm-relay",
                    )
                    .unwrap_or_else(|e| {
                        eprintln!("failed to initialize MLA tmpfs: {:?}", e);
                        std::process::exit(1);
                    });
                    Arc::new(MlaStaging::new(mla, "cosm-relay"))
                });
                if let Err(e) = run_product_server(srv_cfg, staging, checkpoint_worker) {
                    eprintln!("server error (no automatic port fallback): {}", e);
                    std::process::exit(1);
                }
            }
            #[cfg(not(feature = "mla-tmpfs-core"))]
            {
                struct NoMla;
                impl cosm_relay::staging::LangTmpfsPort for NoMla {
                    fn allocate(
                        &self,
                        _id: &str,
                        _size: u64,
                        _owner: &str,
                    ) -> Result<(), cosm_relay::staging::StagingError> {
                        Err(cosm_relay::staging::StagingError::NotTmpfs)
                    }
                    fn write(
                        &self,
                        _id: &str,
                        _offset: u64,
                        _data: &[u8],
                        _owner: &str,
                    ) -> Result<(), cosm_relay::staging::StagingError> {
                        Err(cosm_relay::staging::StagingError::NotTmpfs)
                    }
                    fn read(
                        &self,
                        _id: &str,
                        _offset: u64,
                        _len: u64,
                        _owner: &str,
                    ) -> Result<Vec<u8>, cosm_relay::staging::StagingError> {
                        Err(cosm_relay::staging::StagingError::NotTmpfs)
                    }
                    fn free(
                        &self,
                        _id: &str,
                        _owner: &str,
                    ) -> Result<(), cosm_relay::staging::StagingError> {
                        Ok(())
                    }
                    fn status(&self) -> cosm_relay::staging::StagingStatus {
                        cosm_relay::staging::StagingStatus {
                            capacity_bytes: 0,
                            used_bytes: 0,
                            available_bytes: 0,
                            allocation_count: 0,
                            is_tmpfs: false,
                        }
                    }
                }
                let staging: Option<Arc<MlaStaging<NoMla>>> = None;
                if let Err(e) = run_product_server(srv_cfg, staging, checkpoint_worker) {
                    eprintln!("server error (no automatic port fallback): {}", e);
                    std::process::exit(1);
                }
            }
        }
        _ => {
            eprintln!("unknown command (use --help)");
            std::process::exit(2);
        }
    }
}
