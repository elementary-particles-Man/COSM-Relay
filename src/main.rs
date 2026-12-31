use std::collections::BTreeMap;
use std::env;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use cosm_relay::checkpoint::{ClearCheckpointClient, ClearCheckpointConfig, ClearCheckpointWorker};
use cosm_relay::gate::{IpCidr, LanGate};
use cosm_relay::staging::MlaStaging;
use cosm_relay::transport::{run_product_server, ProductServerConfig, DEFAULT_MAX_CONNS};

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

fn main() {
    let args: Vec<String> = env::args().skip(1).collect();
    if args.is_empty() || args[0] == "--help" || args[0] == "-h" || args[0] == "version" {
        println!("cosm-relay 0.2.0 (Rev.3.1 LAN profile)");
        println!(
            "Usage: cosm-relay serve --listen <IP:PORT> [--profile lan] [--allow-cidr <CIDR>] [--route <NAME=IP:PORT> ...] [--mla-root <PATH>] [--mla-capacity <BYTES>] [--clear-socket <PATH> --clear-svc-uid <UID> --clear-svc-cred-file <FILE>] [--max-conns <N>] [--max-in-flight-bytes <BYTES>]"
        );
        return;
    }

    match args[0].as_str() {
        "serve" => {
            let profile = arg_value(&args, "--profile").unwrap_or_else(|| "lan".into());
            if profile != "lan" {
                eprintln!(
                    "profile '{}' is not implemented (no automatic downgrade to lan)",
                    profile
                );
                std::process::exit(2);
            }
            let listen_s = arg_value(&args, "--listen").unwrap_or_else(|| "127.0.0.1:18400".into());
            let listen_addr: SocketAddr = listen_s.parse().unwrap_or_else(|e| {
                eprintln!("invalid --listen address: {}", e);
                std::process::exit(2);
            });
            let gate = if let Some(cidr_s) = arg_value(&args, "--allow-cidr") {
                match IpCidr::parse(&cidr_s) {
                    Ok(c) => Arc::new(LanGate::with_allowed_cidrs(vec![c])),
                    Err(e) => {
                        eprintln!("invalid --allow-cidr: {}", e);
                        std::process::exit(2);
                    }
                }
            } else {
                Arc::new(LanGate::default_lan())
            };

            let mut routes: BTreeMap<String, SocketAddr> = BTreeMap::new();
            for r in arg_values(&args, "--route") {
                if let Some((name, addr_s)) = r.split_once('=') {
                    let addr: SocketAddr = addr_s.parse().unwrap_or_else(|e| {
                        eprintln!("invalid --route address '{}': {}", r, e);
                        std::process::exit(2);
                    });
                    routes.insert(name.to_string(), addr);
                } else {
                    eprintln!("invalid --route format (expected NAME=IP:PORT): {}", r);
                    std::process::exit(2);
                }
            }

            let max_conns = arg_value(&args, "--max-conns")
                .and_then(|v| v.parse().ok())
                .unwrap_or(DEFAULT_MAX_CONNS);
            let max_in_flight_bytes = arg_value(&args, "--max-in-flight-bytes")
                .and_then(|v| v.parse().ok())
                .unwrap_or(64 * 1024 * 1024);

            // R01: Wire real CLEAR background checkpoint worker if configured.
            #[cfg(unix)]
            let checkpoint_worker = if let (Some(sock), Some(uid), Some(cred_file)) = (
                arg_value(&args, "--clear-socket"),
                arg_value(&args, "--clear-svc-uid"),
                arg_value(&args, "--clear-svc-cred-file"),
            ) {
                let cfg = ClearCheckpointConfig::from_credential_file(
                    PathBuf::from(sock),
                    uid,
                    &PathBuf::from(cred_file),
                    "mcp",
                    "relay-cp",
                    1024,
                )
                .unwrap_or_else(|e| {
                    eprintln!("failed to load CLEAR service credential file: {}", e);
                    std::process::exit(2);
                });
                Some(Arc::new(ClearCheckpointWorker::start(
                    ClearCheckpointClient::new(cfg),
                )))
            } else {
                None
            };

            let cfg = ProductServerConfig {
                bind_addr: listen_addr,
                gate,
                routes,
                max_conns,
                max_in_flight_bytes,
                forward_timeout: Duration::from_secs(3),
            };

            // R01: Wire real MLA LangTmpfs when compiled with `mla-tmpfs-core` and `--mla-root` given.
            #[cfg(feature = "mla-tmpfs-core")]
            {
                let staging = arg_value(&args, "--mla-root").map(|root| {
                    let cap = arg_value(&args, "--mla-capacity")
                        .and_then(|v| v.parse().ok())
                        .unwrap_or(67_108_864u64);
                    let mla = memlib2ai_core::lang_tmpfs::LangTmpfs::new(
                        PathBuf::from(root),
                        cap,
                        "cosm-relay",
                    )
                    .unwrap_or_else(|e| {
                        eprintln!("failed to initialize MLA tmpfs: {:?}", e);
                        std::process::exit(1);
                    });
                    Arc::new(MlaStaging::new(mla, "cosm-relay"))
                });
                if let Err(e) = run_product_server(cfg, staging, checkpoint_worker) {
                    eprintln!("server error: {}", e);
                    std::process::exit(1);
                }
            }
            #[cfg(not(feature = "mla-tmpfs-core"))]
            {
                struct NoMla;
                impl cosm_relay::staging::LangTmpfsPort for NoMla {
                    fn allocate(&self, _id: &str, _size: u64, _owner: &str) -> Result<(), cosm_relay::staging::StagingError> {
                        Err(cosm_relay::staging::StagingError::NotTmpfs)
                    }
                    fn write(&self, _id: &str, _offset: u64, _data: &[u8], _owner: &str) -> Result<(), cosm_relay::staging::StagingError> {
                        Err(cosm_relay::staging::StagingError::NotTmpfs)
                    }
                    fn read(&self, _id: &str, _offset: u64, _len: u64, _owner: &str) -> Result<Vec<u8>, cosm_relay::staging::StagingError> {
                        Err(cosm_relay::staging::StagingError::NotTmpfs)
                    }
                    fn free(&self, _id: &str, _owner: &str) -> Result<(), cosm_relay::staging::StagingError> {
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
                if let Err(e) = run_product_server(cfg, staging, checkpoint_worker) {
                    eprintln!("server error: {}", e);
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
