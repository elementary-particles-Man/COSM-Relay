use std::env;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use cosm_relay::gate::{IpCidr, LanGate};
use cosm_relay::presence::PresenceRegistry;
use cosm_relay::transport::spawn_gated_tcp_server;

fn arg_value(args: &[String], key: &str) -> Option<String> {
    args.iter()
        .position(|a| a == key)
        .and_then(|i| args.get(i + 1).cloned())
}

fn main() {
    let args: Vec<String> = env::args().skip(1).collect();
    if args.is_empty() || args[0] == "--help" || args[0] == "-h" || args[0] == "version" {
        println!("cosm-relay 0.2.0 (Rev.3.1 LAN profile)");
        println!(
            "Usage: cosm-relay serve --listen <IP:PORT> [--allow-cidr <CIDR>]"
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
            let presence = Arc::new(Mutex::new(PresenceRegistry::new()));
            let on_frame = Arc::new(|params: cosm_relay::transport::McpDeliveryParams, frame: Vec<u8>| {
                println!(
                    "{{\"event\":\"delivered\",\"conv\":{:?},\"msg\":{:?},\"from\":{:?},\"to\":{:?},\"len\":{}}}",
                    params.conv, params.msg, params.from, params.to, frame.len()
                );
            });
            match spawn_gated_tcp_server(listen_addr, gate, presence, on_frame) {
                Ok((bound, handle)) => {
                    println!("cosm-relay listening on {} (LAN profile)", bound);
                    let _ = handle.join();
                }
                Err(e) => {
                    eprintln!("failed to start server: {}", e);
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
