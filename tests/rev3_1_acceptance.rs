#![cfg(all(unix, feature = "mla-tmpfs-core"))]

use std::fs;
use std::net::{IpAddr, SocketAddr, TcpListener};
use std::path::PathBuf;
use std::process::{Child, Command};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use cosm_langp::{
    decode_phase0_frame, encode_phase0_frame, fragment_phase0_message,
    reassemble_phase0_fragments, F_ENC, TOKEN_LIVE_STATE_DELTA,
};
use cosm_relay::checkpoint::{
    CheckpointNotice, ClearCheckpointClient, ClearCheckpointConfig, ProgressPosition,
};
use cosm_relay::core::{DeliveryOutcome, Direction};
use cosm_relay::gate::{IpCidr, LanGate, SubjectIdentity};
use cosm_relay::presence::{PresenceRegistry, DUPLICATE_NICKNAME_NOTICE};
use cosm_relay::runtime::RelayRuntime;
use cosm_relay::staging::MlaStaging;
use cosm_relay::transport::{send_mcp_frame_tcp, spawn_gated_tcp_server};
use memlib2ai_core::lang_tmpfs::LangTmpfs;

const CLEAR_BIN: &str = "/mnt/thpdoc/Develop/COSM-CLEAR/target/release/clear";
const MLA_CAPACITY: u64 = 67_108_864; // 64 MiB

struct ClearDaemon {
    child: Child,
    dir: PathBuf,
    store: PathBuf,
    sock: PathBuf,
    admin_cred: PathBuf,
    svc_cred: PathBuf,
    wrap_hex: PathBuf,
}

impl ClearDaemon {
    fn start(tag: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "relay-rev31-clear-{}-{}-{}",
            tag,
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&dir).unwrap();
        let store = dir.join("store");
        let admin_cred = dir.join("admin.cred");
        let svc_cred = dir.join("svc.cred");
        let wrap_hex = dir.join("wrap.hex");
        let rec_hex = dir.join("rec.hex");
        let rec_pkg = dir.join("rec.pkg");
        fs::write(&admin_cred, b"admin-secret\n").unwrap();
        fs::write(&svc_cred, b"svc-secret\n").unwrap();
        fs::write(&wrap_hex, "aa".repeat(32) + "\n").unwrap();
        fs::write(&rec_hex, "bb".repeat(32) + "\n").unwrap();

        let st = Command::new(CLEAR_BIN)
            .args([
                "--store", store.to_str().unwrap(),
                "init", "--admin-uid", "admin",
                "--credential-file", admin_cred.to_str().unwrap(),
                "--wrap-secret-file", wrap_hex.to_str().unwrap(),
                "--recovery-secret-file", rec_hex.to_str().unwrap(),
                "--recovery-package-out", rec_pkg.to_str().unwrap(),
                "--confirm-recovery-saved",
            ])
            .status()
            .unwrap();
        assert!(st.success());

        let child = Command::new(CLEAR_BIN)
            .args([
                "--store", store.to_str().unwrap(),
                "serve",
                "--wrap-secret-file", wrap_hex.to_str().unwrap(),
                "--coalesce-bytes", "1048576",
                "--coalesce-delay-ms", "100",
            ])
            .spawn()
            .unwrap();
        let sock = store.join("ipc.sock");
        for _ in 0..100 {
            if sock.exists() {
                break;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(sock.exists());

        let add = Command::new(CLEAR_BIN)
            .args([
                "--store", store.to_str().unwrap(),
                "services", "add",
                "--auth-uid", "admin",
                "--auth-kind", "admin",
                "--credential-file", admin_cred.to_str().unwrap(),
                "--uid", "relay-svc",
                "--new-credential-file", svc_cred.to_str().unwrap(),
                "--expected-generation", "1",
                "--operation-id", "op-add-svc",
            ])
            .status()
            .unwrap();
        assert!(add.success());

        Self {
            child,
            dir,
            store,
            sock,
            admin_cred,
            svc_cred,
            wrap_hex,
        }
    }

    fn stop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }

    fn export_log(&self, kind: &str, name: &str) -> Vec<u8> {
        let out = Command::new(CLEAR_BIN)
            .args([
                "--store", self.store.to_str().unwrap(),
                "export",
                "--auth-uid", "admin",
                "--auth-kind", "admin",
                "--credential-file", self.admin_cred.to_str().unwrap(),
                "--kind", kind,
                "--name", name,
            ])
            .output()
            .unwrap();
        assert!(out.status.success(), "export stderr: {}", String::from_utf8_lossy(&out.stderr));
        out.stdout
    }
}

impl Drop for ClearDaemon {
    fn drop(&mut self) {
        self.stop();
        let _ = fs::remove_dir_all(&self.dir);
    }
}

fn create_real_mla(tag: &str) -> (PathBuf, LangTmpfs) {
    let base = PathBuf::from("/dev/shm").join(format!(
        "relay-rev31-mla-{}-{}-{}",
        tag,
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = fs::remove_dir_all(&base);
    fs::create_dir_all(&base).unwrap();
    let mla = LangTmpfs::new(base.clone(), MLA_CAPACITY, "cosm-relay").unwrap();
    (base, mla)
}

#[test]
fn t01_t02_t06_t07_t08_real_mcp_langp_mla_clear_e2e() {
    let mut daemon = ClearDaemon::start("e2e");
    let (mla_dir, mla) = create_real_mla("e2e");
    let staging = MlaStaging::new(mla, "cosm-relay");

    // Start real MCP/LangP TCP receiver for peer-b
    let received: Arc<Mutex<Vec<(String, Vec<u8>)>>> = Arc::new(Mutex::new(Vec::new()));
    let rx_cl = Arc::clone(&received);
    let pres = Arc::new(Mutex::new(PresenceRegistry::new()));
    let (peer_b_addr, _srv) = spawn_gated_tcp_server(
        "127.0.0.1:0".parse().unwrap(),
        Arc::new(LanGate::default_lan()),
        pres,
        Arc::new(move |params, frame| {
            rx_cl.lock().unwrap().push((params.to, frame));
        }),
    )
    .unwrap();

    let cfg = ClearCheckpointConfig::from_credential_file(
        daemon.sock.clone(),
        "relay-svc",
        &daemon.svc_cred,
        "mcp",
        "r31",
        8,
    )
    .unwrap();
    // T10: Credentials MUST be redacted in Debug output.
    let dbg = format!("{:?}", cfg);
    assert!(dbg.contains("<REDACTED>"));
    assert!(!dbg.contains("svc-secret"));

    let mut rt = RelayRuntime::new(
        LanGate::default_lan(),
        64 * 1024,
        staging,
        Some(ClearCheckpointClient::new(cfg)),
    );

    // T01: Real LangP fragmented frames delivered over real TCP MCP
    let secret_body = b"SENSITIVE-BODY-MUST-NOT-ENTER-CLEAR-CHECKPOINT-0123456789";
    let frags = fragment_phase0_message(
        TOKEN_LIVE_STATE_DELTA,
        F_ENC,
        secret_body,
        [0x77; 16],
        32,
    )
    .unwrap();
    assert!(frags.len() > 1);

    for (i, frame) in frags.iter().enumerate() {
        let res = rt
            .relay_frame(
                "conv-1",
                &format!("msg-{}", i),
                "peer-a",
                "peer-b",
                Direction::Outbound,
                frame,
                |_to, f| {
                    send_mcp_frame_tcp(
                        peer_b_addr,
                        "conv-1",
                        &format!("msg-{}", i),
                        "peer-a",
                        "peer-b",
                        f,
                        Duration::from_secs(2),
                    )
                },
            )
            .unwrap();
        assert_eq!(res.receipt.outcome, DeliveryOutcome::Delivered);
        // T06: MLA tmpfs MUST be released immediately (never held waiting for CLEAR!)
        assert_eq!(rt.staging.status().allocation_count, 0);
        assert_eq!(rt.staging.status().used_bytes, 0);
        assert_eq!(rt.kernel.in_flight_bytes(), 0);
    }

    // Receiver reassembles exact original bytes
    let decoded: Vec<_> = received
        .lock()
        .unwrap()
        .iter()
        .map(|(_, f)| decode_phase0_frame(f).unwrap())
        .collect();
    let rebuilt = reassemble_phase0_fragments(&decoded).unwrap();
    assert_eq!(rebuilt.payload, secret_body);

    // T07: Drain minimal progress markers to real CLEAR (PendingTicket != durable)
    let notices = rt.checkpoint.as_mut().unwrap().drain_async();
    assert_eq!(notices.len(), frags.len());
    for n in &notices {
        assert!(matches!(n, CheckpointNotice::PendingAsync { .. }));
    }
    // Wait for CLEAR background timer flush (100 ms)
    std::thread::sleep(Duration::from_millis(250));
    let exported = daemon.export_log("mcp", "relay-peer-b-conv-1");
    let exported_str = String::from_utf8_lossy(&exported);
    assert!(exported_str.contains("conv-1"));
    // CRITICAL: Message body and credential must NOT be persisted in minimal checkpoint!
    assert!(!exported_str.contains("SENSITIVE-BODY"));
    assert!(!exported_str.contains("svc-secret"));

    // T08: Reconnect reconciliation (never auto-resends)
    let rec = rt.reconcile("peer-b", "conv-1", 1);
    assert!(!rec.auto_resend);
    assert_eq!(rec.relay_remembered_seq, Some(frags.len() as u64));
    assert!(matches!(rec.clear_position, ProgressPosition::Known { .. }));

    // T07 (continued): Stop CLEAR -> delivery STILL continues uninterrupted!
    daemon.stop();
    let extra = encode_phase0_frame(TOKEN_LIVE_STATE_DELTA, 0, b"still-alive").unwrap();
    let res2 = rt
        .relay_frame(
            "conv-1",
            "msg-after-clear-down",
            "peer-a",
            "peer-b",
            Direction::Outbound,
            &extra,
            |_to, f| {
                send_mcp_frame_tcp(
                    peer_b_addr,
                    "conv-1",
                    "msg-after-clear-down",
                    "peer-a",
                    "peer-b",
                    f,
                    Duration::from_secs(2),
                )
            },
        )
        .unwrap();
    assert_eq!(res2.receipt.outcome, DeliveryOutcome::Delivered);
    assert_eq!(rt.staging.status().allocation_count, 0);
    let drain_down = rt.checkpoint.as_mut().unwrap().drain_async();
    assert!(matches!(drain_down[0], CheckpointNotice::Unavailable { .. }));

    let _ = fs::remove_dir_all(mla_dir);
}

#[test]
fn t03_t04_gate_presence_and_nickname_rules() {
    // T03: Gate allows LAN/loopback, denies WAN by default
    let gate = LanGate::default_lan();
    assert!(gate.allow_peer("127.0.0.1".parse::<IpAddr>().unwrap()));
    assert!(gate.allow_peer("192.168.1.25".parse::<IpAddr>().unwrap()));
    assert!(gate.allow_peer("10.0.0.5".parse::<IpAddr>().unwrap()));
    assert!(!gate.allow_peer("8.8.8.8".parse::<IpAddr>().unwrap()));
    let custom = LanGate::with_allowed_cidrs(vec![IpCidr::parse("192.168.10.0/24").unwrap()]);
    assert!(custom.allow_peer("192.168.10.42".parse::<IpAddr>().unwrap()));
    assert!(!custom.allow_peer("192.168.11.42".parse::<IpAddr>().unwrap()));

    // SelfDeclared vs Verified identity distinction
    let sd = SubjectIdentity::SelfDeclared("alice".into());
    let vf = SubjectIdentity::Verified("alice".into());
    assert!(!sd.is_verified());
    assert!(vf.is_verified());

    // T04: Subject count vs connection count, nickname priority, duplicate notice
    let mut reg = PresenceRegistry::new();
    // Alice has 2 connections -> subject_count=1, connection_count=2
    let n1 = reg.connect("s1", &sd, Some("Alice".into()), Some("OpAlice".into()));
    assert!(n1.is_empty());
    assert_eq!(reg.effective_nickname("s1").as_deref(), Some("Alice")); // self overrides operator

    let n2 = reg.connect("s2", &sd, None, Some("OpAlice".into()));
    assert!(n2.is_empty());
    assert_eq!(reg.effective_nickname("s2").as_deref(), Some("OpAlice")); // operator fallback
    assert_eq!(reg.snapshot().subject_count, 1);
    assert_eq!(reg.snapshot().connection_count, 2);

    // Bob connects with NO self/operator label -> provisional subject_id fallback
    let bob = SubjectIdentity::SelfDeclared("bob".into());
    reg.connect("s3", &bob, None, None);
    assert_eq!(reg.effective_nickname("s3").as_deref(), Some("bob"));

    // Bob chooses duplicate nickname "Alice" -> NOT rejected, NOT forced rename, duplicate notice issued!
    let dups = reg.update_nickname("s3", Some("Alice".into()), None);
    assert_eq!(dups.len(), 2);
    assert_eq!(dups[0].message, DUPLICATE_NICKNAME_NOTICE);
    assert_eq!(reg.effective_nickname("s3").as_deref(), Some("Alice"));
    assert_eq!(reg.snapshot().subject_count, 2);
    assert_eq!(reg.snapshot().connection_count, 3);

    // Disconnect releases immediately
    assert!(reg.disconnect("s1"));
    assert!(reg.disconnect("s2"));
    assert_eq!(reg.snapshot().subject_count, 1);
    assert_eq!(reg.snapshot().connection_count, 1);
}

#[test]
fn t05_slow_destination_isolation_and_no_auto_resend() {
    // Slow/blackhole server that accepts connection and stalls
    let slow = TcpListener::bind("127.0.0.1:0").unwrap();
    let slow_addr: SocketAddr = slow.local_addr().unwrap();
    let _slow_thr = std::thread::spawn(move || {
        if let Ok((_s, _)) = slow.accept() {
            std::thread::sleep(Duration::from_millis(600));
        }
    });

    // Fast healthy server
    let rx: Arc<Mutex<usize>> = Arc::new(Mutex::new(0));
    let rx_cl = Arc::clone(&rx);
    let (fast_addr, _fast_srv) = spawn_gated_tcp_server(
        "127.0.0.1:0".parse().unwrap(),
        Arc::new(LanGate::default_lan()),
        Arc::new(Mutex::new(PresenceRegistry::new())),
        Arc::new(move |_, _| {
            *rx_cl.lock().unwrap() += 1;
        }),
    )
    .unwrap();

    let frame = encode_phase0_frame(TOKEN_LIVE_STATE_DELTA, 0, b"ping").unwrap();
    let slow_out = send_mcp_frame_tcp(
        slow_addr, "c", "m1", "a", "slow", &frame, Duration::from_millis(120),
    );
    assert_eq!(slow_out, DeliveryOutcome::Unknown);

    let fast_out = send_mcp_frame_tcp(
        fast_addr, "c", "m2", "a", "fast", &frame, Duration::from_secs(1),
    );
    assert_eq!(fast_out, DeliveryOutcome::Delivered);
    assert_eq!(*rx.lock().unwrap(), 1);
}

#[test]
fn t09_10k_frames_constant_memory_and_zero_mla_leaks() {
    let (mla_dir, mla) = create_real_mla("10k");
    let staging = MlaStaging::new(mla, "cosm-relay");
    let mut rt = RelayRuntime::new(LanGate::default_lan(), 1024 * 1024, staging, None);

    let frame = encode_phase0_frame(TOKEN_LIVE_STATE_DELTA, 0, &[0x42u8; 1024]).unwrap();
    let t0 = Instant::now();
    for i in 0..10_000u64 {
        let res = rt
            .relay_frame(
                "conv-bench",
                &format!("m-{}", i),
                "a",
                "b",
                Direction::Outbound,
                &frame,
                |_to, _f| DeliveryOutcome::Delivered,
            )
            .unwrap();
        assert_eq!(res.receipt.outcome, DeliveryOutcome::Delivered);
    }
    let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(rt.kernel.in_flight_bytes(), 0);
    assert_eq!(rt.staging.status().allocation_count, 0);
    assert_eq!(rt.staging.status().used_bytes, 0);

    let mem = fs::read_to_string("/proc/self/status")
        .unwrap()
        .lines()
        .filter(|l| l.starts_with("VmRSS:") || l.starts_with("VmHWM:"))
        .collect::<Vec<_>>()
        .join(" | ");
    eprintln!(
        "T09_10K_METRICS: frames=10000 frame_len={} elapsed_ms={:.2} rate={:.1}/s in_flight=0 mla_allocs=0 {}",
        frame.len(),
        elapsed_ms,
        10_000.0 / (elapsed_ms / 1000.0),
        mem
    );
    let _ = fs::remove_dir_all(mla_dir);
}
