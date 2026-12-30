#![cfg(all(unix, feature = "mla-tmpfs-core"))]

use std::fs;
use std::path::PathBuf;
use std::process::{Child, Command};
use std::time::{Duration, Instant};

use cosm_langp::{
    decode_phase0_frame, fragment_phase0_message, reassemble_phase0_fragments, F_ENC,
    TOKEN_LIVE_STATE_DELTA,
};
use cosm_relay::langp_delivery::{
    DeliveryConfig, DeliveryCore, DeliveryError, DeliveryOutcome, DeliveryState, Transport,
};
use cosm_relay::rev2_clear::{ClearAck, ClearLedger, ClearSink};
use cosm_relay::rev2_clear_uds::{ClearUdsConfig, ClearUdsSink};
use cosm_relay::rev2_mla::{MlaTmpfsRegion};
use memlib2ai_core::lang_tmpfs::LangTmpfs;

const CLEAR_BIN: &str = "/mnt/thpdoc/Develop/COSM-CLEAR/target/release/clear";
const MLA_CAPACITY: u64 = 67_108_864; // 64 MiB (MLA-LANG-TMPFS-001 Rev.1)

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
            "relay-clear-e2e-{}-{}-{}",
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
        fs::write(&admin_cred, b"relay-test-admin\n").unwrap();
        fs::write(&svc_cred, b"relay-test-service\n").unwrap();
        fs::write(&wrap_hex, "aa".repeat(32) + "\n").unwrap();
        fs::write(&rec_hex, "bb".repeat(32) + "\n").unwrap();

        let status = Command::new(CLEAR_BIN)
            .args([
                "--store", store.to_str().unwrap(),
                "init",
                "--admin-uid", "admin",
                "--credential-file", admin_cred.to_str().unwrap(),
                "--wrap-secret-file", wrap_hex.to_str().unwrap(),
                "--recovery-secret-file", rec_hex.to_str().unwrap(),
                "--recovery-package-out", rec_pkg.to_str().unwrap(),
                "--confirm-recovery-saved",
            ])
            .status()
            .expect("clear init failed");
        assert!(status.success());

        let child = Self::spawn_serve(&store, &wrap_hex);
        let sock = store.join("ipc.sock");
        for _ in 0..100 {
            if sock.exists() {
                break;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(sock.exists(), "CLEAR UDS socket did not appear");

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
                "--operation-id", "op-add-relay-svc",
            ])
            .status()
            .expect("services add failed");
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

    fn spawn_serve(store: &PathBuf, wrap_hex: &PathBuf) -> Child {
        Command::new(CLEAR_BIN)
            .args([
                "--store", store.to_str().unwrap(),
                "serve",
                "--wrap-secret-file", wrap_hex.to_str().unwrap(),
            ])
            .spawn()
            .expect("clear serve failed")
    }

    fn stop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }

    fn restart(&mut self) {
        self.stop();
        let _ = fs::remove_file(&self.sock);
        self.child = Self::spawn_serve(&self.store, &self.wrap_hex);
        for _ in 0..100 {
            if self.sock.exists() {
                break;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(self.sock.exists());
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
            .expect("clear export failed");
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

struct CaptureTransport {
    delivered: Vec<(String, Vec<u8>)>,
    outcome: DeliveryOutcome,
}

impl Transport for CaptureTransport {
    fn send(&mut self, dest: &str, frame: &[u8]) -> DeliveryOutcome {
        self.delivered.push((dest.to_string(), frame.to_vec()));
        self.outcome
    }
}

fn create_real_mla(tag: &str, owner: &str) -> (PathBuf, LangTmpfs) {
    let base = PathBuf::from("/dev/shm").join(format!(
        "relay-mla-e2e-{}-{}-{}",
        tag,
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = fs::remove_dir_all(&base);
    fs::create_dir_all(&base).unwrap();
    let mla = LangTmpfs::new(base.clone(), MLA_CAPACITY, owner).expect("LangTmpfs::new failed");
    (base, mla)
}

#[test]
fn real_langp_mla_clear_uds_bidirectional_e2e() {
    if !PathBuf::from(CLEAR_BIN).exists() {
        panic!("CLEAR release binary missing at {}", CLEAR_BIN);
    }
    let mut daemon = ClearDaemon::start("bidi");
    let (mla_dir, mla) = create_real_mla("bidi", "cosm-relay-e2e");
    let region = MlaTmpfsRegion::new(mla, "cosm-relay-e2e");
    assert!(region.status().is_tmpfs);
    assert_eq!(region.status().capacity_bytes, MLA_CAPACITY);

    let cfg = ClearUdsConfig::from_credential_file(
        daemon.sock.clone(),
        "relay-svc",
        &daemon.svc_cred,
        "mcp",
        "relay-langp-e2e",
        "relay-e2e",
    )
    .unwrap();
    let sink = ClearUdsSink::new(cfg);
    let mut ledger = ClearLedger::new(sink);

    let mut core = DeliveryCore::new(
        DeliveryConfig { max_pending_bytes: 64 * 1024 },
        CaptureTransport {
            delivered: Vec::new(),
            outcome: DeliveryOutcome::Delivered,
        },
    );

    // Build real LangP fragmented frames for peer-a -> peer-b
    let payload_ab: Vec<u8> = (0u8..96).collect();
    let frags_ab = fragment_phase0_message(
        TOKEN_LIVE_STATE_DELTA,
        F_ENC,
        &payload_ab,
        [0x12; 16],
        32,
    )
    .unwrap();
    assert!(frags_ab.len() > 1);

    let mut expected_clear_bytes = Vec::new();
    let mut decoded_frags = Vec::new();

    for (i, frame) in frags_ab.iter().enumerate() {
        let alloc_id = format!("frame-ab-{}", i);
        // 1. Store opaque frame in real MLA tmpfs
        region.put(&alloc_id, frame).unwrap();
        let staged = region.get(&alloc_id, frame.len() as u64).unwrap();
        assert_eq!(&staged, frame);

        // 2. Deliver verbatim via Relay DeliveryCore
        let seq = core.deliver("peer-a", "peer-b", &staged).unwrap();
        assert_eq!(core.records().last().unwrap().state, DeliveryState::DeliveredUnrecorded);

        // 3. Submit verbatim bytes to real CLEAR over Linux UDS using service credential
        let ack = ledger.record(seq, &staged);
        assert_eq!(ack, ClearAck::Confirmed);
        assert!(ledger.pending().is_empty());

        // 4. Release Relay record & MLA allocation ONLY after CLEAR durable confirmation
        assert!(core.clear_ack(seq));
        region.release(&alloc_id).unwrap();

        expected_clear_bytes.extend_from_slice(frame);
        decoded_frags.push(decode_phase0_frame(frame).unwrap());
    }

    // Reassemble original payload using LangP
    let rebuilt = reassemble_phase0_fragments(&decoded_frags).unwrap();
    assert_eq!(rebuilt.payload, payload_ab);

    // Bidirectional reverse frame (peer-b -> peer-a)
    let rev_payload = b"peer-b-ack-opaque";
    let rev_frags = fragment_phase0_message(
        TOKEN_LIVE_STATE_DELTA,
        F_ENC,
        rev_payload,
        [0x34; 16],
        64,
    )
    .unwrap();
    let rev_frame = &rev_frags[0];
    region.put("frame-ba-0", rev_frame).unwrap();
    let rev_seq = core.deliver("peer-b", "peer-a", rev_frame).unwrap();
    assert_eq!(ledger.record(rev_seq, rev_frame), ClearAck::Confirmed);
    assert!(core.clear_ack(rev_seq));
    region.release("frame-ba-0").unwrap();
    expected_clear_bytes.extend_from_slice(rev_frame);

    // Export from real CLEAR and verify byte-exact equality with originals
    let exported = daemon.export_log("mcp", "relay-langp-e2e");
    assert_eq!(exported, expected_clear_bytes);

    // Verify zero leaks in Relay & MLA
    assert_eq!(core.pending_bytes(), 0);
    assert!(core.records().is_empty());
    assert_eq!(region.status().allocation_count, 0);
    assert_eq!(region.status().used_bytes, 0);

    // Failure injection: stop CLEAR -> submit returns Unknown, record held, no redelivery
    daemon.stop();
    let fail_seq = core.deliver("peer-a", "peer-b", rev_frame).unwrap();
    region.put("frame-held", rev_frame).unwrap();
    assert_eq!(ledger.record(fail_seq, rev_frame), ClearAck::Unknown);
    assert_eq!(ledger.pending().len(), 1);
    assert_eq!(core.records().len(), 1);
    assert_eq!(core.records()[0].state, DeliveryState::DeliveredUnrecorded);
    assert_eq!(region.status().allocation_count, 1);

    // Restart CLEAR -> query stays Unknown (never blindly resubmitted as committed)
    daemon.restart();
    let retries = ledger.retry_pending();
    assert_eq!(retries, vec![(fail_seq, ClearAck::Unknown)]);
    assert_eq!(ledger.pending().len(), 1);

    // Capacity exceeded suppresses new admission
    let tiny_frame = &rev_frags[0];
    let mut small = DeliveryCore::new(
        DeliveryConfig { max_pending_bytes: 1 },
        CaptureTransport { delivered: Vec::new(), outcome: DeliveryOutcome::Delivered },
    );
    assert_eq!(small.deliver("a", "b", tiny_frame), Err(DeliveryError::CapacityExceeded));

    region.release("frame-held").unwrap();
    let _ = fs::remove_dir_all(mla_dir);
}

#[test]
fn real_clear_uds_cumulative_append_and_10k_mla_delivery() {
    let daemon = ClearDaemon::start("perf");
    let (mla_dir, mla) = create_real_mla("perf", "cosm-relay-perf");
    let region = MlaTmpfsRegion::new(mla, "cosm-relay-perf");

    let cfg = ClearUdsConfig::from_credential_file(
        daemon.sock.clone(),
        "relay-svc",
        &daemon.svc_cred,
        "process",
        "relay-perf",
        "relay-perf",
    )
    .unwrap();
    let mut sink = ClearUdsSink::new(cfg);
    let mut core = DeliveryCore::new(
        DeliveryConfig { max_pending_bytes: 1024 * 1024 },
        CaptureTransport {
            delivered: Vec::new(),
            outcome: DeliveryOutcome::Delivered,
        },
    );

    let frame = cosm_langp::encode_phase0_frame(TOKEN_LIVE_STATE_DELTA, 0, b"perf-payload-0123456789").unwrap();

    // 1. 10,000 frames continuous delivery through DeliveryCore + real MLA tmpfs
    let t0 = Instant::now();
    for i in 0..10_000u64 {
        let id = format!("f-{}", i);
        region.put(&id, &frame).unwrap();
        let data = region.get(&id, frame.len() as u64).unwrap();
        let seq = core.deliver("a", "b", &data).unwrap();
        assert!(core.clear_ack(seq));
        region.release(&id).unwrap();
    }
    let delivery_ms = t0.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(core.pending_bytes(), 0);
    assert_eq!(core.recorded_count(), 10_000);
    assert_eq!(region.status().allocation_count, 0);
    assert_eq!(region.status().used_bytes, 0);

    // 2. Real CLEAR UDS cumulative append latency (200 sequential durable appends)
    let mut clear_total = Vec::new();
    let t1 = Instant::now();
    for i in 0..200u64 {
        assert_eq!(sink.submit(i, &frame), ClearAck::Confirmed);
        clear_total.extend_from_slice(&frame);
    }
    let clear_ms = t1.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(sink.current_generation(), 200);
    assert_eq!(daemon.export_log("process", "relay-perf"), clear_total);

    let rss_line = fs::read_to_string("/proc/self/status")
        .unwrap()
        .lines()
        .filter(|l| l.starts_with("VmRSS:") || l.starts_with("VmHWM:"))
        .collect::<Vec<_>>()
        .join(" | ");
    eprintln!(
        "R4_METRICS: 10k_langp_mla_delivery_ms={:.2} | 200_clear_uds_appends_ms={:.2} (avg={:.2}ms/op) | pending_bytes={} | mla_allocs={} | {}",
        delivery_ms,
        clear_ms,
        clear_ms / 200.0,
        core.pending_bytes(),
        region.status().allocation_count,
        rss_line
    );

    let _ = fs::remove_dir_all(mla_dir);
}
