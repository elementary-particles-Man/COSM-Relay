use cosm_langp::{
    decode_phase0_frame, fragment_phase0_message, reassemble_phase0_fragments, F_ENC,
    TOKEN_LIVE_STATE_DELTA,
};
use cosm_relay::langp_delivery::{
    validate_frame, DeliveryConfig, DeliveryCore, DeliveryOutcome, Transport,
};

struct Capture {
    frames: Vec<Vec<u8>>,
}
impl Transport for Capture {
    fn send(&mut self, _destination: &str, frame: &[u8]) -> DeliveryOutcome {
        self.frames.push(frame.to_vec());
        DeliveryOutcome::Delivered
    }
}

#[test]
fn real_langp_fragmented_frame_roundtrip_through_relay() {
    let original: Vec<u8> = (0u8..60).collect();
    let fragments = fragment_phase0_message(
        TOKEN_LIVE_STATE_DELTA,
        F_ENC,
        &original,
        [0x42; 16],
        32,
    )
    .unwrap();
    assert!(fragments.len() > 1);

    let mut core = DeliveryCore::new(
        DeliveryConfig { max_pending_bytes: 4096 },
        Capture { frames: Vec::new() },
    );
    for (i, fragment) in fragments.iter().enumerate() {
        validate_frame(fragment).unwrap();
        core.deliver("peer-a", "peer-b", fragment).unwrap();
        assert_eq!(core.records()[i].frame, *fragment);
    }

    // Peer reassembles using LangP's own logic; Relay did not touch payloads.
    let decoded = fragments
        .iter()
        .map(|f| decode_phase0_frame(f).unwrap())
        .collect::<Vec<_>>();
    let rebuilt = reassemble_phase0_fragments(&decoded).unwrap();
    assert_eq!(rebuilt.token, TOKEN_LIVE_STATE_DELTA);
    assert_eq!(rebuilt.flags, F_ENC);
    assert_eq!(rebuilt.payload, original);

    // Delivery state is separate from record state; CLEAR ack releases frame bytes & record.
    assert!(core.clear_ack(0));
    assert_eq!(core.recorded_count(), 1);
    assert_eq!(core.records().len(), fragments.len() - 1);
    assert_eq!(core.records()[0].seq, 1);
    assert_eq!(core.records()[0].state, cosm_relay::langp_delivery::DeliveryState::DeliveredUnrecorded);
    let actual_bytes: usize = core.records().iter().map(|r| r.frame.len()).sum();
    assert_eq!(core.pending_bytes(), actual_bytes);
}
