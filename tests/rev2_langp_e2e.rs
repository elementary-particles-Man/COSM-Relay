use cosm_langp::{
    BootstrapMessage, DictAck, DictSnapshot, EphemeralKeyPair, Hello, HelloAck,
    SessionRole, decode_bootstrap_frame, decode_phase0_frame, encode_bootstrap_frame,
    encode_dict_ack, encode_dict_snapshot, encode_hello, encode_hello_ack,
    encode_phase0_frame, fragment_phase0_message, reassemble_phase0_fragments,
    F_ENC, TOKEN_DICT_ACK, TOKEN_DICT_SNAPSHOT, TOKEN_HELLO, TOKEN_HELLO_ACK,
};
use cosm_relay::langp_delivery::{
    DeliveryConfig, DeliveryCore, DeliveryOutcome, Transport,
};

struct OkTransport;
impl Transport for OkTransport {
    fn send(&mut self, _d: &str, _f: &[u8]) -> DeliveryOutcome {
        DeliveryOutcome::Delivered
    }
}

fn hello_for(initiator: &EphemeralKeyPair) -> Hello {
    Hello {
        proto_ver: 1,
        token_table_ver: 1,
        context_id: 0x0102_0304,
        dict_hash: vec![0xab; 32],
        max_datagram: 1200,
        enc_suite: 1,
        cbor_mode: 1,
        kx_pub: initiator.public_key(),
        kx_mode: 1,
        kdf_mode: 1,
        aead_mode: 1,
        key_id_hint: None,
    }
}

fn hello_ack_for(responder: &EphemeralKeyPair) -> HelloAck {
    HelloAck {
        kx_pub: responder.public_key(),
        accept_max_datagram: 1200,
        accept_crypto: 1,
    }
}

#[test]
fn bootstrap_roundtrip_through_relay_is_opaque() {
    let initiator = EphemeralKeyPair::from_secret_bytes([15; 32]);
    let responder = EphemeralKeyPair::from_secret_bytes([16; 32]);
    let hello = hello_for(&initiator);
    let hello_ack = hello_ack_for(&responder);
    let mut core = DeliveryCore::new(
        DeliveryConfig { max_pending_bytes: 8192 },
        OkTransport,
    );

    for (token, payload) in [
        (TOKEN_HELLO, encode_hello(&hello).unwrap()),
        (TOKEN_HELLO_ACK, encode_hello_ack(&hello_ack).unwrap()),
    ] {
        let frame = encode_phase0_frame(token, 0, &payload).unwrap();
        core.deliver("peer-a", "peer-b", &frame).unwrap();
        assert_eq!(core.records().last().unwrap().frame, frame);
    }

    // Peer decodes with LangP only after Relay delivered the bytes.
    let decoded = decode_bootstrap_frame(&core.records()[0].frame).unwrap();
    assert_eq!(decoded, BootstrapMessage::Hello(hello.clone()));
    let decoded_ack = decode_bootstrap_frame(&core.records()[1].frame).unwrap();
    assert_eq!(decoded_ack, BootstrapMessage::HelloAck(hello_ack));

    // Derive sessions from the delivered bootstrap payloads.
    let sender = initiator
        .derive_session_keys(SessionRole::Initiator, &hello, &hello_ack)
        .unwrap();
    let receiver = responder
        .derive_session_keys(SessionRole::Responder, &hello, &hello_ack)
        .unwrap();
    assert_eq!(sender.key_id(), receiver.key_id());
}

#[test]
fn dict_snapshot_fragmented_through_relay_reassembles() {
    let snapshot = DictSnapshot {
        context_id: 7,
        dict_seq: 0,
        dict_total: 1,
        dict_chunk: vec![0x55; 40],
    };
    let payload = encode_dict_snapshot(&snapshot).unwrap();
    let fragments = fragment_phase0_message(TOKEN_DICT_SNAPSHOT, 0, &payload, [0x44; 16], 32).unwrap();
    assert!(fragments.len() > 1);

    let mut core = DeliveryCore::new(
        DeliveryConfig { max_pending_bytes: 8192 },
        OkTransport,
    );
    for fragment in &fragments {
        core.deliver("peer-a", "peer-b", fragment).unwrap();
    }
    let decoded: Vec<_> = core
        .records()
        .iter()
        .map(|r| decode_phase0_frame(&r.frame).unwrap())
        .collect();
    let rebuilt = reassemble_phase0_fragments(&decoded).unwrap();
    assert_eq!(rebuilt.token, TOKEN_DICT_SNAPSHOT);
    let ack = DictAck {
        context_id: 7,
        dict_hash: vec![0xaa, 0xbb],
        status: 0,
    };
    let ack_frame = encode_phase0_frame(TOKEN_DICT_ACK, 0, &encode_dict_ack(&ack).unwrap()).unwrap();
    core.deliver("peer-b", "peer-a", &ack_frame).unwrap();
    assert_eq!(core.records().last().unwrap().frame, ack_frame);
    // F_ENC must be rejected on bootstrap frames by LangP itself.
    let mut flagged = ack_frame.clone();
    flagged[1] = F_ENC;
    assert!(decode_bootstrap_frame(&flagged).is_err());
}
