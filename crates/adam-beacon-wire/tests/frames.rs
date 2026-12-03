//! Every frame reads back as it was written, and a frame that is not one is refused.

use adam_beacon_wire::{
    ClientFrame, DeliveryId, DeviceState, Message, Outgoing, Refusal, SendStatus, Sender,
    ServerFrame, Target, WireError, valid_delivery_id, valid_name, valid_topic,
};
use ciborium::Value;

const MAX: usize = 1024;

fn message() -> Message {
    Message {
        id: [7; 16],
        from: Sender::Device {
            device: "dev-a".into(),
            kind: "phone".into(),
        },
        to: Target::Device("dev-b".into()),
        topic: "chat.sync".into(),
        created_ms: 1_800_000_000_000,
        expires_ms: 1_800_000_060_000,
        payload: b"opaque".to_vec(),
    }
}

fn cbor(v: &Value) -> Vec<u8> {
    let mut out = Vec::new();
    ciborium::into_writer(v, &mut out).unwrap();
    out
}

#[test]
fn client_frames_round_trip() {
    for frame in [
        ClientFrame::Send(Outgoing {
            id: [1; 16],
            to: Target::Account,
            topic: "webrtc.offer".into(),
            ttl_secs: 30,
            payload: vec![0, 1, 2],
        }),
        ClientFrame::Send(Outgoing {
            id: [2; 16],
            to: Target::Device("dev-b".into()),
            topic: "t".into(),
            ttl_secs: 1,
            payload: Vec::new(),
        }),
        ClientFrame::Ack(vec![
            DeliveryId("1-0".into()),
            DeliveryId("1800000000000-12".into()),
        ]),
        ClientFrame::Presence,
    ] {
        assert_eq!(ClientFrame::decode(&frame.encode(), MAX).unwrap(), frame);
    }
}

#[test]
fn server_frames_round_trip() {
    let service = Message {
        from: Sender::Service {
            name: "svc:commerce".into(),
        },
        to: Target::Account,
        ..message()
    };
    for frame in [
        ServerFrame::Ready {
            device: "dev-b".into(),
        },
        ServerFrame::Deliver {
            delivery: DeliveryId("5-1".into()),
            message: message(),
        },
        ServerFrame::Deliver {
            delivery: DeliveryId("6-0".into()),
            message: service,
        },
        ServerFrame::Sent {
            id: [3; 16],
            status: SendStatus::Accepted { devices: 2 },
        },
        ServerFrame::Sent {
            id: [3; 16],
            status: SendStatus::Duplicate,
        },
        ServerFrame::Refused {
            id: Some([4; 16]),
            reason: Refusal::UnknownDevice,
        },
        ServerFrame::Refused {
            id: None,
            reason: Refusal::Malformed,
        },
        ServerFrame::Presence(vec![DeviceState {
            device: "dev-a".into(),
            kind: "desktop".into(),
            online: true,
            last_seen_ms: 9,
        }]),
        ServerFrame::Gap { lost: 3 },
        ServerFrame::Replaced,
    ] {
        assert_eq!(ServerFrame::decode(&frame.encode(), MAX).unwrap(), frame);
    }
    assert_eq!(
        Message::decode(&message().encode(), MAX).unwrap(),
        message()
    );
}

#[test]
fn every_refusal_reads_back() {
    for reason in [
        Refusal::Malformed,
        Refusal::TooLarge,
        Refusal::BadTopic,
        Refusal::BadTarget,
        Refusal::UnknownDevice,
        Refusal::TooManyDevices,
        Refusal::BadTtl,
        Refusal::RateLimited,
        Refusal::Unavailable,
    ] {
        let frame = ServerFrame::Refused { id: None, reason };
        assert_eq!(ServerFrame::decode(&frame.encode(), MAX).unwrap(), frame);
    }
}

#[test]
fn a_frame_that_is_not_one_is_refused() {
    let send = ClientFrame::Send(Outgoing {
        id: [1; 16],
        to: Target::Account,
        topic: "t".into(),
        ttl_secs: 1,
        payload: vec![0; 10],
    })
    .encode();
    // trailing bytes, an empty input, a short id, an unknown tag, a missing element, a map
    let mut trailing = send.clone();
    trailing.push(0);
    let short_id = cbor(&Value::Array(vec![
        Value::Integer(1.into()),
        Value::Bytes(vec![1; 15]),
        Value::Null,
        Value::Text("t".into()),
        Value::Integer(1.into()),
        Value::Bytes(Vec::new()),
    ]));
    let unknown = cbor(&Value::Array(vec![Value::Integer(9.into())]));
    let missing = cbor(&Value::Array(vec![Value::Integer(2.into())]));
    let map = cbor(&Value::Map(Vec::new()));
    let bad_ack = ClientFrame::Ack(vec![DeliveryId("x-1".into())]).encode();
    for input in [
        trailing,
        Vec::new(),
        short_id,
        unknown,
        missing,
        map,
        bad_ack,
    ] {
        assert_eq!(
            ClientFrame::decode(&input, MAX),
            Err(WireError::Malformed),
            "{input:02x?}"
        );
    }
    // a payload over the limit is TooLarge, not Malformed
    assert_eq!(ClientFrame::decode(&send, 9), Err(WireError::TooLarge));
    let many = ClientFrame::Ack(vec![DeliveryId("1-1".into()); 257]).encode();
    assert_eq!(ClientFrame::decode(&many, MAX), Err(WireError::TooLarge));
}

#[test]
fn names_topics_and_delivery_ids() {
    assert!(valid_topic("webrtc.ice-candidate_2"));
    for bad in ["", "Upper", "a b", "x/y", &"a".repeat(65)] {
        assert!(!valid_topic(bad), "{bad}");
    }
    assert!(valid_name("svc:commerce") && valid_name("dev_1@x"));
    for bad in ["", "-", "a b", "é", &"a".repeat(129)] {
        assert!(!valid_name(bad), "{bad}");
    }
    assert!(valid_delivery_id("1800000000000-0"));
    for bad in ["", "1", "-1", "1-", "a-1", "1-1-1"] {
        assert!(!valid_delivery_id(bad), "{bad}");
    }
}

#[test]
fn a_server_frame_of_a_newer_kind_is_unknown_and_a_client_frame_of_one_is_malformed() {
    let newer = cbor(&Value::Array(vec![
        Value::Integer(42.into()),
        Value::Text("x".into()),
    ]));
    assert_eq!(ServerFrame::decode(&newer, MAX), Err(WireError::Unknown));
    assert_eq!(ClientFrame::decode(&newer, MAX), Err(WireError::Malformed));
    // a known tag of the wrong shape stays malformed
    let bad_gap = cbor(&Value::Array(vec![Value::Integer(5.into())]));
    assert_eq!(
        ServerFrame::decode(&bad_gap, MAX),
        Err(WireError::Malformed)
    );
}
