//! The relay behind the edge's hand-off, in one process over the in-memory store: a device's WebSocket and its sends, the
//! offline inbox and its resume, acknowledgements, presence, the push port, expiry, a gap, the refusals, and a drain.
//! The edge's own part (the ticket, the signed messages) is `tests/edge_handoff.rs`; here a test client stamps the
//! `x-edge-*` headers itself, as only the edge can in a deployment.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use adam_beacon::config::Limits;
use adam_beacon::http::device_router;
use adam_beacon::hub::Hub;
use adam_beacon::ports::Push;
use adam_beacon::relay::Relay;
use adam_beacon::testkit::{FixedClock, MemoryStore, RecordingPush};
use adam_beacon_wire::{
    ClientFrame, DeliveryId, MEDIA_TYPE, Outgoing, Refusal, SendStatus, Sender, ServerFrame, Target,
};
use futures_util::{SinkExt as _, StreamExt as _};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest as _;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

type Ws = WebSocketStream<MaybeTlsStream<TcpStream>>;

const NOW: i64 = 1_800_000_000_000;
const ACCOUNT: &str = "acct-1";

struct Harness {
    addr: SocketAddr,
    relay: Arc<Relay>,
    clock: Arc<FixedClock>,
    push: Arc<RecordingPush>,
    store: Arc<MemoryStore>,
}

async fn harness(tweak: impl FnOnce(&mut Limits)) -> Harness {
    let mut limits = Limits {
        // a test that sees a delivery saw the hub wake the connection, not a poll
        poll: Duration::from_secs(600),
        ..Limits::default()
    };
    tweak(&mut limits);
    let store = MemoryStore::new(limits.store);
    let clock = FixedClock::at(NOW);
    let push = Arc::new(RecordingPush::default());
    let relay = Relay::new(
        store.clone(),
        Hub::local(),
        push.clone() as Arc<dyn Push>,
        clock.clone(),
        limits,
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let router = device_router(relay.clone());
    tokio::spawn(async move { axum::serve(listener, router).await });
    Harness {
        addr,
        relay,
        clock,
        push,
        store,
    }
}

impl Harness {
    async fn open(&self, device: &str) -> Ws {
        self.open_as(ACCOUNT, device).await
    }

    async fn open_as(&self, account: &str, device: &str) -> Ws {
        let mut request = format!("ws://{}/relay/v1/connect", self.addr)
            .into_client_request()
            .unwrap();
        let h = request.headers_mut();
        h.insert("x-edge-verified", "1".parse().unwrap());
        h.insert("x-edge-sub", account.parse().unwrap());
        h.insert("x-edge-device", device.parse().unwrap());
        h.insert("x-edge-kind", "phone".parse().unwrap());
        let (mut ws, _) = tokio_tungstenite::connect_async(request).await.unwrap();
        assert_eq!(
            next(&mut ws).await,
            Some(ServerFrame::Ready {
                device: device.into()
            })
        );
        ws
    }

    async fn post(
        &self,
        device: Option<&str>,
        content_type: &str,
        body: Vec<u8>,
    ) -> reqwest::Response {
        let mut request = reqwest::Client::new()
            .post(format!("http://{}/relay/v1/messages", self.addr))
            .header("content-type", content_type)
            .body(body);
        if let Some(device) = device {
            request = request
                .header("x-edge-verified", "1")
                .header("x-edge-sub", ACCOUNT)
                .header("x-edge-device", device)
                .header("x-edge-kind", "desktop");
        }
        request.send().await.unwrap()
    }
}

/// The next frame, or `None` when nothing came within 300 ms or the connection closed.
async fn next(ws: &mut Ws) -> Option<ServerFrame> {
    loop {
        match tokio::time::timeout(Duration::from_millis(300), ws.next()).await {
            Ok(Some(Ok(Message::Binary(b)))) => {
                return Some(ServerFrame::decode(&b, 1 << 20).unwrap());
            }
            Ok(Some(Ok(Message::Ping(_) | Message::Pong(_)))) => {}
            _ => return None,
        }
    }
}

async fn up(ws: &mut Ws, frame: ClientFrame) {
    ws.send(Message::Binary(frame.encode().into()))
        .await
        .unwrap();
}

fn out(id: u8, to: Target, payload: &[u8]) -> Outgoing {
    Outgoing {
        id: [id; 16],
        to,
        topic: "chat.sync".into(),
        ttl_secs: 3600,
        payload: payload.to_vec(),
    }
}

fn to(device: &str) -> Target {
    Target::Device(device.into())
}

async fn delivery(ws: &mut Ws) -> (DeliveryId, adam_beacon_wire::Message) {
    match next(ws).await {
        Some(ServerFrame::Deliver { delivery, message }) => (delivery, message),
        other => panic!("expected a delivery, got {other:?}"),
    }
}

#[tokio::test]
async fn a_message_waits_for_an_offline_device_and_comes_again_until_it_is_acknowledged() {
    let h = harness(|_| {}).await;
    let mut a = h.open("dev-a").await;
    // B connected once, so the relay knows it, then went away
    let b = h.open("dev-b").await;
    drop(b);
    tokio::time::sleep(Duration::from_millis(50)).await;

    up(&mut a, ClientFrame::Send(out(1, to("dev-b"), b"hello"))).await;
    assert_eq!(
        next(&mut a).await,
        Some(ServerFrame::Sent {
            id: [1; 16],
            status: SendStatus::Accepted { devices: 1 }
        })
    );
    // B was offline: the push port was asked to wake it, with no payload
    assert_eq!(
        h.push.woken.lock().await.as_slice(),
        &[(
            ACCOUNT.to_owned(),
            "dev-b".to_owned(),
            "chat.sync".to_owned()
        )]
    );

    // B reconnects and gets it; the relay wrote the sender and the times
    let mut b = h.open("dev-b").await;
    let (first, message) = delivery(&mut b).await;
    assert_eq!(message.payload, b"hello");
    assert_eq!(
        message.from,
        Sender::Device {
            device: "dev-a".into(),
            kind: "phone".into()
        }
    );
    assert_eq!(message.created_ms, NOW);
    assert_eq!(message.expires_ms, NOW + 3_600_000);
    drop(b);

    // not acknowledged: it comes again after the next reconnect, with the same delivery id
    let mut b = h.open("dev-b").await;
    let (again, _) = delivery(&mut b).await;
    assert_eq!(again, first);
    up(&mut b, ClientFrame::Ack(vec![again])).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    drop(b);

    // acknowledged: gone
    let mut b = h.open("dev-b").await;
    assert_eq!(next(&mut b).await, None);
}

#[tokio::test]
async fn a_connected_device_is_woken_at_once() {
    let h = harness(|_| {}).await;
    let mut a = h.open("dev-a").await;
    let mut b = h.open("dev-b").await;
    up(&mut a, ClientFrame::Send(out(2, to("dev-b"), b"now"))).await;
    // the poll is ten minutes: only the hub can have woken it
    let (_, message) = delivery(&mut b).await;
    assert_eq!(message.payload, b"now");
    assert!(h.push.woken.lock().await.is_empty(), "B is online: no push");
}

#[tokio::test]
async fn an_account_wide_message_reaches_every_other_device_and_presence_lists_them() {
    let h = harness(|_| {}).await;
    let mut a = h.open("dev-a").await;
    let mut b = h.open("dev-b").await;
    let mut c = h.open("dev-c").await;
    up(&mut a, ClientFrame::Send(out(3, Target::Account, b"all"))).await;
    assert_eq!(
        next(&mut a).await,
        Some(ServerFrame::Sent {
            id: [3; 16],
            status: SendStatus::Accepted { devices: 2 }
        })
    );
    assert_eq!(delivery(&mut b).await.1.payload, b"all");
    assert_eq!(delivery(&mut c).await.1.payload, b"all");
    drop(c);
    tokio::time::sleep(Duration::from_millis(50)).await;
    up(&mut a, ClientFrame::Presence).await;
    let Some(ServerFrame::Presence(mut devices)) = next(&mut a).await else {
        panic!("expected presence");
    };
    devices.sort_by(|x, y| x.device.cmp(&y.device));
    assert_eq!(
        devices
            .iter()
            .map(|d| (d.device.as_str(), d.online))
            .collect::<Vec<_>>(),
        vec![("dev-a", true), ("dev-b", true), ("dev-c", false)]
    );
    // another account's device is not a target
    let mut other = h.open_as("acct-2", "dev-x").await;
    up(&mut other, ClientFrame::Send(out(4, to("dev-b"), b"x"))).await;
    assert_eq!(
        next(&mut other).await,
        Some(ServerFrame::Refused {
            id: Some([4; 16]),
            reason: Refusal::UnknownDevice
        })
    );
}

#[tokio::test]
async fn an_expired_message_is_dropped_and_a_trimmed_one_is_reported_as_a_gap() {
    let h = harness(|l| l.store.inbox_max_len = 2).await;
    let mut a = h.open("dev-a").await;
    let b = h.open("dev-b").await;
    drop(b);
    let mut short = out(5, to("dev-b"), b"short");
    short.ttl_secs = 1;
    up(&mut a, ClientFrame::Send(short)).await;
    next(&mut a).await;
    h.clock.set(NOW + 2000);
    let mut b = h.open("dev-b").await;
    assert_eq!(next(&mut b).await, None, "expired: never delivered");
    // one delivered and not acknowledged, then three more push it out of an inbox of two
    up(&mut a, ClientFrame::Send(out(6, to("dev-b"), b"kept?"))).await;
    next(&mut a).await;
    delivery(&mut b).await;
    drop(b);
    for id in 7..10 {
        up(&mut a, ClientFrame::Send(out(id, to("dev-b"), b"more"))).await;
        next(&mut a).await;
    }
    let mut b = h.open("dev-b").await;
    assert_eq!(next(&mut b).await, Some(ServerFrame::Gap { lost: 1 }));
    assert_eq!(delivery(&mut b).await.1.id, [8; 16]);
    assert_eq!(delivery(&mut b).await.1.id, [9; 16]);
}

#[tokio::test]
async fn a_send_over_http_is_once_only_and_every_refusal_has_its_status() {
    let h = harness(|l| l.max_payload = 8).await;
    let b = h.open("dev-b").await;
    let send = |o: Outgoing| ClientFrame::Send(o).encode();
    let r = h
        .post(Some("dev-a"), MEDIA_TYPE, send(out(1, to("dev-b"), b"x")))
        .await;
    assert_eq!(r.status(), 200);
    assert_eq!(r.headers()["content-type"], MEDIA_TYPE);
    assert_eq!(
        ServerFrame::decode(&r.bytes().await.unwrap(), 0).unwrap(),
        ServerFrame::Sent {
            id: [1; 16],
            status: SendStatus::Accepted { devices: 1 }
        }
    );
    let again = h
        .post(Some("dev-a"), MEDIA_TYPE, send(out(1, to("dev-b"), b"x")))
        .await;
    assert_eq!(
        ServerFrame::decode(&again.bytes().await.unwrap(), 0).unwrap(),
        ServerFrame::Sent {
            id: [1; 16],
            status: SendStatus::Duplicate
        }
    );
    let mut bad_topic = out(2, to("dev-b"), b"x");
    bad_topic.topic = "Bad Topic".into();
    let mut zero_ttl = out(3, to("dev-b"), b"x");
    zero_ttl.ttl_secs = 0;
    for (body, status, word) in [
        (send(out(4, to("dev-z"), b"x")), 404, "unknown_device"),
        (send(bad_topic), 400, "bad_topic"),
        (send(zero_ttl), 400, "bad_ttl"),
        (send(out(5, to("dev-b"), b"far too long")), 413, "too_large"),
        (vec![0xff, 0x00], 400, "malformed"),
        (ClientFrame::Presence.encode(), 400, "malformed"),
    ] {
        let r = h.post(Some("dev-a"), MEDIA_TYPE, body).await;
        assert_eq!(r.status(), status, "{word}");
        let json: serde_json::Value = r.json().await.unwrap();
        assert_eq!(json["error"], word);
    }
    // no identity from the edge, or another media type
    assert_eq!(
        h.post(None, MEDIA_TYPE, send(out(6, to("dev-b"), b"x")))
            .await
            .status(),
        401
    );
    assert_eq!(
        h.post(
            Some("dev-a"),
            "application/json",
            send(out(7, to("dev-b"), b"x"))
        )
        .await
        .status(),
        415
    );
    // a store that does not answer is a 503
    h.store.set_down(true);
    assert_eq!(
        h.post(Some("dev-a"), MEDIA_TYPE, send(out(8, to("dev-b"), b"x")))
            .await
            .status(),
        503
    );
    drop(b);
}

#[tokio::test]
async fn a_websocket_without_the_edges_identity_is_refused() {
    let h = harness(|_| {}).await;
    for headers in [
        vec![],
        // the mark without a person, or a person without the mark
        vec![
            ("x-edge-verified", "1"),
            ("x-edge-device", "d"),
            ("x-edge-kind", "phone"),
        ],
        vec![
            ("x-edge-sub", "acct"),
            ("x-edge-device", "d"),
            ("x-edge-kind", "phone"),
        ],
        vec![
            ("x-edge-verified", "1"),
            ("x-edge-sub", "a b"),
            ("x-edge-device", "d"),
            ("x-edge-kind", "phone"),
        ],
    ] {
        let mut request = format!("ws://{}/relay/v1/connect", h.addr)
            .into_client_request()
            .unwrap();
        for (k, v) in headers {
            request.headers_mut().insert(k, v.parse().unwrap());
        }
        let Err(tokio_tungstenite::tungstenite::Error::Http(r)) =
            tokio_tungstenite::connect_async(request).await
        else {
            panic!("the handshake must be refused");
        };
        assert_eq!(r.status(), 401);
    }
}

#[tokio::test]
async fn a_drain_closes_open_connections_with_1001() {
    let h = harness(|_| {}).await;
    let mut b = h.open("dev-b").await;
    h.relay.drain();
    let closed = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            match b.next().await {
                Some(Ok(Message::Close(frame))) => return frame.map(|f| u16::from(f.code)),
                Some(Ok(_)) => {}
                _ => return None,
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(closed, Some(1001));
}

#[tokio::test]
async fn a_newer_connection_of_a_device_replaces_the_older_one_and_gets_what_it_was_handed() {
    let h = harness(|_| {}).await;
    let mut a = h.open("dev-a").await;
    let mut old = h.open("dev-b").await;
    up(&mut a, ClientFrame::Send(out(1, to("dev-b"), b"one"))).await;
    next(&mut a).await;
    // the old connection was handed it and never acknowledged it
    let (handed, _) = delivery(&mut old).await;
    let mut new = h.open("dev-b").await;
    assert_eq!(next(&mut old).await, Some(ServerFrame::Replaced));
    // the same consumer: the new connection gets what the old one was handed
    let (again, message) = delivery(&mut new).await;
    assert_eq!(
        (again, message.payload.as_slice()),
        (handed, b"one".as_slice())
    );
    // the old connection closed (1000); its lease went with it, the new one's stays: the device is online
    tokio::time::sleep(Duration::from_millis(100)).await;
    up(&mut a, ClientFrame::Presence).await;
    let Some(ServerFrame::Presence(devices)) = next(&mut a).await else {
        panic!("expected presence");
    };
    assert!(devices.iter().any(|d| d.device == "dev-b" && d.online));
    // live messages go to the new connection only
    up(&mut a, ClientFrame::Send(out(2, to("dev-b"), b"two"))).await;
    next(&mut a).await;
    assert_eq!(delivery(&mut new).await.1.payload, b"two");
    assert_eq!(next(&mut old).await, None);
    assert!(
        h.push.woken.lock().await.is_empty(),
        "never offline: no push"
    );
}

fn rss_kib() -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with("VmRSS:"))
                .and_then(|l| l.split_whitespace().nth(1))
                .and_then(|v| v.parse().ok())
        })
        .unwrap_or(0)
}

/// A manual run (`cargo test -p adam-beacon --test relay held_connections_memory -- --ignored --nocapture`) that prints the
/// resident memory per idle device connection, the relay and the test's clients together in one process (Linux only): the
/// number behind the chart's memory limit (ADR-0073, "Cost").
#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement, not a check"]
async fn held_connections_memory() {
    const N: usize = 2000;
    let h = harness(|_| {}).await;
    let before = rss_kib();
    let mut held = Vec::with_capacity(N);
    for i in 0..N {
        let mut request = format!("ws://{}/relay/v1/connect", h.addr)
            .into_client_request()
            .unwrap();
        let hd = request.headers_mut();
        hd.insert("x-edge-verified", "1".parse().unwrap());
        hd.insert("x-edge-sub", format!("acct-{i}").parse().unwrap());
        hd.insert("x-edge-device", "dev".parse().unwrap());
        hd.insert("x-edge-kind", "phone".parse().unwrap());
        let tcp = TcpStream::connect(h.addr).await.unwrap();
        let config = tokio_tungstenite::tungstenite::protocol::WebSocketConfig::default()
            .read_buffer_size(4 * 1024)
            .write_buffer_size(0);
        let (mut ws, _) = tokio_tungstenite::client_async_with_config(request, tcp, Some(config))
            .await
            .unwrap();
        let _ = ws.next().await; // Ready
        held.push(ws);
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    let after = rss_kib();
    println!(
        "{N} idle connections: {} KiB more resident memory, {:.1} KiB each (relay and client sides together)",
        after.saturating_sub(before),
        (after.saturating_sub(before)) as f64 / N as f64
    );
}
