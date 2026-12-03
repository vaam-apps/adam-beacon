//! The relay behind the edge's hand-off, driven over the wire with no edge and no device SDK. This replaces the chain test of
//! another-backend (`edge_handoff.rs`: the SDK, the real edge and the relay in one process), which needs both private crates:
//! here a test client stamps the `x-edge-*` headers itself and speaks the frames of `adam-beacon-wire` over
//! `tokio-tungstenite` and `reqwest`. Device B is offline when A sends; it gets the message when it reconnects, and live while
//! it is connected. A request the edge did not stamp reaches nothing. A newer connection of a device replaces the older one.
//! The relay can be served under a base path.
//!
//! What the chain test also checked is the edge's and the SDK's own: the ticket, the signed messages, an unknown key refused
//! with 401 by the edge, and the ticket's lifetime against a fast client clock. That stays in another-backend.

use std::sync::Arc;
use std::time::Duration;

use adam_beacon::config::Limits;
use adam_beacon::http::device_router;
use adam_beacon::hub::Hub;
use adam_beacon::ports::{NoPush, SystemClock};
use adam_beacon::relay::Relay;
use adam_beacon::testkit::MemoryStore;
use adam_beacon_wire::{
    ClientFrame, MEDIA_TYPE, Outgoing, SendStatus, Sender, ServerFrame, Target,
};
use futures_util::{SinkExt as _, StreamExt as _};
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest as _;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

type Ws = WebSocketStream<MaybeTlsStream<TcpStream>>;

const ACCOUNT: &str = "acct-1";

struct Chain {
    /// `host:port` of the relay's device listener.
    relay: String,
    /// The base path the relay is served under: empty, or `/msg`.
    base: String,
}

async fn chain() -> Chain {
    chain_at("/").await
}

/// The relay under `base` (its `listen.basePath`), on the in-memory store.
async fn chain_at(base: &str) -> Chain {
    let base = adam_service::base_path::BasePath::parse(base).unwrap();
    let limits = Limits {
        poll: Duration::from_secs(600),
        ..Limits::default()
    };
    let relay = Relay::new(
        MemoryStore::new(limits.store),
        Hub::local(),
        Arc::new(NoPush),
        Arc::new(SystemClock),
        limits,
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let router = base.nest(device_router(relay));
    tokio::spawn(async move { axum::serve(listener, router).await });
    Chain {
        relay: addr.to_string(),
        base: if base.is_root() {
            String::new()
        } else {
            base.as_str().to_owned()
        },
    }
}

async fn within<T>(f: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(5), f)
        .await
        .expect("in time")
}

/// The next server frame, or `None` when the connection closed.
async fn next(ws: &mut Ws) -> Option<ServerFrame> {
    loop {
        match within(ws.next()).await {
            Some(Ok(Message::Binary(b))) => return Some(ServerFrame::decode(&b, 1 << 20).unwrap()),
            Some(Ok(Message::Ping(_) | Message::Pong(_))) => {}
            _ => return None,
        }
    }
}

async fn up(ws: &mut Ws, frame: ClientFrame) {
    ws.send(Message::Binary(frame.encode().into()))
        .await
        .unwrap();
}

impl Chain {
    /// A device's WebSocket, stamped as the edge would: the account, the device and its kind.
    async fn connect(&self, device: &str, kind: &str) -> Ws {
        let mut request = format!("ws://{}{}/relay/v1/connect", self.relay, self.base)
            .into_client_request()
            .unwrap();
        let h = request.headers_mut();
        h.insert("x-edge-verified", "1".parse().unwrap());
        h.insert("x-edge-sub", ACCOUNT.parse().unwrap());
        h.insert("x-edge-device", device.parse().unwrap());
        h.insert("x-edge-kind", kind.parse().unwrap());
        let (mut ws, _) = within(tokio_tungstenite::connect_async(request))
            .await
            .expect("the stamped WebSocket opens");
        assert_eq!(
            next(&mut ws).await,
            Some(ServerFrame::Ready {
                device: device.into()
            }),
            "the relay took the device the stamp names"
        );
        ws
    }

    /// A send over HTTP, stamped (or not): the status and the frame answered.
    async fn send(
        &self,
        stamp: Option<(&str, &str)>,
        message: &Outgoing,
    ) -> (u16, Option<ServerFrame>) {
        let mut request = reqwest::Client::new()
            .post(format!(
                "http://{}{}/relay/v1/messages",
                self.relay, self.base
            ))
            .header("content-type", MEDIA_TYPE)
            .body(ClientFrame::Send(message.clone()).encode());
        if let Some((device, kind)) = stamp {
            request = request
                .header("x-edge-verified", "1")
                .header("x-edge-sub", ACCOUNT)
                .header("x-edge-device", device)
                .header("x-edge-kind", kind);
        }
        let response = within(request.send()).await.unwrap();
        let status = response.status().as_u16();
        let body = response.bytes().await.unwrap();
        let frame = (status == 200).then(|| ServerFrame::decode(&body, 1 << 20).unwrap());
        (status, frame)
    }
}

fn outgoing(id: u8, to: Target, topic: &str, ttl_secs: u32, payload: &[u8]) -> Outgoing {
    Outgoing {
        id: [id; 16],
        to,
        topic: topic.into(),
        ttl_secs,
        payload: payload.to_vec(),
    }
}

#[tokio::test]
async fn device_a_sends_and_device_b_receives_after_it_reconnects_through_the_edge() {
    let c = chain().await;

    // B connects once, so the relay knows it, then goes offline
    let mut b = c.connect("dev-b", "desktop").await;
    b.close(None).await.unwrap();
    drop(b);
    tokio::time::sleep(Duration::from_millis(100)).await;

    // A sends over HTTP, as the edge hands it on
    let message = outgoing(
        1,
        Target::Device("dev-b".into()),
        "webrtc.offer",
        600,
        b"sdp",
    );
    assert_eq!(
        c.send(Some(("dev-a", "phone")), &message).await,
        (
            200,
            Some(ServerFrame::Sent {
                id: message.id,
                status: SendStatus::Accepted { devices: 1 }
            })
        )
    );
    // a retry of the same message is the same message
    assert_eq!(
        c.send(Some(("dev-a", "phone")), &message).await,
        (
            200,
            Some(ServerFrame::Sent {
                id: message.id,
                status: SendStatus::Duplicate
            })
        )
    );

    // B comes back: it gets what it missed, from A as the edge vouched for it
    let mut b = c.connect("dev-b", "desktop").await;
    let Some(ServerFrame::Deliver { delivery, message }) = next(&mut b).await else {
        panic!("expected the message");
    };
    assert_eq!(message.id, [1; 16]);
    assert_eq!(message.payload, b"sdp");
    assert_eq!(
        message.from,
        Sender::Device {
            device: "dev-a".into(),
            kind: "phone".into()
        }
    );
    up(&mut b, ClientFrame::Ack(vec![delivery])).await;

    // live: A sends over its own WebSocket; B, connected, gets it at once
    let mut a = c.connect("dev-a", "phone").await;
    let live = outgoing(2, Target::Account, "chat.sync", 60, b"live");
    up(&mut a, ClientFrame::Send(live.clone())).await;
    assert_eq!(
        next(&mut a).await,
        Some(ServerFrame::Sent {
            id: live.id,
            status: SendStatus::Accepted { devices: 1 }
        })
    );
    let Some(ServerFrame::Deliver { message, .. }) = next(&mut b).await else {
        panic!("expected the live message");
    };
    assert_eq!(message.payload, b"live");
    // presence
    up(&mut a, ClientFrame::Presence).await;
    let Some(ServerFrame::Presence(devices)) = next(&mut a).await else {
        panic!("expected presence");
    };
    assert!(devices.iter().any(|d| d.device == "dev-b" && d.online));
}

#[tokio::test]
async fn a_request_the_edge_did_not_stamp_reaches_nothing() {
    let c = chain().await;
    let request = format!("ws://{}/relay/v1/connect", c.relay)
        .into_client_request()
        .unwrap();
    let Err(error) = within(tokio_tungstenite::connect_async(request)).await else {
        panic!("an unstamped WebSocket must be refused");
    };
    assert!(
        matches!(
            error,
            tokio_tungstenite::tungstenite::Error::Http(ref r) if r.status() == 401
        ),
        "an unstamped WebSocket is 401, got {error:?}"
    );
    let (status, frame) = c
        .send(None, &outgoing(1, Target::Account, "t", 1, b""))
        .await;
    assert_eq!((status, frame), (401, None));
}

/// A second connection of the same device takes over; the first is told, and closes rather than take the connection back.
#[tokio::test]
async fn a_subscription_that_is_replaced_stops() {
    let c = chain().await;
    let mut first = c.connect("dev-b", "desktop").await;
    let _second = c.connect("dev-b", "desktop").await;
    assert_eq!(next(&mut first).await, Some(ServerFrame::Replaced));
    assert_eq!(next(&mut first).await, None, "it is closed");
}

/// Under a base path (one public host, many services): the relay serves `{base}/relay/v1/...`, for the send and the WebSocket.
#[tokio::test]
async fn under_a_base_path_the_send_and_the_websocket_go_through() {
    let c = chain_at("/msg").await;

    let mut b = c.connect("dev-b", "desktop").await;
    b.close(None).await.unwrap();
    drop(b);
    tokio::time::sleep(Duration::from_millis(100)).await;

    let message = outgoing(
        1,
        Target::Device("dev-b".into()),
        "webrtc.offer",
        600,
        b"sdp",
    );
    assert_eq!(
        c.send(Some(("dev-a", "phone")), &message).await,
        (
            200,
            Some(ServerFrame::Sent {
                id: message.id,
                status: SendStatus::Accepted { devices: 1 }
            })
        )
    );
}
