//! A service's notification (`POST /internal/v1/notify`, ADR-0073 decision 6): only the service stamp of a caller the file
//! names is admitted (ADR-0026, ADR-0075); a person never is, and a token never is. The message reaches the person's
//! devices as from the service.

use std::sync::Arc;

use adam_beacon::config::Limits;
use adam_beacon::http::{Internal, Notified, internal_router};
use adam_beacon::hub::Hub;
use adam_beacon::ports::{NoPush, Store as _};
use adam_beacon::relay::Relay;
use adam_beacon::testkit::{FixedClock, MemoryStore};
use adam_beacon_wire::{Message, Sender, Target};
use adam_service::auth::edge::service_headers;
use adam_service::testing::TestIssuer;
use serde_json::json;

const NOW: i64 = 1_800_000_000_000;

#[tokio::test]
async fn only_a_named_service_notifies_a_persons_devices() {
    let issuer = TestIssuer::start().await;
    let limits = Limits::default();
    let store = MemoryStore::new(limits.store);
    store
        .attach("acct-1", "dev-b", "c1", "phone", NOW, NOW + 60_000)
        .await
        .unwrap();
    let relay = Relay::new(
        store.clone(),
        Hub::local(),
        Arc::new(NoPush),
        FixedClock::at(NOW),
        limits,
    );
    let internal = Arc::new(Internal {
        relay,
        callers: vec!["svc:commerce".into()],
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let router = internal_router(internal);
    tokio::spawn(async move { axum::serve(listener, router).await });
    // `svc:<name>` is that service's stamp; a person's stamp is `stamp:<id>`; anything else is sent as a bearer token.
    let notify = |caller: Option<String>, body: serde_json::Value| async move {
        let mut request = reqwest::Client::new()
            .post(format!("http://{addr}/internal/v1/notify"))
            .json(&body);
        match caller.as_deref() {
            None => {}
            Some(service) if service.starts_with("svc:") => {
                for (name, value) in service_headers(service) {
                    request = request.header(name, value);
                }
            }
            Some(person) if person.starts_with("stamp:") => {
                let id = &person["stamp:".len()..];
                request = request
                    .header("x-edge-verified", "1")
                    .header("x-edge-sub", id)
                    .header("x-account-id", id)
                    .header("x-edge-kind", "phone");
            }
            Some(token) => request = request.bearer_auth(token),
        }
        request.send().await.unwrap()
    };
    let body = json!({
        "id": "00112233445566778899aabbccddeeff",
        "account": "acct-1",
        "topic": "commerce.order.funded",
        "ttlSecs": 600,
        "payload": "e30",
    });

    let commerce = "svc:commerce".to_owned();
    let r = notify(Some(commerce.clone()), body.clone()).await;
    assert_eq!(r.status(), 200);
    assert_eq!(
        r.json::<Notified>().await.unwrap(),
        Notified {
            status: "accepted".into(),
            devices: 1
        }
    );
    let again = notify(Some(commerce.clone()), body.clone()).await;
    assert_eq!(again.json::<Notified>().await.unwrap().status, "duplicate");

    // the device reads it as from the service
    let entries = store.next("acct-1", "dev-b", 10).await.unwrap();
    let message = Message::decode(entries[0].message.as_ref().unwrap(), 1 << 20).unwrap();
    assert_eq!(
        message.from,
        Sender::Service {
            name: "svc:commerce".into()
        }
    );
    assert_eq!(message.to, Target::Account);
    assert_eq!(message.payload, b"{}");

    // who is refused, and how
    let other = "svc:usage".to_owned();
    let person = "stamp:acct-1".to_owned();
    assert_eq!(notify(None, body.clone()).await.status(), 401);
    assert_eq!(
        notify(Some("not-a-token".into()), body.clone())
            .await
            .status(),
        401
    );
    // even commerce's own token, signed by the identity provider: no token is taken (the owner, 2026-12-03: "Drop tokens, trust CNI")
    assert_eq!(
        notify(Some(issuer.token("svc:commerce")), body.clone())
            .await
            .status(),
        401
    );
    assert_eq!(notify(Some(other), body.clone()).await.status(), 403);
    assert_eq!(notify(Some(person), body.clone()).await.status(), 403);
    // what is refused, and how
    for (change, status, word) in [
        (json!({"id": "00"}), 400, "malformed"),
        (json!({"device": "dev-z"}), 404, "unknown_device"),
        (json!({"topic": "Not A Topic"}), 400, "bad_topic"),
        (json!({"payload": "!!"}), 400, "malformed"),
        (json!({"extra": 1}), 400, "malformed"),
    ] {
        let mut b = body.clone();
        for (k, v) in change.as_object().unwrap() {
            b[k] = v.clone();
        }
        b["id"] = if k_is_id(&change) {
            change["id"].clone()
        } else {
            json!("ffeeddccbbaa99887766554433221100")
        };
        let r = notify(Some(commerce.clone()), b).await;
        assert_eq!(r.status(), status, "{change}");
        assert_eq!(r.json::<serde_json::Value>().await.unwrap()["error"], word);
    }
}

fn k_is_id(change: &serde_json::Value) -> bool {
    change.get("id").is_some()
}
