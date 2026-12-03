//! The three listeners (ADR-0073 decision 3).
//!
//! | Listener | Who reaches it (NetworkPolicy, ADR-0026) | Routes |
//! |---|---|---|
//! | device (8500) | the edge's pods only | `GET /relay/v1/connect` (the WebSocket), `POST /relay/v1/messages` (a send; the edge unwrapped the COSE stream) |
//! | internal (8501) | the services named in `internal.callers` | `POST /internal/v1/notify`, a service's message to a person's devices, JSON, with its service stamp |
//! | probes (8502) | the kubelet, the catalogue's readers | `/healthz`, `/readyz` (fails only while draining), `/.well-known/api-catalog` |
//!
//! A refusal over HTTP is JSON, `{"error": "<word>"}`, as the edge's; a success on the device listener is one compact frame
//! ([`MEDIA_TYPE`]), on the internal listener JSON.

use std::sync::Arc;

use adam_beacon_wire::{
    ClientFrame, ID_LEN, MEDIA_TYPE, MessageId, Outgoing, Refusal, SendStatus, Sender, ServerFrame,
    Target, WireError, valid_name,
};
use adam_service::auth::edge::Stamp;
use axum::Router;
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, State, WebSocketUpgrade};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use base64::Engine as _;
use serde::{Deserialize, Serialize};

use crate::relay::{Relay, Who};

fn error(status: StatusCode, word: &str) -> Response {
    (status, axum::Json(serde_json::json!({ "error": word }))).into_response()
}

/// The status of a refusal.
#[must_use]
pub fn status_of(refusal: Refusal) -> StatusCode {
    match refusal {
        Refusal::Malformed | Refusal::BadTopic | Refusal::BadTarget | Refusal::BadTtl => {
            StatusCode::BAD_REQUEST
        }
        Refusal::TooLarge => StatusCode::PAYLOAD_TOO_LARGE,
        Refusal::UnknownDevice => StatusCode::NOT_FOUND,
        Refusal::TooManyDevices => StatusCode::CONFLICT,
        Refusal::RateLimited => StatusCode::TOO_MANY_REQUESTS,
        Refusal::Unavailable => StatusCode::SERVICE_UNAVAILABLE,
    }
}

fn refused(refusal: Refusal) -> Response {
    let mut response = error(status_of(refusal), refusal.as_str());
    if refusal == Refusal::RateLimited {
        response
            .headers_mut()
            .insert(header::RETRY_AFTER, HeaderValue::from_static("60"));
    }
    response
}

/// The device listener.
pub fn device_router(relay: Arc<Relay>) -> Router {
    let limit = relay.limits.max_frame;
    Router::new()
        .route("/relay/v1/connect", get(connect))
        .route("/relay/v1/messages", post(send))
        .layer(DefaultBodyLimit::max(limit))
        .with_state(relay)
}

async fn connect(
    State(relay): State<Arc<Relay>>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Response {
    let Some(who) = Who::from_headers(&headers) else {
        return error(StatusCode::UNAUTHORIZED, "unauthorized");
    };
    if relay.is_draining() {
        return error(StatusCode::SERVICE_UNAVAILABLE, "draining");
    }
    // 4 KiB to read and nothing held to write, as the edge does (ADR-0068, WebSocket amendment, item 6): the library's
    // defaults are 128 KiB each per connection, which at thousands of idle connections is the pod's whole memory
    ws.read_buffer_size(4 * 1024)
        .write_buffer_size(0)
        .max_message_size(relay.limits.max_frame)
        .max_frame_size(relay.limits.max_frame)
        .on_upgrade(move |socket| crate::session::run(relay, who, socket))
}

async fn send(State(relay): State<Arc<Relay>>, headers: HeaderMap, body: Bytes) -> Response {
    let Some(who) = Who::from_headers(&headers) else {
        return error(StatusCode::UNAUTHORIZED, "unauthorized");
    };
    let media = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(|v| v.split(';').next().unwrap_or("").trim());
    if media != Some(MEDIA_TYPE) {
        return error(StatusCode::UNSUPPORTED_MEDIA_TYPE, "unsupported_media_type");
    }
    let out = match ClientFrame::decode(&body, relay.limits.max_payload) {
        Ok(ClientFrame::Send(out)) => out,
        Err(WireError::TooLarge) => return refused(Refusal::TooLarge),
        Ok(_) | Err(WireError::Malformed | WireError::Unknown) => {
            return refused(Refusal::Malformed);
        }
    };
    let from = Sender::Device {
        device: who.device.clone(),
        kind: who.kind.clone(),
    };
    match relay.send(&who.account, from, &out).await {
        Ok(status) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, MEDIA_TYPE)],
            ServerFrame::Sent { id: out.id, status }.encode(),
        )
            .into_response(),
        Err(refusal) => refused(refusal),
    }
}

/// The internal listener's state.
pub struct Internal {
    /// The relay.
    pub relay: Arc<Relay>,
    /// The admitted client ids, by their service stamp.
    pub callers: Vec<String>,
}

/// A service's message (`POST /internal/v1/notify`).
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Notify {
    /// The service's id for it: 32 hex digits. The same id twice from one service is one message.
    pub id: String,
    /// The person whose devices receive it.
    pub account: String,
    /// One device; absent: every device of the account.
    pub device: Option<String>,
    /// `[a-z0-9._-]`, at most 64 bytes.
    pub topic: String,
    /// How long it may wait, seconds.
    pub ttl_secs: u32,
    /// The bytes, base64url without padding.
    pub payload: String,
}

/// The answer to a notification.
#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct Notified {
    /// `accepted` or `duplicate`.
    pub status: String,
    /// How many inboxes it was written to.
    pub devices: u32,
}

/// The internal listener.
pub fn internal_router(internal: Arc<Internal>) -> Router {
    let limit = internal.relay.limits.max_payload * 2 + 4096;
    Router::new()
        .route("/internal/v1/notify", post(notify))
        .layer(DefaultBodyLimit::max(limit))
        .with_state(internal)
}

async fn notify(
    State(internal): State<Arc<Internal>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    // A service calls with its service stamp and no token (ADR-0075; the owner, 2026-12-03: "Drop tokens, trust CNI").
    if headers.contains_key(axum::http::header::AUTHORIZATION) {
        return error(StatusCode::UNAUTHORIZED, "unauthorized");
    }
    let Ok(Some(stamp)) = Stamp::read(&headers) else {
        return error(StatusCode::UNAUTHORIZED, "unauthorized");
    };
    // a person is never a caller here (ADR-0026): only the services the file names
    if !stamp.is_service() || !internal.callers.contains(&stamp.sub) {
        return error(StatusCode::FORBIDDEN, "forbidden");
    }
    let Ok(n) = serde_json::from_slice::<Notify>(&body) else {
        return refused(Refusal::Malformed);
    };
    let id: Option<MessageId> = hex::decode(&n.id)
        .ok()
        .and_then(|b| <[u8; ID_LEN]>::try_from(b).ok());
    let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(&n.payload);
    let (Some(id), Ok(payload)) = (id, payload) else {
        return refused(Refusal::Malformed);
    };
    if !valid_name(&n.account) {
        return refused(Refusal::BadTarget);
    }
    let out = Outgoing {
        id,
        to: n.device.map_or(Target::Account, Target::Device),
        topic: n.topic,
        ttl_secs: n.ttl_secs,
        payload,
    };
    let from = Sender::Service { name: stamp.sub };
    match internal.relay.send(&n.account, from, &out).await {
        Ok(SendStatus::Accepted { devices }) => axum::Json(Notified {
            status: "accepted".into(),
            devices,
        })
        .into_response(),
        Ok(SendStatus::Duplicate) => axum::Json(Notified {
            status: "duplicate".into(),
            devices: 0,
        })
        .into_response(),
        Err(refusal) => refused(refusal),
    }
}

/// The probe listener: up, ready (not while draining), and the catalogue.
pub fn probes_router(relay: Arc<Relay>, catalog: &adam_service::catalog::Catalog) -> Router {
    Router::new()
        .route("/healthz", get(|| async { StatusCode::OK }))
        .route(
            "/readyz",
            get(|State(relay): State<Arc<Relay>>| async move {
                if relay.is_draining() {
                    StatusCode::SERVICE_UNAVAILABLE
                } else {
                    StatusCode::OK
                }
            }),
        )
        .with_state(relay)
        .merge(catalog.router())
}
