//! The relay's rules, shared by the three ways in: a device's send over HTTP, a device's send over its WebSocket, and a
//! service's notification on the internal listener (ADR-0073).

use std::sync::Arc;

use adam_beacon_wire::{
    Message, Outgoing, Refusal, SendStatus, Sender, Target, valid_name, valid_topic,
};
use axum::http::HeaderMap;
use tokio::sync::watch;

use crate::config::Limits;
use crate::hub::Hub;
use crate::metrics::Metrics;
use crate::ports::{Clock, Origin, Publish, Published, Push, Store};

/// The device the edge vouched for (ADR-0068: `x-edge-verified`, `x-edge-sub`, `x-edge-device`, `x-edge-kind`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Who {
    /// The person, whose account the device belongs to.
    pub account: String,
    /// The device.
    pub device: String,
    /// Its kind: `phone`, `desktop` or `web`.
    pub kind: String,
}

impl Who {
    /// The identity the edge stamped, or `None`. The relay trusts these headers on its device listener only, which a
    /// NetworkPolicy opens to the edge's pods alone (ADR-0026), as the model gateway does (ADR-0058). The edge removes every
    /// `x-edge-*` a client sends and stamps them only on a request whose signature passed.
    #[must_use]
    pub fn from_headers(headers: &HeaderMap) -> Option<Self> {
        let read = |name: &str| {
            headers
                .get(name)
                .and_then(|v| v.to_str().ok())
                .filter(|v| valid_name(v))
                .map(str::to_owned)
        };
        if headers.get("x-edge-verified").and_then(|v| v.to_str().ok()) != Some("1") {
            return None;
        }
        Some(Self {
            account: read("x-edge-sub")?,
            device: read("x-edge-device")?,
            kind: read("x-edge-kind")?,
        })
    }
}

/// The relay: its ports and its limits.
pub struct Relay {
    /// The inboxes.
    pub store: Arc<dyn Store>,
    /// Wake-ups.
    pub hub: Arc<Hub>,
    /// A device that is not connected.
    pub push: Arc<dyn Push>,
    /// The time.
    pub clock: Arc<dyn Clock>,
    /// The limits.
    pub limits: Limits,
    /// The instruments.
    pub metrics: Metrics,
    draining: watch::Sender<bool>,
}

impl Relay {
    /// A relay over these ports.
    #[must_use]
    pub fn new(
        store: Arc<dyn Store>,
        hub: Arc<Hub>,
        push: Arc<dyn Push>,
        clock: Arc<dyn Clock>,
        limits: Limits,
    ) -> Arc<Self> {
        Arc::new(Self {
            store,
            hub,
            push,
            clock,
            limits,
            metrics: Metrics::new(),
            draining: watch::channel(false).0,
        })
    }

    /// Start draining: readiness fails, and every open connection closes (1001).
    pub fn drain(&self) {
        self.draining.send_replace(true);
    }

    /// Whether the relay is draining.
    #[must_use]
    pub fn is_draining(&self) -> bool {
        *self.draining.borrow()
    }

    /// What an open connection watches to learn of a drain.
    #[must_use]
    pub fn drain_signal(&self) -> watch::Receiver<bool> {
        self.draining.subscribe()
    }

    /// Carry `out` to `account`'s devices, from `from`. The relay writes the sender and the times, never the frame.
    ///
    /// # Errors
    /// The [`Refusal`] a client is told.
    pub async fn send(
        &self,
        account: &str,
        from: Sender,
        out: &Outgoing,
    ) -> Result<SendStatus, Refusal> {
        let (origin_label, origin) = match &from {
            Sender::Device { device, .. } => ("device", Origin::Device(device.as_str())),
            Sender::Service { name } => ("service", Origin::Service(name.as_str())),
        };
        let refuse = |r: Refusal| {
            self.metrics.message(origin_label, r.as_str());
            Err(r)
        };
        if !valid_topic(&out.topic) {
            return refuse(Refusal::BadTopic);
        }
        if out.payload.len() > self.limits.max_payload {
            return refuse(Refusal::TooLarge);
        }
        if out.ttl_secs == 0 {
            return refuse(Refusal::BadTtl);
        }
        if let Target::Device(d) = &out.to
            && !valid_name(d)
        {
            return refuse(Refusal::BadTarget);
        }
        let now = self.clock.now_ms();
        let ttl_ms = i64::from(out.ttl_secs.min(self.limits.max_ttl_secs)) * 1000;
        let message = Message {
            id: out.id,
            from: from.clone(),
            to: out.to.clone(),
            topic: out.topic.clone(),
            created_ms: now,
            expires_ms: now.saturating_add(ttl_ms),
            payload: out.payload.clone(),
        };
        let bytes = message.encode();
        let published = self
            .store
            .publish(&Publish {
                account,
                origin,
                to: &out.to,
                id: &out.id,
                message: &bytes,
                expires_ms: message.expires_ms,
                now_ms: now,
            })
            .await;
        match published {
            Err(_) => {
                self.metrics.store_failure("publish");
                refuse(Refusal::Unavailable)
            }
            Ok(Published::Duplicate) => {
                self.metrics.message(origin_label, "duplicate");
                Ok(SendStatus::Duplicate)
            }
            Ok(Published::UnknownDevice) => refuse(Refusal::UnknownDevice),
            Ok(Published::TooManyDevices) => refuse(Refusal::TooManyDevices),
            Ok(Published::RateLimited) => refuse(Refusal::RateLimited),
            Ok(Published::Accepted { devices, offline }) => {
                self.metrics.message(origin_label, "accepted");
                self.hub.wake(account, &devices).await;
                for device in &offline {
                    // the message is in the inbox either way: a failed push only delays it until the device connects
                    if self.push.wake(account, device, &out.topic).await.is_err() {
                        tracing::warn!(reason = "push", "push not sent");
                    }
                }
                Ok(SendStatus::Accepted {
                    devices: u32::try_from(devices.len()).unwrap_or(u32::MAX),
                })
            }
        }
    }
}
