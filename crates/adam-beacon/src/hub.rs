//! Wake-ups and takeovers: how a connection learns, without polling Redis in a loop, that its inbox has something new, and
//! that a newer connection of its device took over (ADR-0073 decisions 5 and 6).
//!
//! A wake-up is a **hint, never the truth**: the store decides what a device receives. A connection reads its inbox when it
//! is woken and, whatever happens, at least every `limits.pollMs`, so a lost wake-up costs latency, never a message.
//!
//! In one process the [`Hub`] holds a [`Slot`] per open connection. Between replicas, a send publishes one Redis pub/sub
//! message on `<prefix>wake` naming the account and every device it wrote to, off the send's path; a new connection
//! publishes a takeover naming its device and itself. Each replica's [`listen`] task applies both to its own connections. A
//! Redis cluster carries classic pub/sub to every node, so the listener may subscribe on any node.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use futures_util::StreamExt as _;
use tokio::sync::{Mutex, Notify};

use crate::redis_store::RedisStore;

/// The separator between the fields of a pub/sub message: a byte no id may hold (`adam_beacon_wire::valid_name`).
const SEP: char = '\u{1f}';

/// One open connection, as the hub sees it.
pub struct Slot {
    connection: String,
    notify: Notify,
    replaced: AtomicBool,
}

impl Slot {
    /// Wait for a wake-up or a takeover. One that came while the connection was busy is kept for this wait.
    pub async fn notified(&self) {
        self.notify.notified().await;
    }

    /// Whether a newer connection of the same device took over.
    #[must_use]
    pub fn replaced(&self) -> bool {
        self.replaced.load(Ordering::SeqCst)
    }
}

/// What the hub holds for each device: the account and the device, then a handle per open connection.
type Waiters = HashMap<(String, String), Vec<Weak<Slot>>>;

/// The open connections of this process, by account and device.
#[derive(Default)]
pub struct Hub {
    waiters: Mutex<Waiters>,
    bus: Option<(RedisStore, String)>,
}

impl Hub {
    /// A hub that reaches this process's connections only.
    #[must_use]
    pub fn local() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// A hub that also publishes each wake-up and takeover on `channel` of `store`, for the other replicas.
    #[must_use]
    pub fn with_bus(store: RedisStore, channel: String) -> Arc<Self> {
        Arc::new(Self {
            waiters: Mutex::new(HashMap::new()),
            bus: Some((store, channel)),
        })
    }

    /// Connection `connection` of `device` opened: what wakes it. It stops being reached when the slot is dropped.
    pub async fn register(&self, account: &str, device: &str, connection: &str) -> Arc<Slot> {
        let slot = Arc::new(Slot {
            connection: connection.to_owned(),
            notify: Notify::new(),
            replaced: AtomicBool::new(false),
        });
        let mut waiters = self.waiters.lock().await;
        let list = waiters
            .entry((account.to_owned(), device.to_owned()))
            .or_default();
        list.retain(|w| w.strong_count() > 0);
        list.push(Arc::downgrade(&slot));
        slot
    }

    async fn each(&self, account: &str, device: &str, f: impl Fn(&Slot)) {
        let mut waiters = self.waiters.lock().await;
        let key = (account.to_owned(), device.to_owned());
        let Some(list) = waiters.get_mut(&key) else {
            return;
        };
        list.retain(|w| match w.upgrade() {
            Some(slot) => {
                f(&slot);
                true
            }
            None => false,
        });
        if list.is_empty() {
            waiters.remove(&key);
        }
    }

    /// Wake this process's connections of `device`.
    pub async fn wake_local(&self, account: &str, device: &str) {
        self.each(account, device, |slot| slot.notify.notify_one())
            .await;
    }

    /// Mark this process's connections of `device` other than `connection` replaced, and wake them so they close.
    pub async fn takeover_local(&self, account: &str, device: &str, connection: &str) {
        self.each(account, device, |slot| {
            if slot.connection != connection {
                slot.replaced.store(true, Ordering::SeqCst);
                slot.notify.notify_one();
            }
        })
        .await;
    }

    fn publish(&self, payload: String) {
        if let Some((store, channel)) = &self.bus {
            let (store, channel) = (store.clone(), channel.clone());
            // off the caller's path: a lost message costs one poll interval of latency, or a takeover the next one makes
            tokio::spawn(async move {
                if store.publish_wake(&channel, &payload).await.is_err() {
                    tracing::warn!(reason = "wake_publish", "wake-up not published");
                }
            });
        }
    }

    /// Wake every connection of `devices`, here at once and on the other replicas through one pub/sub message.
    pub async fn wake(&self, account: &str, devices: &[String]) {
        for device in devices {
            self.wake_local(account, device).await;
        }
        if !devices.is_empty() {
            let mut payload = format!("W{SEP}{account}");
            for device in devices {
                payload.push(SEP);
                payload.push_str(device);
            }
            self.publish(payload);
        }
    }

    /// Connection `connection` of `device` is the device's connection now: every other one closes, here and elsewhere.
    pub async fn takeover(&self, account: &str, device: &str, connection: &str) {
        self.takeover_local(account, device, connection).await;
        self.publish(format!("T{SEP}{account}{SEP}{device}{SEP}{connection}"));
    }

    /// How many devices have an open connection in this process.
    pub async fn current(&self) -> usize {
        self.waiters.lock().await.len()
    }

    /// Apply one message of the bus.
    async fn apply(&self, payload: &str) {
        let mut fields = payload.split(SEP);
        match (fields.next(), fields.next()) {
            (Some("W"), Some(account)) => {
                for device in fields {
                    self.wake_local(account, device).await;
                }
            }
            (Some("T"), Some(account)) => {
                if let (Some(device), Some(connection)) = (fields.next(), fields.next()) {
                    self.takeover_local(account, device, connection).await;
                }
            }
            _ => {}
        }
    }
}

/// Subscribe to `channel` at the Redis node `url` and apply each message to `hub`'s connections, until the process ends.
/// A lost subscription is made again after a second.
pub async fn listen(url: String, ca_pem: Option<Vec<u8>>, channel: String, hub: Arc<Hub>) {
    loop {
        let client = match &ca_pem {
            None => redis::Client::open(url.as_str()),
            Some(ca) => redis::Client::build_with_tls(
                url.as_str(),
                redis::TlsCertificates {
                    client_tls: None,
                    root_cert: Some(ca.clone()),
                },
            ),
        };
        let subscribed = async {
            let mut pubsub = client.ok()?.get_async_pubsub().await.ok()?;
            pubsub.subscribe(&channel).await.ok()?;
            Some(pubsub)
        }
        .await;
        if let Some(mut pubsub) = subscribed {
            let mut messages = pubsub.on_message();
            while let Some(message) = messages.next().await {
                if let Ok(payload) = message.get_payload::<String>() {
                    hub.apply(&payload).await;
                }
            }
        }
        tracing::warn!(
            reason = "wake_subscription",
            "wake-up subscription lost; subscribing again"
        );
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}
