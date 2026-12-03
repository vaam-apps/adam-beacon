//! The relay's ports (ADR-0073; the repository's rule, ADR-0009 of the system: every boundary is a trait with a testkit).
//!
//! | Port | Adapter | Fake |
//! |---|---|---|
//! | [`Store`]: the inboxes, the device registry, presence, once-only publish | [`crate::redis_store::RedisStore`] (Redis Streams) | [`crate::testkit::MemoryStore`], held to [`crate::testkit::conformance`] |
//! | [`Clock`] | [`SystemClock`] | [`crate::testkit::FixedClock`] |
//! | [`Push`]: wake a device that is not connected (APNs, FCM, Web Push) | none yet: [`NoPush`] | [`crate::testkit::RecordingPush`] |
//!
//! The wake-up between replicas is [`crate::hub`]: a hint, never the truth. The store decides what a device receives.

use std::time::{SystemTime, UNIX_EPOCH};

use adam_beacon_wire::{DeliveryId, MessageId, Target};
use async_trait::async_trait;

/// The store did not answer, or answered what it should not. Carries nothing of the request.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("the relay's store failed")]
pub struct StoreError;

/// The limits the store keeps itself, from the file's `limits`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StoreLimits {
    /// The most entries an inbox keeps (`XADD MAXLEN =`); older ones are trimmed. One trimmed after it was delivered and
    /// before its acknowledgement is reported as a gap; one trimmed before it was ever delivered is not seen at all.
    pub inbox_max_len: u64,
    /// How long an inbox lives after its last write or attach, seconds: an inbox nobody writes to or reads goes away.
    pub inbox_ttl_secs: u64,
    /// The most devices an account keeps registered, and so the most one message is written for: when another device
    /// attaches, the least recently seen is forgotten.
    pub max_fanout: usize,
    /// How long a message id is remembered, seconds: the window of once-only publish.
    pub dedup_secs: u64,
    /// The most messages a person's devices may send in one window (`0`: no limit).
    pub sends_per_window: u64,
    /// The most messages one service may send in one window, over every account (`0`: no limit). Only an accepted
    /// publish counts.
    pub service_sends_per_window: u64,
    /// The window, seconds.
    pub window_secs: u64,
    /// A device not seen for this long is forgotten, milliseconds: it receives nothing more until it connects again.
    pub forget_device_ms: i64,
}

/// Who a publish is from, for the once-only key and the rate limit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Origin<'a> {
    /// A device of the account. It is not a target of its own account-wide message, and its sends are counted.
    Device(&'a str),
    /// A service. Its sends are not counted.
    Service(&'a str),
}

/// One message to write.
#[derive(Clone, Copy, Debug)]
pub struct Publish<'a> {
    /// The account whose devices receive it (the sender's own, for a device).
    pub account: &'a str,
    /// Who sends it.
    pub origin: Origin<'a>,
    /// Who it is for.
    pub to: &'a Target,
    /// The sender's id for it.
    pub id: &'a MessageId,
    /// The encoded [`adam_beacon_wire::Message`].
    pub message: &'a [u8],
    /// When it expires, milliseconds.
    pub expires_ms: i64,
    /// Now, milliseconds.
    pub now_ms: i64,
}

/// What a publish did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Published {
    /// Written to these devices' inboxes. `offline` are those with no open connection (the push port's work).
    Accepted {
        /// Every device written to.
        devices: Vec<String>,
        /// Those of them that are not connected.
        offline: Vec<String>,
    },
    /// The id was published before, within the window: nothing was written.
    Duplicate,
    /// The target device is not registered (it never connected, or it was forgotten).
    UnknownDevice,
    /// The account has more devices than one message may go to.
    TooManyDevices,
    /// The account's devices sent too much in this window.
    RateLimited,
}

/// One entry of an inbox, as a read gives it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    /// Its id, which the device acknowledges.
    pub delivery: DeliveryId,
    /// The encoded message, or `None` when it was trimmed after it was delivered and before it was acknowledged.
    pub message: Option<Vec<u8>>,
    /// When it expires, milliseconds (0 when trimmed).
    pub expires_ms: i64,
}

/// One device of an account.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Device {
    /// Its id.
    pub device: String,
    /// Its kind.
    pub kind: String,
    /// When it was last seen, milliseconds.
    pub last_seen_ms: i64,
    /// Whether a connection holds a live lease.
    pub online: bool,
}

/// The inboxes. Every method of one account touches that account's keys only, so an adapter can keep them together (a
/// Redis hash tag) and make each call atomic.
#[async_trait]
pub trait Store: Send + Sync {
    /// Write a message, once per sender and id.
    ///
    /// # Errors
    /// [`StoreError`].
    async fn publish(&self, publish: &Publish<'_>) -> Result<Published, StoreError>;

    /// Connection `connection` of `device` is open: register the device (with its kind; the least recently seen device is
    /// forgotten past `max_fanout`), hold that connection's online lease until `lease_until_ms`, make the inbox readable.
    /// Called again to renew the lease.
    ///
    /// # Errors
    /// [`StoreError`].
    async fn attach(
        &self,
        account: &str,
        device: &str,
        connection: &str,
        kind: &str,
        now_ms: i64,
        lease_until_ms: i64,
    ) -> Result<(), StoreError>;

    /// Connection `connection` of `device` closed: its lease ends, and the device is last seen now. Another connection's
    /// lease is left alone, so a device with a newer connection stays online.
    ///
    /// # Errors
    /// [`StoreError`].
    async fn detach(
        &self,
        account: &str,
        device: &str,
        connection: &str,
        now_ms: i64,
    ) -> Result<(), StoreError>;

    /// Entries delivered to `device` and not acknowledged, after `after` (from the start when `None`), at most `count`.
    ///
    /// # Errors
    /// [`StoreError`].
    async fn pending(
        &self,
        account: &str,
        device: &str,
        after: Option<&DeliveryId>,
        count: usize,
    ) -> Result<Vec<Entry>, StoreError>;

    /// Entries never delivered, at most `count`, in order. They become pending.
    ///
    /// # Errors
    /// [`StoreError`].
    async fn next(
        &self,
        account: &str,
        device: &str,
        count: usize,
    ) -> Result<Vec<Entry>, StoreError>;

    /// Entries delivered and not acknowledged for at least `idle_ms`, handed out again (`XAUTOCLAIM`): what went to a
    /// connection that died before its acknowledgement, or one the device dropped. An entry trimmed meanwhile reads as
    /// `message: None` and leaves the pending list.
    ///
    /// # Errors
    /// [`StoreError`].
    async fn reclaim(
        &self,
        account: &str,
        device: &str,
        idle_ms: u64,
        count: usize,
    ) -> Result<Vec<Entry>, StoreError>;

    /// Forget these entries of `device`'s inbox. Returns how many were pending. An unknown id is ignored.
    ///
    /// # Errors
    /// [`StoreError`].
    async fn ack(&self, account: &str, device: &str, ids: &[DeliveryId])
    -> Result<u64, StoreError>;

    /// Drop the entries of `device`'s inbox older than `min_ms` (by their delivery id's time). One that was pending is
    /// then read back as trimmed.
    ///
    /// # Errors
    /// [`StoreError`].
    async fn trim(&self, account: &str, device: &str, min_ms: i64) -> Result<(), StoreError>;

    /// The account's registered devices, at `now_ms`.
    ///
    /// # Errors
    /// [`StoreError`].
    async fn devices(&self, account: &str, now_ms: i64) -> Result<Vec<Device>, StoreError>;
}

/// The time, milliseconds since the epoch.
pub trait Clock: Send + Sync {
    /// Now.
    fn now_ms(&self) -> i64;
}

/// The system clock.
#[derive(Clone, Copy, Debug, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_ms(&self) -> i64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
    }
}

/// A push could not be sent. Carries nothing of the request.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("the push was not sent")]
pub struct PushError;

/// Wake a device that has no open connection, through its platform's push service, so it connects and reads its inbox. The
/// push says only that there is something to read: never the payload, never the topic's meaning (ADR-0073 decision 7).
/// No adapter is built: APNs, FCM and Web Push need a device token registry and credentials, a later slice.
#[async_trait]
pub trait Push: Send + Sync {
    /// `device` of `account` has a new message on `topic`.
    ///
    /// # Errors
    /// [`PushError`]: the message stays in the inbox either way.
    async fn wake(&self, account: &str, device: &str, topic: &str) -> Result<(), PushError>;
}

/// The push port with no platform behind it: nothing is sent.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoPush;

#[async_trait]
impl Push for NoPush {
    async fn wake(&self, _account: &str, _device: &str, _topic: &str) -> Result<(), PushError> {
        Ok(())
    }
}
