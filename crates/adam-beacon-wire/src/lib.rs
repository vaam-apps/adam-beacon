//! The wire of another-relay (ADR-0073): what a device and the relay say to each other, and what a message is.
//!
//! Every frame is one CBOR item, an array whose first element names it. On the WebSocket, each binary message is one frame
//! (inside the edge's signed message going up, as it is coming down). Over HTTP, a request body and an answer are one frame of
//! type [`MEDIA_TYPE`]. The relay never reads a message's payload: it is opaque bytes, so an app can encrypt it end to end.
//!
//! | Frame | Direction | Shape |
//! |---|---|---|
//! | [`ClientFrame::Send`] | up | `[1, id, to, topic, ttl_secs, payload]`; `to` is a device id, or `null` for every device of the account |
//! | [`ClientFrame::Ack`] | up | `[2, [delivery id, ...]]` |
//! | [`ClientFrame::Presence`] | up | `[3]` |
//! | [`ServerFrame::Ready`] | down | `[0, device]`: the connection is subscribed; what was not acknowledged follows |
//! | [`ServerFrame::Deliver`] | down | `[1, delivery id, message]`; a message is `[id, from, to, topic, created_ms, expires_ms, payload]`, `from` is `[0, device, kind]` or `[1, service]` |
//! | [`ServerFrame::Sent`] | down | `[2, id, 0 accepted or 1 duplicate, devices]` |
//! | [`ServerFrame::Refused`] | down | `[3, id or null, reason]` |
//! | [`ServerFrame::Presence`] | down | `[4, [[device, kind, online, last_seen_ms], ...]]` |
//! | [`ServerFrame::Gap`] | down | `[5, lost]`: messages that were trimmed before this device acknowledged them |
//! | [`ServerFrame::Replaced`] | down | `[6]`: a newer connection of the same device took over; this one closes and must not reconnect by itself |
//!
//! Decoding is strict: a missing or extra element, a value of the wrong type or a field over its limit is [`WireError`],
//! never a guess. A server frame with a tag this version does not know is [`WireError::Unknown`], which a client skips, so
//! the relay can add a frame without breaking older clients. A client frame with an unknown tag is `Malformed`.

use ciborium::Value;

/// The media type of one frame over HTTP.
pub const MEDIA_TYPE: &str = "application/vnd.another.relay+cbor";
/// A message id's length: 16 bytes the sender chooses (a random one, or a hash of what it means). It makes a publish once-only.
pub const ID_LEN: usize = 16;
/// The longest topic, in bytes.
pub const MAX_TOPIC: usize = 64;
/// The longest device id, service name or device kind, in bytes.
pub const MAX_NAME: usize = 128;
/// The longest delivery id (a Redis stream id, `<ms>-<seq>`), in bytes.
pub const MAX_DELIVERY_ID: usize = 41;
/// The most delivery ids one acknowledgement carries.
pub const MAX_ACKS: usize = 256;
/// The most devices one presence answer lists.
pub const MAX_DEVICES: usize = 256;

/// A message id.
pub type MessageId = [u8; ID_LEN];

/// Why a frame was not read. Carries nothing of the frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum WireError {
    /// Not one CBOR item, or not the shape of a frame.
    #[error("the frame is malformed")]
    Malformed,
    /// A field is over its limit.
    #[error("a field of the frame is too large")]
    TooLarge,
    /// A well-formed frame of a kind this version does not know (a server frame from a newer relay).
    #[error("the frame is of an unknown kind")]
    Unknown,
}

/// Who a message is for, inside the sender's own account.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Target {
    /// One device, by the id the edge stamps (`x-edge-device`).
    Device(String),
    /// Every device of the account the relay knows, except the sending device.
    Account,
}

/// Who sent a message: the relay writes it, from the edge's identity or the service's token, never from the frame.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Sender {
    /// A device of the same account.
    Device {
        /// The device id.
        device: String,
        /// `phone`, `desktop` or `web` (the certificate's kind).
        kind: String,
    },
    /// A service of the backend, by its client id (`svc:notifier`).
    Service {
        /// The client id.
        name: String,
    },
}

/// A message as the relay stores and delivers it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Message {
    /// The sender's id for it.
    pub id: MessageId,
    /// Who sent it.
    pub from: Sender,
    /// Who it was for.
    pub to: Target,
    /// What it is about, for the app to route it: `[a-z0-9._-]`, at most [`MAX_TOPIC`] bytes.
    pub topic: String,
    /// When the relay accepted it, milliseconds since the epoch.
    pub created_ms: i64,
    /// After this the relay drops it undelivered, milliseconds since the epoch.
    pub expires_ms: i64,
    /// The bytes, opaque to the relay.
    pub payload: Vec<u8>,
}

/// A message a device or a service asks the relay to carry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Outgoing {
    /// The sender's id for it: the same id twice is one message.
    pub id: MessageId,
    /// Who it is for.
    pub to: Target,
    /// What it is about.
    pub topic: String,
    /// How long it may wait for a device that is offline, seconds. The relay caps it.
    pub ttl_secs: u32,
    /// The bytes, opaque to the relay.
    pub payload: Vec<u8>,
}

/// The relay's id of one delivery to one device, which the device acknowledges. Opaque to a client.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct DeliveryId(pub String);

/// What a device sends.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ClientFrame {
    /// Carry a message.
    Send(Outgoing),
    /// These deliveries were handled: the relay forgets them.
    Ack(Vec<DeliveryId>),
    /// Which devices of the account are online.
    Presence,
}

/// The outcome of a send.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SendStatus {
    /// Stored for this many devices.
    Accepted {
        /// How many inboxes it was written to.
        devices: u32,
    },
    /// The same id was accepted before; nothing was written again.
    Duplicate,
}

/// Why the relay refused a send or a frame. A closed set: a client decides on it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// The frame could not be read.
    Malformed,
    /// The payload or a field is over the relay's limit.
    TooLarge,
    /// The topic is empty, too long, or has a character outside `[a-z0-9._-]`.
    BadTopic,
    /// The target is not a device id the relay accepts.
    BadTarget,
    /// The target device never connected, or was forgotten.
    UnknownDevice,
    /// The account has more devices than one message may go to.
    TooManyDevices,
    /// The ttl is 0.
    BadTtl,
    /// Too many messages from this account in the current window.
    RateLimited,
    /// The store did not answer: try again later.
    Unavailable,
}

impl Refusal {
    /// The word on the wire and in logs.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Malformed => "malformed",
            Self::TooLarge => "too_large",
            Self::BadTopic => "bad_topic",
            Self::BadTarget => "bad_target",
            Self::UnknownDevice => "unknown_device",
            Self::TooManyDevices => "too_many_devices",
            Self::BadTtl => "bad_ttl",
            Self::RateLimited => "rate_limited",
            Self::Unavailable => "unavailable",
        }
    }

    fn parse(s: &str) -> Option<Self> {
        Some(match s {
            "malformed" => Self::Malformed,
            "too_large" => Self::TooLarge,
            "bad_topic" => Self::BadTopic,
            "bad_target" => Self::BadTarget,
            "unknown_device" => Self::UnknownDevice,
            "too_many_devices" => Self::TooManyDevices,
            "bad_ttl" => Self::BadTtl,
            "rate_limited" => Self::RateLimited,
            "unavailable" => Self::Unavailable,
            _ => return None,
        })
    }
}

/// One device of the account, as presence reports it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeviceState {
    /// The device id.
    pub device: String,
    /// Its kind.
    pub kind: String,
    /// Whether a connection of it is open now.
    pub online: bool,
    /// When the relay last heard from it, milliseconds since the epoch.
    pub last_seen_ms: i64,
}

/// What the relay sends.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ServerFrame {
    /// The connection is subscribed for this device. Undelivered and unacknowledged messages follow.
    Ready {
        /// The device the edge vouched for.
        device: String,
    },
    /// A message for this device.
    Deliver {
        /// What to acknowledge.
        delivery: DeliveryId,
        /// The message.
        message: Message,
    },
    /// The outcome of a send.
    Sent {
        /// The message id.
        id: MessageId,
        /// Stored, or already stored.
        status: SendStatus,
    },
    /// A send or a frame was refused.
    Refused {
        /// The message id, when the frame was a send that could be read.
        id: Option<MessageId>,
        /// Why.
        reason: Refusal,
    },
    /// The account's devices.
    Presence(Vec<DeviceState>),
    /// This many messages for this device were trimmed (by age or by count) before it acknowledged them.
    Gap {
        /// How many.
        lost: u64,
    },
    /// A newer connection of the same device took over: the relay keeps one connection per device, and this one closes. A
    /// client stops here instead of reconnecting, or two copies of a device would take the connection from each other.
    Replaced,
}

/// Whether `topic` is one: 1 to [`MAX_TOPIC`] bytes of `[a-z0-9._-]`.
#[must_use]
pub fn valid_topic(topic: &str) -> bool {
    !topic.is_empty()
        && topic.len() <= MAX_TOPIC
        && topic.bytes().all(|b| {
            b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'_' | b'-')
        })
}

/// Whether `name` may be a device id, a kind or a service name: 1 to [`MAX_NAME`] bytes of `A-Z a-z 0-9 _ . : @ -`, and
/// not `-` (the identities the edge stamps and the identity provider mints).
#[must_use]
pub fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name != "-"
        && name.len() <= MAX_NAME
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b':' | b'@' | b'-'))
}

/// Whether `id` is a delivery id the relay hands out: `<digits>-<digits>`.
#[must_use]
pub fn valid_delivery_id(id: &str) -> bool {
    let Some((ms, seq)) = id.split_once('-') else {
        return false;
    };
    id.len() <= MAX_DELIVERY_ID
        && !ms.is_empty()
        && !seq.is_empty()
        && ms.bytes().all(|b| b.is_ascii_digit())
        && seq.bytes().all(|b| b.is_ascii_digit())
}

fn int(v: i64) -> Value {
    Value::Integer(v.into())
}

fn uint(v: u64) -> Value {
    Value::Integer(v.into())
}

fn text(s: &str) -> Value {
    Value::Text(s.to_owned())
}

fn bytes(b: &[u8]) -> Value {
    Value::Bytes(b.to_vec())
}

fn to_bytes(v: &Value) -> Vec<u8> {
    let mut out = Vec::new();
    // writing into a Vec cannot fail
    let _ = ciborium::into_writer(v, &mut out);
    out
}

fn read(input: &[u8]) -> Result<Vec<Value>, WireError> {
    let mut reader = input;
    let value: Value = ciborium::from_reader(&mut reader).map_err(|_| WireError::Malformed)?;
    if !reader.is_empty() {
        return Err(WireError::Malformed);
    }
    match value {
        Value::Array(items) if !items.is_empty() => Ok(items),
        _ => Err(WireError::Malformed),
    }
}

fn as_i64(v: &Value) -> Result<i64, WireError> {
    match v {
        Value::Integer(i) => i64::try_from(*i).map_err(|_| WireError::Malformed),
        _ => Err(WireError::Malformed),
    }
}

fn as_u64(v: &Value) -> Result<u64, WireError> {
    match v {
        Value::Integer(i) => u64::try_from(*i).map_err(|_| WireError::Malformed),
        _ => Err(WireError::Malformed),
    }
}

fn as_name(v: &Value) -> Result<String, WireError> {
    match v {
        Value::Text(s) if s.len() > MAX_NAME => Err(WireError::TooLarge),
        Value::Text(s) if valid_name(s) => Ok(s.clone()),
        _ => Err(WireError::Malformed),
    }
}

fn as_topic(v: &Value) -> Result<String, WireError> {
    match v {
        Value::Text(s) if s.len() > MAX_TOPIC => Err(WireError::TooLarge),
        // the topic's characters are the relay's rule (a refusal it names), not the wire's
        Value::Text(s) => Ok(s.clone()),
        _ => Err(WireError::Malformed),
    }
}

fn as_id(v: &Value) -> Result<MessageId, WireError> {
    match v {
        Value::Bytes(b) => b.as_slice().try_into().map_err(|_| WireError::Malformed),
        _ => Err(WireError::Malformed),
    }
}

fn as_payload(v: &Value, max: usize) -> Result<Vec<u8>, WireError> {
    match v {
        Value::Bytes(b) if b.len() > max => Err(WireError::TooLarge),
        Value::Bytes(b) => Ok(b.clone()),
        _ => Err(WireError::Malformed),
    }
}

fn target_value(t: &Target) -> Value {
    match t {
        Target::Device(d) => text(d),
        Target::Account => Value::Null,
    }
}

fn as_target(v: &Value) -> Result<Target, WireError> {
    match v {
        Value::Null => Ok(Target::Account),
        other => as_name(other).map(Target::Device),
    }
}

fn as_delivery(v: &Value) -> Result<DeliveryId, WireError> {
    match v {
        Value::Text(s) if valid_delivery_id(s) => Ok(DeliveryId(s.clone())),
        _ => Err(WireError::Malformed),
    }
}

fn tag(items: &[Value]) -> Result<i64, WireError> {
    as_i64(&items[0])
}

impl ClientFrame {
    /// The frame's bytes.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let v = match self {
            Self::Send(o) => Value::Array(vec![
                int(1),
                bytes(&o.id),
                target_value(&o.to),
                text(&o.topic),
                uint(u64::from(o.ttl_secs)),
                bytes(&o.payload),
            ]),
            Self::Ack(ids) => Value::Array(vec![
                int(2),
                Value::Array(ids.iter().map(|d| text(&d.0)).collect()),
            ]),
            Self::Presence => Value::Array(vec![int(3)]),
        };
        to_bytes(&v)
    }

    /// Read a frame whose payload may hold at most `max_payload` bytes.
    ///
    /// # Errors
    /// [`WireError`].
    pub fn decode(input: &[u8], max_payload: usize) -> Result<Self, WireError> {
        let items = read(input)?;
        match (tag(&items)?, items.as_slice()) {
            (1, [_, id, to, topic, ttl, payload]) => Ok(Self::Send(Outgoing {
                id: as_id(id)?,
                to: as_target(to)?,
                topic: as_topic(topic)?,
                ttl_secs: u32::try_from(as_u64(ttl)?).map_err(|_| WireError::Malformed)?,
                payload: as_payload(payload, max_payload)?,
            })),
            (2, [_, Value::Array(ids)]) => {
                if ids.len() > MAX_ACKS {
                    return Err(WireError::TooLarge);
                }
                ids.iter()
                    .map(as_delivery)
                    .collect::<Result<_, _>>()
                    .map(Self::Ack)
            }
            (3, [_]) => Ok(Self::Presence),
            _ => Err(WireError::Malformed),
        }
    }
}

impl Message {
    fn value(&self) -> Value {
        let from = match &self.from {
            Sender::Device { device, kind } => Value::Array(vec![int(0), text(device), text(kind)]),
            Sender::Service { name } => Value::Array(vec![int(1), text(name)]),
        };
        Value::Array(vec![
            bytes(&self.id),
            from,
            target_value(&self.to),
            text(&self.topic),
            int(self.created_ms),
            int(self.expires_ms),
            bytes(&self.payload),
        ])
    }

    fn from_value(v: &Value, max_payload: usize) -> Result<Self, WireError> {
        let Value::Array(items) = v else {
            return Err(WireError::Malformed);
        };
        let [id, from, to, topic, created, expires, payload] = items.as_slice() else {
            return Err(WireError::Malformed);
        };
        let from = match from {
            Value::Array(f) => match f.as_slice() {
                [k, device, kind] if as_i64(k)? == 0 => Sender::Device {
                    device: as_name(device)?,
                    kind: as_name(kind)?,
                },
                [k, name] if as_i64(k)? == 1 => Sender::Service {
                    name: as_name(name)?,
                },
                _ => return Err(WireError::Malformed),
            },
            _ => return Err(WireError::Malformed),
        };
        Ok(Self {
            id: as_id(id)?,
            from,
            to: as_target(to)?,
            topic: as_topic(topic)?,
            created_ms: as_i64(created)?,
            expires_ms: as_i64(expires)?,
            payload: as_payload(payload, max_payload)?,
        })
    }

    /// The message's bytes, as the relay stores them.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        to_bytes(&self.value())
    }

    /// Read a stored message whose payload may hold at most `max_payload` bytes.
    ///
    /// # Errors
    /// [`WireError`].
    pub fn decode(input: &[u8], max_payload: usize) -> Result<Self, WireError> {
        let mut reader = input;
        let value: Value = ciborium::from_reader(&mut reader).map_err(|_| WireError::Malformed)?;
        if !reader.is_empty() {
            return Err(WireError::Malformed);
        }
        Self::from_value(&value, max_payload)
    }
}

impl ServerFrame {
    /// The frame's bytes.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let v = match self {
            Self::Ready { device } => Value::Array(vec![int(0), text(device)]),
            Self::Deliver { delivery, message } => {
                Value::Array(vec![int(1), text(&delivery.0), message.value()])
            }
            Self::Sent { id, status } => {
                let (code, devices) = match status {
                    SendStatus::Accepted { devices } => (0, *devices),
                    SendStatus::Duplicate => (1, 0),
                };
                Value::Array(vec![int(2), bytes(id), int(code), uint(u64::from(devices))])
            }
            Self::Refused { id, reason } => Value::Array(vec![
                int(3),
                id.map_or(Value::Null, |i| bytes(&i)),
                text(reason.as_str()),
            ]),
            Self::Presence(devices) => Value::Array(vec![
                int(4),
                Value::Array(
                    devices
                        .iter()
                        .map(|d| {
                            Value::Array(vec![
                                text(&d.device),
                                text(&d.kind),
                                Value::Bool(d.online),
                                int(d.last_seen_ms),
                            ])
                        })
                        .collect(),
                ),
            ]),
            Self::Gap { lost } => Value::Array(vec![int(5), uint(*lost)]),
            Self::Replaced => Value::Array(vec![int(6)]),
        };
        to_bytes(&v)
    }

    /// Read a frame whose message payload may hold at most `max_payload` bytes.
    ///
    /// # Errors
    /// [`WireError`].
    pub fn decode(input: &[u8], max_payload: usize) -> Result<Self, WireError> {
        let items = read(input)?;
        match (tag(&items)?, items.as_slice()) {
            (0, [_, device]) => Ok(Self::Ready {
                device: as_name(device)?,
            }),
            (1, [_, delivery, message]) => Ok(Self::Deliver {
                delivery: as_delivery(delivery)?,
                message: Message::from_value(message, max_payload)?,
            }),
            (2, [_, id, code, devices]) => {
                let devices = u32::try_from(as_u64(devices)?).map_err(|_| WireError::Malformed)?;
                let status = match as_i64(code)? {
                    0 => SendStatus::Accepted { devices },
                    1 => SendStatus::Duplicate,
                    _ => return Err(WireError::Malformed),
                };
                Ok(Self::Sent {
                    id: as_id(id)?,
                    status,
                })
            }
            (3, [_, id, Value::Text(reason)]) => Ok(Self::Refused {
                id: match id {
                    Value::Null => None,
                    other => Some(as_id(other)?),
                },
                reason: Refusal::parse(reason).ok_or(WireError::Malformed)?,
            }),
            (4, [_, Value::Array(list)]) => {
                if list.len() > MAX_DEVICES {
                    return Err(WireError::TooLarge);
                }
                list.iter()
                    .map(|d| match d {
                        Value::Array(f) => match f.as_slice() {
                            [device, kind, Value::Bool(online), seen] => Ok(DeviceState {
                                device: as_name(device)?,
                                kind: as_name(kind)?,
                                online: *online,
                                last_seen_ms: as_i64(seen)?,
                            }),
                            _ => Err(WireError::Malformed),
                        },
                        _ => Err(WireError::Malformed),
                    })
                    .collect::<Result<_, _>>()
                    .map(Self::Presence)
            }
            (5, [_, lost]) => Ok(Self::Gap {
                lost: as_u64(lost)?,
            }),
            (6, [_]) => Ok(Self::Replaced),
            (tag, _) if tag > 6 => Err(WireError::Unknown),
            _ => Err(WireError::Malformed),
        }
    }
}
