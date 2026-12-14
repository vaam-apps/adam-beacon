//! One device's WebSocket (ADR-0073 decisions 3 and 5). The edge ended the client's WebSocket, checked the ticket and every
//! message, and opened this one to the relay with the device's identity on the handshake (`upstreamMode: websocket`,
//! ADR-0068). Each binary frame up is the payload of one message the edge verified; each frame down goes to the device as is.
//!
//! 1. **Attach:** the device is registered (with its kind), this connection holds an online lease of 2.5 presence intervals,
//!    the inbox is readable. **One connection per device:** this one takes over, and any older connection of the device, on
//!    any replica, gets `Replaced` and closes (1000, `replaced`). The inbox's consumer is the device, so the new connection
//!    gets what the old one was handed and had not acknowledged. `Ready`.
//! 2. **Resume:** entries older than `limits.maxAgeSecs` are trimmed, then everything delivered before and not acknowledged is
//!    sent again, oldest first. At least once: a device drops a repeat by the message id.
//! 3. **Live:** new entries are read when the hub wakes the connection, and every `limits.pollMs` whatever happens. An expired
//!    entry is dropped and acknowledged; a trimmed one is counted and reported as one `Gap`. On each presence tick, entries
//!    left unacknowledged for [`RECLAIM_AFTER_MS`] are handed out again.
//! 4. **Frames up:** a send, an acknowledgement, a presence question. A frame that cannot be read is refused, and the
//!    connection goes on: the edge already closed it for anything that is not a verified message.
//! 5. **End:** the device's close, the edge's, a takeover (`Replaced`, then 1000), a drain (1001), a write that does not
//!    finish within [`WRITE_WITHIN`] (a device that stopped reading), or a store that cannot attach (1011). This connection's
//!    lease ends and the device is last seen now; a newer connection's lease is left alone.

use std::sync::Arc;
use std::time::Duration;

use adam_beacon_wire::{ClientFrame, MAX_DEVICES, Refusal, Sender, ServerFrame, WireError};
use axum::extract::ws::{CloseFrame, Message, WebSocket};
use futures_util::stream::SplitSink;
use futures_util::{SinkExt as _, StreamExt as _};
use tokio::time::{Instant, MissedTickBehavior, interval_at};

use crate::ports::Entry;
use crate::relay::{Relay, Who};

/// Entries read in one call.
const BATCH: usize = 64;

/// An entry delivered and not acknowledged for this long is handed out again on the next presence tick (`XAUTOCLAIM`):
/// what an older connection of the device was handed as it died, or what the device dropped.
pub const RECLAIM_AFTER_MS: u64 = 60_000;

/// How long one frame may take to go out. A device that stopped reading would otherwise hold the session, and its inbox
/// reads, for ever.
pub const WRITE_WITHIN: Duration = Duration::from_secs(10);

type Tx = SplitSink<WebSocket, Message>;

async fn send(tx: &mut Tx, frame: &ServerFrame) -> bool {
    matches!(
        tokio::time::timeout(
            WRITE_WITHIN,
            tx.send(Message::Binary(frame.encode().into()))
        )
        .await,
        Ok(Ok(()))
    )
}

async fn close(tx: &mut Tx, code: u16, reason: &'static str) {
    let _ = tokio::time::timeout(
        WRITE_WITHIN,
        tx.send(Message::Close(Some(CloseFrame {
            code,
            reason: reason.into(),
        }))),
    )
    .await;
}

/// A fresh connection id: 16 random bytes, in hex.
fn connection_id() -> String {
    use aws_lc_rs::rand::SecureRandom as _;
    let mut id = [0u8; 16];
    // the system's randomness never fails in practice; a zero id would only make a takeover close a sibling it should not
    let _ = aws_lc_rs::rand::SystemRandom::new().fill(&mut id);
    hex::encode(id)
}

/// Hand `entries` to the device: expired ones are acknowledged and dropped, trimmed ones counted as one gap. `false` when the
/// connection is gone.
async fn deliver(relay: &Relay, who: &Who, tx: &mut Tx, entries: Vec<Entry>) -> bool {
    let now = relay.clock.now_ms();
    let (mut lost, mut dropped, mut delivered) = (Vec::new(), Vec::new(), 0u64);
    for entry in entries {
        let Some(bytes) = entry.message else {
            lost.push(entry.delivery);
            continue;
        };
        if entry.expires_ms <= now {
            dropped.push(entry.delivery);
            continue;
        }
        let Ok(message) = adam_beacon_wire::Message::decode(&bytes, relay.limits.max_payload)
        else {
            // written by this relay, so never in practice; dropped rather than sent broken
            dropped.push(entry.delivery);
            continue;
        };
        if !send(
            tx,
            &ServerFrame::Deliver {
                delivery: entry.delivery,
                message,
            },
        )
        .await
        {
            return false;
        }
        delivered += 1;
    }
    relay.metrics.deliveries("delivered", delivered);
    relay.metrics.deliveries("expired", dropped.len() as u64);
    relay.metrics.deliveries("lost", lost.len() as u64);
    let gap = lost.len() as u64;
    let forget: Vec<_> = lost.into_iter().chain(dropped).collect();
    if !forget.is_empty()
        && relay
            .store
            .ack(&who.account, &who.device, &forget)
            .await
            .is_err()
    {
        relay.metrics.store_failure("ack");
    }
    if gap > 0 {
        return send(tx, &ServerFrame::Gap { lost: gap }).await;
    }
    true
}

/// Read and hand over every new entry. `false` when the connection is gone.
async fn drain_new(relay: &Relay, who: &Who, tx: &mut Tx) -> bool {
    loop {
        match relay.store.next(&who.account, &who.device, BATCH).await {
            Ok(entries) => {
                let full = entries.len() == BATCH;
                if !deliver(relay, who, tx, entries).await {
                    return false;
                }
                if !full {
                    return true;
                }
            }
            Err(_) => {
                // the connection stays: the next wake-up or poll tries again
                relay.metrics.store_failure("next");
                return true;
            }
        }
    }
}

async fn frame(relay: &Relay, who: &Who, tx: &mut Tx, bytes: &[u8]) -> bool {
    let reply = match ClientFrame::decode(bytes, relay.limits.max_payload) {
        Err(e) => ServerFrame::Refused {
            id: None,
            reason: match e {
                WireError::TooLarge => Refusal::TooLarge,
                WireError::Malformed | WireError::Unknown => Refusal::Malformed,
            },
        },
        Ok(ClientFrame::Send(out)) => {
            let from = Sender::Device {
                device: who.device.clone(),
                kind: who.kind.clone(),
            };
            match relay.send(&who.account, from, &out).await {
                Ok(status) => ServerFrame::Sent { id: out.id, status },
                Err(reason) => ServerFrame::Refused {
                    id: Some(out.id),
                    reason,
                },
            }
        }
        Ok(ClientFrame::Ack(ids)) => match relay.store.ack(&who.account, &who.device, &ids).await {
            Ok(_) => return true,
            Err(_) => {
                relay.metrics.store_failure("ack");
                ServerFrame::Refused {
                    id: None,
                    reason: Refusal::Unavailable,
                }
            }
        },
        Ok(ClientFrame::Presence) => {
            match relay
                .store
                .devices(&who.account, relay.clock.now_ms())
                .await
            {
                Ok(mut devices) => {
                    devices.truncate(MAX_DEVICES);
                    ServerFrame::Presence(
                        devices
                            .into_iter()
                            .map(|d| adam_beacon_wire::DeviceState {
                                device: d.device,
                                kind: d.kind,
                                online: d.online,
                                last_seen_ms: d.last_seen_ms,
                            })
                            .collect(),
                    )
                }
                Err(_) => {
                    relay.metrics.store_failure("devices");
                    ServerFrame::Refused {
                        id: None,
                        reason: Refusal::Unavailable,
                    }
                }
            }
        }
    };
    send(tx, &reply).await
}

fn lease(relay: &Relay) -> i64 {
    let ms = i64::try_from(relay.limits.presence.as_millis()).unwrap_or(i64::MAX / 4);
    relay
        .clock
        .now_ms()
        .saturating_add(ms.saturating_mul(5) / 2)
}

/// One connection's life, from the upgrade to the close.
pub async fn run(relay: Arc<Relay>, who: Who, socket: WebSocket) {
    let _active = relay.metrics.connection();
    let (mut tx, mut rx) = socket.split();
    let connection = connection_id();
    let slot = relay
        .hub
        .register(&who.account, &who.device, &connection)
        .await;
    let now = relay.clock.now_ms();
    if relay
        .store
        .attach(
            &who.account,
            &who.device,
            &connection,
            &who.kind,
            now,
            lease(&relay),
        )
        .await
        .is_err()
    {
        relay.metrics.store_failure("attach");
        close(&mut tx, 1011, "unavailable").await;
        return;
    }
    // one connection per device: any older one, here or on another replica, closes
    relay
        .hub
        .takeover(&who.account, &who.device, &connection)
        .await;
    let mut open = send(
        &mut tx,
        &ServerFrame::Ready {
            device: who.device.clone(),
        },
    )
    .await;
    if open
        && relay
            .store
            .trim(
                &who.account,
                &who.device,
                now.saturating_sub(relay.limits.max_age_ms),
            )
            .await
            .is_err()
    {
        relay.metrics.store_failure("trim");
    }
    // what was delivered before and not acknowledged, oldest first
    let mut after = None;
    while open {
        match relay
            .store
            .pending(&who.account, &who.device, after.as_ref(), BATCH)
            .await
        {
            Ok(entries) if entries.is_empty() => break,
            Ok(entries) => {
                after = entries.last().map(|e| e.delivery.clone());
                open = deliver(&relay, &who, &mut tx, entries).await;
            }
            Err(_) => {
                relay.metrics.store_failure("pending");
                break;
            }
        }
    }
    if open {
        open = drain_new(&relay, &who, &mut tx).await;
    }
    let mut poll = interval_at(Instant::now() + relay.limits.poll, relay.limits.poll);
    poll.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut presence = interval_at(
        Instant::now() + relay.limits.presence,
        relay.limits.presence,
    );
    presence.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut drain = relay.drain_signal();
    while open {
        if *drain.borrow() {
            close(&mut tx, 1001, "draining").await;
            break;
        }
        tokio::select! {
            incoming = rx.next() => match incoming {
                Some(Ok(Message::Binary(bytes))) => open = frame(&relay, &who, &mut tx, &bytes).await,
                Some(Ok(Message::Text(_))) => {
                    close(&mut tx, 1003, "text_frame").await;
                    break;
                }
                Some(Ok(Message::Ping(_) | Message::Pong(_))) => {}
                Some(Ok(Message::Close(_)) | Err(_)) | None => break,
            },
            () = slot.notified() => {
                if slot.replaced() {
                    let _ = send(&mut tx, &ServerFrame::Replaced).await;
                    close(&mut tx, 1000, "replaced").await;
                    break;
                }
                open = drain_new(&relay, &who, &mut tx).await;
            }
            _ = poll.tick() => open = drain_new(&relay, &who, &mut tx).await,
            _ = presence.tick() => {
                let now = relay.clock.now_ms();
                if relay.store.attach(&who.account, &who.device, &connection, &who.kind, now, lease(&relay)).await.is_err() {
                    relay.metrics.store_failure("attach");
                }
                match relay.store.reclaim(&who.account, &who.device, RECLAIM_AFTER_MS, BATCH).await {
                    Ok(entries) if !entries.is_empty() => open = deliver(&relay, &who, &mut tx, entries).await,
                    Ok(_) => {}
                    Err(_) => relay.metrics.store_failure("reclaim"),
                }
            }
            _ = drain.changed() => {}
        }
    }
    if relay
        .store
        .detach(&who.account, &who.device, &connection, relay.clock.now_ms())
        .await
        .is_err()
    {
        relay.metrics.store_failure("detach");
    }
}
