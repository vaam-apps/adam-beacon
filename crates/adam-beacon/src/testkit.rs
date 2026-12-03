//! Fakes for tests, and the conformance suite every [`Store`] adapter passes: the in-memory store always, Redis in CI
//! (`tests/stores.rs`).

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};

use adam_beacon_wire::{DeliveryId, MessageId, Target};
use async_trait::async_trait;
use tokio::sync::Mutex;

use crate::ports::{
    Clock, Device, Entry, Origin, Publish, Published, Push, PushError, Store, StoreError,
    StoreLimits,
};

/// A clock a test moves.
#[derive(Debug)]
pub struct FixedClock(AtomicI64);

impl FixedClock {
    /// At `now_ms`.
    #[must_use]
    pub fn at(now_ms: i64) -> Arc<Self> {
        Arc::new(Self(AtomicI64::new(now_ms)))
    }

    /// Move to `now_ms`.
    pub fn set(&self, now_ms: i64) {
        self.0.store(now_ms, Ordering::SeqCst);
    }
}

impl Clock for FixedClock {
    fn now_ms(&self) -> i64 {
        self.0.load(Ordering::SeqCst)
    }
}

/// A push port that records what it was asked.
#[derive(Default)]
pub struct RecordingPush {
    /// `(account, device, topic)`, in order.
    pub woken: Mutex<Vec<(String, String, String)>>,
}

#[async_trait]
impl Push for RecordingPush {
    async fn wake(&self, account: &str, device: &str, topic: &str) -> Result<(), PushError> {
        self.woken
            .lock()
            .await
            .push((account.into(), device.into(), topic.into()));
        Ok(())
    }
}

type Id = (i64, u64);

fn id_of(d: &DeliveryId) -> Option<Id> {
    let (ms, seq) = d.0.split_once('-')?;
    Some((ms.parse().ok()?, seq.parse().ok()?))
}

fn delivery(id: Id) -> DeliveryId {
    DeliveryId(format!("{}-{}", id.0, id.1))
}

#[derive(Default)]
struct Inbox {
    last: Id,
    entries: BTreeMap<Id, (Vec<u8>, i64)>,
    /// Delivered and not acknowledged, with when it was last handed out.
    pending: BTreeMap<Id, tokio::time::Instant>,
    delivered_through: Id,
}

#[derive(Default)]
struct Account {
    devices: BTreeMap<String, (String, i64)>,
    /// `(device, connection)` to the end of that connection's lease.
    online: BTreeMap<(String, String), i64>,
    inboxes: HashMap<String, Inbox>,
    sent: HashMap<i64, u64>,
}

#[derive(Default)]
struct State {
    accounts: HashMap<String, Account>,
    /// A service's accepted sends, by window.
    service_sent: HashMap<(String, i64), u64>,
    seen: HashMap<(String, String, MessageId), i64>,
}

/// The store in memory, for tests and a single process. An inbox's time to live is not kept: nothing here outlives the
/// process anyway.
pub struct MemoryStore {
    limits: StoreLimits,
    state: Mutex<State>,
    down: AtomicBool,
}

impl MemoryStore {
    /// An empty store with `limits`.
    #[must_use]
    pub fn new(limits: StoreLimits) -> Arc<Self> {
        Arc::new(Self {
            limits,
            state: Mutex::new(State::default()),
            down: AtomicBool::new(false),
        })
    }

    /// Make every call fail, as a Redis that does not answer.
    pub fn set_down(&self, down: bool) {
        self.down.store(down, Ordering::SeqCst);
    }

    fn up(&self) -> Result<(), StoreError> {
        if self.down.load(Ordering::SeqCst) {
            Err(StoreError)
        } else {
            Ok(())
        }
    }
}

fn is_online(account: &Account, device: &str, now_ms: i64) -> bool {
    account
        .online
        .iter()
        .any(|((d, _), lease)| d == device && *lease > now_ms)
}

fn forget(account: &mut Account, now_ms: i64, forget_ms: i64) {
    account
        .devices
        .retain(|_, (_, seen)| *seen >= now_ms.saturating_sub(forget_ms));
}

#[async_trait]
impl Store for MemoryStore {
    async fn publish(&self, p: &Publish<'_>) -> Result<Published, StoreError> {
        self.up()?;
        let l = self.limits;
        let mut state = self.state.lock().await;
        let scope = match p.origin {
            Origin::Device(d) => format!("d:{d}"),
            Origin::Service(s) => format!("s:{s}"),
        };
        let key = (p.account.to_owned(), scope, *p.id);
        if state.seen.get(&key).is_some_and(|until| *until > p.now_ms) {
            return Ok(Published::Duplicate);
        }
        let account = state.accounts.entry(p.account.to_owned()).or_default();
        forget(account, p.now_ms, l.forget_device_ms);
        let sender = match p.origin {
            Origin::Device(d) => Some(d),
            Origin::Service(_) => None,
        };
        let targets: Vec<String> = match p.to {
            Target::Device(d) => {
                if !account.devices.contains_key(d) {
                    return Ok(Published::UnknownDevice);
                }
                vec![d.clone()]
            }
            Target::Account => account
                .devices
                .keys()
                .filter(|d| Some(d.as_str()) != sender)
                .cloned()
                .collect(),
        };
        if targets.len() > l.max_fanout {
            return Ok(Published::TooManyDevices);
        }
        let window = p.now_ms / 1000 / i64::try_from(l.window_secs.max(1)).unwrap_or(1);
        let service = match p.origin {
            Origin::Service(name) if l.service_sends_per_window > 0 => {
                Some((name.to_owned(), window))
            }
            _ => None,
        };
        if let Some(key) = &service
            && state.service_sent.get(key).copied().unwrap_or(0) >= l.service_sends_per_window
        {
            return Ok(Published::RateLimited);
        }
        let account = state.accounts.entry(p.account.to_owned()).or_default();
        if sender.is_some() && l.sends_per_window > 0 {
            let n = account.sent.entry(window).or_default();
            *n += 1;
            if *n > l.sends_per_window {
                return Ok(Published::RateLimited);
            }
        }
        let mut offline = Vec::new();
        for device in &targets {
            if !is_online(account, device, p.now_ms) {
                offline.push(device.clone());
            }
            let inbox = account.inboxes.entry(device.clone()).or_default();
            let id = if p.now_ms > inbox.last.0 {
                (p.now_ms, 0)
            } else {
                (inbox.last.0, inbox.last.1 + 1)
            };
            inbox.last = id;
            inbox.entries.insert(id, (p.message.to_vec(), p.expires_ms));
            while inbox.entries.len() as u64 > l.inbox_max_len {
                inbox.entries.pop_first();
            }
        }
        if let Origin::Device(d) = p.origin
            && let Some(entry) = account.devices.get_mut(d)
        {
            entry.1 = p.now_ms;
        }
        let until = p
            .now_ms
            .saturating_add(i64::try_from(l.dedup_secs).unwrap_or(i64::MAX / 2) * 1000);
        state.seen.insert(key, until);
        if let Some(counted) = service {
            *state.service_sent.entry(counted).or_default() += 1;
        }
        Ok(Published::Accepted {
            devices: targets,
            offline,
        })
    }

    async fn attach(
        &self,
        account: &str,
        device: &str,
        connection: &str,
        kind: &str,
        now_ms: i64,
        lease_until_ms: i64,
    ) -> Result<(), StoreError> {
        self.up()?;
        let mut state = self.state.lock().await;
        let a = state.accounts.entry(account.to_owned()).or_default();
        forget(a, now_ms, self.limits.forget_device_ms);
        a.online.retain(|_, lease| *lease > now_ms);
        a.devices
            .insert(device.to_owned(), (kind.to_owned(), now_ms));
        // past the cap, the least recently seen devices are forgotten
        while a.devices.len() > self.limits.max_fanout {
            let Some(oldest) = a
                .devices
                .iter()
                .min_by_key(|(_, (_, seen))| *seen)
                .map(|(d, _)| d.clone())
            else {
                break;
            };
            a.devices.remove(&oldest);
        }
        a.online
            .insert((device.to_owned(), connection.to_owned()), lease_until_ms);
        a.inboxes.entry(device.to_owned()).or_default();
        Ok(())
    }

    async fn detach(
        &self,
        account: &str,
        device: &str,
        connection: &str,
        now_ms: i64,
    ) -> Result<(), StoreError> {
        self.up()?;
        let mut state = self.state.lock().await;
        let a = state.accounts.entry(account.to_owned()).or_default();
        if let Some(entry) = a.devices.get_mut(device) {
            entry.1 = now_ms;
        }
        a.online.remove(&(device.to_owned(), connection.to_owned()));
        Ok(())
    }

    async fn pending(
        &self,
        account: &str,
        device: &str,
        after: Option<&DeliveryId>,
        count: usize,
    ) -> Result<Vec<Entry>, StoreError> {
        self.up()?;
        let after = after.and_then(id_of).unwrap_or((0, 0));
        let state = self.state.lock().await;
        let Some(inbox) = state
            .accounts
            .get(account)
            .and_then(|a| a.inboxes.get(device))
        else {
            return Ok(Vec::new());
        };
        Ok(inbox
            .pending
            .keys()
            .filter(|id| **id > after)
            .take(count)
            .map(|id| match inbox.entries.get(id) {
                Some((m, x)) => Entry {
                    delivery: delivery(*id),
                    message: Some(m.clone()),
                    expires_ms: *x,
                },
                None => Entry {
                    delivery: delivery(*id),
                    message: None,
                    expires_ms: 0,
                },
            })
            .collect())
    }

    async fn next(
        &self,
        account: &str,
        device: &str,
        count: usize,
    ) -> Result<Vec<Entry>, StoreError> {
        self.up()?;
        let mut state = self.state.lock().await;
        let Some(inbox) = state
            .accounts
            .get_mut(account)
            .and_then(|a| a.inboxes.get_mut(device))
        else {
            return Ok(Vec::new());
        };
        let from = inbox.delivered_through;
        let fresh: Vec<(Id, Vec<u8>, i64)> = inbox
            .entries
            .range((std::ops::Bound::Excluded(from), std::ops::Bound::Unbounded))
            .take(count)
            .map(|(id, (m, x))| (*id, m.clone(), *x))
            .collect();
        for (id, _, _) in &fresh {
            inbox.pending.insert(*id, tokio::time::Instant::now());
            inbox.delivered_through = *id;
        }
        Ok(fresh
            .into_iter()
            .map(|(id, m, x)| Entry {
                delivery: delivery(id),
                message: Some(m),
                expires_ms: x,
            })
            .collect())
    }

    async fn reclaim(
        &self,
        account: &str,
        device: &str,
        idle_ms: u64,
        count: usize,
    ) -> Result<Vec<Entry>, StoreError> {
        self.up()?;
        let mut state = self.state.lock().await;
        let Some(inbox) = state
            .accounts
            .get_mut(account)
            .and_then(|a| a.inboxes.get_mut(device))
        else {
            return Ok(Vec::new());
        };
        let now = tokio::time::Instant::now();
        let idle = std::time::Duration::from_millis(idle_ms);
        let due: Vec<Id> = inbox
            .pending
            .iter()
            .filter(|(_, at)| now.duration_since(**at) >= idle)
            .map(|(id, _)| *id)
            .take(count)
            .collect();
        let mut out = Vec::new();
        for id in due {
            match inbox.entries.get(&id) {
                Some((m, x)) => {
                    inbox.pending.insert(id, now);
                    out.push(Entry {
                        delivery: delivery(id),
                        message: Some(m.clone()),
                        expires_ms: *x,
                    });
                }
                // trimmed: it leaves the pending list, as XAUTOCLAIM does
                None => {
                    inbox.pending.remove(&id);
                    out.push(Entry {
                        delivery: delivery(id),
                        message: None,
                        expires_ms: 0,
                    });
                }
            }
        }
        Ok(out)
    }

    async fn ack(
        &self,
        account: &str,
        device: &str,
        ids: &[DeliveryId],
    ) -> Result<u64, StoreError> {
        self.up()?;
        let mut state = self.state.lock().await;
        let Some(inbox) = state
            .accounts
            .get_mut(account)
            .and_then(|a| a.inboxes.get_mut(device))
        else {
            return Ok(0);
        };
        let mut n = 0;
        for id in ids.iter().filter_map(id_of) {
            if inbox.pending.remove(&id).is_some() {
                n += 1;
            }
            inbox.entries.remove(&id);
        }
        Ok(n)
    }

    async fn trim(&self, account: &str, device: &str, min_ms: i64) -> Result<(), StoreError> {
        self.up()?;
        let mut state = self.state.lock().await;
        if let Some(inbox) = state
            .accounts
            .get_mut(account)
            .and_then(|a| a.inboxes.get_mut(device))
        {
            inbox.entries.retain(|id, _| id.0 >= min_ms);
        }
        Ok(())
    }

    async fn devices(&self, account: &str, now_ms: i64) -> Result<Vec<Device>, StoreError> {
        self.up()?;
        let mut state = self.state.lock().await;
        let Some(a) = state.accounts.get_mut(account) else {
            return Ok(Vec::new());
        };
        forget(a, now_ms, self.limits.forget_device_ms);
        Ok(a.devices
            .iter()
            .map(|(device, (kind, seen))| Device {
                device: device.clone(),
                kind: kind.clone(),
                last_seen_ms: *seen,
                online: is_online(a, device, now_ms),
            })
            .collect())
    }
}

async fn publish<S: Store + ?Sized>(
    store: &S,
    account: &str,
    origin: Origin<'_>,
    to: &Target,
    id: MessageId,
    body: &[u8],
    now: i64,
) -> Published {
    store
        .publish(&Publish {
            account,
            origin,
            to,
            id: &id,
            message: body,
            expires_ms: now + 60_000,
            now_ms: now,
        })
        .await
        .unwrap()
}

/// The limits the conformance suite assumes: build the store under test with them.
#[must_use]
pub fn conformance_limits() -> StoreLimits {
    StoreLimits {
        inbox_max_len: 5,
        inbox_ttl_secs: 3600,
        max_fanout: 3,
        dedup_secs: 60,
        sends_per_window: 20,
        service_sends_per_window: 30,
        window_secs: 60,
        forget_device_ms: 1_000_000,
    }
}

/// The behaviour every [`Store`] adapter has, built with [`conformance_limits`]. `run` makes the accounts this run uses its
/// own (a shared Redis keeps other runs' keys).
///
/// # Panics
/// When the adapter breaks a rule.
#[allow(clippy::too_many_lines)]
pub async fn conformance<S: Store + ?Sized>(store: &S, run: &str) {
    let t0: i64 = 1_800_000_000_000;
    let acct = |n: &str| format!("{run}-{n}");
    let id = |n: u8| -> MessageId { [n; 16] };
    let to_b = Target::Device("dev-b".into());
    let accepted = |p: Published| match p {
        Published::Accepted { devices, .. } => devices,
        other => panic!("expected Accepted, got {other:?}"),
    };

    // an unknown device is refused; once it connected it receives
    let a = acct("one");
    assert_eq!(
        publish(store, &a, Origin::Device("dev-a"), &to_b, id(1), b"m1", t0).await,
        Published::UnknownDevice
    );
    store
        .attach(&a, "dev-a", "c1", "phone", t0, t0 + 90_000)
        .await
        .unwrap();
    store
        .attach(&a, "dev-b", "c1", "desktop", t0, t0 + 90_000)
        .await
        .unwrap();
    assert_eq!(
        publish(
            store,
            &a,
            Origin::Device("dev-a"),
            &to_b,
            id(1),
            b"m1",
            t0 + 1
        )
        .await,
        Published::Accepted {
            devices: vec!["dev-b".into()],
            offline: Vec::new(),
        }
    );
    // the same id from the same sender is one message; the same id from another sender is another
    assert_eq!(
        publish(
            store,
            &a,
            Origin::Device("dev-a"),
            &to_b,
            id(1),
            b"m1",
            t0 + 2
        )
        .await,
        Published::Duplicate
    );
    assert_eq!(
        accepted(
            publish(
                store,
                &a,
                Origin::Service("svc:x"),
                &to_b,
                id(1),
                b"m2",
                t0 + 3
            )
            .await
        ),
        vec!["dev-b".to_owned()]
    );

    // next delivers in order and once; pending gives back what was not acknowledged
    let got = store.next(&a, "dev-b", 10).await.unwrap();
    assert_eq!(
        got.iter()
            .map(|e| e.message.clone().unwrap())
            .collect::<Vec<_>>(),
        vec![b"m1".to_vec(), b"m2".to_vec()]
    );
    assert_eq!(got[0].expires_ms, t0 + 1 + 60_000);
    assert_ne!(got[0].delivery, got[1].delivery);
    assert!(
        store.next(&a, "dev-b", 10).await.unwrap().is_empty(),
        "delivered once"
    );
    // nothing has been idle for a minute; with no idle bound both come back, and they are pending still
    assert!(
        store
            .reclaim(&a, "dev-b", 60_000, 10)
            .await
            .unwrap()
            .is_empty(),
        "nothing idle for a minute"
    );
    let again = store.reclaim(&a, "dev-b", 0, 10).await.unwrap();
    assert_eq!(
        again.iter().map(|e| e.delivery.clone()).collect::<Vec<_>>(),
        vec![got[0].delivery.clone(), got[1].delivery.clone()],
        "handed out again"
    );
    assert!(
        store
            .reclaim(&a, "dev-b", 60_000, 10)
            .await
            .unwrap()
            .is_empty(),
        "a reclaim makes them fresh again"
    );
    assert_eq!(
        store
            .ack(&a, "dev-b", &[got[0].delivery.clone()])
            .await
            .unwrap(),
        1
    );
    let pending = store.pending(&a, "dev-b", None, 10).await.unwrap();
    assert_eq!(pending.len(), 1, "the unacknowledged one is pending");
    assert_eq!(pending[0].delivery, got[1].delivery);
    assert_eq!(pending[0].message.as_deref(), Some(b"m2".as_slice()));
    // pending pages by `after`
    assert!(
        store
            .pending(&a, "dev-b", Some(&got[1].delivery), 10)
            .await
            .unwrap()
            .is_empty()
    );
    // an acknowledgement of an unknown or already acknowledged id changes nothing
    assert_eq!(
        store
            .ack(
                &a,
                "dev-b",
                &[got[0].delivery.clone(), DeliveryId("1-1".into())]
            )
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        store
            .ack(&a, "dev-b", &[got[1].delivery.clone()])
            .await
            .unwrap(),
        1
    );
    assert!(
        store
            .pending(&a, "dev-b", None, 10)
            .await
            .unwrap()
            .is_empty()
    );

    // an account-wide message goes to every other device; an offline device is named
    store
        .attach(&a, "dev-c", "c1", "web", t0, t0 + 90_000)
        .await
        .unwrap();
    store.detach(&a, "dev-c", "c1", t0 + 10).await.unwrap();
    let all = publish(
        store,
        &a,
        Origin::Device("dev-a"),
        &Target::Account,
        id(2),
        b"all",
        t0 + 20,
    )
    .await;
    let Published::Accepted {
        mut devices,
        offline,
    } = all
    else {
        panic!("expected Accepted, got {all:?}");
    };
    devices.sort();
    assert_eq!(
        devices,
        vec!["dev-b".to_owned(), "dev-c".to_owned()],
        "not to the sender"
    );
    assert_eq!(offline, vec!["dev-c".to_owned()]);
    // a service's account-wide message goes to every device
    let mut svc = accepted(
        publish(
            store,
            &a,
            Origin::Service("svc:x"),
            &Target::Account,
            id(3),
            b"svc",
            t0 + 21,
        )
        .await,
    );
    svc.sort();
    assert_eq!(
        svc,
        vec!["dev-a".to_owned(), "dev-b".to_owned(), "dev-c".to_owned()]
    );
    // presence: kinds, online, last seen
    let mut devices = store.devices(&a, t0 + 30).await.unwrap();
    devices.sort_by(|x, y| x.device.cmp(&y.device));
    let c = devices.iter().find(|d| d.device == "dev-c").unwrap();
    assert_eq!(
        (c.kind.as_str(), c.online, c.last_seen_ms),
        ("web", false, t0 + 10)
    );
    let b = devices.iter().find(|d| d.device == "dev-b").unwrap();
    assert_eq!((b.kind.as_str(), b.online), ("desktop", true));
    // a lease that ended is offline
    assert!(
        store
            .devices(&a, t0 + 200_000)
            .await
            .unwrap()
            .iter()
            .all(|d| !d.online)
    );

    // a device's older connection closing leaves the newer one's lease: still online
    store
        .attach(&a, "dev-b", "c2", "desktop", t0 + 24, t0 + 90_000)
        .await
        .unwrap();
    store.detach(&a, "dev-b", "c1", t0 + 25).await.unwrap();
    let devices = store.devices(&a, t0 + 26).await.unwrap();
    assert!(
        devices.iter().any(|d| d.device == "dev-b" && d.online),
        "the newer connection holds the device online"
    );
    let offline = publish(
        store,
        &a,
        Origin::Service("svc:x"),
        &to_b,
        id(5),
        b"x",
        t0 + 26,
    )
    .await;
    assert_eq!(
        offline,
        Published::Accepted {
            devices: vec!["dev-b".into()],
            offline: Vec::new()
        }
    );
    store.detach(&a, "dev-b", "c2", t0 + 27).await.unwrap();
    assert!(
        store
            .devices(&a, t0 + 28)
            .await
            .unwrap()
            .iter()
            .any(|d| d.device == "dev-b" && !d.online),
        "with both connections closed, offline"
    );

    // past the cap (3 devices), the least recently seen (dev-c, last seen t0 + 10) is forgotten when dev-d attaches, so an
    // account-wide message still reaches every device the account keeps
    store
        .attach(&a, "dev-d", "c1", "web", t0 + 29, t0 + 90_000)
        .await
        .unwrap();
    let mut kept: Vec<String> = store
        .devices(&a, t0 + 30)
        .await
        .unwrap()
        .into_iter()
        .map(|d| d.device)
        .collect();
    kept.sort();
    assert_eq!(kept, vec!["dev-a", "dev-b", "dev-d"]);
    let mut all = accepted(
        publish(
            store,
            &a,
            Origin::Service("svc:x"),
            &Target::Account,
            id(4),
            b"x",
            t0 + 31,
        )
        .await,
    );
    all.sort();
    assert_eq!(all, vec!["dev-a", "dev-b", "dev-d"]);
    assert_eq!(
        publish(
            store,
            &a,
            Origin::Service("svc:x"),
            &Target::Device("dev-c".into()),
            id(6),
            b"x",
            t0 + 32
        )
        .await,
        Published::UnknownDevice
    );

    // another account never reaches these devices
    assert_eq!(
        publish(
            store,
            &acct("two"),
            Origin::Service("svc:x"),
            &to_b,
            id(1),
            b"x",
            t0
        )
        .await,
        Published::UnknownDevice
    );

    // trimming by count: an inbox keeps the newest 5; one delivered and trimmed before its acknowledgement reads back empty
    let t = acct("trim");
    store
        .attach(&t, "dev-b", "c1", "phone", t0, t0 + 90_000)
        .await
        .unwrap();
    for n in 0..2u8 {
        accepted(
            publish(
                store,
                &t,
                Origin::Service("svc:x"),
                &to_b,
                id(10 + n),
                &[n],
                t0 + i64::from(n),
            )
            .await,
        );
    }
    let first = store.next(&t, "dev-b", 10).await.unwrap();
    assert_eq!(first.len(), 2);
    for n in 2..9u8 {
        accepted(
            publish(
                store,
                &t,
                Origin::Service("svc:x"),
                &to_b,
                id(10 + n),
                &[n],
                t0 + i64::from(n),
            )
            .await,
        );
    }
    let pending = store.pending(&t, "dev-b", None, 10).await.unwrap();
    assert_eq!(pending.len(), 2, "both stay pending");
    assert!(
        pending.iter().all(|e| e.message.is_none()),
        "and read back trimmed"
    );
    let rest = store.next(&t, "dev-b", 10).await.unwrap();
    assert_eq!(
        rest.iter()
            .map(|e| e.message.clone().unwrap()[0])
            .collect::<Vec<_>>(),
        vec![4, 5, 6, 7, 8],
        "the newest five"
    );
    assert_eq!(
        store
            .ack(
                &t,
                "dev-b",
                &first.iter().map(|e| e.delivery.clone()).collect::<Vec<_>>()
            )
            .await
            .unwrap(),
        2
    );
    // trimming by age
    let old = acct("age");
    store
        .attach(&old, "dev-b", "c1", "phone", t0, t0 + 90_000)
        .await
        .unwrap();
    accepted(
        publish(
            store,
            &old,
            Origin::Service("svc:x"),
            &to_b,
            id(20),
            b"old",
            t0,
        )
        .await,
    );
    accepted(
        publish(
            store,
            &old,
            Origin::Service("svc:x"),
            &to_b,
            id(21),
            b"new",
            t0 + 5000,
        )
        .await,
    );
    store.trim(&old, "dev-b", t0 + 1000).await.unwrap();
    let kept = store.next(&old, "dev-b", 10).await.unwrap();
    assert_eq!(kept.len(), 1);
    assert_eq!(kept[0].message.as_deref(), Some(b"new".as_slice()));

    // a reclaim of an entry trimmed after its delivery gives it as trimmed, and it leaves the pending list
    let l = acct("lost");
    store
        .attach(&l, "dev-b", "c1", "phone", t0, t0 + 90_000)
        .await
        .unwrap();
    accepted(publish(store, &l, Origin::Service("svc:x"), &to_b, id(30), b"x", t0).await);
    assert_eq!(store.next(&l, "dev-b", 10).await.unwrap().len(), 1);
    store.trim(&l, "dev-b", t0 + 1).await.unwrap();
    let lost = store.reclaim(&l, "dev-b", 0, 10).await.unwrap();
    assert_eq!(lost.len(), 1);
    assert!(lost[0].message.is_none());
    assert!(
        store
            .pending(&l, "dev-b", None, 10)
            .await
            .unwrap()
            .is_empty()
    );

    // a device's sends are counted (20 a window), and only once the target is known good
    let r = acct("rate");
    store
        .attach(&r, "dev-a", "c1", "phone", t0, t0 + 90_000)
        .await
        .unwrap();
    store
        .attach(&r, "dev-b", "c1", "phone", t0, t0 + 90_000)
        .await
        .unwrap();
    let nowhere = Target::Device("dev-gone".into());
    for n in 0..5u8 {
        assert_eq!(
            publish(
                store,
                &r,
                Origin::Device("dev-a"),
                &nowhere,
                id(90 + n),
                b"r",
                t0
            )
            .await,
            Published::UnknownDevice
        );
    }
    for n in 0..20u8 {
        accepted(
            publish(
                store,
                &r,
                Origin::Device("dev-a"),
                &to_b,
                id(100 + n),
                b"r",
                t0,
            )
            .await,
        );
    }
    assert_eq!(
        publish(store, &r, Origin::Device("dev-a"), &to_b, id(200), b"r", t0).await,
        Published::RateLimited
    );
    // a service has its own limit (30 a window here), over every account; a duplicate and a refused target spend nothing
    let other = acct("rate-2");
    store
        .attach(&other, "dev-b", "c1", "phone", t0, t0 + 90_000)
        .await
        .unwrap();
    for n in 0..30u8 {
        let account = if n % 2 == 0 { &r } else { &other };
        accepted(
            publish(
                store,
                account,
                Origin::Service("svc:loop"),
                &to_b,
                id(n),
                b"s",
                t0,
            )
            .await,
        );
        if n == 0 {
            assert_eq!(
                publish(
                    store,
                    &r,
                    Origin::Service("svc:loop"),
                    &to_b,
                    id(0),
                    b"s",
                    t0
                )
                .await,
                Published::Duplicate
            );
            assert_eq!(
                publish(
                    store,
                    &r,
                    Origin::Service("svc:loop"),
                    &nowhere,
                    id(250),
                    b"s",
                    t0
                )
                .await,
                Published::UnknownDevice
            );
        }
    }
    assert_eq!(
        publish(
            store,
            &other,
            Origin::Service("svc:loop"),
            &to_b,
            id(251),
            b"s",
            t0
        )
        .await,
        Published::RateLimited
    );
    // another service, and the next window, are not limited by it
    accepted(
        publish(
            store,
            &r,
            Origin::Service("svc:other"),
            &to_b,
            id(252),
            b"s",
            t0,
        )
        .await,
    );
    accepted(
        publish(
            store,
            &r,
            Origin::Service("svc:loop"),
            &to_b,
            id(253),
            b"s",
            t0 + 60_000,
        )
        .await,
    );

    // a device not seen for the forget period is forgotten
    let f = acct("forget");
    store
        .attach(&f, "dev-b", "c1", "phone", t0, t0 + 1)
        .await
        .unwrap();
    assert_eq!(
        publish(
            store,
            &f,
            Origin::Service("svc:x"),
            &to_b,
            id(1),
            b"x",
            t0 + 2_000_000
        )
        .await,
        Published::UnknownDevice
    );
}
