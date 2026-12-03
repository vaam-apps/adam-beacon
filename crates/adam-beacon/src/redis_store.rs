//! The Redis adapter of [`Store`] (ADR-0073): one stream per device, a consumer group per inbox, a sorted set of the account's
//! devices, for one node or a Redis cluster.
//!
//! | Key | Type | Holds |
//! |---|---|---|
//! | `<prefix>{<account>}:devices` | sorted set | each registered device, scored by when it was last seen (ms) |
//! | `<prefix>{<account>}:online` | sorted set | each open connection, member `<device>|<connection>`, scored by its lease's end (ms) |
//! | `<prefix>{<account>}:kinds` | hash | each device's kind |
//! | `<prefix>{<account>}:inbox:<device>` | stream, group `relay`, consumer `<device>` | the device's messages: field `m` the encoded message, `x` its expiry (ms) |
//! | `<prefix>{<account>}:seen:<d or s>:<sender>:<id hex>` | string, `EX` | a message id already published (once-only) |
//! | `<prefix>{<account>}:sent:<window>` | counter, `EXPIRE` | the account's device sends in one window |
//!
//! The braces are a Redis hash tag: every key of one account is in one slot, so a publish is one script over the account's
//! keys, atomic on a cluster as on one node. A publish is two round trips (the device list, then the script); a read, an
//! acknowledgement and an attach are one each. Every call has a response timeout: a store that does not answer is
//! [`StoreError`], and the relay refuses with 503 (or keeps an open connection open and tries again).

use std::time::Duration;

use adam_beacon_wire::{DeliveryId, Target};
use async_trait::async_trait;
use redis::Value;
use redis::aio::{ConnectionManager, ConnectionManagerConfig};

use crate::ports::{Device, Entry, Origin, Publish, Published, Store, StoreError, StoreLimits};

/// The consumer group of every inbox.
const GROUP: &str = "relay";

/// One publish (ADR-0073 decision 4). Keys: the once-only key, the window's counter, the devices, the online set, then one
/// inbox per target. Arguments: now (ms), the once-only TTL, the send limit (0: none), the counter's TTL, the inbox length,
/// the inbox's TTL, the message, its expiry, the sending device (`""` for a service), then one device id per target.
/// Answers `{0, offline devices}`, `{1}` a duplicate, `{2}` a target no longer registered, `{3}` over the send limit. A
/// duplicate and a refused target are not counted. A service's sends are counted outside the script, per service, by
/// [`RedisStore::publish`].
pub const PUBLISH: &str = r"
if redis.call('EXISTS', KEYS[1]) == 1 then return {1} end
local n = #KEYS - 4
for i = 1, n do
  if not redis.call('ZSCORE', KEYS[3], ARGV[9 + i]) then return {2} end
end
-- counted only once the targets are known good, so a send to a device that went away spends nothing
local limit = tonumber(ARGV[3])
if limit > 0 then
  local sent = redis.call('INCR', KEYS[2])
  redis.call('EXPIRE', KEYS[2], ARGV[4])
  if sent > limit then return {3} end
end
local live = {}
for _, member in ipairs(redis.call('ZRANGEBYSCORE', KEYS[4], '(' .. ARGV[1], '+inf')) do
  local device = string.match(member, '^(.*)|')
  if device then live[device] = true end
end
local offline = {}
for i = 1, n do
  local ok = pcall(redis.call, 'XADD', KEYS[4 + i], 'MAXLEN', '=', ARGV[5], ARGV[1] .. '-*', 'm', ARGV[7], 'x', ARGV[8])
  if not ok then
    redis.call('XADD', KEYS[4 + i], 'MAXLEN', '=', ARGV[5], '*', 'm', ARGV[7], 'x', ARGV[8])
  end
  redis.call('EXPIRE', KEYS[4 + i], ARGV[6])
  if not live[ARGV[9 + i]] then table.insert(offline, ARGV[9 + i]) end
end
redis.call('SET', KEYS[1], 1, 'EX', ARGV[2])
if ARGV[9] ~= '' then redis.call('ZADD', KEYS[3], 'XX', ARGV[1], ARGV[9]) end
return {0, offline}
";

/// A connection of a device opened, or renewed its lease (ADR-0073 decisions 7 and 9). Keys: the devices, the online
/// connections, the kinds, the device's inbox. Arguments: now (ms), the forget bound (ms), the lease's end, the connection's
/// member `<device>|<connection>`, the device, its kind, the registry's TTL, the inbox's TTL, the most devices kept. Past the
/// cap the least recently seen devices are forgotten. The inbox gets its group and its TTL in the same call, so it never
/// exists without a TTL.
pub const ATTACH: &str = r"
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', '(' .. ARGV[2])
redis.call('ZREMRANGEBYSCORE', KEYS[2], '-inf', ARGV[1])
redis.call('ZADD', KEYS[1], ARGV[1], ARGV[5])
local cap = tonumber(ARGV[9])
local n = redis.call('ZCARD', KEYS[1])
if n > cap then
  for _, gone in ipairs(redis.call('ZRANGE', KEYS[1], 0, n - cap - 1)) do redis.call('HDEL', KEYS[3], gone) end
  redis.call('ZREMRANGEBYRANK', KEYS[1], 0, n - cap - 1)
end
redis.call('HSET', KEYS[3], ARGV[5], ARGV[6])
redis.call('ZADD', KEYS[2], ARGV[3], ARGV[4])
for i = 1, 3 do redis.call('EXPIRE', KEYS[i], ARGV[7]) end
pcall(redis.call, 'XGROUP', 'CREATE', KEYS[4], 'relay', '0', 'MKSTREAM')
redis.call('EXPIRE', KEYS[4], ARGV[8])
return 1
";

/// Make an inbox readable: its group, and its TTL in the same call. Key: the inbox. Argument: its TTL.
pub const INBOX: &str = r"
pcall(redis.call, 'XGROUP', 'CREATE', KEYS[1], 'relay', '0', 'MKSTREAM')
redis.call('EXPIRE', KEYS[1], ARGV[1])
return 1
";

#[derive(Clone)]
enum Conn {
    Single(ConnectionManager),
    Cluster(redis::cluster_async::ClusterConnection),
}

/// The Redis store.
#[derive(Clone)]
pub struct RedisStore {
    conn: Conn,
    prefix: String,
    limits: StoreLimits,
    publish: redis::Script,
    attach: redis::Script,
    inbox: redis::Script,
}

impl RedisStore {
    /// Connect. `timeout` bounds the connection and every answer. `ca_pem` is the CA of a `rediss://` server under a private
    /// CA. `cluster`: the URL is a seed node of a Redis cluster.
    ///
    /// # Errors
    /// [`StoreError`] when the first connection cannot be made.
    pub async fn connect(
        url: &str,
        prefix: &str,
        timeout: Duration,
        ca_pem: Option<Vec<u8>>,
        cluster: bool,
        limits: StoreLimits,
    ) -> Result<Self, StoreError> {
        let certs = ca_pem.map(|root_cert| redis::TlsCertificates {
            client_tls: None,
            root_cert: Some(root_cert),
        });
        let conn = if cluster {
            let mut builder = redis::cluster::ClusterClientBuilder::new(vec![url.to_owned()])
                .connection_timeout(timeout)
                .response_timeout(timeout);
            if let Some(certs) = certs {
                builder = builder.certs(certs);
            }
            let client = builder.build().map_err(|_| StoreError)?;
            Conn::Cluster(
                tokio::time::timeout(timeout * 3, client.get_async_connection())
                    .await
                    .map_err(|_| StoreError)?
                    .map_err(|_| StoreError)?,
            )
        } else {
            let client = match certs {
                None => redis::Client::open(url),
                Some(certs) => redis::Client::build_with_tls(url, certs),
            }
            .map_err(|_| StoreError)?;
            let config = ConnectionManagerConfig::new()
                .set_connection_timeout(Some(timeout))
                .set_response_timeout(Some(timeout));
            Conn::Single(
                tokio::time::timeout(
                    timeout * 3,
                    client.get_connection_manager_with_config(config),
                )
                .await
                .map_err(|_| StoreError)?
                .map_err(|_| StoreError)?,
            )
        };
        Ok(Self {
            conn,
            prefix: prefix.to_owned(),
            limits,
            publish: redis::Script::new(PUBLISH),
            attach: redis::Script::new(ATTACH),
            inbox: redis::Script::new(INBOX),
        })
    }

    fn key(&self, account: &str, rest: &str) -> String {
        format!("{}{{{account}}}:{rest}", self.prefix)
    }

    /// `<prefix>{<account>}:inbox:<device>`.
    #[must_use]
    pub fn inbox_key(&self, account: &str, device: &str) -> String {
        self.key(account, &format!("inbox:{device}"))
    }

    /// Run one command (a test, or the probe that reads what it wrote).
    ///
    /// # Errors
    /// [`StoreError`].
    pub async fn command(&self, cmd: &redis::Cmd) -> Result<Value, StoreError> {
        self.raw(cmd).await.map_err(|_| StoreError)
    }

    async fn raw(&self, cmd: &redis::Cmd) -> Result<Value, redis::RedisError> {
        match &self.conn {
            Conn::Single(c) => cmd.query_async(&mut c.clone()).await,
            Conn::Cluster(c) => cmd.query_async(&mut c.clone()).await,
        }
    }

    async fn pipeline(&self, pipe: &redis::Pipeline) -> Result<Value, StoreError> {
        match &self.conn {
            Conn::Single(c) => pipe.query_async(&mut c.clone()).await,
            Conn::Cluster(c) => pipe.query_async(&mut c.clone()).await,
        }
        .map_err(|_| StoreError)
    }

    async fn script(&self, invocation: &redis::ScriptInvocation<'_>) -> Result<Value, StoreError> {
        match &self.conn {
            Conn::Single(c) => invocation.invoke_async(&mut c.clone()).await,
            Conn::Cluster(c) => invocation.invoke_async(&mut c.clone()).await,
        }
        .map_err(|_| StoreError)
    }

    /// Publish a wake-up on `channel` (classic pub/sub, which a Redis cluster carries to every node).
    ///
    /// # Errors
    /// [`StoreError`].
    pub async fn publish_wake(&self, channel: &str, payload: &str) -> Result<(), StoreError> {
        self.command(redis::cmd("PUBLISH").arg(channel).arg(payload))
            .await
            .map(|_| ())
    }

    async fn read_group(
        &self,
        account: &str,
        device: &str,
        from: &str,
        count: usize,
    ) -> Result<Vec<Entry>, StoreError> {
        let inbox = self.inbox_key(account, device);
        let mut cmd = redis::cmd("XREADGROUP");
        cmd.arg("GROUP")
            .arg(GROUP)
            .arg(device)
            .arg("COUNT")
            .arg(count)
            .arg("STREAMS")
            .arg(&inbox)
            .arg(from);
        let reply = match self.raw(&cmd).await {
            Ok(v) => v,
            // the inbox went away with its TTL and a publish wrote it again, without the group: make it and read again
            Err(e) if e.code() == Some("NOGROUP") => {
                self.create_group(&inbox).await?;
                self.raw(&cmd).await.map_err(|_| StoreError)?
            }
            Err(_) => return Err(StoreError),
        };
        parse_read(reply)
    }

    async fn create_group(&self, inbox: &str) -> Result<(), StoreError> {
        let mut inv = self.inbox.prepare_invoke();
        inv.key(inbox).arg(self.limits.inbox_ttl_secs.max(1));
        self.script(&inv).await.map(|_| ())
    }

    fn forget_before(&self, now_ms: i64) -> i64 {
        now_ms.saturating_sub(self.limits.forget_device_ms)
    }

    fn forget_secs(&self) -> u64 {
        u64::try_from(self.limits.forget_device_ms / 1000)
            .unwrap_or(1)
            .max(1)
    }
}

fn text(v: &Value) -> Option<String> {
    match v {
        Value::BulkString(b) => String::from_utf8(b.clone()).ok(),
        Value::SimpleString(s) => Some(s.clone()),
        _ => None,
    }
}

fn int(v: &Value) -> Option<i64> {
    match v {
        Value::Int(i) => Some(*i),
        Value::BulkString(_) | Value::SimpleString(_) => text(v)?.parse().ok(),
        Value::Double(d) => Some(*d as i64),
        _ => None,
    }
}

fn items(v: Value) -> Vec<Value> {
    match v {
        Value::Array(a) | Value::Set(a) => a,
        Value::Map(m) => m.into_iter().flat_map(|(k, v)| [k, v]).collect(),
        _ => Vec::new(),
    }
}

/// An `XREADGROUP` reply: `[[stream, [[id, [field, value, ...] or nil], ...]]]`, or nil when there is nothing.
fn parse_read(reply: Value) -> Result<Vec<Entry>, StoreError> {
    let mut out = Vec::new();
    let streams = items(reply);
    // RESP2 gives [[name, entries]]; a RESP3 map flattens to [name, entries]
    let pairs: Vec<Value> = match streams.first() {
        Some(Value::Array(_)) => streams.into_iter().flat_map(items).collect(),
        _ => streams,
    };
    for entries in pairs.into_iter().skip(1).step_by(2) {
        out.extend(parse_entries(entries)?);
    }
    Ok(out)
}

/// A list of stream entries, `[[id, [field, value, ...] or nil], ...]`.
fn parse_entries(entries: Value) -> Result<Vec<Entry>, StoreError> {
    let mut out = Vec::new();
    {
        for entry in items(entries) {
            let mut e = items(entry).into_iter();
            let id = e.next().as_ref().and_then(text).ok_or(StoreError)?;
            let fields = e.next().map(items).unwrap_or_default();
            let (mut message, mut expires) = (None, 0);
            for pair in fields.chunks(2) {
                match (pair.first().and_then(text).as_deref(), pair.get(1)) {
                    (Some("m"), Some(Value::BulkString(b))) => message = Some(b.clone()),
                    (Some("x"), Some(v)) => expires = int(v).unwrap_or(0),
                    _ => {}
                }
            }
            out.push(Entry {
                delivery: DeliveryId(id),
                message,
                expires_ms: expires,
            });
        }
    }
    Ok(out)
}

fn scope(origin: Origin<'_>) -> String {
    match origin {
        Origin::Device(d) => format!("d:{d}"),
        Origin::Service(s) => format!("s:{s}"),
    }
}

#[async_trait]
impl Store for RedisStore {
    async fn publish(&self, p: &Publish<'_>) -> Result<Published, StoreError> {
        let l = self.limits;
        let devices_key = self.key(p.account, "devices");
        let mut pipe = redis::pipe();
        pipe.cmd("ZREMRANGEBYSCORE")
            .arg(&devices_key)
            .arg("-inf")
            .arg(format!("({}", self.forget_before(p.now_ms)))
            .ignore()
            .cmd("ZRANGE")
            .arg(&devices_key)
            .arg(0)
            .arg(-1);
        let registered: Vec<String> = items(self.pipeline(&pipe).await?)
            .into_iter()
            .flat_map(items)
            .filter_map(|v| text(&v))
            .collect();
        let sender = match p.origin {
            Origin::Device(d) => d,
            Origin::Service(_) => "",
        };
        let targets: Vec<String> = match p.to {
            Target::Device(d) if registered.contains(d) => vec![d.clone()],
            Target::Device(_) => return Ok(Published::UnknownDevice),
            Target::Account => registered.into_iter().filter(|d| d != sender).collect(),
        };
        if targets.len() > l.max_fanout {
            return Ok(Published::TooManyDevices);
        }
        let window_secs = l.window_secs.max(1);
        let window = p.now_ms / 1000 / i64::try_from(window_secs).unwrap_or(1);
        // a service's sends, in the service's own slot: read before, counted after an accepted publish, so a duplicate or a
        // refused target spends nothing (replicas racing may run a little over: the limit is generous by design)
        let service_counter = match p.origin {
            Origin::Service(name) if l.service_sends_per_window > 0 => {
                let key = format!("{}svc-sent:{{{name}}}:{window}", self.prefix);
                let sent = match self.command(redis::cmd("GET").arg(&key)).await? {
                    Value::Nil => 0,
                    v => int(&v).unwrap_or(0),
                };
                if u64::try_from(sent).unwrap_or(0) >= l.service_sends_per_window {
                    return Ok(Published::RateLimited);
                }
                Some(key)
            }
            _ => None,
        };
        let mut inv = self.publish.prepare_invoke();
        inv.key(self.key(
            p.account,
            &format!("seen:{}:{}", scope(p.origin), hex::encode(p.id)),
        ))
        .key(self.key(p.account, &format!("sent:{window}")))
        .key(&devices_key)
        .key(self.key(p.account, "online"));
        for t in &targets {
            inv.key(self.inbox_key(p.account, t));
        }
        let limit = if matches!(p.origin, Origin::Device(_)) {
            l.sends_per_window
        } else {
            0
        };
        inv.arg(p.now_ms)
            .arg(l.dedup_secs.max(1))
            .arg(limit)
            .arg(window_secs * 2)
            .arg(l.inbox_max_len.max(1))
            .arg(l.inbox_ttl_secs.max(1))
            .arg(p.message)
            .arg(p.expires_ms)
            .arg(sender);
        for t in &targets {
            inv.arg(t);
        }
        let reply = items(self.script(&inv).await?);
        if let (Some(key), Some(0)) = (&service_counter, reply.first().and_then(int)) {
            let mut pipe = redis::pipe();
            pipe.cmd("INCR")
                .arg(key)
                .ignore()
                .cmd("EXPIRE")
                .arg(key)
                .arg(window_secs * 2)
                .ignore();
            self.pipeline(&pipe).await?;
        }
        match reply.first().and_then(int) {
            Some(0) => Ok(Published::Accepted {
                devices: targets,
                offline: reply
                    .into_iter()
                    .nth(1)
                    .map(items)
                    .unwrap_or_default()
                    .iter()
                    .filter_map(text)
                    .collect(),
            }),
            Some(1) => Ok(Published::Duplicate),
            Some(2) => Ok(Published::UnknownDevice),
            Some(3) => Ok(Published::RateLimited),
            _ => Err(StoreError),
        }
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
        let mut inv = self.attach.prepare_invoke();
        inv.key(self.key(account, "devices"))
            .key(self.key(account, "online"))
            .key(self.key(account, "kinds"))
            .key(self.inbox_key(account, device))
            .arg(now_ms)
            .arg(self.forget_before(now_ms))
            .arg(lease_until_ms)
            .arg(format!("{device}|{connection}"))
            .arg(device)
            .arg(kind)
            .arg(self.forget_secs())
            .arg(self.limits.inbox_ttl_secs.max(1))
            .arg(self.limits.max_fanout.max(1));
        self.script(&inv).await.map(|_| ())
    }

    async fn detach(
        &self,
        account: &str,
        device: &str,
        connection: &str,
        now_ms: i64,
    ) -> Result<(), StoreError> {
        let mut pipe = redis::pipe();
        pipe.cmd("ZADD")
            .arg(self.key(account, "devices"))
            .arg("XX")
            .arg(now_ms)
            .arg(device)
            .ignore()
            .cmd("ZREM")
            .arg(self.key(account, "online"))
            .arg(format!("{device}|{connection}"))
            .ignore();
        self.pipeline(&pipe).await.map(|_| ())
    }

    async fn pending(
        &self,
        account: &str,
        device: &str,
        after: Option<&DeliveryId>,
        count: usize,
    ) -> Result<Vec<Entry>, StoreError> {
        // a trimmed entry comes back with no fields: it reads as `message: None`
        let from = after.map_or("0", |d| d.0.as_str());
        self.read_group(account, device, from, count).await
    }

    async fn next(
        &self,
        account: &str,
        device: &str,
        count: usize,
    ) -> Result<Vec<Entry>, StoreError> {
        self.read_group(account, device, ">", count).await
    }

    async fn reclaim(
        &self,
        account: &str,
        device: &str,
        idle_ms: u64,
        count: usize,
    ) -> Result<Vec<Entry>, StoreError> {
        let mut cmd = redis::cmd("XAUTOCLAIM");
        cmd.arg(self.inbox_key(account, device))
            .arg(GROUP)
            .arg(device)
            .arg(idle_ms)
            .arg("0-0")
            .arg("COUNT")
            .arg(count);
        let reply = match self.raw(&cmd).await {
            Ok(v) => v,
            // no inbox or no group: nothing is pending
            Err(e) if e.code() == Some("NOGROUP") => return Ok(Vec::new()),
            Err(_) => return Err(StoreError),
        };
        // [next cursor, [entries], [ids trimmed while pending]] (Redis 7)
        let mut parts = items(reply).into_iter().skip(1);
        let mut out = parse_entries(parts.next().unwrap_or(Value::Nil))?;
        out.extend(
            parts
                .next()
                .map(items)
                .unwrap_or_default()
                .iter()
                .filter_map(text)
                .map(|id| Entry {
                    delivery: DeliveryId(id),
                    message: None,
                    expires_ms: 0,
                }),
        );
        Ok(out)
    }

    async fn ack(
        &self,
        account: &str,
        device: &str,
        ids: &[DeliveryId],
    ) -> Result<u64, StoreError> {
        if ids.is_empty() {
            return Ok(0);
        }
        let inbox = self.inbox_key(account, device);
        let mut pipe = redis::pipe();
        pipe.atomic().cmd("XACK").arg(&inbox).arg(GROUP);
        for id in ids {
            pipe.arg(&id.0);
        }
        pipe.cmd("XDEL").arg(&inbox);
        for id in ids {
            pipe.arg(&id.0);
        }
        pipe.ignore();
        let reply = items(self.pipeline(&pipe).await?);
        Ok(reply
            .first()
            .and_then(int)
            .and_then(|n| u64::try_from(n).ok())
            .unwrap_or(0))
    }

    async fn trim(&self, account: &str, device: &str, min_ms: i64) -> Result<(), StoreError> {
        self.command(
            redis::cmd("XTRIM")
                .arg(self.inbox_key(account, device))
                .arg("MINID")
                .arg("=")
                .arg(min_ms.max(0)),
        )
        .await
        .map(|_| ())
    }

    async fn devices(&self, account: &str, now_ms: i64) -> Result<Vec<Device>, StoreError> {
        let devices = self.key(account, "devices");
        let mut pipe = redis::pipe();
        pipe.cmd("ZREMRANGEBYSCORE")
            .arg(&devices)
            .arg("-inf")
            .arg(format!("({}", self.forget_before(now_ms)))
            .ignore()
            .cmd("ZRANGE")
            .arg(&devices)
            .arg(0)
            .arg(-1)
            .arg("WITHSCORES")
            .cmd("ZRANGEBYSCORE")
            .arg(self.key(account, "online"))
            .arg(format!("({now_ms}"))
            .arg("+inf")
            .cmd("HGETALL")
            .arg(self.key(account, "kinds"));
        let mut reply = items(self.pipeline(&pipe).await?).into_iter();
        let seen: Vec<Value> = reply.next().map(items).unwrap_or_default();
        let online: Vec<String> = reply
            .next()
            .map(items)
            .unwrap_or_default()
            .iter()
            .filter_map(text)
            // a member is `<device>|<connection>`
            .filter_map(|m| m.rsplit_once('|').map(|(d, _)| d.to_owned()))
            .collect();
        let kinds: Vec<Value> = reply.next().map(items).unwrap_or_default();
        let kind_of = |device: &str| {
            kinds
                .chunks(2)
                .find(|p| p.first().and_then(text).as_deref() == Some(device))
                .and_then(|p| p.get(1).and_then(text))
                .unwrap_or_default()
        };
        // RESP2 gives a flat [member, score, ...]; RESP3 gives [[member, score], ...]
        let flat: Vec<Value> = if seen.first().is_some_and(|v| matches!(v, Value::Array(_))) {
            seen.into_iter().flat_map(items).collect()
        } else {
            seen
        };
        Ok(flat
            .chunks(2)
            .filter_map(|p| {
                let device = p.first().and_then(text)?;
                Some(Device {
                    kind: kind_of(&device),
                    online: online.contains(&device),
                    last_seen_ms: p.get(1).and_then(int).unwrap_or(0),
                    device,
                })
            })
            .collect())
    }
}
