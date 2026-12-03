//! Process configuration (ADR-0050, ADR-0053): one YAML file, `--config`; no environment variable is read but the ones the
//! file names. A secret is a reference (`{ file }` or `{ env }`), resolved once at start.
//!
//! ```yaml
//! listen: { devicePort: 8500, internalPort: 8501, probesPort: 8502 }
//! redis: { mode: cluster, url: { file: /etc/another-relay/redis/uri }, caFile: /etc/another-relay/redis-ca/ca.crt, keyPrefix: "relay:" }
//! internal:                                   # absent: no internal listener, no service publishes
//!   callers: [svc:notifier, svc:usage]         # the services that may notify a person's devices, by their service stamp
//! limits: { maxPayloadBytes: 16384, maxTtlSecs: 604800, inboxMaxLen: 200, maxFanout: 16, sendsPerMinute: 120 }
//! telemetry: { logFormat: json }
//! catalog: { baseUrl: https://api.example, apis: [...] }
//! ```

use std::net::SocketAddr;
use std::time::Duration;

use adam_beacon_wire::valid_name;
use adam_service::catalog::{Catalog, CatalogSection};
use adam_service::config::file::{FileError, Loaded, Rules, SecretRef, SecretString, Secrets};
use adam_service::config::startup::{TelemetrySection, TelemetrySettings};
use schemars::JsonSchema;
use serde::Deserialize;

use crate::ports::StoreLimits;

/// The file.
#[derive(Clone, Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct FileConfig {
    /// The three listeners.
    #[serde(default)]
    pub listen: ListenSection,
    /// The store.
    pub redis: RedisSection,
    /// The internal listener, for the backend's services. Absent: it is not opened.
    pub internal: Option<InternalSection>,
    /// The limits.
    #[serde(default)]
    pub limits: LimitsSection,
    /// Logs, traces, metrics.
    #[serde(default)]
    pub telemetry: TelemetrySection,
    /// What `/.well-known/api-catalog` publishes (ADR-0070), on the probe listener.
    pub catalog: CatalogSection,
}

/// `listen`.
#[derive(Clone, Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ListenSection {
    /// The edge's listener: the devices' WebSocket and sends, with the edge's identity headers (default 8500).
    pub device_port: Option<u16>,
    /// The services' listener (default 8501).
    pub internal_port: Option<u16>,
    /// `/healthz`, `/readyz`, `/.well-known/api-catalog` (default 8502).
    pub probes_port: Option<u16>,
    /// The path the device and internal routes are served under (default `/`): `/relay/v1/...`
    /// becomes `{basePath}/relay/v1/...`. The probe listener does not move.
    pub base_path: Option<String>,
}

/// `redis`.
#[derive(Clone, Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct RedisSection {
    /// The URL, which holds the password: a reference.
    pub url: SecretRef,
    /// `single` (default) or `cluster`: the URL is then a seed node of a Redis cluster.
    #[serde(default)]
    pub mode: RedisMode,
    /// A PEM file of the CA that signs a `rediss://` server's certificate.
    pub ca_file: Option<String>,
    /// Put before every key (default `relay:`), so a shared Redis keeps the relay's keys apart.
    pub key_prefix: Option<String>,
    /// The response timeout of every call, milliseconds (default 500).
    pub timeout_ms: Option<u64>,
}

/// How Redis is deployed.
#[derive(Clone, Copy, Debug, Default, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum RedisMode {
    /// One node.
    #[default]
    Single,
    /// A Redis cluster.
    Cluster,
}

/// `internal`.
#[derive(Clone, Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct InternalSection {
    /// The client ids (`svc:...`) admitted, by their service stamp (ADR-0075: no token). Every other caller is a 403;
    /// the NetworkPolicy of the internal port names the same services' pods.
    pub callers: Vec<String>,
}

/// `limits`.
#[derive(Clone, Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct LimitsSection {
    /// The largest payload, bytes (default 16384): signalling and notifications, not files.
    pub max_payload_bytes: Option<usize>,
    /// The longest a message may wait, seconds (default 604800, a week). A sender's longer ttl is cut to it.
    pub max_ttl_secs: Option<u32>,
    /// How long an inbox nobody writes to or reads lives, and the oldest entry a connection keeps, seconds (default 604800).
    pub max_age_secs: Option<u64>,
    /// The most messages an inbox keeps (default 200); older ones are trimmed and reported as a gap.
    pub inbox_max_len: Option<u64>,
    /// The most devices an account keeps registered, and so the most one message is written for (default 16). When
    /// another device connects, the least recently seen is forgotten.
    pub max_fanout: Option<usize>,
    /// The most messages a person's devices send in a minute (default 120).
    pub sends_per_minute: Option<u64>,
    /// The most messages one service sends in a minute, over every account (default 6000): generous, so a service in a
    /// loop cannot fill the Redis the edge shares.
    pub service_sends_per_minute: Option<u64>,
    /// How long a message id is remembered for once-only publish, seconds (default 600): long enough for a sender's
    /// retries, short enough that the ids of one account at the send limit stay about 1,200 keys (ADR-0073, memory).
    pub dedup_secs: Option<u64>,
    /// A device not seen for this many days is forgotten (default 30).
    pub forget_device_days: Option<u64>,
    /// How often an open connection renews its presence, seconds (default 30); it is online for 2.5 times this.
    pub presence_secs: Option<u64>,
    /// How often an open connection reads its inbox when nothing woke it, milliseconds (default 5000).
    pub poll_ms: Option<u64>,
    /// The largest frame a device sends, bytes (default 64 KiB).
    pub max_frame_bytes: Option<usize>,
}

impl Secrets for FileConfig {
    fn secrets(&self) -> Vec<(&'static str, &SecretRef)> {
        vec![("redis.url", &self.redis.url)]
    }
}

impl Rules for FileConfig {
    fn rules(&self) -> Vec<FileError> {
        let mut errors = self.catalog.rules("catalog");
        errors.extend(adam_service::base_path::BasePath::rules(
            "listen.basePath",
            self.listen.base_path.as_deref(),
        ));
        for (key, port) in [
            ("listen.devicePort", self.listen.device_port),
            ("listen.internalPort", self.listen.internal_port),
            ("listen.probesPort", self.listen.probes_port),
        ] {
            if port == Some(0) {
                errors.push(FileError::rule(
                    key,
                    "expected a whole number between 1 and 65535",
                ));
            }
        }
        if self
            .redis
            .key_prefix
            .as_deref()
            .is_some_and(|p| p.contains(['{', '}', ' ']))
        {
            errors.push(FileError::rule(
                "redis.keyPrefix",
                "must hold no brace and no space: the account's hash tag follows it",
            ));
        }
        if self.redis.timeout_ms == Some(0) {
            errors.push(FileError::rule("redis.timeoutMs", "expected at least 1"));
        }
        let l = &self.limits;
        for (key, zero) in [
            ("limits.maxPayloadBytes", l.max_payload_bytes == Some(0)),
            ("limits.maxTtlSecs", l.max_ttl_secs == Some(0)),
            ("limits.maxAgeSecs", l.max_age_secs == Some(0)),
            ("limits.inboxMaxLen", l.inbox_max_len == Some(0)),
            ("limits.maxFanout", l.max_fanout == Some(0)),
            ("limits.dedupSecs", l.dedup_secs == Some(0)),
            ("limits.sendsPerMinute", l.sends_per_minute == Some(0)),
            (
                "limits.serviceSendsPerMinute",
                l.service_sends_per_minute == Some(0),
            ),
            ("limits.forgetDeviceDays", l.forget_device_days == Some(0)),
            ("limits.presenceSecs", l.presence_secs == Some(0)),
            ("limits.pollMs", l.poll_ms == Some(0)),
            ("limits.maxFrameBytes", l.max_frame_bytes == Some(0)),
        ] {
            if zero {
                errors.push(FileError::rule(key, "expected a number above zero"));
            }
        }
        if u64::from(l.max_ttl_secs.unwrap_or(604_800)) > l.max_age_secs.unwrap_or(604_800) {
            errors.push(FileError::rule(
                "limits.maxTtlSecs",
                "must not be longer than limits.maxAgeSecs: the inbox would go before the message",
            ));
        }
        if let Some(internal) = &self.internal {
            if internal.callers.is_empty() {
                errors.push(FileError::rule(
                    "internal.callers",
                    "name at least one service, or leave `internal` out",
                ));
            }
            for (n, caller) in internal.callers.iter().enumerate() {
                if !caller.starts_with("svc:") || !valid_name(caller) {
                    errors.push(FileError::rule(
                        format!("internal.callers[{n}]"),
                        "expected a service's client id, `svc:<name>`",
                    ));
                }
            }
        }
        errors
    }
}

/// The relay's limits, resolved.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    /// The largest payload.
    pub max_payload: usize,
    /// The longest ttl, seconds.
    pub max_ttl_secs: u32,
    /// The oldest entry a connection keeps, milliseconds.
    pub max_age_ms: i64,
    /// How often an open connection renews its presence.
    pub presence: Duration,
    /// How often it reads its inbox unwoken.
    pub poll: Duration,
    /// The largest frame up.
    pub max_frame: usize,
    /// What the store keeps itself.
    pub store: StoreLimits,
}

impl Default for Limits {
    fn default() -> Self {
        LimitsSection::default().resolve()
    }
}

impl LimitsSection {
    /// The values, with the defaults.
    #[must_use]
    pub fn resolve(&self) -> Limits {
        let max_age = self.max_age_secs.unwrap_or(604_800);
        Limits {
            max_payload: self.max_payload_bytes.unwrap_or(16 << 10),
            max_ttl_secs: self.max_ttl_secs.unwrap_or(604_800),
            max_age_ms: i64::try_from(max_age.saturating_mul(1000)).unwrap_or(i64::MAX),
            presence: Duration::from_secs(self.presence_secs.unwrap_or(30)),
            poll: Duration::from_millis(self.poll_ms.unwrap_or(5000)),
            max_frame: self.max_frame_bytes.unwrap_or(64 << 10),
            store: StoreLimits {
                inbox_max_len: self.inbox_max_len.unwrap_or(200),
                inbox_ttl_secs: max_age,
                max_fanout: self.max_fanout.unwrap_or(16),
                dedup_secs: self.dedup_secs.unwrap_or(600),
                sends_per_window: self.sends_per_minute.unwrap_or(120),
                service_sends_per_window: self.service_sends_per_minute.unwrap_or(6000),
                window_secs: 60,
                forget_device_ms: i64::try_from(
                    self.forget_device_days
                        .unwrap_or(30)
                        .saturating_mul(86_400_000),
                )
                .unwrap_or(i64::MAX),
            },
        }
    }
}

/// The internal listener's settings.
#[derive(Clone, Debug)]
pub struct Internal {
    /// Who is admitted.
    pub callers: Vec<String>,
    /// Where it listens.
    pub addr: SocketAddr,
}

/// Everything `main` needs.
#[derive(Clone, Debug)]
pub struct Config {
    /// The edge's listener.
    pub device_addr: SocketAddr,
    /// The probes.
    pub probes_addr: SocketAddr,
    /// The services' listener, when there is one.
    pub internal: Option<Internal>,
    /// The Redis URL (holds a password).
    pub redis_url: SecretString,
    /// Whether Redis is a cluster.
    pub redis_cluster: bool,
    /// The CA of a `rediss://` Redis, read.
    pub redis_ca: Option<Vec<u8>>,
    /// The key prefix.
    pub redis_prefix: String,
    /// The Redis timeout.
    pub redis_timeout: Duration,
    /// The limits.
    pub limits: Limits,
    /// Logs, traces, metrics.
    pub telemetry: TelemetrySettings,
    /// The catalogue.
    pub catalog: Catalog,
    /// Where the device and internal routes are served (`listen.basePath`).
    pub base_path: adam_service::base_path::BasePath,
}

fn any(port: u16) -> SocketAddr {
    SocketAddr::from(([0, 0, 0, 0], port))
}

impl Config {
    /// From a loaded file.
    ///
    /// # Errors
    /// Every rule a section breaks.
    pub fn from_file(loaded: &Loaded<FileConfig>) -> Result<Self, Vec<FileError>> {
        let f = &loaded.config;
        let mut errors = Vec::new();
        let base_path =
            adam_service::base_path::BasePath::parse(f.listen.base_path.as_deref().unwrap_or("/"))
                .unwrap_or_default();
        let catalog = match base_path.catalog(&f.catalog).build() {
            Ok(c) => Some(c),
            Err(faults) => {
                errors.extend(faults);
                None
            }
        };
        let redis_url = loaded.secret("redis.url").cloned();
        if redis_url.is_none() {
            errors.push(FileError::rule("redis.url", "was not resolved"));
        }
        let redis_ca = match &f.redis.ca_file {
            None => None,
            Some(path) => match std::fs::read(path) {
                Ok(pem) => Some(pem),
                Err(_) => {
                    errors.push(FileError::rule("redis.caFile", "cannot be read"));
                    None
                }
            },
        };
        let (Some(catalog), Some(redis_url)) = (catalog, redis_url) else {
            return Err(errors);
        };
        if !errors.is_empty() {
            return Err(errors);
        }
        Ok(Self {
            device_addr: any(f.listen.device_port.unwrap_or(8500)),
            probes_addr: any(f.listen.probes_port.unwrap_or(8502)),
            internal: f.internal.as_ref().map(|i| Internal {
                callers: i.callers.clone(),
                addr: any(f.listen.internal_port.unwrap_or(8501)),
            }),
            redis_url,
            redis_cluster: f.redis.mode == RedisMode::Cluster,
            redis_ca,
            redis_prefix: f
                .redis
                .key_prefix
                .clone()
                .unwrap_or_else(|| "relay:".to_owned()),
            redis_timeout: Duration::from_millis(f.redis.timeout_ms.unwrap_or(500)),
            limits: f.limits.resolve(),
            telemetry: TelemetrySettings::from_section(&f.telemetry),
            catalog,
            base_path,
        })
    }
}
