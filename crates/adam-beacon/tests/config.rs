//! The configuration file (ADR-0053): the chart's default and the local stack's file load; each rule refuses what it should
//! and names the key; the catalogue is public and its default is the golden document (ADR-0070).

use std::path::Path;

use adam_beacon::config::{Config, FileConfig};
use adam_beacon::http::probes_router;
use adam_beacon::hub::Hub;
use adam_beacon::ports::{NoPush, SystemClock};
use adam_beacon::relay::Relay;
use adam_beacon::testkit::MemoryStore;
use adam_service::catalog::Catalog;
use adam_service::catalog::testing::{assert_golden, chart_section};
use adam_service::config::file::{FileError, ProcessResolver, load_str};

const LOCAL: &str = include_str!("fixtures/local-stack.yaml");

fn chart_config() -> String {
    let values: serde_yaml_ng::Value = serde_yaml_ng::from_str(
        &std::fs::read_to_string(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../charts/adam-beacon/values.yaml"
        ))
        .unwrap(),
    )
    .unwrap();
    serde_yaml_ng::to_string(&values["config"]).unwrap()
}

/// `text` with its Redis URL file in a temporary directory.
fn load(text: &str) -> Result<Config, Vec<FileError>> {
    let dir = std::env::temp_dir().join(format!("relay-config-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let url = dir.join("url");
    std::fs::write(&url, "redis://127.0.0.1:6379/\n").unwrap();
    let text = text.replace("/etc/another-relay/redis/url", url.to_str().unwrap());
    load_str::<FileConfig>("test.yaml", &text, &ProcessResolver)
        .and_then(|loaded| Config::from_file(&loaded))
}

fn errors_of(text: &str) -> String {
    load(text)
        .expect_err("refused")
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n")
}

#[test]
fn the_charts_default_and_the_local_file_load() {
    let chart = load(&chart_config()).expect("the chart's config loads");
    assert!(
        chart.internal.is_none(),
        "no services are admitted by default"
    );
    assert_eq!(chart.redis_prefix, "relay:");
    assert_eq!(chart.limits.store.inbox_max_len, 200);
    assert_eq!(
        chart.limits.store.dedup_secs, 600,
        "a ten-minute once-only window"
    );
    assert_eq!(chart.limits.store.service_sends_per_window, 6000);
    let local = load(LOCAL).expect("the local file loads");
    assert!(local.redis_cluster);
    assert_eq!(local.device_addr.port(), 8500);
}

/// The chart's config with `yaml` merged over it, key by key at the top level.
fn changed(yaml: &str) -> String {
    let mut base: serde_yaml_ng::Value = serde_yaml_ng::from_str(&chart_config()).unwrap();
    let change: serde_yaml_ng::Value = serde_yaml_ng::from_str(yaml).unwrap();
    for (k, v) in change.as_mapping().unwrap() {
        match (base.get_mut(k), v) {
            (Some(serde_yaml_ng::Value::Mapping(b)), serde_yaml_ng::Value::Mapping(c)) => {
                for (ck, cv) in c {
                    b.insert(ck.clone(), cv.clone());
                }
            }
            _ => {
                base.as_mapping_mut().unwrap().insert(k.clone(), v.clone());
            }
        }
    }
    serde_yaml_ng::to_string(&base).unwrap()
}

#[test]
fn every_rule_names_its_key() {
    for (change, key) in [
        ("limits: { inboxMaxLen: 0 }", "limits.inboxMaxLen"),
        ("limits: { sendsPerMinute: 0 }", "limits.sendsPerMinute"),
        (
            "limits: { serviceSendsPerMinute: 0 }",
            "limits.serviceSendsPerMinute",
        ),
        ("listen: { devicePort: 0 }", "listen.devicePort"),
        ("redis: { keyPrefix: 'a{b' }", "redis.keyPrefix"),
        ("redis: { timeoutMs: 0 }", "redis.timeoutMs"),
        (
            "internal: { auth: { jwksUrl: 'http://idp/jwks', issuer: i, audience: another-relay }, callers: [svc:x] }",
            "internal",
        ),
        ("internal: { callers: [commerce] }", "internal.callers[0]"),
        ("internal: { callers: [] }", "internal.callers"),
        (
            "limits: { maxTtlSecs: 100, maxAgeSecs: 10 }",
            "limits.maxTtlSecs",
        ),
        ("surprise: 1", "surprise"),
    ] {
        let errors = errors_of(&changed(change));
        assert!(errors.contains(key), "{key} not named in:\n{errors}");
    }
}

#[test]
fn a_service_list_is_read() {
    let text = changed("internal: { callers: [svc:commerce, svc:usage] }");
    let config = load(&text).unwrap();
    let internal = config.internal.unwrap();
    assert_eq!(internal.callers, vec!["svc:commerce", "svc:usage"]);
    assert_eq!(internal.addr.port(), 8501);
}

fn chart_catalog() -> Catalog {
    Catalog::from_section(&chart_section(Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../charts/adam-beacon/values.yaml"
    ))))
    .expect("the chart's default catalogue passes its own rules")
}

#[test]
fn the_charts_default_catalogue_is_the_golden_document() {
    assert_golden(
        &chart_catalog(),
        Path::new(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/golden/api-catalog.json"
        )),
    );
}

#[tokio::test]
async fn the_probe_listener_serves_the_catalogue_and_readiness_fails_while_draining() {
    let limits = adam_beacon::config::Limits::default();
    let relay = Relay::new(
        MemoryStore::new(limits.store),
        Hub::local(),
        std::sync::Arc::new(NoPush),
        std::sync::Arc::new(SystemClock),
        limits,
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let router = probes_router(relay.clone(), &chart_catalog());
    tokio::spawn(async move { axum::serve(listener, router).await });
    let get = |path: &'static str| async move {
        reqwest::get(format!("http://{addr}{path}")).await.unwrap()
    };
    let catalog = get("/.well-known/api-catalog").await;
    assert_eq!(catalog.status(), 200);
    assert!(
        catalog.headers()["content-type"]
            .to_str()
            .unwrap()
            .contains("rfc9727")
    );
    assert_eq!(get("/healthz").await.status(), 200);
    assert_eq!(get("/readyz").await.status(), 200);
    relay.drain();
    assert_eq!(get("/readyz").await.status(), 503);
    assert_eq!(get("/healthz").await.status(), 200);
}
