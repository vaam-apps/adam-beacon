//! The store port's conformance suite (`testkit::conformance`): the in-memory store always; the Redis adapter against a
//! real Redis at `ANOTHER_TEST_REDIS_URL` (default `redis://127.0.0.1:6379/`), and against a Redis cluster at
//! `ANOTHER_TEST_REDIS_CLUSTER_URL`. CI (`tools/ci/services.sh`, mode `local`) starts both, sets both URLs and sets
//! `ANOTHER_TEST_REQUIRE_REDIS`.
//!
//! - A URL that is **set** and does not answer fails the test.
//! - With no Redis at the default single-node URL, the test prints `SKIPPED` and passes, unless `ANOTHER_TEST_REQUIRE_REDIS`
//!   is set; with no cluster URL, the cluster test does the same unless `ANOTHER_TEST_REQUIRE_REDIS_CLUSTER` is set.

use std::time::Duration;

use adam_beacon::redis_store::RedisStore;
use adam_beacon::testkit::{MemoryStore, conformance, conformance_limits};
use redis::Value;

fn run_id() -> String {
    format!(
        "t{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    )
}

#[tokio::test]
async fn the_memory_store_conforms() {
    let store = MemoryStore::new(conformance_limits());
    conformance(store.as_ref(), "mem").await;
}

async fn redis(
    url_var: &str,
    require_var: &str,
    default: Option<&str>,
    cluster: bool,
) -> Option<RedisStore> {
    let url = match (std::env::var(url_var), default) {
        (Ok(url), _) => url,
        (Err(_), Some(d)) => d.to_owned(),
        (Err(_), None) => {
            assert!(
                std::env::var(require_var).is_err(),
                "{require_var} is set and {url_var} is not"
            );
            eprintln!("SKIPPED: no {url_var}; the Redis adapter was NOT tested");
            return None;
        }
    };
    let given = std::env::var(url_var).is_ok();
    let prefix = format!("relay-test-{}:", std::process::id());
    match RedisStore::connect(
        &url,
        &prefix,
        Duration::from_millis(1000),
        None,
        cluster,
        conformance_limits(),
    )
    .await
    {
        Ok(store) => Some(store),
        Err(_) => {
            assert!(
                !given && std::env::var(require_var).is_err(),
                "Redis does not answer at {url} ({url_var} or {require_var} is set)"
            );
            eprintln!("SKIPPED: no Redis at {url}; the Redis adapter was NOT tested");
            None
        }
    }
}

#[tokio::test]
async fn the_redis_store_conforms() {
    let Some(store) = redis(
        "ANOTHER_TEST_REDIS_URL",
        "ANOTHER_TEST_REQUIRE_REDIS",
        Some("redis://127.0.0.1:6379/"),
        false,
    )
    .await
    else {
        return;
    };
    let run = run_id();
    conformance(&store, &run).await;
    // every key of an account is in its slot, and an inbox has a time to live
    let inbox = store.inbox_key(&format!("{run}-one"), "dev-b");
    assert!(inbox.contains(&format!("{{{run}-one}}")), "{inbox}");
    let Value::Int(ttl) = store.command(redis::cmd("TTL").arg(&inbox)).await.unwrap() else {
        panic!("TTL is an integer");
    };
    assert!((1..=3600).contains(&ttl), "the inbox's TTL is {ttl}");
}

#[tokio::test]
async fn the_redis_store_conforms_on_a_cluster() {
    let Some(store) = redis(
        "ANOTHER_TEST_REDIS_CLUSTER_URL",
        "ANOTHER_TEST_REQUIRE_REDIS_CLUSTER",
        None,
        true,
    )
    .await
    else {
        return;
    };
    conformance(&store, &run_id()).await;
}

/// A wake-up published by one replica's hub reaches a connection registered on another's (ADR-0073 decision 5), and so
/// does a takeover by a newer connection of the same device (decision 6), through Redis pub/sub.
#[tokio::test]
async fn a_wake_up_crosses_replicas_through_redis() {
    use adam_beacon::hub::{Hub, listen};
    let Some(store) = redis(
        "ANOTHER_TEST_REDIS_URL",
        "ANOTHER_TEST_REQUIRE_REDIS",
        Some("redis://127.0.0.1:6379/"),
        false,
    )
    .await
    else {
        return;
    };
    let url = std::env::var("ANOTHER_TEST_REDIS_URL")
        .unwrap_or_else(|_| "redis://127.0.0.1:6379/".to_owned());
    let channel = format!("relay-test-{}:wake", run_id());
    let here = Hub::with_bus(store.clone(), channel.clone());
    let there = Hub::with_bus(store, channel.clone());
    tokio::spawn(listen(url, None, channel, there.clone()));
    let woken = there.register("acct", "dev-b", "c1").await;
    // the subscription is made in the background: publish until it is heard, for at most five seconds
    let heard = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            here.wake("acct", &["dev-b".to_owned()]).await;
            if tokio::time::timeout(Duration::from_millis(100), woken.notified())
                .await
                .is_ok()
            {
                return;
            }
        }
    })
    .await;
    assert!(
        heard.is_ok(),
        "the other replica's connection was never woken"
    );
    assert!(!woken.replaced(), "a wake-up is not a takeover");
    // a newer connection of the same device on this replica takes over the one on the other
    here.takeover("acct", "dev-b", "c2").await;
    tokio::time::timeout(Duration::from_secs(5), async {
        while !woken.replaced() {
            woken.notified().await;
        }
    })
    .await
    .expect("the older connection is told it was replaced");
}
