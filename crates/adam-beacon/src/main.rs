//! another-relay. One YAML file (`--config`, `--check`), no environment variable but the ones it names. Three listeners: the
//! edge's (devices), the services' (when `internal` is set) and the probes'.

use std::sync::Arc;
use std::time::Duration;

use adam_beacon::config::{Config, FileConfig};
use adam_beacon::http::{Internal, device_router, internal_router, probes_router};
use adam_beacon::hub::{Hub, listen};
use adam_beacon::ports::{NoPush, SystemClock};
use adam_beacon::redis_store::RedisStore;
use adam_beacon::relay::Relay;
use adam_service::config::startup::{Invocation, settings_or_exit};
use anyhow::{Context, Result, anyhow};
use tokio::net::TcpListener;
use tokio::sync::watch;

const SERVICE: &str = "another-relay";

/// How long a drain waits, not ready, before the listeners stop: open connections have closed (1001) and the load balancer
/// has moved away.
const DRAIN: Duration = Duration::from_secs(5);

async fn run(config: Config) -> Result<()> {
    let store = RedisStore::connect(
        config.redis_url.expose(),
        &config.redis_prefix,
        config.redis_timeout,
        config.redis_ca.clone(),
        config.redis_cluster,
        config.limits.store,
    )
    .await
    .map_err(|_| anyhow!("the Redis store did not answer at start"))?;
    let channel = format!("{}wake", config.redis_prefix);
    let hub = Hub::with_bus(store.clone(), channel.clone());
    tokio::spawn(listen(
        config.redis_url.expose().to_owned(),
        config.redis_ca.clone(),
        channel,
        hub.clone(),
    ));
    let relay = Relay::new(
        Arc::new(store),
        hub,
        Arc::new(NoPush),
        Arc::new(SystemClock),
        config.limits,
    );

    let (stop_tx, stop_rx) = watch::channel(false);
    let stopped = |mut rx: watch::Receiver<bool>| async move {
        let _ = rx.wait_for(|stop| *stop).await;
    };
    let draining = relay.clone();
    tokio::spawn(async move {
        adam_service::serve::shutdown_signal().await;
        draining.drain();
        tracing::info!("draining: not ready, connections closed; the listeners stop next");
        tokio::time::sleep(DRAIN).await;
        let _ = stop_tx.send(true);
    });

    let device = TcpListener::bind(config.device_addr)
        .await
        .with_context(|| format!("binding {}", config.device_addr))?;
    let probes = TcpListener::bind(config.probes_addr)
        .await
        .with_context(|| format!("binding {}", config.probes_addr))?;
    tracing::info!(addr = %config.device_addr, "another-relay up");
    let device = adam_service::serve::serve_listener(
        config.base_path.nest(device_router(relay.clone())),
        device,
        stopped(stop_rx.clone()),
    );
    let probes = adam_service::serve::serve_listener(
        probes_router(relay.clone(), &config.catalog),
        probes,
        stopped(stop_rx.clone()),
    );
    let internal = async {
        let Some(internal) = &config.internal else {
            return Ok(());
        };
        let listener = TcpListener::bind(internal.addr)
            .await
            .with_context(|| format!("binding {}", internal.addr))?;
        adam_service::serve::serve_listener(
            config.base_path.nest(internal_router(Arc::new(Internal {
                relay: relay.clone(),
                callers: internal.callers.clone(),
            }))),
            listener,
            stopped(stop_rx.clone()),
        )
        .await
        .context("serving the internal listener")
    };
    let (device, probes, internal) = tokio::join!(device, probes, internal);
    device.context("serving the device listener")?;
    probes.context("serving the probes")?;
    internal
}

#[tokio::main]
async fn main() -> std::process::ExitCode {
    let invocation = match Invocation::from_env() {
        Ok(invocation) => invocation,
        Err(error) => {
            eprintln!("{SERVICE}: {error}");
            return std::process::ExitCode::from(2);
        }
    };
    // One TLS provider for the process, aws-lc-rs, installed before anything dials: its default groups put the hybrid
    // X25519MLKEM768 first (tests/pq_tls.rs). A provider that is already installed is a bug, so this stops.
    if rustls::crypto::aws_lc_rs::default_provider()
        .install_default()
        .is_err()
    {
        eprintln!("{SERVICE}: a TLS provider was installed before start");
        return std::process::ExitCode::from(2);
    }
    let config = settings_or_exit::<FileConfig, Config>(SERVICE, &invocation, Config::from_file);
    let _guard = config.telemetry.init(SERVICE);
    match run(config).await {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            tracing::error!(error = %format!("{error:#}"), "another-relay stopped");
            std::process::ExitCode::FAILURE
        }
    }
}
