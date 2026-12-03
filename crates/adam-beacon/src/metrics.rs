//! The instruments, on the repository's OTLP pipeline (`adam_service::telemetry`): with an endpoint they go to the
//! collector, without one they are no-ops.
//!
//! The label set is closed and holds nothing a person or a service wrote: `origin` is `device` or `service`, `outcome` is
//! `accepted`, `duplicate` or a refusal's word ([`adam_beacon_wire::Refusal::as_str`]), a delivery's outcome is
//! `delivered`, `expired` or `lost`, `operation` is a fixed word of the code. Never an account, a device, a topic or a payload.

use opentelemetry::KeyValue;
use opentelemetry::metrics::{Counter, UpDownCounter};

/// The instruments.
#[derive(Clone)]
pub struct Metrics {
    messages: Counter<u64>,
    deliveries: Counter<u64>,
    connections: UpDownCounter<i64>,
    store_failures: Counter<u64>,
}

impl Default for Metrics {
    fn default() -> Self {
        Self::new()
    }
}

impl Metrics {
    /// Create the instruments on the global meter, which `adam_service` installed (or the no-op one).
    #[must_use]
    pub fn new() -> Self {
        let meter = opentelemetry::global::meter("another-relay");
        Self {
            messages: meter
                .u64_counter("relay_messages_total")
                .with_description("Messages asked of the relay, by origin and outcome")
                .build(),
            deliveries: meter
                .u64_counter("relay_deliveries_total")
                .with_description(
                    "Inbox entries handed to a connection, dropped as expired, or found trimmed",
                )
                .build(),
            connections: meter
                .i64_up_down_counter("relay_connections_active")
                .with_description("Open device connections")
                .build(),
            store_failures: meter
                .u64_counter("relay_store_failures_total")
                .with_description("Calls to the store that failed, by operation")
                .build(),
        }
    }

    /// One send.
    pub fn message(&self, origin: &'static str, outcome: &'static str) {
        self.messages.add(
            1,
            &[
                KeyValue::new("origin", origin),
                KeyValue::new("outcome", outcome),
            ],
        );
    }

    /// `n` deliveries with one outcome.
    pub fn deliveries(&self, outcome: &'static str, n: u64) {
        if n > 0 {
            self.deliveries.add(n, &[KeyValue::new("outcome", outcome)]);
        }
    }

    /// A store call failed.
    pub fn store_failure(&self, operation: &'static str) {
        self.store_failures
            .add(1, &[KeyValue::new("operation", operation)]);
    }

    /// A connection opened; dropping the guard counts it closed.
    #[must_use]
    pub fn connection(&self) -> ConnectionGuard {
        self.connections.add(1, &[]);
        ConnectionGuard(self.connections.clone())
    }
}

/// Keeps `relay_connections_active` honest on every exit.
pub struct ConnectionGuard(UpDownCounter<i64>);

impl Drop for ConnectionGuard {
    fn drop(&mut self) {
        self.0.add(-1, &[]);
    }
}
