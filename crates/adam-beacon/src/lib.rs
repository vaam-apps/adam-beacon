//! another-relay (ADR-0073): durable messages between a person's own devices, and from the backend's services to them.
//!
//! The edge (ADR-0068) checks every device's signature and opens the device's WebSocket to the relay with its identity; the
//! relay keeps each device's messages in a Redis stream until the device acknowledges them. A device that reconnects gets
//! what it missed. The payload is opaque bytes: the relay reads only the small envelope it writes itself.
//!
//! | Module | What |
//! |---|---|
//! | [`config`] | the YAML file (ADR-0050, ADR-0053) |
//! | [`ports`] | the store, the clock, the push port |
//! | [`redis_store`] | the store over Redis Streams |
//! | [`testkit`] | the in-memory store, fakes, and the store's conformance suite |
//! | [`hub`] | wake-ups, in-process and across replicas through Redis pub/sub |
//! | [`relay`] | the rules of a send, and the edge's identity |
//! | [`session`] | one device's WebSocket |
//! | [`http`] | the three listeners |
//! | [`metrics`] | the instruments |

pub mod config;
pub mod http;
pub mod hub;
pub mod metrics;
pub mod ports;
pub mod redis_store;
pub mod relay;
pub mod session;
pub mod testkit;
