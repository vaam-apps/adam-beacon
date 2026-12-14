# adam-beacon

The relay of the Another and Adam services. The crate, the library and the binary are `adam-beacon`; on the wire and in telemetry it is still
`another-relay` (the audience, the service name, the meter).

Carries messages between a person's own devices, and from named services to them
(ADR-0073,
Proposed). Each device has an inbox, a Redis stream, that keeps its messages until the device acknowledges them. A device
that was offline gets what it missed when it reconnects. The payload is opaque bytes: the relay reads only the envelope it
writes itself.

Devices reach the relay only through the edge (ADR-0068).
The frames are [`adam-beacon-wire`](../adam-beacon-wire/README.md). The device SDK, `another-relay-client`, lives in the maintainers'
monorepo and depends on that crate by a pinned revision of this repository.

No push adapter exists yet: `NoPush` is wired, and nothing wakes an offline device through APNs, FCM or Web Push. A device
reads its inbox when it reconnects (`src/ports.rs:239`).

## Image

Each release `adam-beacon-vX.Y.Z` publishes `ghcr.io/vaam-apps/adam-beacon:X.Y.Z` (and `:X.Y`), signed by digest with keyless
cosign. Deploy a release, pinned by digest, and verify that digest first ([the repository's README](../../README.md#run-it)).
The entrypoint is `adam-beacon`; it runs as user 65532.

## Listeners

| Port | Who reaches it | Routes |
|---|---|---|
| 8500 | the edge's pods only, by a NetworkPolicy the chart requires (`templates/validate.yaml` refuses to render without one that names pods): the relay trusts their `x-edge-verified`, `x-edge-sub`, `x-edge-device` and `x-edge-kind` | `GET /relay/v1/connect`: a device's WebSocket, opened by the edge in its `websocket` upstream mode. `POST /relay/v1/messages`: a send, one frame of `application/vnd.another.relay+cbor` |
| 8501 | the services `internal.callers` names, with their service stamp (`x-edge-sub: svc:<name>`, `x-edge-kind: svc`; no token, ADR-0075); the NetworkPolicy names the same services' pods | `POST /internal/v1/notify`: a service's message to a person's devices, JSON |
| 8502 | the kubelet; anyone, for the catalogue | `/healthz`, `/readyz` (fails only while draining), `/.well-known/api-catalog` |

A refusal over HTTP is JSON, `{"error": "<word>"}`, with these statuses:

| Word | Status | Why |
|---|---|---|
| `malformed` | 400 | the frame or the JSON could not be read |
| `bad_topic` | 400 | the topic is not 1 to 64 bytes of `[a-z0-9._-]` |
| `bad_target`, `bad_ttl` | 400 | the device id is not one, or the ttl is 0 |
| `unknown_device` | 404 | the target device never connected, or was forgotten (30 days unseen) |
| `too_many_devices` | 409 | the account has more devices than `limits.maxFanout` |
| `too_large` | 413 | the payload is over `limits.maxPayloadBytes` |
| `rate_limited` | 429 | the account's devices sent more than `limits.sendsPerMinute`, or the service more than `limits.serviceSendsPerMinute`; `Retry-After: 60` |
| `unavailable` | 503 | Redis did not answer |
| `unauthorized`, `forbidden` | 401, 403 | no identity from the edge, a token, or a service stamp that is not a listed service's |

## The internal listener

```sh
curl -X POST http://adam-beacon:8501/internal/v1/notify -H "x-edge-verified: 1" -H "x-edge-sub: svc:notifier" -H "x-edge-kind: svc" \
  -H 'content-type: application/json' \
  -d '{"id":"00112233445566778899aabbccddeeff","account":"<sub>","topic":"app.event.created","ttlSecs":3600,"payload":"e30"}'
# {"status":"accepted","devices":2}
```

`id` is 32 hex digits the service chooses: the same id twice is one message (`"status":"duplicate"`). `device` names one
device; without it every device of the account receives. `payload` is base64url without padding.

## Configuration

One YAML file, `--config` (ADR-0053); `--check` checks it and exits. The chart's `config` block is the full list with
comments ([`charts/adam-beacon/values.yaml`](../../charts/adam-beacon/values.yaml)); a file for a local stack is
[`tests/fixtures/local-stack.yaml`](tests/fixtures/local-stack.yaml).

| Key | Default | What |
|---|---|---|
| `listen.devicePort`, `internalPort`, `probesPort` | 8500, 8501, 8502 | the listeners |
| `listen.basePath` | `/` | the path the device and internal routes are served under; the probe listener does not move |
| `redis.url` | required | a secret reference (`{ file }` or `{ env }`) |
| `redis.mode`, `caFile`, `keyPrefix`, `timeoutMs` | `single`, none, `relay:`, 500 | `cluster` for a Redis cluster (the URL a seed node); the CA of a `rediss://` server |
| `internal.callers` | absent: no internal listener | the `svc:` client ids admitted, by their service stamp |
| `limits.maxPayloadBytes` | 16384 | the largest payload |
| `limits.maxTtlSecs`, `maxAgeSecs` | 604800 | the longest wait of a message; how long an idle inbox lives, and the oldest entry a connection keeps |
| `limits.inboxMaxLen` | 200 | entries an inbox keeps; older ones are trimmed and reported as a gap |
| `limits.maxFanout` | 16 | devices an account keeps registered (the least recently seen is forgotten when another connects), and so the most one message is written for |
| `limits.sendsPerMinute` | 120 | a person's devices' sends a minute |
| `limits.serviceSendsPerMinute` | 6000 | one service's sends a minute, over every account |
| `limits.dedupSecs` | 600 | how long a message id is remembered |
| `limits.forgetDeviceDays` | 30 | a device unseen this long is forgotten |
| `limits.presenceSecs`, `pollMs` | 30, 5000 | presence renewal (online for 2.5 times it); how often an idle connection reads its inbox |
| `limits.maxFrameBytes` | 65536 | the largest frame a device sends |

## Redis keys

Every key of an account is in its hash slot, `{<account>}`, after `redis.keyPrefix`.

| Key | Type | Holds |
|---|---|---|
| `{<account>}:inbox:<device>` | stream, group `relay` | the device's messages (`m`: the encoded message, `x`: its expiry, ms) |
| `{<account>}:devices` | sorted set | each registered device, by last seen |
| `{<account>}:online` | sorted set | each open connection, member `<device>|<connection>`, by the end of its lease |
| `{<account>}:kinds` | hash | each device's kind |
| `{<account>}:seen:<d or s>:<sender>:<id hex>` | string, `EX dedupSecs` | a message already published |
| `{<account>}:sent:<window>` | counter | the account's device sends in one minute |
| `svc-sent:{<service>}:<window>` | counter | one service's accepted sends in one minute, over every account |
| `wake` | pub/sub channel | a wake-up for another replica's connection (a hint, never the truth), and a takeover |

## One connection per device

The inbox's consumer is the device, so the relay keeps one connection per device. A new connection takes over: every older
connection of the device, on any replica, gets a `Replaced` frame and closes (1000, `replaced`). The new connection gets
what the old one was handed and had not acknowledged. The SDK's subscription stops on `Replaced`. Tabs of one browser share
one connection. Every 30 s, a connection hands out again what was left unacknowledged for a minute (`XAUTOCLAIM`).

## Memory

An idle connection costs about 16 KiB (4 KiB to read, nothing held to write, as the edge). The chart's 256 MiB limit holds
about 10,000 idle connections. In Redis, the worst case of one account is about 53 MB, all in one primary: see ADR-0073,
"Consequences". Acknowledged messages are deleted at once.

## Metrics

`relay_messages_total` (`origin`: `device` or `service`; `outcome`: `accepted`, `duplicate` or a refusal's word),
`relay_deliveries_total` (`outcome`: `delivered`, `expired`, `lost`), `relay_connections_active`,
`relay_store_failures_total` (`operation`). No label holds an account, a device, a topic or a payload.

## Tests

```sh
cargo test -p adam-beacon
```

| Test | Proves |
|---|---|
| `tests/stores.rs` | The store's conformance suite (`testkit::conformance`) on the in-memory store, on Redis at `ANOTHER_TEST_REDIS_URL` (default `redis://127.0.0.1:6379/`) and on a cluster at `ANOTHER_TEST_REDIS_CLUSTER_URL`; a wake-up crosses replicas through pub/sub. `tools/ci/services.sh` starts both and `tools/ci/rust.sh` sets both URLs and `ANOTHER_TEST_REQUIRE_REDIS` and `ANOTHER_TEST_REQUIRE_REDIS_CLUSTER`, so a missing Redis fails. Run by hand with neither set, each Redis test prints `SKIPPED` and passes |
| `tests/relay.rs` | The device listener: an offline inbox and its resume, acknowledgements, a live wake-up, an account-wide message, presence, the push port, expiry, a gap, every refusal's status, the edge's identity required, a drain closing with 1001, a newer connection replacing an older one. `held_connections_memory` is a manual measurement (`--ignored --nocapture`) |
| `tests/device_handoff.rs` | The hand-off over the wire, with no edge and no SDK: a test client stamps the `x-edge-*` headers. B offline, A sends, B reconnects and receives; live delivery; presence; a request without the stamp is 401; a replaced connection stops; the relay under a base path. The chain test through the real edge and SDK stays in the monorepo |
| `tests/internal.rs` | Only a listed service's stamp is admitted; any token is 401, a person's stamp 403; the message reaches the devices as from the service |
| `tests/config.rs` | The chart's and the local stack's files load; each rule names its key; the catalogue's golden document; readiness fails while draining |

The end-to-end probe, `another-relay-loadgen`, stays in the maintainers' monorepo beside the edge it signs through.
