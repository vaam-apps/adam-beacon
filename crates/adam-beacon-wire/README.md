# adam-beacon-wire

The wire of adam-beacon, the relay
([ADR-0073](https://github.com/skyengpro/another-context/blob/main/adr/another-backend/0073-another-relay-carries-durable-messages-between-a-persons-devices-over-redis-streams.md)):
the message envelope and the frames between a device and the relay, as compact CBOR. Pure: no I/O, no runtime. The relay
([`adam-beacon`](../adam-beacon/README.md)) and its client, `another-relay-client` in the private monorepo, both use it: the
client pins a revision of this repository. A wire change lands here first, then the client bumps its pin.

## Frames

Each frame is one CBOR array whose first element names it. On the WebSocket, each binary message is one frame. Over HTTP a
body and an answer are one frame of type `application/vnd.another.relay+cbor`.

| Frame | Direction | Shape |
|---|---|---|
| `ClientFrame::Send` | up | `[1, id (16 bytes), to (a device id, or null for every device of the account), topic, ttl_secs, payload]` |
| `ClientFrame::Ack` | up | `[2, [delivery id, ...]]`, at most 256 |
| `ClientFrame::Presence` | up | `[3]` |
| `ServerFrame::Ready` | down | `[0, device]` |
| `ServerFrame::Deliver` | down | `[1, delivery id, [id, from, to, topic, created_ms, expires_ms, payload]]`; `from` is `[0, device, kind]` or `[1, service]` |
| `ServerFrame::Sent` | down | `[2, id, 0 accepted or 1 duplicate, devices]` |
| `ServerFrame::Refused` | down | `[3, id or null, reason]` |
| `ServerFrame::Presence` | down | `[4, [[device, kind, online, last_seen_ms], ...]]` |
| `ServerFrame::Gap` | down | `[5, lost]` |

Decoding is strict: an unknown tag, a missing or extra element, a wrong type or a field over its limit is `WireError`. A
payload over the caller's limit is `WireError::TooLarge`, so the relay can answer `too_large`.

## Public API

`ClientFrame`, `ServerFrame`, `Message`, `Outgoing`, `Target`, `Sender`, `SendStatus`, `Refusal` (`as_str` is the word on the
wire, in logs and in an HTTP error body), `DeviceState`, `DeliveryId`, `WireError`; the checks `valid_topic`, `valid_name`,
`valid_delivery_id`; the constants `MEDIA_TYPE`, `ID_LEN`, `MAX_TOPIC`, `MAX_NAME`, `MAX_ACKS`, `MAX_DEVICES`.

## Tests

```sh
cargo test -p adam-beacon-wire
```

`tests/frames.rs` proves four things. Every frame and refusal reads back as written. A frame that is not one is `Malformed`.
One over a limit is `TooLarge`. The topic, name and delivery id rules hold.
