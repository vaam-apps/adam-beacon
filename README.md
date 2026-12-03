# adam-beacon

The relay of the Another and Adam services: durable messages between a person's own devices, and from backend services to
them. Each device has an inbox, a Redis stream, that keeps its messages until the device acknowledges them, so a device that
was offline gets what it missed when it reconnects. The payload is opaque bytes. It was moved from the private monorepo
skyengpro/another-backend (commit 2b3586a), as decided in ADR-0081 of the maintainers' private repository
skyengpro/another-context.

| Path | What it is |
|---|---|
| [`crates/adam-beacon`](crates/adam-beacon/README.md) | The service: library `adam_beacon`, binary `adam-beacon`. Its README is the reference |
| [`crates/adam-beacon-wire`](crates/adam-beacon-wire/README.md) | The wire: the message envelope and the frames, as compact CBOR. Pure, no I/O |
| `crates/adam-service` | Config file loading, telemetry, the edge's identity stamp, graceful serve |
| `charts/adam-beacon` | The Helm chart |
| `docs/adr/vectors` | The test vectors the verifiers in `adam-service` are checked against |
| `tools/ci` | The scripts CI runs. `just check` runs them on your tools |

The relay trusts the identity headers (`x-edge-*`) of the edge in front of it and checks no signature itself. Only the edge's
pods may reach its device port: the chart refuses to render without a network policy that says so.

## Depend on the wire

Pin a full revision of this repository:

```toml
adam-beacon-wire = { git = "https://github.com/vaam-apps/adam-beacon", rev = "<sha>" }
```

Nothing is published to crates.io. If you run `cargo deny`, allow this repository in `[sources] allow-git`. A wire change lands
here first, with its ADR; then each consumer bumps its pin in its own pull request.

## Run it

```sh
cargo run -p adam-beacon -- --config crates/adam-beacon/tests/fixtures/local-stack.yaml --check   # load and validate a file
docker pull ghcr.io/vaam-apps/adam-beacon:main
```

The configuration is one YAML file; its keys are in [the crate's README](crates/adam-beacon/README.md#configuration).

## Check a change

```sh
just check
```

It needs `redis-server` on your path (or `CI_SERVICES=docker`), `cargo-deny`, and `helm` for the chart.

No licence is granted yet: the owner chooses one.
