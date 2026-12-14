# Post-quantum inventory

This page lists where adam-beacon uses cryptography and which algorithm ids appear in its test vectors. It is a
reference. It describes `main` on 2026-12-14, after #20 moved TLS and crypto to aws-lc-rs. A pull request that changes a
fact changes this page. Line numbers are of that revision.

Third-party facts are marked *verified* (date and source) or *unverified*.

## Summary

- One TLS and crypto provider, aws-lc-rs (`Cargo.lock`: aws-lc-rs 1.19.0, aws-lc-sys 0.47.0, rustls 0.23.48). `ring` is
  not in the resolved dependency graph (*verified* 2026-12-14: `cargo tree --workspace --all-features -i ring` prints
  nothing).
- The relay offers the hybrid X25519MLKEM768 key exchange group first on every TLS connection it makes (Redis, OTLP,
  outbound HTTP). A test proves it. It does not yet refuse a peer that lacks the group: a connection can fall back to a
  classical group.
- The relay checks no signature on messages. The edge unwraps COSE and the relay trusts the edge's identity headers
  (`crates/adam-beacon/src/http.rs:5`). The COSE and prompt-signature verifiers here are test code that checks the
  vectors.
- The `adam-service` copy holds a bearer-token (JWT) verifier with a classical allow-list. The relay itself reads only the
  edge's identity stamp (`crates/adam-beacon/src/http.rs:18`) and does not call that verifier.
- Nothing here encrypts or seals data with a symmetric key.

## Where the code uses cryptography

| Use | Where | Notes |
|---|---|---|
| Provider dependency | `Cargo.toml:57` (`aws-lc-rs`); `crates/adam-beacon/Cargo.toml:31` | The only crypto backend of the workspace |
| TLS provider | `Cargo.toml:59` (`rustls`, feature `aws_lc_rs`); `crates/adam-beacon/src/main.rs:114-122` | `main` installs the aws-lc-rs provider once, before anything dials, and stops if one is already installed |
| Redis TLS | `Cargo.toml:52` (`tokio-rustls-comp`); `crates/adam-beacon/src/redis_store.rs:116-150`; `crates/adam-beacon/src/hub.rs:181-190` | The CA comes from a PEM file, with no client certificate. The `ClientConfig` comes from the process-wide provider |
| Outbound HTTP and OTLP | `crates/adam-beacon/Cargo.toml:45`; `crates/adam-service/Cargo.toml:26,44,65`; `crates/adam-service/src/auth/mod.rs:234-242` | reqwest 0.13 `default-tls` (rustls): the OTLP exporter and the verifier's key-set client. The workspace comment at `Cargo.toml:53-54` explains the reqwest feature choice |
| Connection id | `crates/adam-beacon/src/session.rs:67-73` | 16 random bytes from the aws-lc-rs system RNG |
| Bearer token (JWT) check, in the `adam-service` copy | `crates/adam-service/src/auth/mod.rs:47-63`; `Cargo.toml:43` (`jsonwebtoken` 12) | Compiled in; the relay does not call it. The allow-list is `ALLOWED_ALGORITHMS`: RS256, ES256, ES384, EdDSA. HS* and `none` are refused. All are classical |
| JWT crypto backend | `crates/adam-beacon/Cargo.toml:43` (`jsonwebtoken` feature `rust_crypto`) | jsonwebtoken's `rust_crypto` feature pulls the RustCrypto crates (`ed25519-dalek`, `p256`, `p384`, `rsa`, `sha2`): *verified* 2026-12-14, the crate's `Cargo.toml` for 12.0.0. So token checks do not run on aws-lc-rs |
| Test token issuer | `crates/adam-service/src/testing.rs:14-50` | Ed25519 from aws-lc-rs, EdDSA; only with the `testing` feature (dev) |
| COSE verifier (vectors only) | `crates/adam-service/tests/cose_signature_vectors.rs:14-15,270` | `ED25519`, `ECDSA_P256_SHA256_FIXED`, SHA-256; the `kid` is the first 8 bytes of the SHA-256 of the leaf |
| Prompt-signature verifier (vectors only) | `crates/adam-service/tests/prompt_signature_vectors.rs:11,100,416` | JWS `EdDSA` and `ES256`; certificate chains through `rustls-webpki` (`Cargo.toml:61`) |
| Test certificates | `Cargo.toml:51` (`rcgen`, `aws_lc_rs`); `crates/adam-beacon/tests/pq_tls.rs:56` | Self-signed certificates for the TLS test |

## Algorithm ids in the vectors

| Name | Value | Where |
|---|---|---|
| Ed25519 (COSE) | `-19` | `docs/adr/vectors/cose-signatures/README.md:46` |
| ESP256 (COSE, ECDSA P-256 with SHA-256, RFC 9864) | `-9` | the same file, lines 21 and 46 |
| JWS `EdDSA` and `ES256` | names | `docs/adr/vectors/prompt-signatures/` (`v3` to `v8`) |

The verifier derives the algorithm from the key and puts it into the signed `external_aad` `[1, use, alg, ...]`; the
message never names it (`docs/adr/vectors/cose-signatures/README.md:45-46`). The keys in `keys/` are made up and marked
`test-only`.

A change to any file in `docs/adr/vectors/` is a wire change and needs an ADR (see
[How we work](how-we-work.md)). The Redis keys, the wire frames and the vectors do not change for post-quantum TLS.

## Guardrails

- `deny.toml:27-37` bans `ring`, `openssl`, `openssl-sys` and `native-tls`. CI runs it in the `sast` job
  (`tools/ci/sast.sh`).
- `crates/adam-beacon/tests/pq_tls.rs:66-90` proves two things. The default provider lists X25519MLKEM768 first. A client
  built from it negotiates that group with a server that accepts only it (`negotiated_key_exchange_group()`).
- The Dockerfile builds aws-lc-sys with a C toolchain and cmake (`Dockerfile:29-33`).

## Third-party facts

| Fact | State |
|---|---|
| rustls 0.23.48's `aws_lc_rs` provider lists X25519MLKEM768 first in `DEFAULT_KX_GROUPS` | *Verified* 2026-12-14, source of the crate, `src/crypto/aws_lc_rs/mod.rs:254-259` |
| X25519MLKEM768 is RFC 10024 (codepoint 4588) | *Verified* 2026-12-13, datatracker.ietf.org/doc/draft-ietf-tls-ecdhe-mlkem |
| ML-DSA in COSE is RFC 9964 (ML-DSA-44 `-48`, ML-DSA-65 `-49`, ML-DSA-87 `-50`) | *Verified* 2026-12-13, datatracker.ietf.org/doc/draft-ietf-cose-dilithium |
| Composite ML-DSA for COSE and JOSE is still a draft; its COSE numbers are not assigned | *Verified* 2026-12-13, datatracker.ietf.org/doc/draft-ietf-jose-pq-composite-sigs/06/. Names and numbers can change |
| jsonwebtoken 12 has no composite algorithm in its `Algorithm` enum | *Unverified* |

## What is not decided

- Whether Redis and OTLP connections must refuse a peer that lacks the hybrid group. Today the group is offered first,
  with no fallback guard.
- Which composite signature algorithm, which COSE numbers and which leaf shape the vectors use. Nothing here changes
  until the owner accepts the ADR for them.
