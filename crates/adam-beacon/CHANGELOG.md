# Changelog

## [2.0.1](https://github.com/vaam-apps/adam-beacon/compare/adam-beacon-v2.0.0...adam-beacon-v2.0.1) (2026-12-15)


### Documentation

* add a post-quantum inventory and say no push adapter exists yet ([#22](https://github.com/vaam-apps/adam-beacon/issues/22)) ([d23b99a](https://github.com/vaam-apps/adam-beacon/commit/d23b99a023f2948b6573ac0e4b7e1f7b0822f272))

## [2.0.0](https://github.com/vaam-apps/adam-beacon/compare/adam-beacon-v1.1.1...adam-beacon-v2.0.0) (2026-12-14)


### ⚠ BREAKING CHANGES

* **tls:** TLS on aws-lc-rs with hybrid X25519MLKEM768, ring banned ([#20](https://github.com/vaam-apps/adam-beacon/issues/20))

### Features

* **tls:** TLS on aws-lc-rs with hybrid X25519MLKEM768, ring banned ([#20](https://github.com/vaam-apps/adam-beacon/issues/20)) ([8198602](https://github.com/vaam-apps/adam-beacon/commit/8198602ce408fbd6b4ceb0bda713298e5fc611b1))

## [1.1.1](https://github.com/vaam-apps/adam-beacon/compare/adam-beacon-v1.1.0...adam-beacon-v1.1.1) (2026-12-04)


### Documentation

* **adam-beacon:** each release publishes a signed image ([#8](https://github.com/vaam-apps/adam-beacon/issues/8)) ([37a5ebc](https://github.com/vaam-apps/adam-beacon/commit/37a5ebce368e8b8c141389457e3385f3294bf197))

## [1.1.0](https://github.com/vaam-apps/adam-beacon/compare/adam-beacon-v1.0.2...adam-beacon-v1.1.0) (2026-12-03)


### Features

* import the relay server as adam-beacon ([#1](https://github.com/vaam-apps/adam-beacon/issues/1)) ([2b21add](https://github.com/vaam-apps/adam-beacon/commit/2b21add9104f21f2ce0b8a7727db8d03864ec6b9))

## Changelog

This crate moved from the maintainers' private monorepo (as `another-relay` 1.0.2, commit 2b3586a) to this repository as `adam-beacon`, keeping its version 1.0.2 and its wire. The load generator `another-relay-loadgen` stayed there. Earlier history is in that repository.
