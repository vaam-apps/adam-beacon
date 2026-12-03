#!/usr/bin/env bash
# CI's `rust` job: fmt, clippy and the tests. `--locked` keeps Cargo.lock as committed.
#
# The tests need Redis (the store's conformance suite, the wake-up across replicas): one node and a three-node cluster, started
# by tools/ci/services.sh and removed at the end. CI_SERVICES picks how (default `local`: redis-server processes;
# `docker`: containers). CI_SERVICES=external means the single node is already up (CI's service container, at
# ANOTHER_TEST_REDIS_URL) and only the cluster is started, as containers.
set -euo pipefail
source "$(dirname "$0")/lib.sh"

mode=${CI_SERVICES:-local}
step "Redis ($mode)"
trap 'tools/ci/services.sh down' EXIT
if [ "$mode" = external ]; then
  tools/ci/services.sh up cluster
else
  tools/ci/services.sh up "$mode"
fi
while IFS= read -r line; do export "${line?}"; done < <(tools/ci/services.sh env)

step "cargo fmt"
cargo fmt --all -- --check
step "cargo clippy"
cargo clippy --workspace --locked --all-targets -- -D warnings
step "cargo test"
cargo test --workspace --locked
