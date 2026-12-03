#!/usr/bin/env bash
# CI's `sast` job: one `cargo deny check` runs all four checks (advisories, bans, licenses, sources).
set -euo pipefail
source "$(dirname "$0")/lib.sh"

need cargo-deny "Install it with: cargo install --locked cargo-deny"
step "cargo deny"
cargo deny --version
cargo deny check
