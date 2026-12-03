#!/usr/bin/env bash
# Everything CI runs on a pull request, on this machine's tools: `just check` calls it. The image build is `tools/ci/image.sh`
# (needs Docker); the chart job needs helm, so it runs here only when helm is installed.
set -euo pipefail
source "$(dirname "$0")/lib.sh"

tools/ci/rust.sh
tools/ci/sast.sh
if command -v helm >/dev/null 2>&1; then
  tools/ci/chart.sh
else
  echo "skipped tools/ci/chart.sh: helm is not installed (CI runs it)" >&2
fi
