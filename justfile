# The checks CI runs, runnable before you push. CI calls the same scripts (tools/ci/), so a pass here is a pass there.
# https://just.systems installs just.

# List the recipes.
default:
    @just --list --unsorted

# Everything CI runs on a pull request, on this machine's tools.
check:
    tools/ci/check.sh

# fmt, clippy and the tests (starts Redis: redis-server on PATH, or CI_SERVICES=docker).
rust:
    tools/ci/rust.sh

# cargo deny: advisories, bans, licenses, sources.
sast:
    tools/ci/sast.sh

# helm lint and template.
chart:
    tools/ci/chart.sh

# Build the image on this machine.
image:
    tools/ci/image.sh
