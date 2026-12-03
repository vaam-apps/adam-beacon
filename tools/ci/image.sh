#!/usr/bin/env bash
# CI's `image` job builds the image with docker/build-push-action; this builds the same Dockerfile on your machine, for a look
# before you push. It pushes nothing.
set -euo pipefail
source "$(dirname "$0")/lib.sh"

need docker "Install Docker"
step "docker build"
docker build --build-arg "GIT_SHA=$(git rev-parse HEAD)" -t ghcr.io/vaam-apps/adam-beacon:local .
