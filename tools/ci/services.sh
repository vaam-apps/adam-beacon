#!/usr/bin/env bash
# The Redis servers the tests use: one node on 6379 and a three-primary cluster on 7001-7003. Every Redis test fails, never
# skips, when its server is missing (ANOTHER_TEST_REQUIRE_REDIS, ANOTHER_TEST_REQUIRE_REDIS_CLUSTER).
#
#   tools/ci/services.sh up local     redis-server processes on this machine (a laptop with Redis installed)
#   tools/ci/services.sh up docker    containers on the host network (a machine with Docker and no Redis)
#   tools/ci/services.sh up cluster   only the cluster, as containers: CI already runs the single node as a service container
#   tools/ci/services.sh env          the ANOTHER_TEST_* variables the tests read
#   tools/ci/services.sh down
set -euo pipefail
source "$(dirname "$0")/lib.sh"

cmd=${1:?up, env or down}
mode=${2:-local}
state="${TMPDIR:-/tmp}/adam-beacon-ci-redis"
image=docker.io/library/redis:7-alpine
ports=(7001 7002 7003)

wait_for() {
  local what=$1
  shift
  for _ in $(seq 1 30); do
    if "$@" >/dev/null 2>&1; then return 0; fi
    sleep 1
  done
  echo "$what did not become ready" >&2
  return 1
}

cluster_ready() { redis-cli -h 127.0.0.1 -p 7001 cluster info | grep -q cluster_state:ok; }

form_cluster() {
  local cli=("$@")
  for port in "${ports[@]}"; do wait_for "Redis $port" "${cli[@]}" -p "$port" ping; done
  "${cli[@]}" --cluster create 127.0.0.1:7001 127.0.0.1:7002 127.0.0.1:7003 --cluster-replicas 0 --cluster-yes >/dev/null
}

case "$cmd" in
  env)
    echo "ANOTHER_TEST_REDIS_URL=${ANOTHER_TEST_REDIS_URL:-redis://127.0.0.1:6379/}"
    echo "ANOTHER_TEST_REQUIRE_REDIS=1"
    echo "ANOTHER_TEST_REDIS_CLUSTER_URL=redis://127.0.0.1:7001/"
    echo "ANOTHER_TEST_REQUIRE_REDIS_CLUSTER=1"
    ;;
  down)
    for port in 6379 "${ports[@]}"; do redis-cli -h 127.0.0.1 -p "$port" shutdown nosave >/dev/null 2>&1 || true; done
    if command -v docker >/dev/null 2>&1; then
      docker rm --force adam-beacon-ci-redis adam-beacon-ci-redis-7001 adam-beacon-ci-redis-7002 adam-beacon-ci-redis-7003 >/dev/null 2>&1 || true
    fi
    rm -rf "$state"
    ;;
  up)
    "$0" down
    case "$mode" in
      local)
        need redis-server "Install Redis 7, or use: tools/ci/services.sh up docker"
        mkdir -p "$state"
        redis-server --port 6379 --daemonize yes --save '' --appendonly no
        for port in "${ports[@]}"; do
          mkdir -p "$state/$port"
          redis-server --port "$port" --dir "$state/$port" --cluster-enabled yes --cluster-config-file nodes.conf \
            --daemonize yes --save '' --appendonly no --logfile "$state/$port.log"
        done
        wait_for "Redis" redis-cli -h 127.0.0.1 ping
        form_cluster redis-cli -h 127.0.0.1
        wait_for "the Redis cluster" cluster_ready
        ;;
      docker | cluster)
        need docker "Install Docker"
        if [ "$mode" = docker ]; then
          docker run --detach --name adam-beacon-ci-redis --network host "$image" redis-server --save "" --appendonly no >/dev/null
          wait_for "Redis" docker exec adam-beacon-ci-redis redis-cli ping
        fi
        for port in "${ports[@]}"; do
          docker run --detach --name "adam-beacon-ci-redis-$port" --network host "$image" redis-server --port "$port" \
            --cluster-enabled yes --cluster-config-file nodes.conf --save "" --appendonly no >/dev/null
        done
        form_cluster docker exec adam-beacon-ci-redis-7001 redis-cli -h 127.0.0.1
        wait_for "the Redis cluster" docker exec adam-beacon-ci-redis-7001 sh -c 'redis-cli -p 7001 cluster info | grep -q cluster_state:ok'
        ;;
      *) echo "unknown mode: $mode (local, docker or cluster)" >&2; exit 2 ;;
    esac
    echo "Redis is up ($mode)"
    ;;
  *) echo "unknown command: $cmd (up, env or down)" >&2; exit 2 ;;
esac
