#!/usr/bin/env bash
# CI's `chart` job: the chart lints strictly and renders. Needs helm (the version in HELM_VERSION of ci.yml) and network access
# to the chart repository of its dependency.
set -euo pipefail
source "$(dirname "$0")/lib.sh"

need helm "Install it: https://helm.sh/docs/intro/install/"
chart=charts/adam-beacon
kube=1.35.3

step "helm $(helm version --short)"
helm repo add bjw-s https://bjw-s-labs.github.io/helm-charts --force-update >/dev/null
helm repo update bjw-s >/dev/null
helm dependency build "$chart" >/dev/null

step "helm lint"
helm lint --strict "$chart"

step "helm template"
helm template adam-beacon "$chart" --kube-version "$kube" >/dev/null
# The device port trusts the edge's headers and only the network policy keeps anyone else out: a render without it must fail.
if helm template adam-beacon "$chart" --kube-version "$kube" --set networkpolicies.main.enabled=false >/dev/null 2>&1; then
  echo "the chart rendered with networkpolicies.main.enabled=false: templates/validate.yaml must refuse it" >&2
  exit 1
fi
