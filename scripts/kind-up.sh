#!/usr/bin/env bash
# One command: create the kind cluster if needed, load the images, deploy everything.
set -euo pipefail
cd "$(dirname "$0")/.."

if [[ -n $(docker compose ps -q 2>/dev/null) ]]; then
  echo "The Compose stack is running. Stop it first (make down): both need the same memory and ports." >&2
  exit 1
fi
if ! kind get clusters 2>/dev/null | grep -qx djs; then
  kind create cluster --config deploy/k8s/overlays/kind/cluster.yaml
fi
# Public images are pulled by the cluster. Loading them fails for images with several
# platforms, so only this project's own images are loaded (by deploy.sh).
scripts/deploy.sh
kubectl --context kind-djs -n djs rollout status deployment/observability --timeout=300s >/dev/null
echo "API http://127.0.0.1:8080  Grafana http://127.0.0.1:3000"
