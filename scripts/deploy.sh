#!/usr/bin/env bash
# Build, load and roll out every service to the kind cluster, and record each rollout in
# the deployments table (GET /v1/deployments). Rerunnable. Usage: scripts/deploy.sh
set -euo pipefail
cd "$(dirname "$0")/.."

VERSION=${VERSION:-$(git describe --always --dirty)}
ACTOR=${DJS_ACTOR:-$(id -un)}
ENVIRONMENT=kind
SERVICES=(api dispatcher worker-python worker-java stub-downstream)
k() { kubectl --context kind-djs -n djs "$@"; }
sql() { k exec statefulset/postgres -c postgres -- psql -U djs -v ON_ERROR_STOP=1 -Atc "$1"; }
now() { python3 -c 'import datetime; print(datetime.datetime.now(datetime.UTC).isoformat())'; }

echo "Building version $VERSION"
VERSION=$VERSION docker compose build --quiet
if [[ $VERSION == *-dirty ]]; then
  # Uncommitted code: the tag alone would not say which build this is, and Kubernetes would
  # not restart pods for a rebuilt image with the same tag. Add the images' IDs.
  built=$VERSION
  ids=$(docker image inspect --format '{{.Id}}' "djs-python:$built" "djs-worker-java:$built")
  VERSION=$built-$(echo "$ids" | shasum | cut -c1-8)
  docker tag "djs-python:$built" "djs-python:$VERSION"
  docker tag "djs-worker-java:$built" "djs-worker-java:$VERSION"
fi
kind load docker-image --name djs "djs-python:$VERSION" "djs-worker-java:$VERSION" >/dev/null

started=$(now)
kubectl kustomize --load-restrictor LoadRestrictionsNone deploy/k8s/overlays/kind \
  | sed "s/DJS_VERSION/$VERSION/g" \
  | kubectl --context kind-djs apply -f - >/dev/null

# The table exists once a pod's setup step has run, so wait for Postgres and one of them.
k rollout status statefulset/postgres --timeout=180s >/dev/null
until sql "SELECT 1 FROM deployments LIMIT 0" >/dev/null 2>&1; do sleep 2; done

failed=0
for service in "${SERVICES[@]}"; do
  digest=$(docker image inspect --format '{{.Id}}' \
    "$([[ $service == worker-java ]] && echo djs-worker-java || echo djs-python):$VERSION")
  id=$(sql "INSERT INTO deployments (service, version, image_digest, environment, status,
             started_at, actor)
           VALUES ('$service', '$VERSION', '$digest', '$ENVIRONMENT', 'IN_PROGRESS',
             '$started', '$ACTOR') RETURNING id" | head -1)
  if k rollout status "deployment/$service" --timeout=240s >/dev/null; then
    status=SUCCEEDED
  else
    status=FAILED
    failed=1
  fi
  sql "UPDATE deployments SET status = '$status', finished_at = '$(now)' WHERE id = $id" >/dev/null
  echo "$service $VERSION $status"
done
exit $failed
