#!/usr/bin/env bash
# Usage: run.sh [extra db_rate.py arguments]. Set ALLOW_DIRTY=1 only for trial runs.
set -euo pipefail
cd "$(dirname "$0")/../.."
export DOCKER_CONTEXT=colima-djs
NET=djs-spike PG=djs-spike-pg PG_IMAGE=postgres:17 UV_IMAGE=ghcr.io/astral-sh/uv:python3.12-bookworm-slim

if [[ -z "${ALLOW_DIRTY:-}" && -n "$(git status --porcelain)" ]]; then
  echo "Commit your changes first, so the result matches a git SHA." >&2; exit 1
fi
SHA=$(git rev-parse --short HEAD 2>/dev/null || echo none)
if [[ -n "${ALLOW_DIRTY:-}" ]]; then OUT=$(mktemp -d "$PWD/results/.trial-XXXXXX")
else OUT="$PWD/results/$(date +%Y-%m-%d-%H%M)-db-rate-$SHA"; mkdir -p "$OUT"; fi

cleanup() { docker rm -fv $PG djs-spike-client >/dev/null 2>&1 || true; docker network rm $NET >/dev/null 2>&1 || true; }
trap cleanup EXIT; cleanup
docker network create $NET >/dev/null
docker run -d --name $PG --network $NET --cpus 4 --memory 2500m --shm-size 512m \
  -e POSTGRES_PASSWORD=spike $PG_IMAGE \
  -c shared_buffers=1GB -c max_wal_size=4GB -c max_connections=200 \
  -c synchronous_commit=on -c fsync=on -c full_page_writes=on >/dev/null
# -h forces TCP: the image's temporary init server only listens on a socket.
for _ in $(seq 60); do docker exec $PG pg_isready -h 127.0.0.1 -U postgres -q && break; sleep 1; done

{
  echo "git_sha: $SHA"; echo "started: $(date -u +%FT%TZ)"
  echo "cpu: $(sysctl -n machdep.cpu.brand_string), $(sysctl -n hw.ncpu) cores, $(($(sysctl -n hw.memsize)/1073741824)) GB"
  echo "macos: $(sw_vers -productVersion)"; echo "power: $(pmset -g batt | head -1), low power mode: $(pmset -g | awk '/lowpowermode/{print $2}')"
  sysctl vm.swapusage; echo "colima:"; colima list
  echo "postgres limits: 4 CPUs, 2500 MB"; docker exec $PG postgres --version
  echo "images:"; docker image inspect $PG_IMAGE --format '{{index .RepoDigests 0}}'
  for s in synchronous_commit fsync full_page_writes shared_buffers max_wal_size; do
    echo "$s: $(docker exec $PG psql -U postgres -Atc "show $s")"; done
} > "$OUT/environment.txt"
docker exec $PG pg_test_fsync -s 2 -f /var/lib/postgresql/data/fsync.tmp > "$OUT/fsync.txt" 2>&1

( while docker stats --no-stream --format "$(date -u +%T),{{.Name}},{{.CPUPerc}},{{.MemUsage}}" 2>/dev/null; do sleep 2; done ) > "$OUT/container-usage.csv" &
STATS=$!
caffeinate -i docker run --rm --name djs-spike-client --network $NET --cpus 4 \
  -e DSN=postgresql://postgres:spike@$PG/postgres \
  -v "$PWD/spikes/db-rate:/app:ro" -v "$OUT:/out" $UV_IMAGE \
  uv run --script /app/db_rate.py --out /out "$@" | tee "$OUT/steps.jsonl"
kill $STATS 2>/dev/null || true; wait $STATS 2>/dev/null || true
echo "Saved to $OUT"
