#!/usr/bin/env bash
# Deploys one release: releases/<sha>/deploy.sh <sha>, run on the server. The layout under ~/hookgate:
#   .env                 secrets, shared by all releases (mode 600)
#   releases/<sha>/      deploy/ of that commit: this script, compose.prod.yaml, caddy/
#   state/current        the SHA that last became ready
# It brings the stack up on the images and files of <sha> and waits until the API, the Worker and the route
# through Caddy work. If they don't, it brings back the release in state/current, with its own files, and fails.
set -euo pipefail

release_dir="$(cd "$(dirname "$0")" && pwd)"
root="$(cd "$release_dir/../.." && pwd)"
cd "$root"

sha="${1:-}"
if [[ ! "$sha" =~ ^[0-9a-f]{40}$ ]]; then
  echo "usage: deploy.sh <40-character commit sha>" >&2
  exit 2
fi
if [[ "$(basename "$release_dir")" != "$sha" ]]; then
  echo "deploy: this script belongs to release $(basename "$release_dir"), not $sha" >&2
  exit 2
fi

registry="${HOOKGATE_REGISTRY:?set HOOKGATE_REGISTRY, for example ghcr.io/owner}"
ready_timeout="${HOOKGATE_READY_TIMEOUT:-120}"

if [[ ! -f .env ]]; then
  echo "deploy: $root/.env is missing; copy .env.example and fill it in" >&2
  exit 1
fi
domain="$(sed -n 's/^HOOKGATE_DOMAIN=//p' .env | tail -n 1)"

mkdir -p state
# flock on the server; macOS has none, and there a lock directory does for local runs of smoke.sh.
if command -v flock > /dev/null; then
  exec 9> state/deploy.lock
  locked() { flock -n 9; }
else
  locked() { mkdir state/deploy.lock.d 2> /dev/null && trap 'rmdir state/deploy.lock.d' EXIT; }
fi
if ! locked; then
  echo "deploy: another deploy is running" >&2
  exit 1
fi

current="$(cat state/current 2> /dev/null || true)"

compose() {
  HOOKGATE_VERSION="$1" HOOKGATE_REGISTRY="$registry" \
    docker compose --env-file "$root/.env" -f "$root/releases/$1/compose.prod.yaml" "${@:2}"
}

# Pulled before anything changes, so a missing image leaves the running release alone.
fetch() {
  local image
  for image in "$registry/hookgate-api:$1" "$registry/hookgate-worker:$1"; do
    if ! docker image inspect "$image" > /dev/null 2>&1; then
      docker pull --quiet "$image"
    fi
  done
}

start() {
  compose "$1" up --detach --wait --wait-timeout "$ready_timeout" --remove-orphans
}

ready() {
  local deadline=$((SECONDS + ready_timeout)) port status
  for port in 18080 18081; do
    until curl --fail --silent --max-time 5 --output /dev/null "http://127.0.0.1:$port/health/ready"; do
      if ((SECONDS >= deadline)); then
        echo "deploy: http://127.0.0.1:$port/health/ready did not become ready in ${ready_timeout}s" >&2
        return 1
      fi
      sleep 2
    done
  done
  # Through Caddy as the internet reaches it: an unsigned webhook must get the API's 401. Certificate checks are off,
  # because this tests the route; on the first deploy the certificate may still be on its way.
  until status="$(curl --insecure --silent --max-time 5 --output /dev/null --write-out '%{http_code}' \
      --resolve "$domain:443:127.0.0.1" -X POST "https://$domain/webhooks/github/deploy-check")" && [[ "$status" == 401 ]]; do
    if ((SECONDS >= deadline)); then
      echo "deploy: https://$domain/webhooks/ answered ${status:-nothing} through Caddy, expected 401" >&2
      return 1
    fi
    sleep 2
  done
}

show_logs() {
  compose "$1" logs --no-color --tail 50 api worker caddy >&2 || true
}

# Keeps the images and files of this release and the one before it, for a rollback; removes older ones.
prune() {
  local repository tag dir
  for repository in "$registry/hookgate-api" "$registry/hookgate-worker"; do
    docker image ls "$repository" --format '{{.Tag}}' | while read -r tag; do
      if [[ "$tag" != "$1" && "$tag" != "$2" ]]; then
        docker image rm "$repository:$tag" > /dev/null || true
      fi
    done
  done
  for dir in releases/*/; do
    dir="$(basename "$dir")"
    if [[ "$dir" != "$1" && "$dir" != "$2" ]]; then
      rm -rf "releases/$dir"
    fi
  done
}

fetch "$sha"
echo "deploy: starting $sha"
if start "$sha" && ready; then
  echo "$sha" > state/current
  prune "$sha" "$current" || echo "deploy: cleaning up old releases failed; $sha is running" >&2
  echo "deploy: $sha is ready"
  exit 0
fi

show_logs "$sha"
if [[ -z "$current" || "$current" == "$sha" || ! -d "releases/$current" ]]; then
  echo "deploy: $sha failed and there is no earlier release to go back to" >&2
  exit 1
fi

echo "deploy: $sha failed; rolling back to $current" >&2
if start "$current" && ready; then
  echo "deploy: rolled back to $current" >&2
else
  echo "deploy: the rollback to $current did not become ready either" >&2
  show_logs "$current"
fi
exit 1
