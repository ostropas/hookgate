#!/usr/bin/env bash
# Runs the production stack on this machine through deploy.sh, in the server's layout, and checks it from outside as
# the internet would see it. Then it deploys a release whose images never become ready and whose Caddy config is
# broken, and checks that deploy.sh brings the previous release back with its own config.
# CI's deploy-smoke job runs it; locally it needs Docker and ports 80 and 443. Never run it where the real stack runs.
set -euo pipefail

root="$(cd "$(dirname "$0")/.." && pwd)"
project=hookgate-prod
if [[ -n "$(docker ps --all --quiet --filter "label=com.docker.compose.project=$project")" ]]; then
  echo "smoke: containers of $project exist here; this test would delete their volumes, so it stops" >&2
  exit 1
fi

work="$(mktemp -d)"
registry=hookgate-local
good="$(git -C "$root" rev-parse HEAD)"
broken="$(printf 'b%.0s' {1..40})"

compose() {
  HOOKGATE_VERSION="$good" HOOKGATE_REGISTRY="$registry" \
    docker compose --env-file "$work/.env" -f "$work/releases/$good/compose.prod.yaml" "$@"
}

cleanup() {
  compose down --volumes --remove-orphans > /dev/null 2>&1 || true
  rm -rf "$work"
  docker image ls --format '{{.Repository}}:{{.Tag}}' "$registry/*" | xargs -r docker image rm > /dev/null 2>&1 || true
}
trap cleanup EXIT

fail() {
  echo "smoke: $*" >&2
  compose logs --no-color --tail 100 >&2 || true
  exit 1
}

release() {
  mkdir -p "$work/releases/$1"
  cp -R "$root/deploy/compose.prod.yaml" "$root/deploy/caddy" "$root/deploy/deploy.sh" "$work/releases/$1/"
}

webhook() {
  local body signature
  body="{\"action\":\"$1\"}"
  signature=$(printf '%s' "$body" | openssl dgst -sha256 -hmac smoke-test-secret -hex | awk '{print $NF}')
  curl --insecure --silent --output /dev/null --write-out '%{http_code}' https://localhost/webhooks/github/smoke \
    -H 'Content-Type: application/json' -H "X-GitHub-Delivery: $(uuidgen)" -H "X-Hub-Signature-256: sha256=$signature" -d "$body"
}

echo "== Delivery:AllowPrivateNetworks is never set for production"
if grep -rqi 'AllowPrivateNetworks' "$root/deploy" --exclude=smoke.sh; then
  fail "deploy/ sets AllowPrivateNetworks"
fi

release "$good"
cat > "$work/.env" << 'ENV'
# Test-only values for the local deploy smoke test.
HOOKGATE_DOMAIN=localhost
ACME_EMAIL=smoke@example.com
POSTGRES_PASSWORD=smoketestonly
ENV

echo "== Building the images of $good"
docker build --quiet --target api --tag "$registry/hookgate-api:$good" "$root" > /dev/null
docker build --quiet --target worker --tag "$registry/hookgate-worker:$good" "$root" > /dev/null

echo "== Deploying $good"
HOOKGATE_REGISTRY="$registry" "$work/releases/$good/deploy.sh" "$good" || fail "the first deploy failed"

echo "== Only ingestion is public"
status=$(curl --insecure --silent --output /dev/null --write-out '%{http_code}' https://localhost/health/ready)
[[ "$status" == 404 ]] || fail "/health/ready answered $status through Caddy, expected 404"

echo "== A signed webhook is accepted through Caddy"
# Test-only secret, inserted straight into the database until the admin API exists.
compose exec -T postgres psql -U hookgate -d hookgate -qc \
  "INSERT INTO tenant_secrets (tenant_id, provider, secret, created_at) VALUES ('smoke', 'github', 'smoke-test-secret', now())"
status=$(webhook opened)
[[ "$status" == 202 ]] || fail "a signed webhook answered $status, expected 202"

echo "== A flood from one address is limited"
# One curl multiplexing over HTTP/2: a process and a TLS handshake per request is too slow on a CI runner to outrun
# the default 200 burst plus 50 a second.
for _ in $(seq 2000); do
  printf 'url = "https://localhost/webhooks/github/smoke"\noutput = "/dev/null"\n'
done > "$work/flood.curlrc"
counts=$(curl --insecure --silent --parallel --parallel-max 100 --request POST --data '{}' --write-out '%{http_code}\n' \
  --config "$work/flood.curlrc" | sort | uniq -c)
echo "$counts"
grep -q ' 429$' <<< "$counts" || fail "2000 requests from one address got no 429"

echo "== A broken release is rolled back with the previous release's files"
release "$broken"
printf ':80, :443 {\n\trespond 418\n}\n' > "$work/releases/$broken/caddy/Caddyfile"
docker pull --quiet busybox:stable > /dev/null
docker tag busybox:stable "$registry/hookgate-api:$broken"
docker tag busybox:stable "$registry/hookgate-worker:$broken"
if HOOKGATE_REGISTRY="$registry" HOOKGATE_READY_TIMEOUT=30 "$work/releases/$broken/deploy.sh" "$broken"; then
  fail "deploy.sh reported a release that never starts as deployed"
fi
[[ "$(cat "$work/state/current")" == "$good" ]] || fail "state/current no longer names $good"
for port in 18080 18081; do
  curl --fail --silent --output /dev/null "http://127.0.0.1:$port/health/ready" || fail "port $port is not ready after the rollback"
done
status=$(webhook closed)
[[ "$status" == 202 ]] || fail "after the rollback a signed webhook answered $status through Caddy, expected 202"

echo "smoke: passed"
