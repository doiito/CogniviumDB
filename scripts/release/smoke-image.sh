#!/usr/bin/env bash
# Exercise the actual native image. The only state touched is a fresh named volume.
set -euo pipefail
[[ $# == 2 ]] || exit 2
image=$1
binary=$2
work="$(mktemp -d)"
token="$(openssl rand -hex 24)"
volume="cognivium-smoke-$(openssl rand -hex 12)"
container=""
cleanup() {
  if [[ -n "$container" ]]; then docker rm -f "$container" >/dev/null; fi
  docker volume rm "$volume" >/dev/null
  rm -rf -- "$work"
}
trap cleanup EXIT
docker volume create "$volume" >/dev/null
export COGNIVIUM_API_KEYS="$token=sample"
# Catch a broken composition or accidental change to the unprivileged identity.
docker compose config -q
test "$(docker image inspect --format '{{.Config.User}}' "$image")" = 10001:10001
port="$(python3 -c 'import socket
with socket.socket() as sock:
    sock.bind(("localhost", 0))
    print(sock.getsockname()[1])')"
base="http://localhost:$port"
start() {
  container="$(docker run -d --network host --read-only --cap-drop ALL \
    --security-opt no-new-privileges:true --tmpfs /tmp:size=64m,mode=1777 \
    --mount "type=volume,source=$volume,target=/var/lib/cognivium" \
    -e COGNIVIUM_API_KEYS -e "COGNIVIUM_LISTEN=$loopback:$port" "$image")"
  for _ in {1..60}; do
    if curl --noproxy '*' -4fs --max-time 2 "$base/health/ready" >/dev/null; then return; fi
    if [[ "$(docker inspect --format '{{.State.Running}}' "$container")" != true ]]; then break; fi
    sleep 1
  done
  echo "Server did not become ready" >&2
  exit 1
}
loopback="$(python3 -c 'import ipaddress, socket
host = ipaddress.IPv4Address(socket.gethostbyname("localhost"))
if not host.is_loopback: raise SystemExit("localhost must resolve to loopback")
print(host)')"
start
docker cp "$container:/usr/local/bin/cogniviumd" "$work/server"
cmp "$binary" "$work/server"
test "$(curl --noproxy '*' -4sS --max-time 10 -o /dev/null -w '%{http_code}' "$base/v1/resources/sample")" = 401
auth=(-H "authorization: Bearer $token")
curl --noproxy '*' -4fsS --max-time 15 "${auth[@]}" -H 'content-type: application/json' \
  -H 'idempotency-key: sample' -d '{"id":"sample","payload":{"kind":"entity","canonical_id":"entity:sample","entity_type":"sample","state":"ready"}}' \
  "$base/v1/resources" >/dev/null
docker stop --time 30 "$container" >/dev/null
docker rm "$container" >/dev/null
container=""
start
curl --noproxy '*' -4fsS --max-time 15 "${auth[@]}" "$base/v1/resources/sample" | grep -q '"entity:sample"'
echo "Native image passed identity, binary equality, readiness, authorization and volume recovery"
