#!/bin/sh
# Render (and most PaaS platforms) assign the public HTTP port at runtime
# via $PORT rather than a fixed one — Docker's exec-form ENTRYPOINT can't
# expand that itself, so this script does it via a shell before exec'ing
# the real binary. gRPC stays on a fixed internal port since it isn't the
# platform's public-facing one; only the REST/JSON gateway needs to bind
# wherever $PORT points.
set -eu
allow_unauth=""
if [ "${NUCLADB_ALLOW_UNAUTHENTICATED:-}" = "1" ]; then
  allow_unauth="-allow-unauthenticated"
fi
port="${PORT:-8080}"

if [ -z "${NUCLADB_BOOT_TENANTS:-}" ]; then
  exec nucladbd -data-dir=/data -grpc-addr=:9090 -http-addr=":${port}" ${allow_unauth} "$@"
fi

# NUCLADB_BOOT_TENANTS="name:dim,other:dim" creates those tenants once the
# server is up, with the NUCLADB_API_KEY admin key. On a host with no disk
# every restart starts empty, so this puts the tenants back each time. A
# tenant that already exists is left as it is.
nucladbd -data-dir=/data -grpc-addr=:9090 -http-addr=":${port}" ${allow_unauth} "$@" &
pid=$!
trap 'kill -TERM "$pid" 2>/dev/null' TERM INT

until wget -q -O /dev/null "http://127.0.0.1:${port}/healthz" 2>/dev/null; do
  kill -0 "$pid" 2>/dev/null || { wait "$pid"; exit $?; }
  sleep 0.5
done

for entry in $(echo "$NUCLADB_BOOT_TENANTS" | tr ',' ' '); do
  name="${entry%%:*}"
  dim="${entry#*:}"
  if wget -q -O /dev/null \
    --header "Content-Type: application/json" \
    --header "X-API-Key: ${NUCLADB_API_KEY:-}" \
    --post-data "{\"tenant_id\":\"${name}\",\"dim\":${dim}}" \
    "http://127.0.0.1:${port}/v1/tenants" 2>/dev/null; then
    echo "nucladb boot: created tenant ${name} (dim ${dim})"
  else
    echo "nucladb boot: tenant ${name} not created (it may already exist)"
  fi
done

# wait returns early when a signal arrives, so wait again while the server
# finishes shutting down, then pass on its exit code.
status=0
wait "$pid" || status=$?
if kill -0 "$pid" 2>/dev/null; then
  status=0
  wait "$pid" || status=$?
fi
exit "$status"
