#!/usr/bin/env bash
# Runs the cluster fault test on this machine: three real nucladbd
# processes over TLS on loopback, each limited to 2 cores, with the
# workload in ../cluster/workload. See README.md in this directory.
#
#   test/cluster/local.sh
#
# Optional: N (vectors to load, default 5000), WRITE_SECS (default 40),
# RESTORE=1 to rehearse checkpoint retrieval and recovery on this host.
# PROFILE_SECS to measure 12 durable writers and capture before/after metrics.
# Network delay and cut links need separate machines (run.sh); here a
# frozen process (SIGSTOP) stands in for a node the others can't reach.
set -euo pipefail

n=${N:-5000}
write_secs=${WRITE_SECS:-40}
repo=$(cd "$(dirname "$0")/../.." && pwd)
work=${WORK:-$(mktemp -d)}
results=$work/results.txt
mkdir -p "$work"
: >"$results"
cd "$work"

say() { echo "== $*" | tee -a "$results"; }
run() { "$@" 2>&1 | tee -a "$results"; }

stop_all() {
  for i in 0 1 2; do
    if [ -s "pid$i" ]; then
      kill -CONT "$(cat "pid$i")" 2>/dev/null || true
      kill "$(cat "pid$i")" 2>/dev/null || true
    fi
  done
  wait 2>/dev/null || true
}
trap stop_all EXIT

say "build"
(cd "$repo" && go build -o "$work/nucladbd" ./cmd/nucladbd && go build -o "$work/workload" ./test/cluster/workload)
for i in 0 1 2; do ./nucladbd cluster-certs -dir certs -name "n$i" -hosts 127.0.0.1 >/dev/null; done
openssl rand -hex 24 >key
chmod 600 key
export NUCLADB_API_KEY
NUCLADB_API_KEY=$(cat key)

peers=""
for i in 0 1 2; do peers+="n$i=127.0.0.1:1700$i,127.0.0.1:1909$i,127.0.0.1:1710$i;"; done
peers=${peers%;}
addrs=127.0.0.1:19090,127.0.0.1:19091,127.0.0.1:19092

start() {
  local i=$1 data_dir=${2:-d$1}
  GOMAXPROCS=2 ./nucladbd -data-dir "$data_dir" -http-addr "127.0.0.1:1808$i" \
    -cluster-node-id "n$i" -cluster-peers "$peers" \
    -cluster-cert "certs/n$i.pem" -cluster-key "certs/n$i-key.pem" -cluster-ca certs/ca.pem \
    -dim 128 -metric cosine >>"log$i" 2>&1 </dev/null &
  echo $! >"pid$i"
}
healthy() {
  for _ in $(seq 60); do
    curl -sf --cacert certs/ca.pem "https://127.0.0.1:1808$1/readyz" >/dev/null && return 0
    sleep 1
  done
  echo "server $1 didn't become healthy:" >&2
  tail -20 "log$1" >&2
  return 1
}
workload() { ./workload "$1" -addrs "$addrs" -ca certs/ca.pem -n "$n" "${@:2}"; }
# writer runs a write workload in the background into write-$1.log.
writer() { workload write -read-probes -concurrency 4 -duration "${write_secs}s" -prefix "$1-" -out "acked-$1.txt" >"write-$1.log" 2>&1; }
finish() {
  local status=0
  wait "$1" || status=$?
  grep -v "^t=" "write-$2.log" | tee -a "$results"
  return "$status"
}

say "start"
for i in 0 1 2; do start "$i"; done
for i in 0 1 2; do healthy "$i"; done
sleep 5

say "1. load and search"
run workload load
run workload search -concurrency 1 -queries 200
run workload search -concurrency 4 -queries 500

if [ -n "${PROFILE_SECS:-}" ]; then
  say "profile: 12 durable writers for ${PROFILE_SECS}s"
  metrics() {
    local phase=$1
    for i in 0 1 2; do
      curl -fsS --cacert certs/ca.pem -H "Authorization: Bearer $NUCLADB_API_KEY" \
        "https://127.0.0.1:1808$i/metrics" >"metrics-$phase-$i.prom"
    done
  }
  metrics before
  run workload write -concurrency 12 -duration "${PROFILE_SECS}s" -prefix profile- -out acked-profile.txt
  metrics after
  run workload verify -acked acked-profile.txt
fi

say "2. kill -9 server 2 while writing, restart it 15s later"
writer kill &
w=$!
sleep 10
kill -9 "$(cat pid2)"
echo "killed server 2 at t=10s" | tee -a "$results"
sleep 15
start 2
echo "restarted server 2 at t=25s" | tee -a "$results"
finish "$w" kill
healthy 2
sleep 10
run workload verify -acked acked-kill.txt

say "3. freeze server 1 (SIGSTOP) while writing, thaw it 20s later"
writer freeze &
w=$!
sleep 10
kill -STOP "$(cat pid1)"
echo "froze server 1 at t=10s" | tee -a "$results"
sleep 20
kill -CONT "$(cat pid1)"
echo "thawed server 1 at t=30s" | tee -a "$results"
finish "$w" freeze
sleep 10
run workload verify -acked acked-freeze.txt

say "4. rolling restart while writing, one server every 10s"
writer rolling &
w=$!
for i in 0 1 2; do
  sleep 5
  kill "$(cat "pid$i")"
  while kill -0 "$(cat "pid$i")" 2>/dev/null; do sleep 0.2; done
  start "$i"
  healthy "$i"
  echo "restarted server $i" | tee -a "$results"
done
finish "$w" rolling
sleep 10
run workload verify -acked acked-rolling.txt

say "5. stop every server, start them again, read everything back"
stop_all
for i in 0 1 2; do start "$i"; done
for i in 0 1 2; do healthy "$i"; done
sleep 10
cat acked-kill.txt acked-freeze.txt acked-rolling.txt >acked-all.txt
if [ -n "${PROFILE_SECS:-}" ]; then cat acked-profile.txt >>acked-all.txt; fi
# Every loaded vector and every confirmed write. A write that gave up may
# still have landed, so the count can be higher.
run workload verify -acked acked-all.txt -include-seed -min-count $((n + $(wc -l <acked-all.txt)))
run workload search -concurrency 4 -queries 200

if [ "${RESTORE:-0}" = 1 ]; then
  say "6. restore a stopped checkpoint into fresh directories"
  issued_key=$(workload issue-restore-key)
  stop_all
  python3 "$repo/test/cluster/checkpoint.py" backup checkpoint n0=d0 n1=d1 n2=d2
  SECONDS=0
  cp -R checkpoint retrieved-checkpoint
  python3 "$repo/test/cluster/checkpoint.py" restore retrieved-checkpoint n0=restore0 n1=restore1 n2=restore2
  for i in 0 1 2; do start "$i" "restore$i"; done
  for i in 0 1 2; do healthy "$i"; done
  NUCLADB_API_KEY="$issued_key" run workload verify -acked acked-all.txt -include-seed
  say "retrieval through readiness and verified readback: ${SECONDS}s"
fi

say "done"
echo "results in $results"
