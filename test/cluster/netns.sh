#!/usr/bin/env bash
# Runs the cluster fault test on one Linux machine with each server in its
# own network namespace, so faults between servers are real: iptables cuts
# the links of a server that keeps running, and tc netem delays its
# packets. CI runs this on every push. Needs Linux, sudo, iproute2 and
# iptables. See README.md in this directory.
#
#   test/cluster/netns.sh
#
# Optional: N (vectors to load, default 5000), WRITE_SECS (default 40),
# WORK (where logs and results go).
set -euo pipefail

n=${N:-5000}
write_secs=${WRITE_SECS:-40}
repo=$(cd "$(dirname "$0")/../.." && pwd)
work=${WORK:-$(mktemp -d)}
results=$work/results.txt
mkdir -p "$work"
: >"$results"
cd "$work"

ip_of() { echo "10.77.0.$(($1 + 1))"; }
say() { echo "== $*" | tee -a "$results"; }
run() { "$@" 2>&1 | tee -a "$results"; }
# pids prints the processes running in server $1's namespace.
pids() { sudo ip netns pids "ns$1" 2>/dev/null || true; }
signal() { for p in $(pids "$2"); do sudo kill "-$1" "$p" 2>/dev/null || true; done; }

cleanup() {
  set +e
  for i in 0 1 2; do
    signal CONT "$i"
    signal KILL "$i"
    sudo ip netns exec "ns$i" "$repo/test/cluster/fault.sh" heal 2>/dev/null
    sudo ip netns del "ns$i" 2>/dev/null
  done
  sudo ip link del br-ndb 2>/dev/null
  while sudo iptables -C FORWARD -i br-ndb -j ACCEPT 2>/dev/null; do sudo iptables -D FORWARD -i br-ndb -j ACCEPT; done
}
trap cleanup EXIT
(cleanup) # leftovers from a run that was killed

say "network"
# A bridge joins the three namespaces, and this machine reaches them at
# 10.77.0.254 to run the workload. Docker's FORWARD policy would drop
# bridged packets, so they are let through.
sudo ip link add br-ndb type bridge
sudo ip addr add 10.77.0.254/24 dev br-ndb
sudo ip link set br-ndb up
sudo iptables -I FORWARD -i br-ndb -j ACCEPT
for i in 0 1 2; do
  sudo ip netns add "ns$i"
  sudo ip link add "veth$i" type veth peer name eth0 netns "ns$i"
  sudo ip link set "veth$i" master br-ndb up
  sudo ip netns exec "ns$i" ip addr add "$(ip_of "$i")/24" dev eth0
  sudo ip netns exec "ns$i" ip link set eth0 up
  sudo ip netns exec "ns$i" ip link set lo up
done
sudo ip netns exec ns0 ping -c 2 -q "$(ip_of 1)" | tail -1 | tee -a "$results"

say "build"
(cd "$repo" && go build -o "$work/nucladbd" ./cmd/nucladbd && go build -o "$work/workload" ./test/cluster/workload)
for i in 0 1 2; do ./nucladbd cluster-certs -dir certs -name "n$i" -hosts "$(ip_of "$i")" >/dev/null; done
openssl rand -hex 24 >key
chmod 600 key
export NUCLADB_API_KEY
NUCLADB_API_KEY=$(cat key)

peers=""
for i in 0 1 2; do peers+="n$i=$(ip_of "$i"):17000,$(ip_of "$i"):19090,$(ip_of "$i"):17100;"; done
peers=${peers%;}
addrs="$(ip_of 0):19090,$(ip_of 1):19090,$(ip_of 2):19090"

# Each server gets one core; the workload uses what's left.
start() {
  local i=$1
  local data_dir=${2:-d$i}
  sudo env GOMAXPROCS=1 NUCLADB_API_KEY="$NUCLADB_API_KEY" ip netns exec "ns$i" \
    ./nucladbd -data-dir "$data_dir" -http-addr "$(ip_of "$i"):18080" \
    -cluster-node-id "n$i" -cluster-peers "$peers" \
    -cluster-cert "certs/n$i.pem" -cluster-key "certs/n$i-key.pem" -cluster-ca certs/ca.pem \
    -dim 128 -metric cosine >>"log$i" 2>&1 </dev/null &
}
stop() {
  signal TERM "$1"
  while [ -n "$(pids "$1")" ]; do sleep 0.2; done
}
healthy() {
  for _ in $(seq 60); do
    curl -sfk "https://$(ip_of "$1"):18080/readyz" >/dev/null && return 0
    sleep 1
  done
  echo "server $1 didn't become healthy:" >&2
  tail -20 "log$1" >&2
  return 1
}
workload() { ./workload "$1" -addrs "$addrs" -ca certs/ca.pem -n "$n" "${@:2}"; }
writer() { workload write -concurrency 4 -duration "${write_secs}s" -prefix "$1-" -out "acked-$1.txt" >"write-$1.log" 2>&1; }
finish() {
  wait "$1"
  grep -v "^t=" "write-$2.log" | tee -a "$results"
}
fault() { sudo ip netns exec "ns$1" "$repo/test/cluster/fault.sh" "${@:2}"; }

say "start"
for i in 0 1 2; do start "$i"; done
for i in 0 1 2; do healthy "$i"; done
sleep 5

say "1. load and search"
run workload load
run workload search -concurrency 4 -queries 500

say "2. kill -9 server 2 while writing, restart it 15s later"
writer kill &
w=$!
sleep 10
signal KILL 2
echo "killed server 2 at t=10s" | tee -a "$results"
sleep 15
start 2
echo "restarted server 2 at t=25s" | tee -a "$results"
finish "$w" kill
healthy 2
sleep 10
run workload verify -acked acked-kill.txt

say "3. cut server 1 off from the other two while writing, heal 25s later"
# Clients still reach server 1, the way a client on its side of a split
# would: what it can't get a replica to confirm must fail, not be lost.
writer partition &
w=$!
sleep 10
fault 1 cut "$(ip_of 0)" "$(ip_of 2)"
echo "cut server 1 off at t=10s" | tee -a "$results"
sleep 25
fault 1 heal
echo "healed at t=35s" | tee -a "$results"
finish "$w" partition
sleep 15
run workload verify -acked acked-partition.txt

say "4. 20ms added delay on server 1, then search and write"
fault 1 delay "$(ip_of 0)" 20
sudo ip netns exec ns0 ping -c 3 -q "$(ip_of 1)" | tail -1 | tee -a "$results"
run workload search -concurrency 4 -queries 300
workload write -concurrency 4 -duration 20s -prefix delay- -out acked-delay.txt >write-delay.log 2>&1
grep -v "^t=" write-delay.log | tee -a "$results"
fault 1 heal
sleep 10
run workload verify -acked acked-delay.txt

say "5. stop every server, start them again, read everything back"
for i in 0 1 2; do stop "$i"; done
for i in 0 1 2; do start "$i"; done
for i in 0 1 2; do healthy "$i"; done
sleep 10
cat acked-kill.txt acked-partition.txt acked-delay.txt >acked-all.txt
# Every loaded vector and every confirmed write. A write that gave up may
# still have landed, so the count can be higher.
run workload verify -acked acked-all.txt -min-count $((n + $(wc -l <acked-all.txt)))
run workload search -concurrency 4 -queries 200

say "6. restore the stopped cluster into fresh data directories and verify"
issued_key=$(curl --fail --silent --show-error --cacert certs/ca.pem \
  -H "Authorization: Bearer $NUCLADB_API_KEY" -H "Content-Type: application/json" \
  --data '{"name":"restore-check","tenants":["*"]}' "https://$(ip_of 0):18080/v1/keys" \
  | python3 -c 'import json, sys; print(json.load(sys.stdin)["key"])')
for i in 0 1 2; do stop "$i"; done
sudo python3 "$repo/test/cluster/checkpoint.py" backup checkpoint n0=d0 n1=d1 n2=d2
# Include retrieval of the staged archives, extraction, startup and readback
# in the elapsed time. This job uses a local copy for the retrieval step.
SECONDS=0
sudo cp -R checkpoint retrieved-checkpoint
sudo python3 "$repo/test/cluster/checkpoint.py" restore retrieved-checkpoint n0=restore0 n1=restore1 n2=restore2
for i in 0 1 2; do start "$i" "restore$i"; done
for i in 0 1 2; do healthy "$i"; done
NUCLADB_API_KEY="$issued_key" run workload verify -acked acked-all.txt -min-count $((n + $(wc -l <acked-all.txt)))
echo "clean-room retrieval, restore and issued-key readback: ${SECONDS}s" | tee -a "$results"

say "done"
echo "results in $results"
