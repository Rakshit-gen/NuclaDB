#!/usr/bin/env bash
# Runs the multi-machine cluster test against three Linux servers you can
# SSH into. See README.md in this directory.
#
#   PUBLIC="pub0 pub1 pub2" PRIVATE="priv0 priv1 priv2" test/cluster/run.sh
#
# PUBLIC is how this machine reaches them over SSH; PRIVATE is how they
# reach each other. Optional: SSH_USER (default ubuntu), N (vectors to
# load, default 20000), WRITE_SECS (default 60).
set -euo pipefail

read -r -a pub <<<"${PUBLIC:?set PUBLIC to the three SSH addresses}"
read -r -a priv <<<"${PRIVATE:?set PRIVATE to the three private addresses}"
[ "${#pub[@]}" -eq 3 ] && [ "${#priv[@]}" -eq 3 ] || { echo "need exactly three PUBLIC and three PRIVATE addresses" >&2; exit 2; }
user=${SSH_USER:-ubuntu}
n=${N:-20000}
write_secs=${WRITE_SECS:-60}
repo=$(cd "$(dirname "$0")/../.." && pwd)
work=${WORK:-$repo/test/cluster/out}
mkdir -p "$work"
results=$work/results.txt
: >"$results"

ssh_opts=(-o StrictHostKeyChecking=accept-new -o ConnectTimeout=10 -o ServerAliveInterval=15)
on() { local i=$1; shift; ssh "${ssh_opts[@]}" "$user@${pub[$i]}" "$@"; }
say() { echo "== $*" | tee -a "$results"; }
run() { "$@" 2>&1 | tee -a "$results"; }

# Undo any fault still in place, whatever happens.
heal() {
  for i in 0 1 2; do on "$i" "[ -x ./fault.sh ] && ./fault.sh heal" || true; done
}
trap heal EXIT

say "build"
case $(on 0 uname -m) in
  aarch64 | arm64) arch=arm64 ;;
  x86_64) arch=amd64 ;;
  *) echo "unknown architecture" >&2; exit 1 ;;
esac
(cd "$repo" && go build -o "$work/nucladbd-local" ./cmd/nucladbd &&
  GOOS=linux GOARCH=$arch go build -o "$work/nucladbd" ./cmd/nucladbd &&
  GOOS=linux GOARCH=$arch go build -o "$work/workload" ./test/cluster/workload)

say "certificates and API key"
rm -rf "$work/certs"
for i in 0 1 2; do
  "$work/nucladbd-local" cluster-certs -dir "$work/certs" -name "n$i" -hosts "${priv[$i]}" >/dev/null
done
[ -s "$work/key" ] || openssl rand -hex 24 >"$work/key"
chmod 600 "$work/key"

peers=""
for i in 0 1 2; do
  peers+="n$i=${priv[$i]}:7000,${priv[$i]}:9090,${priv[$i]}:7100;"
done
peers=${peers%;}
addrs="${priv[0]}:9090,${priv[1]}:9090,${priv[2]}:9090"

say "install"
for i in 0 1 2; do
  on "$i" "pkill -9 -x nucladbd; rm -rf ~/nucladb-data ~/certs; mkdir -p ~/certs" || true
  scp -q "${ssh_opts[@]}" "$work/nucladbd" "$work/workload" "$work/key" "$repo/test/cluster/fault.sh" "$user@${pub[$i]}:"
  scp -q "${ssh_opts[@]}" "$work/certs/ca.pem" "$work/certs/n$i.pem" "$work/certs/n$i-key.pem" "$user@${pub[$i]}:certs/"
  # Ubuntu images on most clouds reject inbound traffic beyond SSH; let
  # the other two servers in.
  for j in 0 1 2; do
    [ "$i" = "$j" ] && continue
    on "$i" "sudo iptables -C INPUT -s ${priv[$j]} -j ACCEPT 2>/dev/null || sudo iptables -I INPUT -s ${priv[$j]} -j ACCEPT"
  done
done

start() {
  local i=$1
  on "$i" "NUCLADB_API_KEY=\$(cat ~/key) setsid nohup ./nucladbd -data-dir ~/nucladb-data -http-addr 127.0.0.1:8080 \
    -cluster-node-id n$i -cluster-peers '$peers' \
    -cluster-cert certs/n$i.pem -cluster-key certs/n$i-key.pem -cluster-ca certs/ca.pem \
    -dim 128 -metric cosine >>nucladb.log 2>&1 </dev/null &"
}
healthy() {
  local i=$1
  for _ in $(seq 60); do
    on "$i" "curl -sfk https://127.0.0.1:8080/healthz >/dev/null" && return 0
    sleep 1
  done
  echo "server $i didn't become healthy; last log lines:" >&2
  on "$i" "tail -20 nucladb.log" >&2
  return 1
}
workload() { on 0 "NUCLADB_API_KEY=\$(cat ~/key) ./workload $1 -addrs $addrs -ca certs/ca.pem -n $n ${*:2}"; }

say "start"
for i in 0 1 2; do start "$i"; done
for i in 0 1 2; do healthy "$i"; done
sleep 5 # shard leaders settle

say "machines"
for i in 0 1 2; do
  run on "$i" "echo server $i: \$(nproc) cores, \$(free -g | awk '/Mem/{print \$2}') GB, \$(uname -m)"
done
say "network round trip server 0 to 1 and 2"
run on 0 "ping -c 5 -q ${priv[1]} | tail -1; ping -c 5 -q ${priv[2]} | tail -1"

say "1. load and search"
run workload load
run workload search -concurrency 1 -queries 300
run workload search -concurrency 8 -queries 1000

say "2. kill -9 server 2 while writing, restart it 20s later"
workload write -duration "${write_secs}s" -prefix kill- -out acked-kill.txt >"$work/write-kill.log" 2>&1 &
writer=$!
sleep 15
on 2 "pkill -9 -x nucladbd"
echo "killed server 2 at t=15s" | tee -a "$results"
sleep 20
start 2
echo "restarted server 2 at t=35s" | tee -a "$results"
wait "$writer" || true
cat "$work/write-kill.log" >>"$results"
tail -1 "$work/write-kill.log"
healthy 2
sleep 10 # catch up
run workload verify -acked acked-kill.txt

say "3. cut server 1 off from the other two while writing, heal 25s later"
workload write -duration "${write_secs}s" -prefix partition- -out acked-partition.txt >"$work/write-partition.log" 2>&1 &
writer=$!
sleep 15
on 1 "./fault.sh cut ${priv[0]} ${priv[2]}"
echo "partitioned server 1 at t=15s" | tee -a "$results"
sleep 25
heal
echo "healed at t=40s" | tee -a "$results"
wait "$writer" || true
cat "$work/write-partition.log" >>"$results"
tail -1 "$work/write-partition.log"
sleep 10
run workload verify -acked acked-partition.txt

say "4. 20ms added delay on server 1"
on 1 "./fault.sh delay ${priv[0]} 20"
run on 0 "ping -c 3 -q ${priv[1]} | tail -1"
run workload search -concurrency 8 -queries 500
workload write -duration 20s -prefix delay- -out acked-delay.txt >"$work/write-delay.log" 2>&1 || true
tail -1 "$work/write-delay.log" | tee -a "$results"
heal
run workload verify -acked acked-delay.txt

say "done"
for i in 0 1 2; do on "$i" "pkill -x nucladbd" || true; done
echo "results in $results"
