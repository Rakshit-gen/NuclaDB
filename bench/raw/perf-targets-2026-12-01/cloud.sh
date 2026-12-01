#!/usr/bin/env bash
# Perf runs on the GCP VMs: 3 nodes + 1 client. Usage: cloud.sh setup | cloud.sh run <main|exp> [rounds]
set -euo pipefail
cd "$(dirname "$0")"
ips() { /opt/homebrew/share/google-cloud-sdk/bin/gcloud compute instances describe "$1" --zone us-central1-a --format="value(networkInterfaces[0].$2)"; }
[ -s ips.env ] || { for h in nb-0 nb-1 nb-2 nb-client; do echo "$(ips $h 'accessConfigs[0].natIP') $(ips $h networkIP)"; done > ips.env; }
PUB=($(awk 'NR<=3{print $1}' ips.env)); PRIV=($(awk 'NR<=3{print $2}' ips.env)); CPUB=$(awk 'NR==4{print $1}' ips.env)
ssh_opts=(-i ~/.ssh/google_compute_engine -o StrictHostKeyChecking=accept-new -o ConnectTimeout=20 -o ServerAliveInterval=15 -o LogLevel=ERROR)
on() { local h=$1; shift; ssh "${ssh_opts[@]}" "$USER@$h" "$@"; }
peers=""; for i in 0 1 2; do peers+="n$i=${PRIV[$i]}:7000,${PRIV[$i]}:9090,${PRIV[$i]}:7100;"; done; peers=${peers%;}
addrs="${PRIV[0]}:9090,${PRIV[1]}:9090,${PRIV[2]}:9090"
N=${N:-20000}

if [ "$1" = setup ]; then
  for h in "${PUB[@]}" $CPUB; do for _ in $(seq 30); do on $h true 2>/dev/null && break; sleep 5; done; done
  [ -x ./nucladbd-local ] || (cd ~/dev/nucladb && go build -o "$OLDPWD/nucladbd-local" ./cmd/nucladbd)
  rm -rf certs; for i in 0 1 2; do ./nucladbd-local cluster-certs -dir certs -name "n$i" -hosts "${PRIV[$i]}" >/dev/null; done
  [ -s key ] || openssl rand -hex 24 > key; chmod 600 key
  for i in 0 1 2; do
    on "${PUB[$i]}" "mkdir -p certs"
    scp -q "${ssh_opts[@]}" certs/ca.pem certs/n$i.pem certs/n$i-key.pem "$USER@${PUB[$i]}:certs/"
  done
  on $CPUB "mkdir -p certs"; scp -q "${ssh_opts[@]}" certs/ca.pem "$USER@$CPUB:certs/"
  echo setup done; exit 0
fi

bin=nucladbd-$2; rounds=${3:-1}
start_node() { local i=$1; on "${PUB[$i]}" "${ENVX:-} NUCLADB_API_KEY=\$(cat ~/key) setsid nohup ./$bin -data-dir ~/data -http-addr 127.0.0.1:8080 \
      -cluster-node-id n$i -cluster-peers '$peers' -cluster-cert certs/n$i.pem -cluster-key certs/n$i-key.pem -cluster-ca certs/ca.pem \
      -dim 128 -metric cosine ${EXTRA:-} >>node.log 2>&1 </dev/null &"; }
wl() { on $CPUB "NUCLADB_API_KEY=\$(cat ~/key) ./workload $1 -addrs $addrs -ca certs/ca.pem -n $N ${*:2}"; }
for r in $(seq "$rounds"); do
  for i in 0 1 2; do on "${PUB[$i]}" "pkill -9 -f "^./nucladbd-"; rm -rf ~/data ~/node.log" || true; done
  for i in 0 1 2; do
    on "${PUB[$i]}" "${ENVX:-} NUCLADB_API_KEY=\$(cat ~/key) setsid nohup ./$bin -data-dir ~/data -http-addr 127.0.0.1:8080 \
      -cluster-node-id n$i -cluster-peers '$peers' -cluster-cert certs/n$i.pem -cluster-key certs/n$i-key.pem -cluster-ca certs/ca.pem \
      -dim 128 -metric cosine ${EXTRA:-} >>node.log 2>&1 </dev/null &"
  done
  for i in 0 1 2; do on "${PUB[$i]}" 'for _ in $(seq 60); do curl -sfk https://127.0.0.1:8080/readyz >/dev/null && exit 0; sleep 1; done; tail -5 node.log; exit 1'; done
  sleep 5
  echo "== $bin round $r"
  wl load | tail -1
  [ "$1" = run ] || continue
  for f in true false; do for c in ${SEARCH_C:-1 32}; do echo "filter=$f $(wl search -filter=$f -concurrency "$c" -queries ${Q:-3000} | tail -1)"; done; done
  for c in ${WRITE_C:-12 48}; do wl write -concurrency "$c" -duration ${SECS:-20}s -prefix "w$c-" -out acked.txt 2>&1 | grep -v '^t=' | tail -1; done
  if [ -n "${METRICS:-}" ]; then
    for i in 0 1 2; do on "${PUB[$i]}" "curl -fsSk -H \"Authorization: Bearer \$(cat key)\" https://127.0.0.1:8080/metrics" > "$METRICS-$2-$i.prom" || true; done
  fi
done
if [ "$1" = fault ]; then
  echo "== $bin fault: kill -9 n2 at 15s, restart at 35s, 60s of 12 writers"
  wl write -concurrency 12 -duration 60s -prefix kill- -out acked-kill.txt > fault-write.log 2>&1 &
  w=$!; sleep 15; on "${PUB[2]}" "pkill -9 -f '^./nucladbd-'"; sleep 20; start_node 2; wait $w
  grep -v '^t=' fault-write.log | tail -2
  on "${PUB[2]}" 'for _ in $(seq 60); do curl -sfk https://127.0.0.1:8080/readyz >/dev/null && exit 0; sleep 1; done; exit 1'; sleep 10
  wl verify -acked acked-kill.txt | tail -4
fi
