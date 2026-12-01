#!/usr/bin/env bash
# Unattended GCP benchmark job. Runs detached on the Mac; writes into the repo's
# bench/raw; deletes every VM when done (and on any exit).
set -uo pipefail
G=$(cd "$(dirname "$0")" && pwd)
OUT=$HOME/dev/nucladb/bench/raw/perf-targets-2026-12-01/gcp2
mkdir -p "$OUT"
GC=/opt/homebrew/share/google-cloud-sdk/bin/gcloud
log() { echo "[$(date +%H:%M:%S)] $*" | tee -a "$OUT/job.log"; }
delete() { log "deleting $*"; $GC compute instances delete "$@" --zone us-central1-a -q >>"$OUT/job.log" 2>&1; }
trap 'delete nb-0 nb-1 nb-2 nb-client; log "job exit"' EXIT
cd "$G"
O=(-i ~/.ssh/google_compute_engine -o LogLevel=ERROR -o ConnectTimeout=20 -o ServerAliveInterval=15)
C=$(awk 'NR==4{print $1}' ips.env)

log "1. cluster matrix: 2 rounds x 6 builds"
for r in 1 2; do
  order="main writes avx filter placement all"
  [ "$r" = 2 ] && order="all placement filter avx writes main"
  for b in $order; do
    Q=2000 METRICS="$OUT/m$r" ./cloud.sh run "$b" >>"$OUT/matrix.txt" 2>&1 || log "run $b round $r failed"
    log "done $b round $r"
  done
done

log "2. fault: kill -9 and restart a node mid-write"
for b in main all; do ./cloud.sh fault "$b" >>"$OUT/fault.txt" 2>&1 || log "fault $b failed"; log "done fault $b"; done
delete nb-0 nb-1 nb-2

log "3. SIFT1M on the client VM (nucladbd vs qdrant, main vs all)"
ssh "${O[@]}" "$USER@$C" 'set -e; cd ~
  [ -s sift/sift_base.fvecs ] || { curl -sf --retry 3 -o sift.tar.gz ftp://ftp.irisa.fr/local/texmex/corpus/sift.tar.gz && tar xzf sift.tar.gz; }
  [ -x qdrant ] || { curl -sfL -o q.tgz https://github.com/qdrant/qdrant/releases/latest/download/qdrant-x86_64-unknown-linux-gnu.tar.gz && tar xzf q.tgz; }
  ls sift; ./qdrant --version' >>"$OUT/sift1m.txt" 2>&1 || log "sift/qdrant download failed"
for b in main all; do
  ssh "${O[@]}" "$USER@$C" "cd ~ && ./www/compare -nucladbd ./www/nucladbd-$b -qdrant ./qdrant -data ./sift -iterations 3 -out sift1m-$b.md -raw sift1m-$b.json" >>"$OUT/sift1m.txt" 2>&1 || log "sift1m $b failed"
  scp -q "${O[@]}" "$USER@$C:sift1m-$b.*" "$OUT/" 2>/dev/null
  log "done sift1m $b"
done
log "all done"
