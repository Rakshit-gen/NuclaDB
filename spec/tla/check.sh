#!/bin/sh
# Model-checks ShardLease. Each broken config must fail; the real one runs
# in simulation mode, since a full search takes far longer than CI should
# (see README.md).
#   TLA2TOOLS=path/to/tla2tools.jar ./check.sh
set -eu
cd "$(dirname "$0")"
jar=${TLA2TOOLS:-tla2tools.jar}
work=$(mktemp -d)
trap 'rm -rf "$work"; rm -f ShardLease_TTrace_*' EXIT
tlc() {
	cfg=$1
	shift
	java -XX:+UseParallelGC -cp "$jar" tlc2.TLC -deadlock -workers auto \
		-metadir "$work/meta-$(basename "$cfg")" -config "$cfg.cfg" "$@" ShardLease.tla
}
for c in broken/*.cfg; do
	c=${c%.cfg}
	if tlc "$c" >"$work/out" 2>&1; then
		echo "FAIL $c: expected a violation, TLC found none"
		exit 1
	fi
	if ! grep -q "is violated" "$work/out"; then
		cat "$work/out"
		echo "FAIL $c: TLC stopped without a violation"
		exit 1
	fi
	echo "ok   $c: $(grep 'is violated' "$work/out")"
done
if ! tlc ShardLease -simulate num=300000 -depth 40 -seed 1 >"$work/out" 2>&1; then
	cat "$work/out"
	echo "FAIL ShardLease"
	exit 1
fi
echo "ok   ShardLease: no violation in 300000 random behaviors"
