#!/usr/bin/env bash
# Network faults on this server, used by run.sh. Every rule it adds is
# tagged nucladb-fault so heal removes exactly those.
#   fault.sh cut IP...      drop all traffic to and from each IP
#   fault.sh delay IP MS    add MS of delay on the interface that reaches IP
#   fault.sh heal           undo both
set -u
case ${1:-} in
cut)
  shift
  for ip in "$@"; do
    sudo iptables -I INPUT -s "$ip" -j DROP -m comment --comment nucladb-fault
    sudo iptables -I OUTPUT -d "$ip" -j DROP -m comment --comment nucladb-fault
  done
  ;;
delay)
  dev=$(ip -o route get "$2" | sed -n 's/.* dev \([^ ]*\).*/\1/p')
  sudo tc qdisc add dev "$dev" root netem delay "${3}ms"
  echo "$dev" >~/.nucladb-fault-dev
  ;;
heal)
  while sudo iptables -S | grep -q nucladb-fault; do
    rule=$(sudo iptables -S | grep nucladb-fault | head -1 | sed 's/^-A /-D /')
    eval "sudo iptables $rule"
  done
  if [ -s ~/.nucladb-fault-dev ]; then
    sudo tc qdisc del dev "$(cat ~/.nucladb-fault-dev)" root 2>/dev/null
    rm -f ~/.nucladb-fault-dev
  fi
  ;;
*)
  echo "usage: fault.sh cut IP... | delay IP MS | heal" >&2
  exit 2
  ;;
esac
