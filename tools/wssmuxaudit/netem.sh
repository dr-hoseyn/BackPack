#!/bin/sh
# Run only in a new network namespace or a disposable, offline VM.
set -eu
[ "$#" -gt 0 ] || { echo "supply network test binaries"; exit 2; }
[ "$(ls /sys/class/net)" = lo ] || { echo "requires isolated loopback"; exit 2; }
ip link set lo up
ip link set lo mtu 1500
export BP_AUDIT_SHAPED=1 BP_WSSMUX_AUDIT=1
failed=0
run_case() {
 echo "CASE $binary rtt=$rtt loss=$loss profile=$profile"
 if ! "$binary" -test.v -test.timeout 40s -test.run '^TestWSSMuxAudit/shaped-v2$'; then
  failed=1
 fi
 tc -s qdisc show dev lo
 tc qdisc del dev lo root
}
for rtt in 20 50 100 200; do
 for loss in 0 0.5 1 3; do
  profile=symmetric
  for binary in "$@"; do
   tc qdisc add dev lo root netem delay "$((rtt/2))ms" loss random "$loss%" seed 42
   run_case
  done
 done
done
rtt=100
loss=3
profile=asymmetric
for binary in "$@"; do
 tc qdisc add dev lo root handle 1: prio bands 2 priomap 1 1 1 1 1 1 1 1 1 1 1 1 1 1 1 1
 tc qdisc add dev lo parent 1:1 handle 10: netem delay 50ms loss random 3% seed 42 rate 5mbit
 tc qdisc add dev lo parent 1:2 handle 20: netem delay 50ms rate 20mbit
 tc filter add dev lo protocol ip parent 1: prio 1 u32 match ip src 127.0.0.2/32 flowid 1:1
 run_case
done
exit "$failed"
