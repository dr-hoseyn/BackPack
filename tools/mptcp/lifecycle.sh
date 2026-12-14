#!/usr/bin/env bash
# Run in a new network namespace. The outer step never changes its own links.
set -euo pipefail
: "${TESTBIN:?absolute path to the network test binary}"
if [[ ${1:-} != isolated ]]; then
  exec unshare --net --fork bash "$0" isolated
fi
[[ /proc/self/ns/net -ef /proc/1/ns/net ]] && exit 2
dir=$(mktemp -d)
trap 'rm -f "$dir/withdraw" "$dir/restore"; rmdir "$dir"' EXIT
ip link set lo up
sysctl -qw net.mptcp.enabled=1
ip mptcp limits set subflows 2 add_addr_accepted 2
add() { ip mptcp endpoint add 127.0.0.2 id 7 dev lo subflow; }
add
BP_PM_TEST_DIR="$dir" "$TESTBIN" -test.run '^TestMPTCPMuxSubflowLifecycle$' -test.v -test.timeout 14s &
pid=$!
for action in withdraw restore; do
  for i in {1..250}; do
    [[ -e "$dir/$action" ]] && break
    kill -0 "$pid" 2>/dev/null || break
    sleep .02
  done
  if [[ ! -e "$dir/$action" ]]; then wait "$pid"; exit 1; fi
  if [[ $action == withdraw ]]; then ip mptcp endpoint delete id 7; else add; fi
done
wait "$pid"
