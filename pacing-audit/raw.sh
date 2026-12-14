set -eu
profile=audit delay=46500us jitter=2ms loss=0 HY_SINGLE_PATH=1
failed=0
for rep in 1 2 3;do
 setup
 echo RAW "$rep"
 timeout -s KILL 120 ip netns exec bpclient "$HY_BIN" -test.run '^TestRawPacing$' -test.v -test.timeout=115s || failed=1
 cleanup
done
exit "$failed"
