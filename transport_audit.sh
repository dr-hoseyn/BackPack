#!/bin/sh
# Sourced after the isolated-namespace checks in controlled_lab.sh.
set -eu
export BP_HYBRID_AUTO=0 BP_HYBRID_CC="$HY_AUDIT_CC" BP_HYBRID_YIELD=responder
export BP_HYBRID_DIRECT=1 BP_HYBRID_OWN_MEDIUM=1 HY_AUDIT_MATRIX=1
export HY_HOLD="" HY_PILOT=0
failed=0
for profile_id in ${HY_PROFILES:-clean mild medium severe hold10 hold25}; do
 export WS_KIB=""
 testname=TestTransportAudit
 profile=audit HY_HOLD="" HY_SINGLE_PATH=1
 export HY_ECHO="" HY_HIGH_RTT=0 HY_AUTO_PAIR="" BP_HYBRID_AUTO=0 BP_HYBRID_AUTO_CC=""
 case "$profile_id" in
  returncut)
   profile=hold HY_SINGLE_PATH=1
   for rep in 1 2 3;do
    setup
    echo "RETURN_CUT $rep"
    HY_DIGEST_CUT=1 timeout -s KILL 30 ip netns exec bpclient "$HY_BIN" -test.run '^TestHybridDigestReturnCut$' -test.v -test.timeout=25s || failed=1
    cleanup
   done
   continue;;
  regress)
   profile=paths HY_SINGLE_PATH=0
   export HY_AUDIT=1 HY_REJOIN=1
   for rep in 1 2 3;do
    setup
    echo "REGRESS $rep"
    rc=0
    timeout -s KILL 180 ip netns exec bpclient "$HY_BIN" -test.run '^TestHybrid(CarrierFailure|CancelChurn|HealthCost|Rejoin)$' -test.v -test.timeout=165s || rc=$?
    echo "REGRESS_END $rep $rc"
    cleanup
    if [ "$rc" != 0 ];then failed=1;fi
   done
   continue;;
  echo) profile=paths HY_ECHO=single;;
  dual) profile=paths HY_ECHO=dual HY_SINGLE_PATH=0;;
  tail) HY_ECHO=tail delay=1ms jitter=200us loss=0;;
  small|regular)
   testname=TestWSFanout delay=1ms jitter=200us loss=0
   if [ "$profile_id" = regular ];then WS_KIB=4;fi;;
  clean) delay=1ms jitter=200us loss=0;;
  mild) delay=3ms jitter=500us loss=1;;
  medium) delay=5ms jitter=1ms loss=3;;
  severe) delay=10ms jitter=2ms loss=5;;
  policy)
   [ "$HY_AUDIT_CC" = bbr ] || exit 2
   BP_HYBRID_AUTO=1 HY_HIGH_RTT=1 delay=46500us jitter=2ms loss=5;;
  full93) delay=46500us jitter=2ms loss=5;;
  diagnose) HY_HIGH_RTT=1 delay=46500us jitter=2ms loss=0;;
  wancontrol) HY_HIGH_RTT=1 delay=46500us jitter=2ms loss=0;;
  wanlab) HY_HIGH_RTT=1 delay=46500us jitter=2ms loss=5;;
  hold10) profile=hold HY_HOLD=10000;;
  hold25) profile=hold HY_HOLD=25000;;
  *) exit 2;;
 esac
 for rep in ${HY_AUDIT_REPS:-1 2 3}; do
  modes="original batch"
  if [ "$rep" = 2 ];then modes="batch original";fi
  for arm in $modes; do
   HY_MODE=original
   export BP_WSSMUX_BATCH=0
   bin=/work/base.test
   if [ "$arm" = batch ];then bin=$HY_BIN BP_WSSMUX_BATCH=1;fi
   echo "MATRIX $profile_id $rep $arm"
   setup
   rc=0
   timeout -s KILL 230 ip netns exec bpclient "$bin" -test.run "^${testname}$" -test.v -test.timeout=220s || rc=$?
   echo "RESULT $profile_id $rep $arm $rc"
   cleanup
   if [ "$rc" != 0 ]; then failed=1; fi
  done
 done
done
echo MATRIX_DONE
exit "$failed"
