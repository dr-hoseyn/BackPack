#!/bin/sh
# Sourced after the isolated-namespace checks in controlled_lab.sh.
set -eu
export BP_HYBRID_AUTO=0 BP_HYBRID_CC=cubic BP_HYBRID_YIELD=responder
export BP_HYBRID_DIRECT=1 BP_HYBRID_OWN_MEDIUM=1 HY_AUDIT_MATRIX=1
export HY_HOLD="" HY_PILOT=0
failed=0
for profile_id in ${HY_PROFILES:-clean mild medium severe hold10 hold25}; do
 profile=audit HY_HOLD="" HY_SINGLE_PATH=1
 export HY_ECHO="" HY_HIGH_RTT=0
 case "$profile_id" in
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
  clean) delay=1ms jitter=200us loss=0;;
  mild) delay=3ms jitter=500us loss=1;;
  medium) delay=5ms jitter=1ms loss=3;;
  severe) delay=10ms jitter=2ms loss=5;;
  wancontrol) HY_HIGH_RTT=1 delay=46500us jitter=2ms loss=0;;
  wanlab) HY_HIGH_RTT=1 delay=46500us jitter=2ms loss=5;;
  hold10) profile=hold HY_HOLD=10000;;
  hold25) profile=hold HY_HOLD=25000;;
  *) exit 2;;
 esac
 for rep in ${HY_AUDIT_REPS:-1 2 3}; do
  case "$rep" in
   1) modes="original hybrid-tcp hybrid";;
   2) modes="hybrid-tcp hybrid original";;
   3) modes="hybrid original hybrid-tcp";;
  esac
  if [ "$profile_id" = dual ];then modes=hybrid;fi
  for HY_MODE in $modes; do
   echo "MATRIX $profile_id $rep $HY_MODE"
   bin=$HY_BIN
   if [ "$HY_MODE" = original ]; then bin=${HY_BASE:-$PWD/base.test}; fi
   setup
   rc=0
   timeout -s KILL 230 ip netns exec bpclient "$bin" -test.run '^TestTransportAudit$' -test.v -test.timeout=220s || rc=$?
   echo "RESULT $profile_id $rep $HY_MODE $rc"
   cleanup
   if [ "$rc" != 0 ]; then failed=1; fi
  done
 done
done
echo MATRIX_DONE
exit "$failed"
