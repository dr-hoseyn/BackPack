#!/bin/sh
# Sourced after the isolated-namespace checks in controlled_lab.sh.
set -eu
export BP_HYBRID_AUTO=0 BP_HYBRID_CC="$HY_AUDIT_CC" BP_HYBRID_YIELD=responder
export BP_HYBRID_DIRECT=1 BP_HYBRID_OWN_MEDIUM=1 HY_AUDIT_MATRIX=1
export HY_HOLD="" HY_PILOT=0
failed=0
for profile_id in ${HY_PROFILES:-clean mild medium severe hold10 hold25}; do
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
  case "$rep" in
   1) modes="original hybrid-tcp hybrid";;
   2) modes="hybrid-tcp hybrid original";;
   3) modes="hybrid original hybrid-tcp";;
  esac
  if [ "$profile_id" = dual ];then modes=hybrid;fi
  if [ "$profile_id" = policy ];then
   modes="default bbr"
   if [ "$rep" = 2 ];then modes="bbr default";fi
  fi
  if [ "$profile_id" = diagnose ];then
   case "$rep" in
    1) modes="hybrid hybrid-old hybrid-tcp first fixed";;
    2) modes="first fixed hybrid hybrid-tcp hybrid-old";;
    3) modes="hybrid-tcp hybrid-old fixed first hybrid";;
   esac
  fi
  if [ "${HY_BULK_COMPARE:-0}" = 1 ];then
   [ "$HY_AUDIT_CC" = bbr ] || exit 2
   case "$profile_id" in
    diagnose|policy) exit 2;;
    dual) modes=bulk-bbr;;
    *)
     case "$rep" in
      1) modes="$modes bbr bulk-bbr";;
      2) modes="bulk-bbr $modes bbr";;
      3) modes="bbr bulk-bbr $modes";;
     esac;;
   esac
  fi
  for arm in $modes; do
   HY_MODE=$arm
   export HY_DIAG="" BP_HYBRID_GROW_WINDOW=1
   if [ "${HY_BULK_COMPARE:-0}" = 1 ];then
    BP_HYBRID_AUTO=0 BP_HYBRID_AUTO_CC="" HY_AUTO_PAIR=""
    case "$arm" in
     bbr|bulk-bbr) HY_MODE=hybrid BP_HYBRID_AUTO=1 HY_AUTO_PAIR=$arm BP_HYBRID_AUTO_CC=$arm;;
    esac
   fi
   if [ "$profile_id" = diagnose ];then
    HY_DIAG=$arm
    if [ "$arm" = first ];then HY_MODE=hybrid;fi
    if [ "$arm" = fixed ];then HY_MODE=hybrid BP_HYBRID_GROW_WINDOW=0;fi
   fi
   if [ "$profile_id" = policy ]; then
    HY_MODE=hybrid HY_AUTO_PAIR=$arm BP_HYBRID_AUTO_CC=""
    if [ "$arm" = bbr ];then BP_HYBRID_AUTO_CC=bbr;fi
   fi
   echo "MATRIX $profile_id $rep $arm"
   bin=$HY_BIN
   if [ "$HY_MODE" = original ]; then bin=${HY_BASE:-$PWD/base.test}; fi
   setup
   rc=0
   timeout -s KILL 230 ip netns exec bpclient "$bin" -test.run '^TestTransportAudit$' -test.v -test.timeout=220s || rc=$?
   echo "RESULT $profile_id $rep $arm $rc"
   cleanup
   if [ "$rc" != 0 ]; then failed=1; fi
  done
 done
done
echo MATRIX_DONE
exit "$failed"
