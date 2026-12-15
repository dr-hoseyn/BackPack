# MPTCP engineering report

**Experimental. Production acceptance remains open.** Reviewed against
BackPack v1.29.1 at `f7c84a5f`. This branch extends the existing strict
`mptcpmux` implementation. It does not change the default transport.
See [configuration and limits](mptcp-admission.md).

## Architecture assessment

| Concern | Existing mechanism | Decision in this branch |
| --- | --- | --- |
| Reverse authentication | The listener generation seats an authenticated client. The control channel issues the nonce for data sockets. | Retain TLS 1.3, the private token, certificate checks, nonce and smux v2 negotiation. |
| Pool lifecycle | Client pool growth, 16 pending secure dials, jittered control reconnects and replacement requests already exist. | Derive an optional session limit from aggregate smux receive credit. Keep the existing reconnect loop. |
| Stream placement | WSSMux ranks ready sessions outside the queue lock, checks eligibility again under lock and repairs slow opens. Strict mux previously checked only receive pressure. | Run a separate strict ranking pass over the same ready set. Preserve queue ownership, admission slots, FIFO order and cancellation. |
| Data path | WSSMux coalesces announcements and uses a vector sender. Strict mux has its own batched sender over TLS. Relay workers and smux flow control are shared. | No changes to wire bytes, sender implementations, short-write handling or relay buffer ownership. |
| Recovery | Control loss can replace the seated client. A surviving subflow can carry the original socket. | Keep one watcher per socket. Keep estimates only for currently established IDs. A suspected stall reduces admission priority. No replay. |
| Linux integration | Strict socket protocol and peer-key checks already excluded TCP fallback. | Read paired subflow diagnostics, verify optional congestion policy, count fallback and expose health. A separate opt-in helper manages a reserved endpoint. |

## Checks run on this branch

Go 1.26.12 on Windows amd64. A disposable QEMU guest used the Debian
6.12.117 amd64 kernel, two emulated CPUs and 768 MiB RAM. It had loopback
only. Linux test binaries were cross-compiled with CGO disabled. These
checks do not qualify an Ubuntu 24.04 deployment.

- Short package tests passed on Windows and Linux. Tests cover invalid
  diagnostics, reordering, stale counters, queue pressure, silent paths,
  recovery hysteresis, five policies, cancellation, private trust, TLS
  version, rejected fallback and explicit socket congestion control.
- Windows `go test -race ./internal/mptcpmux` passed. Linux-targeted
  `go vet ./...` and staticcheck on the changed engine packages passed.
  The Windows build of the full server and CLI is blocked by existing
  Unix-specific code including `Setpgid` and `ListenWithBuffers`.
  Formatting was checked on the LF Git archive because the Windows
  checkout converts unmodified files to CRLF.
- Linux strict loopback negotiated MPTCP and read back `reno` on both
  ends. The compatibility test counted and logged one ordinary TCP
  fallback. A strict setup attempt on an ordinary socket was refused.
- The end-to-end test verified 32 concurrent 32 KiB echoes, scheduler
  admissions, server replacement, new connections and zero remaining
  transport registrations. The final run took 5.66 s. EOF at the induced
  control shutdown was expected. This check is not a heap or FD leak proof.
- Four targeted queue and WSSMux recovery regressions passed. The first
  matrix trial timed out waiting for WSSMux's coalesced open. The fixture
  now sends and consumes a setup marker before timing either mux variant.
- A separate 0.67 s Linux lifecycle run observed two, one and two
  established subflows at **both** ends with verified 4096-byte echoes on
  a single smux stream. The guest fixture used generic netlink to withdraw
  and restore a secondary loopback endpoint. The supplied shell equivalent
  uses iproute2. These are endpoint changes on one interface. They do
  not measure real uplink failover. The Python helper passed three
  mocked policy, validation and dry-run tests. Live privileged use of
  that helper remains unverified.

### Short matrix smoke run

One trial per mode in the same guest process. Two workers, 64-byte
round trips, 250 ms send window, uncapped loopback. Mbps counts both
directions. The raw variants each used two connections. Each mux variant
used one connection containing two streams. The matrix bypasses reverse
pairing and pool selection.

| Mode | Verified echoes | Payload Mbps | p50 ms | p95 ms | p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| WSSMux | 562 | 2.270 | 0.769 | 1.458 | 3.184 |
| TCP + TLS | 1328 | 5.391 | 0.302 | 0.640 | 2.601 |
| MPTCP + TLS | 1041 | 4.153 | 0.386 | 0.805 | 1.272 |
| MPTCP + TLS + smux | 520 | 2.117 | 0.862 | 1.602 | 2.068 |

A separate Windows microbenchmark of a single cached admission score
reported 9.145 ns/op and zero allocations/op at `-benchtime=100ms`. It
excludes queue ranking, monitoring and network I/O. Neither experiment
supports a capacity recommendation or a speed comparison.

## Reproduction on a dedicated Linux test machine

The short path below runs the focused suite. Use a host with Linux 6.5+
and MPTCP enabled. The last command requires privileges for a temporary
network namespace. It changes no host interface.

```sh
go test ./internal/mptcpmux -timeout 10s
BP_REQUIRE_MPTCP=1 go test -race ./internal/mptcpmux ./cmd ./internal/e2e \
  -run '^Test(MPTCPMuxConcurrentForwardingAndShutdown|MPTCPMuxFullInfoOnLoopback|MPTCPMuxRequiresPrivateDirectV2)$' -timeout 30s
python3 -B -m unittest discover tools/mptcp
go test -c ./internal/utils/network -o "$PWD/network.test"
export TESTBIN="$PWD/network.test"
bash tools/mptcp/matrix.sh smoke
sudo env TESTBIN="$TESTBIN" bash tools/mptcp/lifecycle.sh
```

The following opt-in profiles are for a later lab run. **They were not
run during this task.** Execute only on dedicated hosts with sufficient
memory, ports and file descriptors. The scale case can require more than
100,000 descriptors, 100,000 simultaneous TLS endpoints and significant
setup time. Set resource limits for the test process and reserve memory
for the OS. The soak runs four sequential 24-hour trials.

```sh
bash tools/mptcp/matrix.sh rates
bash tools/mptcp/matrix.sh scale
bash tools/mptcp/matrix.sh mixed
bash tools/mptcp/matrix.sh silent
bash tools/mptcp/matrix.sh soak
BP_MUX_CHURN=1 BP_MUX_STREAMS=128 BP_MUX_DURATION=30s \
  "$TESTBIN" -test.run '^TestMuxCarrierComparison$' -test.v -test.timeout 4m
sudo env TESTBIN="$TESTBIN" W="$(mktemp -d)" BP_MPTCP_TLS=1 BP_RESTORE=1 \
  unshare --net --mount --fork bash internal/e2e/testdata/mptcp-live.sh
sudo env TESTBIN="$TESTBIN" W="$(mktemp -d)" BP_MATRIX=1 BP_MUX_PATHS=1 \
  unshare --net --mount --fork bash internal/e2e/testdata/mptcp-live.sh
```

The rate profile targets 100, 300 and 600 Mbps aggregate payload. Scale
uses 10K, 25K and 50K workers. Mixed uses 16 KiB for one in eight workers
and 64 bytes for the others. Silent holds sockets and checks a final echo.
The namespace matrix configures 100 and 40 Mbps, 5 and 20 ms one-way
delay, 1 ms jitter and 0.1% loss. The separate outage case brings down
the primary link, restores it after one second and verifies subsequent
traffic. Link-up by itself does not prove a subflow rejoined.

Run each mode in a fresh process for comparisons. Repeat under a controlled
CPU quota and cgroup memory limit. Record the kernel, sysctls, CPU,
allocation and resource trends, failed runs, and changes in `nstat -az`,
`ss -Mnti` and `tc -s qdisc` on both ends. The matrix emits CPU per GiB,
cores per Gbps, process heap divided by worker count, allocations per
second, FD and goroutine samples, and bounded ring percentiles. The CPU
and FD fields require Linux. Midpoint queue, reordering and retransmission
counters are MPTCP-only samples across both peers. Derive time series and
retransmission rates from external interval samples. A single midpoint
cannot establish growth. Compare repeated same-host trials with varied
order and uncertainty estimates before attributing any improvement.

## Remaining gates

The full CI suite, repository-wide race and coverage gates, vulnerability
scan, long stability, memory/CPU stress, production route diversity and
realistic loss/reordering have not been verified. Linux owns packet
scheduling and congestion control. Admission policies affect new logical
streams only. Physical per-path memory ceilings, authoritative backup
flags and exact failure-to-reinjection times are unavailable through the
implemented diagnostics. The helper is an optional namespace policy with
one reserved endpoint. The transport does not manage arbitrary host routes
or provide independent per-connection netlink control. No production or
performance claim follows from these checks.

## خلاصهٔ فارسی

<div dir="rtl">

در نسخهٔ آزمایشی، زمان‌بند برای هر جریان تازه یک اتصال تأییدشده انتخاب می‌کند.
آزمایش ۳۲ جریان هم‌زمان و آزمایش حذف و بازگشت زیرجریان روی همان اتصال در
لینوکس مجازی موفق بود. هر دو مسیر آزمایش دوم از یک رابط محلی استفاده کردند.
جدول بالا فقط اجرای کوتاه برای کنترل صحت است. آزمون پایداری ۲۴ ساعته،
فشار منابع، مقیاس ۵۰ هزار اتصال، بررسی کامل CI و آزمون روی لینک‌های مستقل
انجام نشده‌اند. آمادگی عملیاتی و برتری سرعت اثبات نشده است.

</div>

*Last verified against Backpack v1.30.0 (2026-12-15)*
