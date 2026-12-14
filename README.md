# WSSMux TCP batching experiment

The candidate is 57bae0c5 on top of f7c84a5f. This branch stores the lab
fixtures and measurements for review separately from the source branch.
Three rotated repetitions per arm, 60 test processes, Linux 6.18.60-0-virt,
8 vCPUs, no external NIC, Go 1.26.12. WHPX interrupt injection warnings
are recorded in stderr files. The TLS fixture checks the peer certificate
and negotiates TLS 1.3. It uses Go TLS rather than the production uTLS
handshake. Both sockets were checked for BBR and the dialer explicitly
disabled MPTCP. Each transfer has a 10 s deadline and each process is
limited to 230 s. Measurements include both peers in one guest process.

## Files

* ws16a covers held streams, clean and severe. ws16b covers concurrent
  small and regular payloads and one-stream echo latency. ws16c covers
  mild, medium and full93. Full profiles run 15 transfers per process.
* ws16r and ws16r2 failed to boot before tests due to the IO-APIC timer.
  ws16r3 uses no_timer_check at boot for correctness checks only. It runs Linux race suites in short mode and a separate non-race
  end-to-end churn test. The short suites retain their skip messages. ws16x ran the buffered
  stress profile with race detection and both long smux transfers without
  race instrumentation in a second guest with the same boot workaround.
* Each MATRIX block identifies profile, repetition and arm. LAB_CC is
  read back from accepted and connected sockets. AUDIT contains counts,
  byte receipts and SHA-256 verification outcomes or echo latencies.
  ns and cpu_ns are nanoseconds. StallUS is the largest read gap.
  One-way gaps include time to the first read at the payload receiver.
  Duplex includes final digest reads. Hold tests keep all streams live
  with at most 64 tiny exchanges in flight. They do not measure 25K
  simultaneous bulk uploads. CPU/Gbps is total process CPU divided by
  verified payload bits per second over the same time interval.
* Fanout runs reflect both directions, 64 streams x 256 exchanges of
  256 bytes or 32 streams x 64 exchanges of 4096 bytes. Every payload
  and reply is verified. Per-run latencies are in stream-major order.
  writes is the change in /proc/self/io syscw for both peers during
  the test, not a count of network packets. The rate cap is per direction.
* Run python3 analyze.py in this directory to rebuild runs.csv,
  medians.csv and failed.json. Counts of trials, failures and receipt
  timeouts are totals. Other values are medians across the three runs.
  Per-size rows have only three observations. p99 in a 15-item transfer
  run is its maximum. The echo and fanout workloads give more useful
  estimates of interactive latency. Verify files with sha256sum -c SHA256SUMS.

## Reproduction

Use fresh source archives for both revisions. Copy the *_test.go files
here into internal/utils/network in each archive, replacing only the test
fixture ws_announcement_test.go. The original measurements used the same
source files by test overlay. The fanout test was added for ws16b.
Build with CGO_ENABLED=0 go test -c -ldflags="-s -w" -o /path/to/arm.test
./internal/utils/network. Put the original at /work/base.test and the
candidate at /work/net.test in an isolated disposable Linux guest.
Place controlled_lab.sh and transport_audit.sh in /work. Use run.sh as
the guest entry point from /work, changing HY_PROFILES for each log.

| Log | HY_PROFILES |
|---|---|
| ws16a | hold10 hold25 clean severe |
| ws16b | small regular tail |
| ws16c | mild medium full93 |

The harness reuses the benchmark fixture from PR 317. The arm is selected
by the binary and BP_WSSMUX_BATCH, so both binaries use the fixture's
TCP-only mode named original. No dependency on that PR is needed to
build the product. For the race run, omit test overlays, compile smux
and network with -race and internal/e2e without -race. race.sh shows
the exact guest arguments and assumes the guest glibc runtime layout.
The initial PowerShell overlay invocation error is kept in build-notes.txt.
