# WSSMux measurements and reproduction

## Current revision • Windows LAN fast path

**Both regressions cleared in this test environment.** Against the immediately preceding revision, the median eight-stream bulk rate increased 38.3% in 12 matched rounds. CPU/GiB fell 13.1%. Against the earlier, fixed-window profile, the same measurements improved 35.2% and 12.0%. The independent longer transfer below improved on both metrics in all ten pairs. No real WAN, native Linux or production speedup is implied.

### Three revisions under the same load

All measurements below use Go 1.26.12 on Windows amd64 loopback, GOMAXPROCS=4, v2 framed WebSocket over verified TLS 1.3, the LAN switch on at both ends, batch off, system socket defaults at entry, and identical deterministic SHA-256 checks. **b** is the fixed-window LAN version from round three. **c** is the shared-window LAN version from round four. **n** is this revision. Twelve rounds used each of the six possible orders twice. Fresh processes per version, same workload sequence within a process. Medians are across runs, including medians of individual p99s. Absolute rates fluctuated with host load. Compare within each series.

An initial six-pair check reproduced the issue. Eight-way bulk b → c moved from 867 to 806 MiB/s and from 3.875 to 4.250 CPU s/GiB. Four-way mixed sustained CPU moved 4.198 → 4.354. The magnitude of the loss varied in the subsequent three-way test. This is why both earlier revisions were rerun alongside n.

| Workload | Rate change vs c | Lower CPU/GiB vs c | Lower p99 vs c |
|---|---:|---:|---:|
| Eight-way short bulk | +38.3% in median, faster in 12/12 | 13.1% lower median, 9/12 | 48.8% lower median, 11/12 |
| Four-way sustained mixed | +14.0%, 11/12 | 9.7%, 11/12 | 7.2%, 9/12 |
| Eight-way sustained mixed | +17.7%, 10/12 | 7.2%, 11/12 | 48.4%, 12/12 |

Rates are verified MiB/s. Each direction has its own completion time. CPU is process seconds/GiB for both peers and verification. p50, p95 and p99 are milliseconds for a bulk block read, a small probe round trip or an open, echo and close. Jain measures rate fairness. Heap and working set (RSS) are end snapshots in MiB without forced GC outside idle. Each bulk-only case here transfers 128 MiB total using 256 KiB blocks in both directions. The short and long mixed cases transfer 192 and 768 MiB respectively plus 512 probes.

| Workload | Mode | MiB/s | Down | Up | CPU | p50 | p95 | p99 | Jain | Heap | RSS | B/op | Alloc/op |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| bulk × 1 | b | 768.310 | 466.1 | 384.2 | 4.500 | 0.137 | 0.529 | 1.156 | 0.9926 | 4.09 | 19.00 | 3311.3 | 10.14 |
| bulk × 1 | c | 740.284 | 377.7 | 371.2 | 4.938 | 0.175 | 0.619 | 1.690 | 0.9999 | 3.92 | 18.87 | 3014.9 | 9.54 |
| bulk × 1 | n | 850.646 | 439.0 | 425.3 | 3.938 | 0.115 | 0.371 | 1.146 | 1.0000 | 4.35 | 19.28 | 3956.6 | 9.42 |
| bulk × 4 | b | 639.188 | 435.2 | 319.6 | 5.000 | 1.711 | 4.923 | 10.038 | 0.9720 | 9.29 | 25.62 | 4585.0 | 9.96 |
| bulk × 4 | c | 659.086 | 346.6 | 330.4 | 4.875 | 2.090 | 4.728 | 12.208 | 0.9997 | 8.99 | 25.25 | 4078.8 | 10.12 |
| bulk × 4 | n | 821.087 | 421.9 | 410.5 | 4.500 | 1.797 | 3.684 | 5.101 | 0.9994 | 9.66 | 25.88 | 5541.5 | 9.87 |
| bulk × 8 | b | 593.875 | 358.9 | 296.9 | 5.188 | 4.633 | 13.502 | 19.399 | 0.9912 | 16.05 | 32.86 | 6036.5 | 9.75 |
| bulk × 8 | c | 580.572 | 295.0 | 290.3 | 5.250 | 5.076 | 15.601 | 24.958 | 0.9995 | 15.79 | 32.56 | 5379.6 | 9.91 |
| bulk × 8 | n | 803.141 | 417.1 | 403.0 | 4.562 | 3.974 | 7.882 | 12.769 | 0.9992 | 17.36 | 33.97 | 8852.2 | 9.87 |
| short + 4 | b | 651.335 | 440.1 | 327.2 | 5.207 | 0.288 | 1.843 | 3.258 | 0.9769 | 10.40 | 37.08 | 448.3 | 7.01 |
| short + 4 | c | 632.425 | 350.2 | 333.0 | 5.207 | 0.345 | 1.796 | 3.005 | 0.9991 | 16.44 | 39.01 | 445.8 | 7.06 |
| short + 4 | n | 754.246 | 418.8 | 410.3 | 4.665 | 0.108 | 1.666 | 2.532 | 0.9996 | 11.86 | 40.58 | 550.1 | 6.92 |
| long + 4 | b | 661.747 | 449.2 | 331.0 | 5.031 | 0.869 | 2.715 | 4.849 | 0.9743 | 10.53 | 36.62 | 435.2 | 8.28 |
| long + 4 | c | 704.318 | 363.4 | 352.1 | 5.041 | 0.790 | 2.238 | 3.634 | 0.9998 | 10.23 | 40.27 | 343.0 | 8.45 |
| long + 4 | n | 802.645 | 416.8 | 401.3 | 4.552 | 0.972 | 2.315 | 3.373 | 0.9997 | 10.71 | 39.15 | 400.3 | 8.21 |
| long + 8 | b | 613.047 | 388.8 | 306.5 | 4.979 | 1.528 | 4.772 | 12.244 | 0.9888 | 16.98 | 36.58 | 1105.8 | 8.01 |
| long + 8 | c | 641.151 | 339.6 | 320.5 | 4.895 | 1.592 | 4.768 | 12.719 | 0.9995 | 16.70 | 37.85 | 1033.9 | 8.04 |
| long + 8 | n | 754.739 | 389.9 | 379.5 | 4.541 | 1.722 | 4.410 | 6.565 | 0.9998 | 18.11 | 39.06 | 1449.3 | 7.93 |
| churn | b | 0.453 | – | – | 3776.000 | 0.246 | 0.372 | 0.565 | – | 3.03 | 32.87 | 3949.6 | 52.06 |
| churn | c | 0.556 | – | – | 2560.000 | 0.203 | 0.306 | 0.450 | – | 4.32 | 37.66 | 3930.4 | 50.05 |
| churn | n | 0.561 | – | – | 2720.000 | 0.204 | 0.302 | 0.440 | – | 9.95 | 42.45 | 3894.6 | 50.04 |

Overlap-only probe p99 for c → n fell 3.52 → 3.18 ms in short mixed, 3.63 → 3.37 ms in sustained four-way and 12.72 → 7.54 ms in sustained eight-way. Median overlap counts changed from 256 to 202.5, 506 to 508 and 506 to 384, respectively. All-probe and overlap-only tails improved despite fewer eligible probes in some cases. Four-way sustained p50 and p95 rose from 0.790 and 2.238 to 0.972 and 2.315 ms. Eight-way mixed p50 rose from 1.592 to 1.722 ms. The two bulk targets and eight-way mixed showed median 15 goroutines and 150 Windows handles for all three builds.

### Independent longer transfer

Ten alternating pairs, c then n in odd rounds. Both binaries were rebuilt with the added bulk8 subtest. This compares 128 MiB and 768 MiB without interactive probes, then Churn. Each pair used the same ordering of workloads. In the 768 MiB test n was faster in 10/10, used less CPU/GiB in 10/10 and improved p99 in 9/10. The median gains were 24.6%, 13.1% and 30.1% respectively. Bytes allocated per operation rose 38.6% while the number of allocations fell 2.0%. Heap rose about 1.25 MiB. The shorter eight-way test in this series repeated a 30.5% rate gain. Its CPU/GiB fell 10.2%.

| Workload | Mode | MiB/s | Down | Up | CPU | p50 | p95 | p99 | Jain | Heap | RSS | B/op | Alloc/op |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| bulk × 8 | c | 587.272 | 305.3 | 293.6 | 5.500 | 5.170 | 15.350 | 20.097 | 0.9996 | 15.78 | 31.50 | 5674.0 | 10.15 |
| bulk × 8 | n | 766.168 | 385.8 | 385.6 | 4.938 | 4.322 | 8.337 | 10.570 | 0.9995 | 17.33 | 32.80 | 8807.4 | 10.07 |
| 768 MiB × 8 | c | 610.846 | 312.8 | 305.4 | 5.344 | 5.095 | 11.940 | 22.049 | 0.9997 | 16.62 | 35.75 | 1193.8 | 8.97 |
| 768 MiB × 8 | n | 761.337 | 383.1 | 380.9 | 4.646 | 4.389 | 8.509 | 15.404 | 0.9999 | 17.88 | 36.28 | 1654.1 | 8.79 |
| churn | c | 0.546 | – | – | 2656.000 | 0.205 | 0.316 | 0.478 | – | 2.64 | 38.09 | 3961.3 | 50.11 |
| churn | n | 0.542 | – | – | 2624.000 | 0.208 | 0.322 | 0.458 | – | 25.82 | 43.65 | 3892.1 | 50.02 |

### Churn and memory

The three-way test gave a 6.25% higher median Churn CPU/GiB than c and the independent repeat gave 1.2% lower. CPU counters on Windows are coarse for this 256 KiB workload. Neither series establishes an improvement. Post-bulk heap snapshots before GC included earlier allocations. The independent test had a particularly large end-of-Churn difference of 2.64 → 25.82 MiB. See the controlled checks below.

The isolated series ran Churn first in each fresh process, followed by 1,024 idle streams and six activity windows (eight pairs). The soak series put the longer bulk transfer ahead of that sequence (five pairs). The next GC snapshot is the beginning of a new idle carrier after the previous test was cleaned up. Heap and working set are MiB. All idle samples follow a forced GC. These short observations cannot rule out a leak on much longer runs.

| Sequence | Version | Churn CPU/GiB | Churn p99 | End heap | Next GC | 1,024 idle | Last activity | Closed | RSS closed | Goroutines idle/closed | Handles idle/closed |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| isolated | c | 2624.0 | 0.482 | 3.45 | 0.90 | 4.07 | 4.00 | 2.19 | 21.20 | 15/9 | 150/148 |
| isolated | n | 2688.0 | 0.463 | 2.80 | 0.98 | 4.07 | 4.07 | 2.19 | 21.21 | 15/9 | 150/148 |
| soak | c | 2688.0 | 0.468 | 4.12 | 1.31 | 4.16 | 4.03 | 2.22 | 22.36 | 15/9 | 150/148 |
| soak | n | 2496.0 | 0.488 | 7.53 | 1.54 | 4.14 | 4.10 | 2.22 | 31.71 | 15/9 | 150/148 |

Fresh-process Churn had 2.4% higher median CPU/GiB, lower CPU in four of eight pairs and a 4% lower median p99. Its working set and post-close heap were similar. After bulk, active heap was higher before GC but converged near 2.22 MiB after close. The Windows working set after close remained higher at 31.7 vs 22.4 MiB. No runaway goroutine or handle growth appeared in these windows. The higher retained working set needs a longer native check.

### CPU profile and checks

In separate four-repeat profiles of the two eight-stream workloads, the cumulative share of WSASend fell from 29.05% to 22.49% and the sender loop from 39.85% to 35.20%. TLS records stayed essentially level at 4,826 → 4,825 per short eight-way transfer on the server. An individual TCP write can carry several TLS records. The profiles are diagnostic samples, not counts of kernel calls. Hash verification was retained, taking roughly a third of sampled CPU.

Both normal and opt-in Windows network suites passed. Targeted WSSMux race checks, nested smux short race, eight repetitions of the new pair race tests and relevant vet checks passed. Six cross-binary v1/v2 tests covered both directions against the pinned main peer and new-to-new, with 2 MiB per direction and half-close. Windows root go test -timeout 4m ./... still fails on missing Unix-specific declarations (Setpgid, ListenWithBuffers, adaptive.StartClient), atomic file mode and rename tests, and enginectl socket tests. The client transport and network packages passed. See round5/root.log.

In an offline Linux 6.12 QEMU guest the updated build passed 4,096 authenticated connections without unexpected EOFs. All three interrupted-carrier trials preserved sibling traffic. The pool was observed replenished after 192–270 ms. Churn p99 was 344.676 ms in emulation. All 33 selected top-level race-enabled guest tests passed, including carrier loss, service restoration and pairing. These are functional checks under emulation and concurrent host test load. Native Linux performance and actual WAN behavior remain unverified.

### Reproduce the current comparison

Start with the pull request branch and its full history. Use matching Go versions for all builds. Historical references to raw logs, patch files and the evidence archive refer to the local audit bundle. The commands below use the corresponding commits directly. These commands are for a POSIX shell. Use .exe suffixes for Windows. The third-round checkout receives the same harness to expose shared8. The 12-round comparison preceded the addition of bulk8. That case is selected only by the independent repeat. Every measured process had a Go timeout at most 120 seconds.

```sh
set -eu
export GOMAXPROCS=4
tmp=$(mktemp -d)
for v in b c; do
  mkdir "$tmp/$v"
  rev=947a8c2adfe1a006a8beabcaaed4aa7dfd7288b0
  if [ "$v" = c ]; then rev=3311f64d3602d26e3c985159285f75e94e3d9a5b; fi
  git archive "$rev" | tar -xf - -C "$tmp/$v"
  cp internal/utils/network/wssmux_audit_test.go "$tmp/$v/internal/utils/network/"
  (cd "$tmp/$v" && go test -c -o "$tmp/$v.test" ./internal/utils/network)
done
go test -c -o "$tmp/n.test" ./internal/utils/network
python3 tools/wssmuxaudit/compare.py "$tmp/c.test" "$tmp/n.test" "$tmp/final" --earlier-lan "$tmp/b.test" --revision-pairs 12
python3 tools/wssmuxaudit/compare.py "$tmp/c.test" "$tmp/n.test" "$tmp/long" --eight-pairs 10
cat "$tmp/final/medians.csv" "$tmp/long/medians.csv"
```

For the additional checks run the same c/n binaries with BP_WSSMUX_AUDIT=1, BP_WSSMUX_FAST_LAN=1, BP_WSSMUX_BATCH=0 and both BP_AUDIT_SHAPED and BP_AUDIT_UNALIGNED set to zero. Alternate order using the patterns `^TestWSSMuxAudit/(churn|idle)$` eight times and `^TestWSSMuxAudit/(bulk8|churn|idle)$` five times. Raw files and command exit codes are in round5.

## Historical results through round four

## Previous result for shared carriers and short connections

**Use the standard profile by default.** The opt-in LAN profile merits a controlled low-RTT trial. Windows amd64 loopback, Go 1.26.12, GOMAXPROCS=4, v2 with TLS and WebSocket framing. Both endpoints and the integrity checks share a process. Every pair alternated order with a fresh process per arm. Each workload used deterministic payloads and checked data. These are medians of individual run statistics. A p99 here is the median of run p99s. The paired counts show direction and variability.

- **b** is the previous LAN revision and **c** the revised LAN credit policy. Both use BP_WSSMUX_FAST_LAN=1. Twelve pairs ran the seven workloads below. No churn errors occurred across 24,576 stream exchanges per arm. Churn rate rose in 12/12 pairs, CPU/GiB fell in 12/12 and p99 fell in 9/12. The median server record count fell from 8,192 to 6,144 per 2,048 exchanges. The counter measures TLS records, not kernel calls. At just 128 payload bytes per exchange CPU/GiB is large. Median CPU per 2,048 exchanges fell from 0.844 to 0.625 seconds.
- Four-way sustained mixed rate rose in 9/12 pairs and probe p99 fell in 10/12. Its CPU/GiB rose 2.4%, median allocated bytes/op rose 50% and server records rose 4.4%. Median short mixed p50 rose from 0.279 to 0.319 ms, while its p99 fell in 11/12 pairs. Restricting samples to probes wholly inside all flow lifetimes gave short p99 of 3.79 → 2.55 ms and sustained 4.20 → 2.99 ms. Median counts were 180.5 → 260 and 507 → 507 out of 512.
- Single-flow and four-way bulk rates rose in 9/12 pairs each, with higher single-flow CPU. Eight-way bulk rate fell 4.4%, CPU/GiB rose 11.3% and p95 worsened. Its median p99 was lower but only 5/12 pairs improved. No reliable gain for the 64-byte workload.

Rates are verified MiB/s. Each direction has its own completion time. CPU is seconds/GiB. Latencies are milliseconds for bulk ReadFull, mixed probe RTT or full open/echo/close. Heap and working set (RSS) are end snapshots in MiB, sensitive to GC and test order. Jain measures per-flow rate fairness. Full CSV includes goroutines, handles and sample counts.

| Workload | Mode | MiB/s | Down | Up | CPU | p50 | p95 | p99 | Jain | Heap | RSS | B/op | Alloc/op |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 64 B × 4 | b | 4.239 | 2.2 | 2.1 | 740.000 | 0.105 | 0.188 | 0.344 | 0.9993 | 2.34 | 16.61 | 26.1 | 0.85 |
| 64 B × 4 | c | 4.229 | 2.2 | 2.1 | 784.000 | 0.105 | 0.187 | 0.350 | 0.9993 | 2.35 | 16.68 | 26.3 | 0.86 |
| bulk × 1 | b | 814.967 | 475.4 | 407.5 | 4.188 | 0.121 | 0.487 | 1.103 | 0.9918 | 4.07 | 20.63 | 3345.8 | 10.08 |
| bulk × 1 | c | 859.169 | 440.4 | 429.6 | 4.688 | 0.154 | 0.429 | 0.972 | 0.9999 | 3.89 | 20.44 | 2999.5 | 9.39 |
| bulk × 4 | b | 684.766 | 492.7 | 342.4 | 4.812 | 1.563 | 4.408 | 10.713 | 0.9719 | 9.24 | 26.01 | 4811.5 | 9.94 |
| bulk × 4 | c | 752.267 | 418.0 | 376.1 | 4.812 | 1.842 | 4.009 | 5.810 | 0.9988 | 8.93 | 25.73 | 4160.0 | 10.13 |
| bulk × 8 | b | 712.033 | 445.4 | 356.0 | 4.438 | 3.908 | 8.683 | 16.631 | 0.9884 | 15.85 | 32.85 | 5673.0 | 9.69 |
| bulk × 8 | c | 680.482 | 358.6 | 340.2 | 4.938 | 4.432 | 11.061 | 14.938 | 0.9989 | 15.75 | 32.71 | 5167.5 | 9.89 |
| short + 4 | b | 689.506 | 487.1 | 347.7 | 4.790 | 0.279 | 1.675 | 3.049 | 0.9711 | 11.08 | 39.11 | 485.3 | 7.03 |
| short + 4 | c | 720.408 | 402.5 | 378.7 | 4.873 | 0.319 | 1.610 | 2.361 | 0.9995 | 16.65 | 39.39 | 406.3 | 7.05 |
| long + 4 | b | 705.761 | 488.0 | 352.9 | 4.708 | 0.788 | 2.346 | 4.195 | 0.9741 | 10.40 | 39.10 | 385.7 | 8.32 |
| long + 4 | c | 761.505 | 394.4 | 380.7 | 4.822 | 0.727 | 2.010 | 2.993 | 0.9996 | 9.88 | 40.87 | 578.9 | 8.45 |
| churn | b | 0.491 | – | – | 3456.000 | 0.231 | 0.333 | 0.501 | – | 4.75 | 34.08 | 3983.4 | 52.06 |
| churn | c | 0.585 | – | – | 2560.000 | 0.196 | 0.292 | 0.427 | – | 2.73 | 33.71 | 3920.6 | 50.11 |

Ten separate pairs used the same updated harness on both revisions. The new shared8 workload holds the same 768 MiB bulk total and 512 probes as sustained, distributed over eight bidirectional streams. This is a different workload from the short bulk-only case. Median rate rose 9.9% (7/10). All-probe p99 was 1.6% higher. Median overlapping samples rose from 421 to 505.5 and overlap-only p99 fell from 12.73 to 10.38 ms (8/10). No uniform eight-worker improvement is established.

| Workload | Mode | MiB/s | Down | Up | CPU | p50 | p95 | p99 | Jain | Heap | RSS | B/op | Alloc/op |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| long + 8 | b | 639.341 | 406.0 | 319.7 | 4.979 | 1.428 | 4.134 | 11.050 | 0.9846 | 17.14 | 32.85 | 1196.9 | 8.09 |
| long + 8 | c | 702.379 | 368.8 | 351.2 | 5.020 | 1.501 | 3.987 | 11.224 | 0.9997 | 16.57 | 32.25 | 1016.3 | 8.13 |

### Current binary with the switch off and on

Eight independent pairs with ordinary settings (**std**) and LAN on both ends (**lan**). Sustained rate rose and p99 fell in all eight pairs. CPU/GiB fell in seven. Single-flow rate rose in six, four-way bulk rate in only four. Churn rate rose in seven. The small-message case saw slightly lower median throughput and higher allocation costs. Short mixed p50 increased, and eight-way bulk p95 rose. Compare within each series. Machine load and test order varied between series.

| Workload | Mode | MiB/s | Down | Up | CPU | p50 | p95 | p99 | Jain | Heap | RSS | B/op | Alloc/op |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 64 B × 4 | lan | 4.179 | 2.2 | 2.1 | 756.000 | 0.106 | 0.195 | 0.384 | 0.9992 | 2.34 | 16.61 | 26.6 | 0.85 |
| 64 B × 4 | std | 4.197 | 2.2 | 2.1 | 752.000 | 0.104 | 0.192 | 0.383 | 0.9993 | 2.31 | 16.49 | 24.4 | 0.80 |
| bulk × 1 | lan | 785.556 | 395.4 | 392.8 | 4.750 | 0.162 | 0.588 | 1.510 | 1.0000 | 3.84 | 20.52 | 3145.4 | 9.51 |
| bulk × 1 | std | 608.220 | 314.8 | 304.6 | 5.188 | 0.211 | 1.063 | 4.967 | 0.9994 | 5.05 | 21.34 | 5431.5 | 11.12 |
| bulk × 4 | lan | 737.688 | 377.7 | 368.8 | 4.812 | 1.899 | 4.132 | 11.951 | 0.9997 | 8.89 | 25.63 | 4228.9 | 10.11 |
| bulk × 4 | std | 608.856 | 318.5 | 305.3 | 5.125 | 2.215 | 6.208 | 15.384 | 0.9992 | 9.45 | 26.33 | 4932.5 | 11.00 |
| bulk × 8 | lan | 635.086 | 332.8 | 317.5 | 5.312 | 4.664 | 14.664 | 19.538 | 0.9989 | 15.76 | 32.67 | 4824.6 | 9.80 |
| bulk × 8 | std | 611.254 | 308.7 | 306.4 | 5.250 | 5.223 | 11.587 | 21.210 | 0.9995 | 15.54 | 32.41 | 4698.7 | 11.34 |
| short + 4 | lan | 699.521 | 391.9 | 370.1 | 5.248 | 0.325 | 1.626 | 2.666 | 0.9989 | 10.14 | 37.92 | 409.9 | 7.09 |
| short + 4 | std | 598.368 | 335.8 | 312.3 | 5.498 | 0.202 | 2.339 | 4.461 | 0.9981 | 14.45 | 37.75 | 714.6 | 7.85 |
| long + 4 | lan | 765.279 | 401.2 | 382.7 | 4.823 | 0.742 | 1.982 | 3.010 | 0.9998 | 9.89 | 37.62 | 351.7 | 8.44 |
| long + 4 | std | 632.534 | 329.4 | 316.2 | 5.500 | 1.075 | 3.290 | 7.792 | 0.9996 | 10.63 | 35.58 | 747.9 | 9.30 |
| long + 8 | lan | 663.543 | 346.7 | 331.8 | 4.937 | 1.454 | 4.005 | 10.746 | 0.9998 | 16.59 | 36.89 | 1012.2 | 8.07 |
| long + 8 | std | 547.241 | 301.2 | 295.8 | 5.687 | 1.690 | 4.652 | 13.987 | 0.9993 | 16.77 | 36.34 | 953.4 | 9.44 |
| churn | lan | 0.565 | – | – | 2496.000 | 0.198 | 0.306 | 0.460 | – | 5.61 | 42.21 | 3930.7 | 50.04 |
| churn | std | 0.486 | – | – | 3392.000 | 0.233 | 0.341 | 0.534 | – | 3.25 | 36.70 | 3983.1 | 52.06 |

In the 1,024-stream test, post-GC heap at idle, after the sixth activity window and after close measured 4.15 / 4.06 / 2.24 MiB for std and 4.19 / 4.12 / 2.25 MiB for lan. The median goroutine counts were 15 / 15 / 9 for both. Windows handles were 154 / 154 / 152 and 150 / 150 / 148 respectively. This short check cannot establish long-term memory stability.

### Reproduce this revision comparison

Use the updated checkout and unpack the evidence archive outside it. Set EVIDENCE to its absolute path. The earlier checkout uses the same audit test file to include shared8. The original 12 pairs were timed before adding the independent shared8 subtest. One extra pair checked the runner and is excluded from all statistics. Each process has a timeout of at most 120 seconds in Go. Substitute .exe filenames on Windows.

```sh
set -eu
export GOMAXPROCS=4
tmp=$(mktemp -d)
mkdir "$tmp/prev"
git archive 633e332b02f69c87ac319fb149c201aa7f729673 | tar -xf - -C "$tmp/prev"
(cd "$tmp/prev" && git apply "$EVIDENCE/round4/round3.patch")
cp internal/utils/network/wssmux_audit_test.go "$tmp/prev/internal/utils/network/"
(cd "$tmp/prev" && go test -c -o "$tmp/b" ./internal/utils/network)
go test -c -o "$tmp/c" ./internal/utils/network
python3 tools/wssmuxaudit/compare.py "$tmp/b" "$tmp/c" "$tmp/final" --revision-pairs 12
export BP_WSSMUX_AUDIT=1 BP_WSSMUX_BATCH=0 BP_AUDIT_UNALIGNED=0 BP_AUDIT_SHAPED=0
for series in verify8 standard; do
  mkdir "$tmp/$series"
  n=10
  re='^TestWSSMuxAudit/shared8$'
  if [ "$series" = standard ]; then
    n=8
    re='^TestWSSMuxAudit/(duplex-64-4|duplex-262144-[148]|mixed|sustained|shared8|churn|idle)$'
  fi
  for i in $(seq 1 "$n"); do
    order="b c"
    if [ $((i % 2)) -eq 0 ]; then order="c b"; fi
    for side in $order; do
      bin=$side
      label=$side
      lan=1
      if [ "$series" = standard ]; then
        bin=c
        label=lan
        if [ "$side" = b ]; then lan=0; label=std; fi
      fi
      BP_WSSMUX_FAST_LAN=$lan "$tmp/$bin" -test.v -test.timeout 120s -test.run "$re" > "$tmp/$series/$label$i.log"
    done
  done
  python3 -c 'from pathlib import Path; import runpy,sys; runpy.run_path("tools/wssmuxaudit/compare.py")["collect"](Path(sys.argv[1]))' "$tmp/$series"
done
```

### Verification on the updated revision

Windows network tests passed with the switch both off and on. Host WSSMux race checks, nested smux short race suite, host vet, nested vet and five-package Linux-targeted vet passed. The accounting regression test failed before the change and passed afterwards. Six mixed-version binary checks with the original and updated peers verified 2 MiB each way and half-close on v1 and v2, including both updated endpoints.

The offline Linux 6.12 QEMU guest passed authenticated churn with 4,096 connections and no unexpected EOFs. All three interrupted-carrier trials preserved sibling traffic. Pool observations after the cut took 257–284 ms. Guest churn p99 was 387.408 ms. The guest shared a busy host and used CPU emulation. Treat these as functional checks only. Thirty top-level race-enabled guest tests passed across network, server and end-to-end packages, including both interruption and replacement. The evidence includes all five guest commands and their results.

The Windows root go test -timeout 4m ./... run still fails. Examples include missing SysProcAttr.Setpgid, network.ListenWithBuffers and adaptive.StartClient, and Windows file mode, rename and enginectl socket failures. The client transport and network packages passed in the full run. See round4/root.log for the complete run. The native Linux release suite and real-path measurements remain open.

## Historical comparisons

The following sections describe earlier code. The first comparison used the previous fixed 512 KiB LAN revision preserved in round4/round3.patch.

## Throughput follow-up, ordinary vs optional LAN mode

Same final Go binary, Windows amd64 loopback, GOMAXPROCS=4, verified TLS 1.3, binary WebSocket, no smux batches or socket overrides. Each pair alternates execution order. Ten pairs and an independent five-pair repeat used the same payloads, probes, clocks and SHA-256 checks. **std** disables the new option. **lan** enables `BP_WSSMUX_FAST_LAN=1` at both endpoints. These are local results with both endpoints and the verifier sharing a process. No WAN speedup is established.

Medians over all 15 pairs per mode. Rates are verified MiB/s. Directional rates use each side's own completion time. CPU is process seconds/GiB. Latencies are milliseconds per bulk ReadFull or small probe round trip. Heap and RSS are end snapshots in MiB. The last two columns measure allocation per operation. See the earlier workload definitions below.

| Load | Mode | Total | Down | Up | CPU | p50 | p95 | p99 | Jain | Heap | RSS | B/op | Alloc/op |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| bulk × 1 | std | 663.9 | 342.6 | 339.7 | 5.125 | 0.212 | 0.913 | 1.994 | 1.000 | 4.56 | 20.21 | 5003 | 11.31 |
| bulk × 1 | lan | 825.3 | 501.9 | 412.7 | 4.125 | 0.128 | 0.451 | 0.730 | 0.992 | 4.03 | 18.86 | 3230 | 10.10 |
| bulk × 4 | std | 654.4 | 345.0 | 327.2 | 5.125 | 2.194 | 5.879 | 9.762 | 0.999 | 9.65 | 25.76 | 1445 | 10.88 |
| bulk × 4 | lan | 686.5 | 539.7 | 343.3 | 4.625 | 1.582 | 4.132 | 7.958 | 0.974 | 9.44 | 25.61 | 4940 | 9.98 |
| bulk × 8 | std | 631.5 | 336.6 | 326.9 | 5.500 | 5.228 | 13.290 | 18.364 | 0.999 | 15.56 | 32.20 | 5134 | 11.24 |
| bulk × 8 | lan | 679.6 | 415.8 | 339.8 | 4.875 | 4.025 | 11.611 | 18.128 | 0.987 | 16.06 | 32.68 | 5920 | 9.76 |
| mixed | std | 636.7 | 355.7 | 332.0 | 5.498 | 0.136 | 2.240 | 3.340 | 0.999 | 22.63 | 39.05 | 470 | 7.80 |
| mixed | lan | 659.3 | 488.5 | 332.4 | 5.165 | 0.291 | 1.539 | 2.948 | 0.968 | 10.46 | 37.50 | 424 | 7.03 |
| sustained | std | 671.6 | 348.7 | 335.8 | 5.250 | 1.035 | 2.964 | 6.301 | 0.999 | 10.53 | 39.65 | 938 | 9.43 |
| sustained | lan | 736.9 | 526.9 | 368.8 | 4.770 | 0.774 | 2.214 | 3.602 | 0.973 | 10.44 | 36.93 | 428 | 8.32 |

- Single-stream speed improved in 14/15 pairs. Four-worker speed improved in 12/15, eight-worker in 9/15, short mixed in 9/15 and sustained in 12/15. Ratios of the combined median rates imply +24.3%, +4.9%, +7.6%, +3.6% and +9.7%. Median paired percentage changes were +25.2%, +21.3%, +4.9%, +8.7% and +11.7%. The two estimators differ when host conditions vary.
- In the first ten pairs four-worker rates were 673 → 786 MiB/s and eight-worker rates 667 → 664. In the next five they were 565 → 686 and 546 → 689. The latter series had slower controls. Avoid treating the aggregate eight-worker estimate as repeatable.
- Sustained overlap covered 509 → 508 probes out of 512, with p99 6.30 → 3.60 ms. Overall sustained p99 improved in 14/15 pairs. Short mixed p50 worsened. Short overlap p99 fell 5.34 → 3.81 ms. Four-worker allocated bytes per operation increased even as allocation count fell.
- Four additional pairs measured 64-byte four-worker duplex at 4.317 → 4.125 MiB/s and p99 .376 → .401 ms. Sequential churn p99 went from .479 to .582 ms. After closing idle streams, both sides of the comparison retained nine process goroutines and about 2.2 MiB heap.

### Selection and verification

An early six-round screen of encrypted record gathering alone increased sustained probe p99 from 6.75 to 16.83 ms. In a separate six-round screen, gathering plus 512 KiB stream credit improved sustained rate from 690 to 775 MiB/s and reduced p99 from 9.60 to 2.99 ms. No send buffer override was needed. Direct payload ownership, merged scheduling, read-ahead, larger frames and kernel send-buffer changes were rejected after mixed results. The exploratory overlays are separate from the final paired evidence.

With the mode enabled, Linux under isolated QEMU completed 4,096 authenticated 512-byte echo checks in 28.286 s with 45.24 CPU s, p99 250.16 ms and zero target EOFs. All three carrier isolation checks passed. Observed pool recovery was 327, 306 and 214 ms. Race binaries passed 30 selected top-level checks across network, server and end-to-end packages. These guest checks verify behavior only. Windows network tests passed with the flag both off and on. Targeted host race and vet, and Linux cross-target vet passed. Six 2 MiB each-way hash and half-close exchanges passed across main and updated peers for v1 and v2, including the updated uTLS acceptor. The first-round loss matrix was not repeated for LAN. Host-wide limitations remain documented below.

### Reproduce the LAN comparison

Run from the updated checkout with both endpoints in the same test process. Use a fresh results directory. Each test process has a 100-second timeout. The evidence archive preserves the ten-pair series, the five-pair repeat, and their combined CSVs under round3.

```sh
export GOMAXPROCS=4
tmp=$(mktemp -d)
go test -c -o "$tmp/net.test" ./internal/utils/network
python3 tools/wssmuxaudit/compare.py "$tmp/net.test" "$tmp/net.test" "$tmp/lan" --lan-pairs 15
BP_WSSMUX_FAST_LAN=1 go test -race -count 1 -timeout 4m -run '^Test(WSSMuxLAN|HybridRecordBurst|WSSMuxCancelledAnnouncement)' ./internal/utils/network
```

All previously reported opt-in controls refer to the earlier code, with this new mode disabled.

## Earlier benchmark records

## Follow-up release measurements

These results supersede the first-round release assessment for mixed traffic and target EOF. The original measurements below remain historical. Both rounds use main `633e332b` as the reference. The final candidate includes recovery, lazy credit, reverse announcement cancellation and the Windows sender change. All host results are Windows loopback at GOMAXPROCS=4. Guest results use isolated Linux under QEMU with two virtual CPUs. Neither environment establishes performance on a real WAN.

### Mixed traffic

The first five paired runs covered the original full workload. A separate twelve pairs alternated order, starting with the candidate. Each side ran the short test followed by the longer one. Both use four duplex bulk streams and 512 serial 64-byte request/reply probes. Each direction of each bulk stream writes 96 or 384 blocks of 256 KiB. All blocks and probes are SHA-256 verified. The added overlap metric restricts samples to probes started after every flow received a block and completed before any flow finished verification. The sustained test has much better coverage. A 99th percentile over only 115 overlapping probes can depend on two observations.

Each row shows medians across processes. CPU is seconds per GiB, rate is verified MiB/s, latency is milliseconds, heap and RSS are end-of-run MiB. The overlap count and quantile are medians computed independently.

| Series | Build | CPU | Rate | p50 | p95 | p99 | Overlap count | Overlap p99 | Jain | Heap | RSS |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Full set, short, 5 | main | 5.165 | 621 | 0.091 | 2.760 | 5.272 | 115 | 13.020 | .9944 | 23.03 | 40.01 |
| Full set, short, 5 | final | 5.332 | 652 | 0.125 | 2.104 | 3.382 | 191 | 10.265 | .9981 | 10.12 | 39.66 |
| Short, 12 | main | 5.665 | 645 | 0.109 | 2.667 | 5.106 | 129 | 7.542 | .9953 | 9.78 | 25.22 |
| Short, 12 | final | 5.332 | 663 | 0.161 | 1.925 | 3.466 | 197 | 4.768 | .9991 | 9.63 | 25.26 |
| Sustained, 12 | main | 4.812 | 683 | 1.226 | 4.537 | 13.004 | 508.5 | 13.144 | .9980 | 10.85 | 33.04 |
| Sustained, 12 | final | 5.166 | 697 | 0.967 | 2.601 | 4.973 | 510 | 4.973 | .9990 | 11.15 | 33.07 |

Short p99 improved in 5/5 full pairs and 11/12 dedicated pairs. Sustained p99 improved in 11/12 pairs and sustained overlap p99 improved in 12/12. The short overlap result was less consistent at 7/12. One short run regressed by 130%. Median sustained CPU/GiB rose 7.4% when comparing the two medians. The median of paired percentage changes was +3.7% and no sustained pair used less CPU/GiB. Paired sustained throughput split evenly, with a median change of +0.18%. These data support a latency trade-off. They do not establish higher throughput or a universal latency bound.

### Cause and controls

In twelve instrumented runs, each of the six slowest probes per run contributed two sequential writes. The combined 72 probe times broke down into 53.5% between entering the smux data write and sender dequeue, 0.6% in the dequeued short frame write path up to result publication, 24.5% from just before result publication until the writer returned, and 21.2% in the opposite reads. The first interval includes admission, queueing, scheduling and earlier frames occupying the carrier. It cannot distinguish them individually. No lazy credit channel was created during these default mixed runs. The first-round p99 increase cannot be attributed to the first credit wait. The old logs lack individual spans.

The diagnostic overlays used an earlier harness with the same short workload. Its backlog proxy counted application bytes offered and yet to be read. It does not measure TCP queues. With one cooperative yield per large write, time after result publication fell to 0.9% of the slowest probes and paired median p99 moved from 4.96 to 3.42 ms. The more aggressive policy reduced bulk capacity in a separate eight-pair test. Median four-worker throughput fell from 684 to 576 MiB/s. It was rejected.

| Exploratory control | Observation | Decision |
|---|---|---|
| Priority for short stream heads, 16 pairs | Short p99 7.22 to 7.83 ms | Keep round-robin ordering |
| 512 KiB stream credit, 10 rounds | p99 5.41 to 2.34 ms, throughput 632 to 581 MiB/s, p50 0.107 to 0.489 ms | Keep existing peer window |
| Earlier updates only, 256 KiB, 10 rounds | p99 5.76 to 2.57 ms with no credit waiter, p50 0.116 to 0.484 ms | No additional control traffic |
| Yield every 2, 4 or 8 large writes, 6 rounds | Sustained p99 6.89, 8.05, 6.77 ms vs 11.55 ms control | Select eight for confirmation |
| Yield every 8, 16 or 32, 8 further rounds | Sustained p99 5.99, 7.63, 8.43 ms vs 11.23 ms. Eight-worker CPU/GiB 5.06, 4.94, 5.25 vs 5.69 | Retain eight. Bulk CPU cost varies across sets |

### Other final host results

Five-pair medians. See round2/full for each run, direction, mode control, memory, allocation and resource count.

| Workload | CPU s/GiB main → final | MiB/s main → final | p99 ms main → final |
|---|---:|---:|---:|
| 64 B × 1 | 808 → 800 | 3.71 → 3.84 | .102 → .094 |
| 64 B × 4 | 720 → 720 | 4.41 → 4.42 | .256 → .250 |
| 64 B × 8 | 760 → 736 | 4.45 → 4.54 | .442 → .438 |
| 256 KiB × 1 | 4.625 → 4.500 | 649 → 622 | 4.57 → 1.74 |
| 256 KiB × 4 | 5.000 → 4.875 | 678 → 614 | 18.30 → 15.59 |
| 256 KiB × 8 | 4.750 → 6.000 | 655 → 636 | 21.08 → 16.61 |
| Sequential churn | 3392 → 3584 | .498 → .494 | .387 → .392 |

The eight-worker CPU result and four-worker throughput loss warrant a deployment-specific gate. The additional cadence controls did not consistently reproduce this bulk CPU increase. Churn used 4,248 → 4,024 B and 54.12 → 52.11 allocations per pair. After closing 1,024 idle streams the two processes each retained 9 goroutines and 156 handles, with 2.24 → 2.23 MiB heap.

### Linux churn and cancellation

All runs used 16 workers and 4,096 authenticated 512-byte echo checks. The upstream churn test compares returned bytes directly. In the injected runs, an overlay delayed successful opens with stream ID modulo 128 equal to 17 for 350 ms before the server checked ownership. This exceeds the existing 250 ms handoff threshold. Match abandoned attempts by carrier endpoint and stream ID. Counts depend on scheduling. The old untraced logs cannot be individually matched.

| Guest run | Abandoned attempts observed | Target errors | Total s | CPU s | p99 ms |
|---|---:|---:|---:|---:|---:|
| Prior candidate, tracing only | 0 | 0 | 31.793 | 51.89 | 361.266 |
| Prior candidate, injected delay | 58 | 58 | 30.675 | 48.68 | 367.359 |
| Announcement fix, same injection | 49 | 0 | 29.002 | 45.81 | 377.367 |
| Final, no instrumentation | Unmeasured | 0 | 25.003 | 40.71 | 180.310 |

All 58 induced EOFs matched abandoned attempts one for one, with no failed target writes. Both induced runs completed all exchanges. Injected p99 rose slightly. The uninstrumented guest ran separately. These single runs establish a failure mechanism and exercise the fix. They provide no speed estimate. The client error remains visible for actual truncated targets.

### Reproduce this round

Use the build instructions below. The new sender unit test belongs only on the candidate. The existing network test file contains the cancellation case, which fails on the unmodified baseline. For the dedicated series after building both test binaries, run the following in a fresh directory layout.

```sh
python3 tools/wssmuxaudit/compare.py "$tmp/b" "$tmp/c" "$tmp/check" --mixed-pairs 12
go test ./internal/utils/network -run '^Test(WSSMuxCancelledAnnouncement|WSMuxAnnouncement)' -count 30 -timeout 100s
(cd third_party/smux && go test -race -short -timeout 4m ./...)
BP_WSSMUX_CHURN=1 go test -count 1 -v -timeout 4m -run '^TestWSMuxConnectionChurnProfile$' ./internal/e2e
BP_WSSMUX_AUDIT=1 go test -count 3 -v -timeout 2m -run '^TestWSSMuxAuditIsolation$' ./internal/e2e
```

Check log contents for target errors even when the echo test passes. The evidence archive includes the injection overlay sources, matching script and complete phase traces. The old impairment matrix was not repeated for this follow-up.


### Follow-up checks

- The new interleaving test failed with EOF on both protocol versions on main. The final cancellation and announcement tests passed 30 repetitions. All four combinations of opener version and build direction passed the 2 MiB per-direction cross-build exchange and half-close check.
- Windows targeted network race, smux short race, network/handlers/client vet and smux vet passed. The Linux five-package vet passed. Linux guest race runs passed 28 selected top-level tests across network, server and e2e, including interrupted replies on both versions. The long smux transfers remain first-round evidence only.
- An initial guest invocation skipped the opt-in isolation test. The rerun enabled it and all three non-race isolation trials passed. Observed pool recovery was 207, 229 and 208 ms. The raw handoff test retained its expectation of EOF for an abandoned raw stream. Production client error reporting was unchanged.
- Windows root tests still encounter Unix-only dependencies and filesystem and socket failures. Review round2/root.log for the current host and the earlier limitations below. A supported native Linux full run remains outstanding.

## Historical first round

The rest of this document reports the prior candidate and includes the original failures. The shared reproduction commands build whichever revision is checked out. Use previous.patch from the evidence archive to reconstruct that earlier tree.

**b** is main `633e332b` with measurement fixtures only. **c** is the same tree with the Linux recovery guard and v2 lazy credit waiter. The principal repeatable delta is two fewer allocations per short v2 stream pair. No general speedup is established. See the [audit](WSSMUX_AUDIT.md), [implementation notes](WSSMUX_OPTIMIZATIONS.md) and [release conditions](WSSMUX_REMAINING_ISSUES.md).

## Host experiment

Windows amd64, Intel i7-11370H, Go 1.26.12, GOMAXPROCS=4. Each binary ran in a separate process. Five pairs alternated b/c and c/b. Each cell is a median across runs. Throughput is verified application MiB/s. CPU is process user plus system seconds divided by transferred GiB, including both endpoints, generators and SHA-256 verification. Linux queue tuning does not run on this host. Setup, TLS handshake and stream opens are outside duplex timing. Timings use precise Windows wall time for short operations and Go monotonic time for the aggregate. A negative sample fails the run. Process CPU increments are coarse for short runs.

The [fixture](internal/utils/network/wssmux_audit_test.go) uses the existing verified TLS 1.3 upgrade, reverse SYN/first payload, WebSocket binary framing, watched sessions and smux v2 over loopback. It bypasses the entry and backend relays and uses a single carrier. Separate guest tests below exercise the actual tunnel. A data operation is one received block. Both sides continuously write and read. Each block contains a direction, stream-specific pattern and sequence, checked by SHA-256. The 64-byte cases transfer 2 MiB combined, the 256 KiB cases 128 MiB. Down is reverse server to client. Directional rates use each direction's own last finish, so they need not sum to the aggregate. Jain's index uses per-flow verified completion rates in both directions. Values near one indicate similar average rates, not a bound on starvation.

Duplex latency measures the time inside ReadFull for one block, excluding the hash. Mixed uses 512 timed 64-byte exchanges alongside four duplex bulk streams carrying 192 MiB total. Mixed latency is the probe round trip, and the total includes both workloads. Churn measures 2,048 sequential open, marker, 64-byte two-way exchange and close cycles. The marker is excluded from application bytes. Quantiles use nearest ranks. Do not compare churn CPU/GiB directly with bulk.

| Workload | Build | CPU s/GiB | Total | Down | Up | Jain | p50 ms | p95 ms | p99 ms |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 64 B × 1 | b | 800.000 | 3.861 | 1.965 | 1.931 | 0.9999 | 0.0302 | 0.0626 | 0.0860 |
| 64 B × 1 | c | 792.000 | 3.893 | 2.003 | 1.946 | 0.9997 | 0.0300 | 0.0599 | 0.0866 |
| 64 B × 4 | b | 784.000 | 4.346 | 2.259 | 2.173 | 0.9993 | 0.1044 | 0.1860 | 0.2590 |
| 64 B × 4 | c | 752.000 | 4.422 | 2.329 | 2.211 | 0.9991 | 0.1039 | 0.1905 | 0.3186 |
| 64 B × 8 | b | 760.000 | 4.566 | 2.334 | 2.283 | 0.9998 | 0.2100 | 0.3206 | 0.4391 |
| 64 B × 8 | c | 768.000 | 4.418 | 2.376 | 2.209 | 0.9987 | 0.2097 | 0.3161 | 0.4273 |
| 256 KiB × 1 | b | 5.250 | 696.033 | 366.206 | 349.000 | 0.9989 | 0.2212 | 0.7591 | 1.8286 |
| 256 KiB × 1 | c | 5.000 | 742.341 | 396.725 | 372.364 | 0.9993 | 0.2004 | 0.7134 | 1.2520 |
| 256 KiB × 4 | b | 5.125 | 654.974 | 348.162 | 327.487 | 0.9850 | 0.9631 | 8.4634 | 24.5083 |
| 256 KiB × 4 | c | 5.375 | 651.665 | 325.833 | 339.856 | 0.9913 | 0.8527 | 10.3273 | 16.8785 |
| 256 KiB × 8 | b | 4.750 | 577.147 | 295.650 | 288.573 | 0.9877 | 3.2363 | 18.9385 | 27.5291 |
| 256 KiB × 8 | c | 4.500 | 636.125 | 342.301 | 318.063 | 0.9809 | 2.1310 | 17.9689 | 26.6277 |
| Mixed | b | 5.165 | 667.053 | 369.279 | 357.865 | 0.9947 | 0.0925 | 2.6803 | 4.5178 |
| Mixed | c | 5.498 | 583.441 | 338.606 | 320.319 | 0.9932 | 0.1184 | 2.6199 | 6.5026 |
| Churn | b | 3584.000 | 0.483 | — | — | — | 0.2436 | 0.3241 | 0.4095 |
| Churn | c | 3776.000 | 0.511 | — | — | — | 0.2327 | 0.2949 | 0.3750 |

The first, loaded pass overlapped a race workload. In that pass four-worker bulk throughput was 558.76 → 451.13 MiB/s and mixed p99 was 5.52 → 7.02 ms. In the main repeat the four-worker bulk gap narrowed, while mixed p99 was again higher. The repeat used an explicit ready barrier to exclude worker scratch setup from the timed region. The two sets are kept separately in the evidence archive. They are not pooled.

A separate 15-pair mixed-only check started candidate first and alternated. Median CPU was 5.3316 s/GiB on both builds. Throughput was 632.878 → 657.901 MiB/s and probe p50 / p95 / p99 was 0.1098 / 2.6202 / 4.7811 → 0.1057 / 2.6199 / 5.0796 ms. Candidate p99 was higher in 9 of 15 pairs. The median of within-pair differences was +0.6552 ms. The throughput direction reversed from the five-pair run. The data support an allocation saving, with a possible interactive latency cost and no consistent throughput gain.

## Allocation and retention

MemStats deltas include the harness and both peers. Mixed counts one operation per block or round trip. Heap and working set are end snapshots, not peaks. Windows NumFDs returns handle counts. The process I/O counter returned zero on Windows and is unusable as a syscall count. Linux descriptor and strace results appear below.

| Workload | Build | B/op | alloc/op | Heap MiB | RSS MiB | Goroutines | Handles |
|---|---|---:|---:|---:|---:|---:|---:|
| 64 B × 1 | b | 29.508 | 0.9125 | 2.33 | 16.53 | 15 | 160 |
| 64 B × 1 | c | 29.463 | 0.9112 | 2.33 | 16.36 | 15 | 160 |
| 64 B × 4 | b | 21.524 | 0.8508 | 2.25 | 19.22 | 15 | 168 |
| 64 B × 4 | c | 21.074 | 0.8459 | 2.16 | 18.96 | 15 | 168 |
| 64 B × 8 | b | 21.424 | 0.8487 | 2.34 | 19.65 | 15 | 168 |
| 64 B × 8 | c | 21.366 | 0.8496 | 2.34 | 19.60 | 15 | 168 |
| 256 KiB × 1 | b | 5158.984 | 11.4395 | 4.74 | 22.41 | 15 | 168 |
| 256 KiB × 1 | c | 5372.703 | 11.2637 | 4.96 | 21.83 | 15 | 168 |
| 256 KiB × 4 | b | 1635.828 | 10.9277 | 9.72 | 26.97 | 15 | 168 |
| 256 KiB × 4 | c | 4635.844 | 11.0918 | 9.72 | 26.81 | 15 | 168 |
| 256 KiB × 8 | b | 5026.688 | 11.5039 | 15.75 | 32.93 | 15 | 168 |
| 256 KiB × 8 | c | 4436.312 | 11.4434 | 15.94 | 33.09 | 15 | 168 |
| Mixed | b | 529.525 | 8.0211 | 9.87 | 39.50 | 15 | 168 |
| Mixed | c | 860.831 | 8.0695 | 22.41 | 39.31 | 15 | 168 |
| Churn | b | 4210.836 | 54.0928 | 2.74 | 35.18 | 15 | 168 |
| Churn | c | 3988.383 | 52.1089 | 3.16 | 30.70 | 15 | 168 |

The idle case opens 1,024 stream pairs on an existing carrier. Each of six windows follows a 100 ms quiet period and probes a rotating 1/16 of streams. Each snapshot forces GC. Both wires close before the last snapshot. HTTP test server cleanup runs later. Resource reuse, the test runtime and pools can retain memory after close.

| Workload | Build | Heap MiB | RSS MiB | Goroutines | Handles |
|---|---|---:|---:|---:|---:|
| Empty | b | 0.99 | 34.75 | 15 | 168 |
| Empty | c | 1.43 | 30.27 | 15 | 168 |
| 1,024 open | b | 4.37 | 31.93 | 15 | 168 |
| 1,024 open | c | 4.13 | 28.00 | 15 | 168 |
| Window 1 | b | 4.35 | 30.25 | 15 | 168 |
| Window 1 | c | 4.09 | 26.25 | 15 | 168 |
| Window 6 | b | 4.31 | 22.82 | 15 | 168 |
| Window 6 | c | 4.06 | 22.20 | 15 | 168 |
| Wires closed | b | 2.24 | 22.80 | 9 | 166 |
| Wires closed | c | 2.24 | 22.35 | 9 | 166 |

The candidate had 253,512 fewer live heap bytes at the open snapshot and 271,376 fewer in the final active window. The closed heap medians were within 128 bytes. These point measurements show no monotonic growth across the six windows. They cannot rule out a leak over hours. The isolated constructor benchmark, three 250 ms samples per build, measured 1,488 → 1,376 B and 15 → 14 allocations per endpoint. Its wall-time median was 1,364 → 1,461 ns under differing host load. Only the allocation result is attributed to the change.

## Alignment, batching and copies

Three additional candidate runs per mode, in batch, unaligned, standard order. Standard uses a 32,752-byte frame. Unaligned overrides only the fixture's send size to 32,768. Batch uses the existing explicit opt-in. Server TLS writes are counted below crypto/tls on the announcement side. They exclude setup and do not count every syscall.

| Workload | Build | CPU s/GiB | Total | p99 ms | Server TLS writes | alloc/op |
|---|---|---:|---:|---:|---:|---:|
| 256 KiB × 4 | standard | 4.875 | 682.848 | 21.4853 | 4364 | 11.2344 |
| 256 KiB × 4 | unaligned | 6.125 | 652.776 | 8.4795 | 6153 | 14.5586 |
| 256 KiB × 4 | batch | 5.375 | 641.661 | 10.0134 | 5130 | 13.1270 |
| Mixed | standard | 4.915 | 648.330 | 4.6861 | 7056 | 7.9289 |
| Mixed | unaligned | 6.081 | 595.042 | 3.9366 | 9742 | 9.9430 |
| Mixed | batch | 5.582 | 630.649 | 5.5344 | 8204 | 8.8500 |

The aligned sender used fewer server TLS writes and less process CPU in this local control. The unaligned mode had a lower bulk p99. Batching lowered bulk p99 but increased mixed CPU and p99 compared with its standard control. Neither experiment justifies a new default.

The vendored WebSocket 32 KiB sink benchmark measured one allocation per NextWriter operation versus zero reported by the synchronous vector path on both roles. Inspecting the message writer shows a copy into its frame buffer. The benchmark excludes TLS and the network. The adaptive relay buffer-pair benchmark reported zero warm allocations. The idle relay benchmark retained 4,096,000 bytes for 2,000 directions and reported 3, 0 and 0 allocations per 1,000-relay operation. This does not measure continuous growth/shrink churn under production memory pressure.

## Linux checks

Linux ran offline in QEMU TCG with two virtual CPUs. Debian 6.12.117 was used for socket policy, real tunnel, replay and selected race tests. Alpine 6.18.68 with iproute2 6.17 and a 1,500-byte loopback MTU was used for netem. No host routing or qdisc was changed. Every timing below is an emulated local observation.

### Recovery replay and sockets

The same new Linux tests ran on main, the tree of #320, and the candidate. With a 512 KiB original setting and 256 KiB queued, the expected entry decision during recovery is to leave the threshold unchanged.

| Input | main | #320 | Candidate |
|---|---:|---:|---:|
| Lost segments | 64 KiB | 512 KiB | 512 KiB |
| Outstanding retransmission | 64 KiB | 512 KiB | 512 KiB |
| RTO with unacked data at 100 MiB/s | 64 KiB | 512 KiB | 512 KiB |
| Recovery state only | 64 KiB | 64 KiB | 512 KiB |
| Loss state only | 64 KiB | 64 KiB | 512 KiB |

The state-only cases also completed the receiver-pressure streak prematurely on main and #320. The candidate waited for two qualifying intervals after recovery. Cumulative retransmissions did not suppress later slow-link entry. The original stall penalty and hold/drain behavior passed. Synthetic snapshots test decisions. They do not measure how frequently either state occurs on a production kernel.

An additional window sweep used a 100 ms RTT, 256 KiB queued and 100 MiB/s delivery. One sample at 128 KiB left 512 KiB unchanged. At 128 KiB plus one byte or at 256 KiB, the calculated delay reached at least 100 ms and selected 64 KiB. Restoring a 4 MiB window released it on the next sample. Both builds showed the same boundary. This can temporarily classify a high-rate path as slow when the limiting factor is the peer window. Its latency cost and the merit of delaying entry remain open.

All 11 selected Linux pressure/backlog tests passed. Real paused-receiver and framed-write socket tests exercised getsockopt and setsockopt. The existing fixed-threshold comparison observed 393,216 vs 294,912 bulk bytes ahead of a short write with 512 vs 256 KiB thresholds. That comparison measures the lever itself and cannot be attributed to the recovery guard.

### Full tunnel and failure injection

- The existing 16-worker TCP churn fixture verified 4,096 connections with 512-byte echoes per build. One emulated run per build took 148.838 → 137.428 s, 240.46 → 214.23 process CPU seconds and 2,067 → 1,750 ms p99. Both passed despite 10 → 6 server log entries reporting EOF while reading a stream target. The pre-existing fixture uses random byte comparisons. The new transport churn run above uses deterministic hashes. These emulated figures are unsuitable for speed claims.
- The eight-carrier pool replaced one failed data carrier in 68 ms on b and 79 ms on c. A separate five-cut candidate run reported 70, 469, 48, 209 and 63 ms. All 28 quiet users on surviving carriers verified their replies. Four on the cut carrier closed. Both v1 and v2 reported interruption. Fresh users were steered away from an open bulk stream.
- The new [two-carrier fixture](internal/e2e/wssmux_audit_test.go) verified distinct physical sockets, paced a 512 KiB response at 256 KiB/s with a 64 KiB burst, then cut it. It checked the interrupted prefix by hash, sibling byte equality and a fresh exchange. All six runs passed. Each phase counts eight 128 KiB echoes on the sibling, both directions. Median sibling throughput before / paced / immediately after cut was **4.684 / 3.931 / 3.506 MiB/s** on b and **4.943 / 5.082 / 4.790 MiB/s** on c. On c the median post-cut rate was 3.1% below its pre-cut value. The paced carrier moved 133,540–178,858 reply-direction wire bytes while the sibling moved 1,052,222–1,052,400. The pool was observed restored after 571.29 → 418.43 ms, an upper bound because the check follows the post-cut transfers. The proxy measures byte distribution, not percent link saturation.

### Shaped TCP

Each entry is one v2 duplex transfer of 128 KiB per direction, SHA-256 checked. Delay is half the configured RTT per traversal. Symmetric runs share one netem queue on loopback. The last case uses source address classification, 3% loss at 5 Mbit/s server to client and zero configured loss at 20 Mbit/s in reverse. The final sweep resets each qdisc with seed 42 per binary. TCP timing and segmentation vary. Configured loss need not produce a drop in a small sample. The drops column uses qdisc counters. All 34 cases passed. With only 16 read samples p99 is the maximum. These are delivery tests under impairment, with no WAN inference.

| Profile | RTT ms | Loss % | Drops b / c | MiB/s b / c | Read p99 ms b / c |
|---|---:|---:|---:|---:|---:|
| symmetric | 20 | 0 | 0 / 0 | 2.773 / 2.737 | 41.65684 / 34.57974 |
| symmetric | 20 | 0.5 | 1 / 1 | 2.674 / 2.685 | 38.30571 / 39.28594 |
| symmetric | 20 | 1 | 1 / 1 | 2.543 / 1.500 | 39.52555 / 61.03284 |
| symmetric | 20 | 3 | 2 / 2 | 2.760 / 2.625 | 36.21637 / 38.34834 |
| symmetric | 50 | 0 | 0 / 0 | 1.217 / 1.276 | 84.32502 / 82.17582 |
| symmetric | 50 | 0.5 | 1 / 1 | 1.280 / 1.269 | 83.36687 / 84.35322 |
| symmetric | 50 | 1 | 1 / 1 | 1.231 / 0.632 | 81.55860 / 150.70038 |
| symmetric | 50 | 3 | 3 / 3 | 0.417 / 0.963 | 424.64452 / 83.10946 |
| symmetric | 100 | 0 | 0 / 0 | 0.662 / 0.661 | 161.99954 / 163.71730 |
| symmetric | 100 | 0.5 | 1 / 1 | 0.677 / 0.421 | 156.69782 / 263.96629 |
| symmetric | 100 | 1 | 1 / 1 | 0.605 / 0.665 | 197.80013 / 162.44381 |
| symmetric | 100 | 3 | 3 / 3 | 0.513 / 0.656 | 201.26930 / 160.43722 |
| symmetric | 200 | 0 | 0 / 0 | 0.348 / 0.346 | 307.39852 / 306.78208 |
| symmetric | 200 | 0.5 | 1 / 1 | 0.160 / 0.186 | 525.40088 / 515.72526 |
| symmetric | 200 | 1 | 1 / 1 | 0.342 / 0.200 | 301.81227 / 361.89398 |
| symmetric | 200 | 3 | 3 / 3 | 0.163 / 0.163 | 601.62455 / 510.01982 |
| asymmetric | 100 | 3 | 2 / 2 | 0.496 / 0.566 | 177.51017 / 193.42161 |

The unshaped v2 tracing pass used strace -f -c on a separate process per 256 KiB combined transfer. It counted **1,540 → 1,432 calls**, equivalent to **6,307,840 → 5,865,472 syscalls/GiB** including startup, runtime, crypto, metrics and teardown. Startup dominates this small denominator. No syscall reduction is claimed. Both traced runs sampled 9 descriptors and 13 goroutines. The matrix CSV contains per-case CPU, heap, RSS and descriptor counts. Linux process read/write counters are distinct from the strace totals.

## Validation ledger

| Run | Outcome |
|---|---|
| Windows `go test ./...` | Failed. The repository has Unix-specific build dependencies including Setpgid, ListenWithBuffers and adaptive.StartClient. Atomic mode/rename and Unix socket tests also failed. Network, handlers and client/transport passed. No unrelated code changed. |
| Windows five-package vet and race | Server and e2e builds blocked by the same symbols. Native vet on network, handlers and client transport passed. All three passed the first targeted race run. |
| Repeated Windows race | Under concurrent builds and emulation, the ALPN expired-budget test saw EOF and three short-dial/backup tests hit deadlines. The four exact tests then passed 3/3 in isolation. No race detector warning appeared. Both logs are retained. The final opt-in workload race run passed. |
| Linux vet | Passed on network, handlers, client/transport, server/transport and e2e. |
| Linux tests | 11 pressure/backlog tests, server WSMux selection, real carrier cuts, interruption, steering, isolation and churn passed in guests. The full root suite was not run on Linux. |
| Linux race | 22 selected top-level tests passed across network, server/transport and e2e. Coverage included both versions of interrupted replies, carrier replacement, admission, ranking, batch short writes and the new recovery tests. |
| Local websocket module | Vet and full race suite passed. |
| Local smux module | Vet, ten race repetitions of first-credit/deadline cases and 176 short race tests passed. The full six-minute race suite timed out during the v2 8 GiB transfer. The shaper stress test passed separately. The v2 transfer under host contention timed out again at nine minutes after at least 7,785,091,763 received bytes. The isolated v2 race rerun passed in 388.38 seconds. The short suite skipped both 8 GiB transfers and shaper stress. The full command remains recorded as a timeout. |
| Cross-build protocol checks | Both opener/acceptor combinations of baseline and candidate passed v1 and v2 over verified TLS and binary WebSocket, 2 MiB SHA-256 verified each direction, including receiving after CloseWrite. This covers the pinned baseline, not all historical releases. |

## Reproduce

Use an unmodified candidate tree containing the new fixtures. Go 1.26.12, Python 3 and cached Go modules are sufficient for local transport tests. The Linux race detector also needs a working cgo compiler. Commands below use a POSIX shell and a temporary directory. On Windows use the same test flags and append .exe to the binary names. Set GOMAXPROCS to 4 for the host comparison and 2 for the guest runs. Ensure the baseline commit is available in local Git. Set the shell variable `evidence` to the extracted WSSMUX_EVIDENCE.zip directory.

```sh
set -eu
export GOMAXPROCS=4
tmp=$(mktemp -d)
mkdir "$tmp/base"
git archive 633e332b02f69c87ac319fb149c201aa7f729673 | tar -xf - -C "$tmp/base"
n=internal/utils/network
# The new audit harness links the optional record wrapper.
# Use the earlier, equivalent fixture from the extracted evidence on main.
cp "$evidence/round3/previous/wssmux_audit_test.go" "$tmp/base/$n/"
for f in "$n"/wssmux_clock_windows_test.go \
         "$n"/wssmux_recovery_linux_test.go internal/e2e/wssmux_audit_test.go \
         third_party/smux/wssmux_credit_test.go
do
  cp "$f" "$tmp/base/$f"
done
(cd "$tmp/base" && go test -c -o "$tmp/b" ./internal/utils/network)
go test -c -o "$tmp/c" ./internal/utils/network
python3 tools/wssmuxaudit/compare.py "$tmp/b" "$tmp/c" "$tmp/pairs"
# Repeat just mixed traffic, reversing the initial order.
for i in $(seq 1 15); do
  order="c b"
  if [ $((i % 2)) -eq 0 ]; then order="b c"; fi
  for x in $order; do
    BP_WSSMUX_AUDIT=1 "$tmp/$x" -test.run '^TestWSSMuxAudit/mixed$' \
        -test.timeout 100s -test.v > "$tmp/mixed-$x$i.log"
  done
done
```

For the impairment sweep, build Linux binaries natively or cross-compile with GOOS=linux CGO_ENABLED=0. Run in an isolated disposable guest with iproute2, netem, prio, cls_u32 and strace installed. The script changes the guest loopback MTU and qdisc. Use a fresh network and mount namespace as shown, or an offline dedicated VM with only loopback. Never run on a shared interface. The script stops if other interfaces are visible. All subtests use local traffic.

```sh
export GOMAXPROCS=2
sudo unshare -n -m -- sh -c 'mount -t sysfs sysfs /sys && exec sh "$@"' sh \
  sh tools/wssmuxaudit/netem.sh "$tmp/b" "$tmp/c"
for x in b c; do
  BP_WSSMUX_AUDIT=1 strace -f -c "$tmp/$x" -test.v \
     -test.run '^TestWSSMuxAudit/shaped-v2$' -test.timeout 40s
done
for tree in "$tmp/base" .; do
  (cd "$tree" && BP_WSSMUX_AUDIT=1 go test -timeout 60s -count=3 \
    -run '^TestWSSMuxAuditIsolation$' -v ./internal/e2e)
  (cd "$tree" && BP_WSSMUX_CHURN=1 go test -timeout 160s -count=1 \
    -run '^TestWSMuxConnectionChurnProfile$' -v ./internal/e2e)
done
go test -timeout 120s -v -count=1 -run '^TestWSSMux(Replaces|CarrierLoss|Steers)' ./internal/e2e
go test -timeout 100s -count=1 -run '^Test(WSMuxBacklog|WSSMuxRecovery|TCPMuxPressure|ShortWriteWaitsBehindLessBulk)' ./internal/utils/network
```

To replay the failure, run the recovery tests in the temporary baseline and in an archive of PR head 9ef2e75d containing the same recovery test file. The new tests are expected to fail on those two trees. For cross-build checks copy the two optional source files from the evidence archive's probes directory into the network package of each temporary test tree, then rebuild the binaries. Set AUDIT_INTEROP to the absolute path of the other trusted test binary and AUDIT_VERSION to 1 or 2. Run `-test.run '^TestAuditPeerExchange$' -test.timeout 30s` on each opener. Use `-test.run '^TestAuditWindowObservation$' -test.v` on Linux for the transient window sweep.

Run each quality check independently so a platform failure does not hide later results.

```sh
go test ./...
pkgs="./internal/utils/network ./internal/utils/handlers ./internal/client/transport ./internal/server/transport ./internal/e2e"
go vet $pkgs
go test -race -timeout 6m -run '(?i)(ws(s)?mux|muxrelay|muxhalf|muxsocket|watchedmux|carrier|wsstream|websocketstream|muxwrite)' $pkgs
(cd third_party/smux && go vet ./... && go test -race -short -timeout 4m ./...)
(cd third_party/smux && go test -race -run '^Test8GBTransferV2$' -timeout 9m45s -count=1)
(cd third_party/websocket && go vet ./... && go test -race -timeout 6m ./...)
for tree in "$tmp/base" .; do
  (cd "$tree/third_party/smux" && go test -run '^$' -bench '^BenchmarkWSSMuxStreamCreate$' -count 3 -benchtime 250ms -timeout 1m)
done
(cd third_party/websocket && go test -run '^$' -bench '^BenchmarkWriteUncompressedBinaryBuffers$' -count 3 -benchtime 250ms -timeout 90s)
go test -run '^$' -bench '^(BenchmarkWSMuxIdleRelayBuffers|BenchmarkAdaptiveRelayBufferPair|BenchmarkMuxToTCPRelay)$' -count 3 -benchtime 250ms -timeout 90s ./internal/utils/handlers
```

All measurement invocations have individual time limits under ten minutes. Raw logs and CSVs in the separate evidence archive include failures. The loaded directory preserves the first pass, quiet contains the primary paired comparison, and confirm contains the isolated mixed workload.
