# BackPack PR 317 performance and reliability audit

14 December 2026 • original WSSMux f7c84a5f • primary matrix 8cb624e4 • admission, instrumentation and release comparison a3291480

## Upload pacing checkpoint

**NOT READY** · 14 December 2026 · code 6a62edde · fixtures c37f43d0 · original f7c84a5f.

An optional client policy reduced the median 1 MiB upload after two downloads from 4.782 s to 1.222 s at 93 ms RTT and 5% loss. The original WSSMux still completed it in 0.899 s. Keep the current defaults and the PR open. This checkpoint ends at the user's request to pause the investigation.

[Raw measurements and reproduction files](https://github.com/dr-hoseyn/BackPack/tree/1b42800f4ea0f3f848c20809ab6f11584e2683e6/pacing-audit) · [Per-run results](https://github.com/dr-hoseyn/BackPack/blob/1b42800f4ea0f3f848c20809ab6f11584e2683e6/pacing-audit/runs.csv) · [All medians](https://github.com/dr-hoseyn/BackPack/blob/1b42800f4ea0f3f848c20809ab6f11584e2683e6/pacing-audit/medians.csv) · [Pacing samples](https://github.com/dr-hoseyn/BackPack/blob/1b42800f4ea0f3f848c20809ab6f11584e2683e6/pacing-audit/pacing.csv) · [Failures](https://github.com/dr-hoseyn/BackPack/blob/1b42800f4ea0f3f848c20809ab6f11584e2683e6/pacing-audit/failed.json) · [Guest procedure](README.md#measuring-delivery-before-a-direction-change)

### What slowed the upload

On a persistent carrier at 93 ms without loss, exchanging downloads before uploads changed the client's initial subflow pacing rate. The diagnostic took samples every 50 ms. Values below are medians of three trials. The 1 MiB upload always followed the 64 KiB upload. The upload-first arm moved both ahead of both downloads.

| Diagnostic arm | Initial B/s at 64 KiB | 64 KiB ms | 1 MiB ms |
|---|---:|---:|---:|
| Hybrid after downloads | 38343 | 984 | 1833 |
| Without Hybrid record and sender optimizations | 30674 | 968 | 1799 |
| Fixed receive window | 30930 | 994 | 1844 |
| Hybrid uploads first | 223715 | 308 | 504 |
| Optimized TCP after downloads | 220262 | 309 | 537 |

Hybrid's 1 MiB upload had a median peak of 792376 bytes in the kernel send queue. Both receiver-window and send-buffer limited counters had zero median increase. Changing framing optimizations or window growth did little. At the start of the 64 KiB upload the follow-up trace showed the app-limited bit clear for Hybrid and set for optimized TCP in all three no-loss trials. The measured delay is consistent with low subflow pacing after small control writes. An [upstream Linux discussion](https://lore-kernel.gnuweeb.org/mptcp/5f81354d111a3c3dd5522afdbd674e6284dcb119.camel%40kernel.org/T/) describes how MPTCP can give BBR misleading rate samples when the application sends little data. Kernel causality remains unconfirmed. We did not compare patched kernels.

A [test-only switch](https://github.com/dr-hoseyn/BackPack/blob/1b42800f4ea0f3f848c20809ab6f11584e2683e6/pacing-audit/probe.patch) just before upload reduced the median 1 MiB time from 1819 to 514 ms without loss and from 3766 to 1444 ms with loss. The implementation uses a different, observable trigger. On a new verified strict data dial with `BP_HYBRID_AUTO=1` and `BP_HYBRID_AUTO_CC=bulk-bbr`, start on CUBIC and request BBR once before the first encrypted write of at least 16 KiB. No new queue, timer, wire format, retry or fallback. Fragmentation, a large handshake or batching can shift the trigger. Later changes of direction do not rearm it. The request is best effort. The timed transfer fixture checked the client's effective algorithm after each transaction.

### Timed comparison without tracing

Eight virtual CPUs, isolated Linux 6.18.60-0-virt guest, one veth pair, 60 Mbit/s per direction, verified TLS 1.3, one persistent carrier and one verified subflow for strict arms. Server BBR throughout. The first three arms use matched BBR. The last two change only the automatic client's congestion policy. The fixture uses Go TLS and does not exercise production uTLS negotiation. WHPX reported interrupt injection warnings in guest stderr. Each arm ran three times with a 10 s transaction deadline and 230 s external test limit.

**1020/1020 timed transfers verified by SHA-256 with zero digest timeouts.** Each high-delay trial ran 64 KiB and 1 MiB downloads then uploads. The four lower-delay trials per arm and repetition each covered 16, 32, 64, 256 and 1024 KiB in download, upload and duplex. The table shows median 1 MiB upload time and the median largest receiver gap for that upload in the short high-delay sequence. Loss applies independently to each direction.

| Arm | 0% ms | 5% ms | 5% gap ms | 5% retransmissions |
|---|---:|---:|---:|---:|
| Original WSSMux | 512 | 899 | 244 | 53 |
| Optimized TCP | 514 | 1072 | 240 | 52 |
| Strict Hybrid | 1811 | 4766 | 875 | 56 |
| Auto BBR | 1820 | 4782 | 857 | 54 |
| Auto bulk-bbr | 518 | 1222 | 273 | 64 |

The next table covers complete profiles. Rates count verified application bytes. CPU is combined process CPU for both endpoints at achieved throughput. RSS and heap are the highest transaction-end samples per run. Each cell is a median across runs. With 15 operations per run, p99 is the slowest transaction. It cannot characterize interactive tails.

| RTT / loss | Arm | Mbps | Cores | Cores/Gbps | RSS MiB | Heap MiB | Allocs/op | p50 ms | p99 ms | Gap ms |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 2 / 0% | Original WSSMux | 56.21 | 0.1590 | 2.83 | 26.89 | 5.92 | 66.8 | 12.8 | 277.8 | 125.1 |
| 2 / 0% | Optimized TCP | 59.99 | 0.1801 | 2.99 | 29.19 | 6.67 | 71.3 | 12.8 | 228.6 | 68.4 |
| 2 / 0% | Strict Hybrid | 55.51 | 0.1591 | 2.84 | 27.32 | 6.52 | 71.5 | 18.3 | 236.2 | 69.5 |
| 2 / 0% | Auto BBR | 53.01 | 0.2103 | 3.97 | 28.52 | 7.04 | 71.8 | 19.1 | 241.5 | 69.2 |
| 2 / 0% | Auto bulk-bbr | 56.04 | 0.1707 | 3.05 | 26.93 | 6.46 | 68.1 | 13.7 | 230.6 | 59.4 |
| 6 / 1% | Original WSSMux | 51.46 | 0.1560 | 3.19 | 26.80 | 6.11 | 70.2 | 17.5 | 283.8 | 128.4 |
| 6 / 1% | Optimized TCP | 53.83 | 0.1691 | 3.15 | 28.91 | 7.01 | 71.9 | 16.6 | 231.8 | 71.3 |
| 6 / 1% | Strict Hybrid | 43.75 | 0.1567 | 3.58 | 29.33 | 6.63 | 73.7 | 41.0 | 255.5 | 75.5 |
| 6 / 1% | Auto BBR | 42.73 | 0.1516 | 3.37 | 27.51 | 6.60 | 71.5 | 40.2 | 248.2 | 77.7 |
| 6 / 1% | Auto bulk-bbr | 48.83 | 0.1623 | 3.37 | 29.03 | 6.89 | 69.7 | 21.3 | 242.3 | 73.6 |
| 10 / 3% | Original WSSMux | 33.25 | 0.0923 | 2.80 | 26.96 | 6.29 | 69.9 | 34.0 | 399.2 | 238.8 |
| 10 / 3% | Optimized TCP | 38.55 | 0.1130 | 2.95 | 29.30 | 6.58 | 69.3 | 28.8 | 316.0 | 220.5 |
| 10 / 3% | Strict Hybrid | 24.36 | 0.0949 | 3.68 | 27.43 | 6.71 | 65.0 | 71.5 | 410.1 | 150.7 |
| 10 / 3% | Auto BBR | 27.00 | 0.0885 | 3.28 | 27.34 | 6.54 | 73.5 | 64.5 | 400.0 | 131.0 |
| 10 / 3% | Auto bulk-bbr | 29.46 | 0.0877 | 2.98 | 28.68 | 6.59 | 73.0 | 52.6 | 582.8 | 276.9 |
| 20 / 5% | Original WSSMux | 19.41 | 0.0592 | 3.10 | 26.27 | 6.32 | 69.3 | 74.4 | 593.4 | 424.4 |
| 20 / 5% | Optimized TCP | 14.46 | 0.0596 | 3.34 | 29.46 | 6.90 | 67.9 | 87.0 | 828.8 | 557.4 |
| 20 / 5% | Strict Hybrid | 11.33 | 0.0526 | 4.65 | 27.40 | 6.50 | 70.5 | 202.8 | 764.7 | 263.0 |
| 20 / 5% | Auto BBR | 9.71 | 0.0466 | 4.81 | 27.28 | 6.47 | 75.9 | 200.8 | 916.9 | 348.3 |
| 20 / 5% | Auto bulk-bbr | 14.25 | 0.0642 | 4.14 | 29.48 | 6.44 | 70.2 | 109.5 | 992.0 | 578.9 |

### Stream pressure and remaining work

All 30 cohorts passed. Each held 10000 or 25000 logical streams on one carrier with up to 64 exchanges in flight. Each stream carried 32 verified bytes. These small exchanges may never trigger the delayed hint. The 25000-stream result shows a modest cost against immediate BBR.

| Arm | 10K s | 25K s | 25K RSS MiB | 25K heap MiB | 25K cores |
|---|---:|---:|---:|---:|---:|
| Original WSSMux | 0.966 | 3.663 | 133.12 | 98.01 | 1.859 |
| Optimized TCP | 0.985 | 2.523 | 135.39 | 98.98 | 1.763 |
| Strict Hybrid | 1.000 | 3.513 | 133.51 | 89.94 | 1.601 |
| Auto BBR | 0.934 | 2.504 | 129.53 | 93.18 | 1.766 |
| Auto bulk-bbr | 1.027 | 2.623 | 135.36 | 89.85 | 1.765 |

No physical WAN or independent path test took place. Historical WAN upload failures, missing digest ACKs and the stop at 131040 bytes remain unresolved. The new policy still needs the full 93 ms matrix, raw socket control, sustained and short echo, path withdrawal and rejoin, and fresh race and leak checks. No previous results below count as passes on this build. The separate evidence branch contains the draft raw socket test and the planned race runner.

## Congestion and delivery follow-up

**NOT READY** · 14 December 2026 · production changes through d24676b9 · audit fixtures through 849a2499.

Keep the production default unchanged. An explicit BBR request on new automatic Hybrid data connections resolved the three observed upload timeouts in a paired virtual test. Strict Hybrid still took 4.0× as long as optimized TCP to upload 1 MiB in the short high-loss comparison. The earlier physical WAN failures remain open.

[Per-run measurements](https://github.com/dr-hoseyn/BackPack/blob/664451e9dfbab9a529e40574b87829971782dea9/congestion-audit/runs.csv) · [Medians by direction and size](https://github.com/dr-hoseyn/BackPack/blob/664451e9dfbab9a529e40574b87829971782dea9/congestion-audit/medians.csv) · [Failed transactions](https://github.com/dr-hoseyn/BackPack/blob/664451e9dfbab9a529e40574b87829971782dea9/congestion-audit/failed.json) · [Raw events and checksums](https://github.com/dr-hoseyn/BackPack/tree/664451e9dfbab9a529e40574b87829971782dea9/congestion-audit) · [Reproduction and flags](README.md#comparing-congestion-policies)

### Two different error paths

**smux completion and shutdown.** The writer publishes its result before signaling a carrier write failure. When both channels were ready, the waiter could choose shutdown at random and discard the exact result. With 3 of 7 payload bytes written, [the old waiter](https://github.com/dr-hoseyn/BackPack/blob/664451e9dfbab9a529e40574b87829971782dea9/congestion-audit/unit-before.txt) returned zero on a carrier error or seven on a concurrent deadline. The new waiter first honors a published result on any terminal wakeup. If none exists it exits immediately, leaving the channel owned by the sender. The ordinary completed-write path has no additional channel operation. The reproducer covers session close, local abort, peer close, deadline and socket failure. [Fifty repetitions passed](https://github.com/dr-hoseyn/BackPack/blob/664451e9dfbab9a529e40574b87829971782dea9/congestion-audit/unit-after.txt). This fixes an accounting race. It does not explain the WAN cutoffs or guarantee delivery of a still-pending write.

**Automatic Hybrid.** Previously the automatic policy always requested CUBIC for the strict data dial, including when a manual BBR setting existed. The server independently uses its own TCP setting. With the new opt-in `BP_HYBRID_AUTO_CC=bbr` alongside `BP_HYBRID_AUTO=1`, the client requests BBR while keeping automatic pool and sender decisions. This is a per-dial hint. It leaves established sockets, other transports, the server and strict MPTCP verification intact. Unset the new option for the previous behavior. No protocol change, additional buffer, background sampler or user-space retransmission was introduced.

### Isolating loss at 93 ms RTT

Before refers to fb9c8ff0 with additional test instrumentation. After uses the new code. The original release stays fixed at f7c84a5f. The first nine rows use matched congestion algorithms and fixed sender settings. Only the final two rows use automatic mode. They hold the listener at BBR and change the client policy on the same build. Both socket algorithms were read back for every pair. Three repetitions, one virtual link, 2 ms jitter and 5% loss per direction at 60 Mbit/s. Each direction cell shows successful 1 MiB transfers out of three and median elapsed ms across all three attempts. Timeouts count at observed duration. Throughput, gap and digest statistics cover the entire short profile, including the 64 KiB transactions.

| Arm | Policy | Upload · ms | Download · ms | Mbps | Gap ms | Digest read timeouts | After digest write |
|---|---|---|---|---|---|---|---|
| Original | CUBIC before | 0/3 · 10000 | 0/3 · 10001 | 0.049 | 1860 | 6 | 0 |
| Original | BBR before | 3/3 · 871 | 3/3 · 845 | 7.392 | 328 | 0 | 0 |
| Original | BBR after | 3/3 · 753 | 3/3 · 809 | 6.064 | 503 | 0 | 0 |
| Optimized TCP | CUBIC before | 0/3 · 10001 | 1/3 · 10001 | 0.048 | 2043 | 5 | 0 |
| Optimized TCP | BBR before | 3/3 · 955 | 3/3 · 1063 | 5.713 | 423 | 0 | 0 |
| Optimized TCP | BBR after | 3/3 · 1159 | 3/3 · 1013 | 5.069 | 673 | 0 | 0 |
| Strict Hybrid | CUBIC before | 0/3 · 10001 | 0/3 · 10001 | 0.049 | 2090 | 6 | 0 |
| Strict Hybrid | BBR before | 3/3 · 4912 | 3/3 · 999 | 2.102 | 1319 | 0 | 0 |
| Strict Hybrid | BBR after | 3/3 · 4617 | 3/3 · 1081 | 2.026 | 1963 | 0 | 0 |
| Strict Hybrid | Auto CUBIC | 0/3 · 10000 | 3/3 · 1120 | 0.758 | 1505 | 3 | 0 |
| Strict Hybrid | Auto BBR | 3/3 · 4663 | 3/3 · 1165 | 2.043 | 1710 | 0 | 0 |

* On the checkpoint code, CUBIC failed 17 of 18 large transfers. BBR completed all 18 on that same code. The last application progress on failed transfers occurred 9.296–9.977 seconds into the ten-second budget. No receiver had a complete payload. The congestion-control comparison accounts for the lab improvement independently of the smux fix.
* With automatic sender settings and a BBR server, the CUBIC client delivered 524288, 655360 and 589824 upload bytes before expiry. All three senders timed out inside Write. None of the receivers emitted a digest. With the BBR client all three uploads passed in 4.663, 5.475 and 4.347 seconds. Both arms completed all three downloads. The result supports an opt-in on this profile. It does not establish a general advantage for BBR or MPTCP.
* On the fixed BBR comparison, Hybrid upload first progress had a median of 922 ms. Median last payload progress was 4554 ms, local digest write completed at 4565 ms and the sender had the digest at 4611 ms. The payload phase accounts for most elapsed time. Even with loss removed, the respective Hybrid and optimized TCP median 1 MiB upload times were 1799 and 511 ms with zero retransmissions. The lossless median first read was already delayed at 418 ms for Hybrid versus 104 ms for optimized TCP. No evidence yet separates the contributions of subflow pacing, flow control and virtual scheduling to this residual delay.

### Return-path fault injection

The new [return-path regression](https://github.com/dr-hoseyn/BackPack/blob/664451e9dfbab9a529e40574b87829971782dea9/congestion-audit/lab14r.log) blocks all client egress only after the receiving application has verified 1048576 bytes. In three race-instrumented trials the receiver's Write accepted all 32 digest bytes, the remote read timed out at the intentional one-second check with zero bytes and the subflow retransmission counter increased by three. After restoring egress the exact digest arrived on the same connection under the original ten-second overall deadline. The application did not write the file or the digest twice. These are diagnostic assertions, excluded from all benchmark success counts. They reproduce a mechanism for a missing digest after receipt. They do not prove this mechanism occurred on the historical WAN.

### Fresh BBR matrix

**675/675 verified transactions.** The 93 ms row below includes all five sizes and duplex. It is a longer workload on a persistent carrier than the short diagnostic above. Three rotated repetitions per arm, 15 transactions per repetition. Both endpoints verify each payload with SHA-256. A digest is only sent after local comparison and the sender must verify it within the original ten seconds. No failed trial was replaced.

| RTT / loss % | Arm | Verified | Mbps | Cores | Cores/Gbps | RSS MiB | Heap MiB | Allocs/op | p50 ms | p99 ms | Gap ms | Retrans |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 2 / 0 | Original | 45/45 | 54.925 | 0.1998 | 3.62 | 27.01 | 6.13 | 67.2 | 13.1 | 281.5 | 126.2 | 0 |
| 2 / 0 | Optimized TCP | 45/45 | 59.187 | 0.1928 | 3.21 | 28.68 | 6.90 | 71.9 | 12.8 | 220.4 | 67.2 | 0 |
| 2 / 0 | Strict Hybrid | 45/45 | 54.991 | 0.1994 | 3.60 | 27.50 | 6.52 | 73.0 | 15.9 | 229.5 | 64.5 | 1 |
| 6 / 1 | Original | 45/45 | 49.588 | 0.1847 | 3.63 | 27.28 | 6.26 | 68.5 | 18.0 | 280.2 | 125.1 | 10 |
| 6 / 1 | Optimized TCP | 45/45 | 53.864 | 0.1808 | 3.36 | 27.55 | 6.63 | 72.0 | 17.1 | 232.4 | 71.2 | 24 |
| 6 / 1 | Strict Hybrid | 45/45 | 42.629 | 0.1567 | 3.45 | 27.72 | 6.40 | 69.5 | 34.1 | 253.3 | 75.4 | 28 |
| 10 / 3 | Original | 45/45 | 42.121 | 0.1539 | 3.65 | 26.55 | 5.78 | 68.5 | 27.9 | 311.2 | 166.7 | 90 |
| 10 / 3 | Optimized TCP | 45/45 | 36.898 | 0.1159 | 3.64 | 29.58 | 6.80 | 69.9 | 32.9 | 261.8 | 231.8 | 98 |
| 10 / 3 | Strict Hybrid | 45/45 | 25.186 | 0.0987 | 3.92 | 29.21 | 6.69 | 72.9 | 77.5 | 380.7 | 120.7 | 153 |
| 20 / 5 | Original | 45/45 | 16.604 | 0.0525 | 3.21 | 27.25 | 6.35 | 63.7 | 86.8 | 763.3 | 588.3 | 188 |
| 20 / 5 | Optimized TCP | 45/45 | 25.527 | 0.0714 | 2.72 | 27.25 | 6.45 | 69.1 | 67.7 | 351.3 | 302.8 | 217 |
| 20 / 5 | Strict Hybrid | 45/45 | 10.287 | 0.0391 | 3.96 | 28.79 | 6.48 | 70.9 | 198.6 | 930.8 | 532.6 | 236 |
| 93 / 5 | Original | 45/45 | 7.126 | 0.0245 | 3.43 | 26.56 | 6.19 | 64.6 | 293.1 | 1157.0 | 745.1 | 235 |
| 93 / 5 | Optimized TCP | 45/45 | 6.869 | 0.0234 | 3.57 | 28.19 | 6.78 | 73.4 | 345.7 | 1519.1 | 713.3 | 240 |
| 93 / 5 | Strict Hybrid | 45/45 | 3.140 | 0.0161 | 5.03 | 29.54 | 6.98 | 70.9 | 568.0 | 3033.5 | 961.9 | 240 |

At 93 ms and 5% loss, median upload time for Hybrid was 1880 ms at 256 KiB and 3033 ms at 1 MiB. Optimized TCP took 502 and 702 ms. Median 1 MiB duplex completion was 3007 ms for Hybrid, 1519 ms for optimized TCP and 1157 ms for the original. The short and full profiles have different preceding transfers and loss sequences. A single time from one profile cannot describe both.

All traffic measurements in this follow-up ran in an isolated Linux 6.18.60 guest with eight vCPUs. The guest used veth, netem, TLS 1.3, binary WebSocket and smux v2. Both optimized arms use identical framing options. Optimized TCP is a test control. One carrier per run, one verified established subflow for strict Hybrid, no MPTCP on TCP controls. RTT values are nominal. Per-egress jitter was 0.2, 0.5, 1, 2 and 2 ms in order. The first four profiles vary several parameters. No real network was contacted by the harness. The longest of 126 matrix processes took 25.78 s in the guest. The process kill limit was 230 s. Twelve processes had nonzero status, accounting for 17 failed CUBIC transactions on the checkpoint and three failed default-auto uploads. All are preserved. WHPX reported an MSI injection warning in guest stderr. Its contribution to timing variability is unknown.

Figures are medians of run statistics except summed counts. Verified payload bits divided by all timed seconds yield goodput. CPU includes the two endpoints, driver and hashing. CPU/Gbps is at achieved throughput. This does not isolate transport CPU at identical rates. RSS and heap use the maximum end-of-operation snapshot per run. Retransmissions sum both namespace TCP segment deltas. Gap measures maximum interval without receiver read progress, including the first read and the duplex digest. Percentiles use nearest rank. At 15 observations p95, p99 and p99.9 coincide with the maximum. All percentiles, GC, descriptors and goroutines are available in the linked tables.

### Echo, resource limits and recovery

| Payload | Arm | Verified | p50 ms | p95 ms | p99 ms | p99.9 ms |
|---|---|---|---|---|---|---|
| 16 KiB | Original | 3075 | 7.43 | 7.92 | 8.21 | 8.50 |
| 16 KiB | Optimized TCP | 3075 | 7.41 | 7.92 | 8.17 | 8.50 |
| 16 KiB | Strict Hybrid | 3075 | 8.67 | 9.73 | 12.00 | 13.48 |
| 256 KiB | Original | 483 | 95.54 | 96.26 | 187.97 | 254.94 |
| 256 KiB | Optimized TCP | 483 | 95.53 | 96.16 | 193.16 | 254.37 |
| 256 KiB | Strict Hybrid | 483 | 96.96 | 113.55 | 384.31 | 498.01 |
| 256 KiB faults | Strict Hybrid | 483 | 84.77 | 119.19 | 317.29 | 404.38 |

| Open streams | Arm | Seconds | Cores | RSS MiB | Heap MiB | Allocs/stream | Goroutines | FDs |
|---|---|---|---|---|---|---|---|---|
| 10K | Original | 1.07 | 1.98 | 68.52 | 41.55 | 68.4 | 20 | 9 |
| 10K | Optimized TCP | 0.98 | 1.80 | 68.49 | 40.82 | 66.0 | 18 | 9 |
| 10K | Strict Hybrid | 1.01 | 1.80 | 68.49 | 40.19 | 66.1 | 18 | 9 |
| 25K | Original | 2.41 | 1.99 | 133.39 | 96.50 | 68.3 | 20 | 9 |
| 25K | Optimized TCP | 2.30 | 1.83 | 127.41 | 93.59 | 65.9 | 18 | 9 |
| 25K | Strict Hybrid | 2.38 | 1.80 | 131.50 | 98.96 | 65.9 | 18 | 9 |

Each 16 KiB repetition used 1024 verified round trips plus a check on a second previously idle stream. The clean-link Hybrid p99 was 47% above optimized TCP. The counts above 20 ms were 0, 3 and 0 in Hybrid and zero in both TCP controls. The 256 KiB workload used 160 round trips plus an idle probe at 20 ms RTT. Hybrid p99 was nearly twice the TCP control despite a similar median. No corruption occurred. Three repetitions are insufficient to attribute the spikes to one layer.

The two-link fault test dropped all egress traffic on the second server interface, withdrew its endpoint and advertised it again. The same socket observed 2 → 1 → 2 established subflows three times. The rejoined subflow recorded 6.21, 10.26 and 5.30 million received bytes after rejoin. All 483 echoes verified. These were two virtual links in one guest, with no evidence of physically independent routing.

The resource cohorts held both ends of 10000 and 25000 logical streams on one unshaped carrier. Each completed a distinct verified 32-byte transfer and digest before the count check. Up to 64 transactions were active at once. The counts describe open-stream capacity. They do not measure independent MPTCP sockets or simultaneous saturation of every stream.

Linux race detection passed for the smux short suite with concurrent queue stress, selected network tests and client pool tests. [The race log](https://github.com/dr-hoseyn/BackPack/blob/664451e9dfbab9a529e40574b87829971782dea9/congestion-audit/lab14r.log) records all twelve initial skips. Reruns included cancellation during backpressure, abrupt closure with sixteen outstanding reads, digest return loss, health sampling and withdrawal/rejoin with their required namespaces. Three sets of 24 carrier replacements after warm-up returned to six descriptors and eleven goroutines. The two 8 GiB transfers and three WS and WSSMux eight-generation churn checks ran without race instrumentation. Go vet passed for the three affected packages.

[Additional race checks](https://github.com/dr-hoseyn/BackPack/blob/664451e9dfbab9a529e40574b87829971782dea9/congestion-audit/extra14x.log) exercised automatic BBR, verified duplex, the original digest fixture, buffered small frames and the separate TLS Mux primary-link removal fixture. The policy target moved 2 → 14 → 2 in three trials. This measures the target computed while observing two carriers. It does not show fourteen simultaneous carrier creations. The older optional TestHybridSample throughput driver was not run. Its previous numbers are historical only.

### What is still unknown on the real route

The [historical WAN evidence](#historical-wan-evidence-and-unresolved-causes) remains separate. Two aligned 65520-byte frames explain the visible 131040-byte prefix. A partial third frame is withheld by smux until complete. The original reason that frame stopped progressing is unproven. The paired WAN samples recorded complete Hybrid downloads and local digest submission, unlike the incomplete CUBIC transfers above. No current two-host trace establishes where those digest responses or the historical echo stopped. Physical retesting was outside the laboratory-only scope. Keep this PR unmerged.

## Delivery audit on 14 December 2026

The preceding checkpoint used CUBIC on both endpoints. On the high-delay loss test Hybrid missed six of six 1 MiB deadlines. Each TCP control missed four of six. The historical WAN failures still block release. All traffic stayed in the isolated guest. No independent physical interfaces were available.

[Run summaries](https://github.com/dr-hoseyn/BackPack/blob/7fac8126376492a4cea30c52371d14f26764f48f/production-audit/runs.csv) · [Per-size and direction medians](https://github.com/dr-hoseyn/BackPack/blob/7fac8126376492a4cea30c52371d14f26764f48f/production-audit/medians.csv) · [Every failed transfer](https://github.com/dr-hoseyn/BackPack/blob/7fac8126376492a4cea30c52371d14f26764f48f/production-audit/failed.json) · [Measurements, checksums and analysis](https://github.com/dr-hoseyn/BackPack/tree/7fac8126376492a4cea30c52371d14f26764f48f/production-audit) · [Reproduction](README.md#reproduce-the-delivery-audit)

### What changed since f35cdf91

The PR base is v1.29.1 at f7c84a5f. The changes from 115d6460 through f35cdf91 concerned evidence and fixtures. This round measured the production code at c709fab4 with the delivery fixtures in 77347c1a and the lossless control in fd226493. Two changes affect runtime error handling. Neither changes the wire, defaults, window sizes, deadlines, pool policy or Linux scheduler.

| Reproducer | Before | After |
|---|---|---|
| Wrapped connection returns a short first TLS record with nil error | The generic Buffers loop also sent three bytes of the tail after the gap | One call, zero tail bytes, sticky short-write error. Native TCP keeps writev |
| Peer credits four bytes after accepting a three-byte prefix | smux reported zero and ErrConsumed | smux reports three and ErrConsumed, preserving the retry offset |

Both reproductions failed before their respective fixes and passed 50 consecutive checks afterward. The initial credit test also woke on SetReadDeadline. A separate timer removed that false signal, then the original failure was reproduced again. All attempts are retained. The controls compare complete implementations. No throughput change is attributed to these two exceptional paths.

### Virtual links and transaction accounting

An isolated Linux 6.18.60 guest with eight vCPUs ran both endpoints and the generator. One TLS 1.3 carrier, negotiated binary WebSocket, smux v2, 1 MiB stream window, 32 MiB session budget and verified CUBIC on both sockets. The original binary used the release source plus test helpers. Optimized TCP and strict Hybrid used identical owned writes, compact batching, growth and responder yield flags. The optimized TCP arm is a test control. Automatic selection was disabled. TCP sockets were checked for absence of MPTCP. Strict sockets required the MPTCP protocol, peer key, no fallback and established TCP_INFO subflows. Each matrix observation had one established subflow for Hybrid and zero for TCP.

For each of three rotated repetitions, one stream per transaction on a persistent carrier, 16, 32, 64, 256 and 1024 KiB in each of download, upload and simultaneous duplex. Both endpoints hash the full payload. A receiver must match the expected SHA-256 before sending its 32-byte digest. Duplex uses different bytes in each direction and checks both digests. The same ten-second deadline covers writing, receiving and returning the digest. Failed attempts retain their elapsed time and CPU and contribute zero verified bytes. No retry replaces a sample.

Both directions were shaped to 60 Mbit/s. RTT is nominal in ms, loss is percent per egress. Jitter per direction was 0.2, 0.5, 1 and 2 ms for the first four profiles. These profiles change multiple variables together. The two 93 ms profiles use 2 ms jitter and isolate loss at fixed RTT with only 64 KiB and 1 MiB one-way transactions. Each benchmark process was limited to at most 230 seconds.

| RTT / loss | Arm | Verified | Mbps | Cores | Cores/Gbps | RSS MiB | Heap MiB | Allocs/op | p50 ms | p99 ms | Gap ms | Retrans |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 2 / 0 | Original | 45/45 | 56.281 | 0.1520 | 2.65 | 26.70 | 6.26 | 72.2 | 12.6 | 266.3 | 94.5 | 0 |
| 2 / 0 | Optimized TCP | 45/45 | 59.781 | 0.1358 | 2.29 | 27.13 | 6.36 | 69.9 | 12.3 | 235.1 | 72.6 | 0 |
| 2 / 0 | Strict Hybrid | 45/45 | 54.596 | 0.1275 | 2.28 | 29.29 | 6.71 | 69.4 | 12.7 | 279.5 | 104.0 | 0 |
| 6 / 1 | Original | 45/45 | 28.677 | 0.1240 | 3.44 | 27.03 | 5.70 | 73.5 | 34.5 | 481.8 | 117.0 | 43 |
| 6 / 1 | Optimized TCP | 45/45 | 33.475 | 0.1214 | 3.47 | 28.65 | 6.50 | 72.1 | 28.4 | 546.7 | 200.6 | 36 |
| 6 / 1 | Strict Hybrid | 45/45 | 30.124 | 0.1152 | 3.86 | 29.18 | 6.83 | 75.1 | 35.4 | 483.6 | 139.0 | 51 |
| 10 / 3 | Original | 45/45 | 8.076 | 0.0339 | 4.43 | 26.58 | 5.73 | 76.4 | 71.9 | 1333.2 | 368.2 | 127 |
| 10 / 3 | Optimized TCP | 45/45 | 8.071 | 0.0413 | 4.86 | 27.23 | 6.59 | 77.8 | 193.1 | 1548.5 | 337.6 | 143 |
| 10 / 3 | Strict Hybrid | 45/45 | 7.619 | 0.0366 | 4.80 | 28.96 | 6.67 | 76.9 | 92.9 | 1600.3 | 560.5 | 139 |
| 20 / 5 | Original | 45/45 | 2.972 | 0.0170 | 5.47 | 26.94 | 6.19 | 69.7 | 232.9 | 3861.6 | 588.5 | 227 |
| 20 / 5 | Optimized TCP | 45/45 | 2.746 | 0.0176 | 6.06 | 27.38 | 6.62 | 77.6 | 351.7 | 4249.0 | 853.7 | 241 |
| 20 / 5 | Strict Hybrid | 45/45 | 2.626 | 0.0155 | 5.38 | 28.79 | 6.56 | 78.0 | 518.4 | 4825.4 | 966.6 | 224 |
| 93 / 0 | Original | 12/12 | 11.924 | 0.0417 | 3.49 | 26.80 | 6.38 | 97.2 | 288.8 | 461.5 | 239.8 | 0 |
| 93 / 0 | Optimized TCP | 12/12 | 11.235 | 0.0386 | 3.41 | 25.32 | 4.70 | 103.5 | 289.2 | 545.1 | 240.9 | 0 |
| 93 / 0 | Strict Hybrid | 12/12 | 11.303 | 0.0368 | 3.34 | 27.33 | 4.63 | 106.2 | 289.8 | 542.2 | 241.2 | 0 |
| 93 / 5 | Original | 8/12 | 0.465 | 0.0038 | 9.81 | 26.87 | 6.40 | 90.8 | 805.2 | 10001.1 | 1665.3 | 69 |
| 93 / 5 | Optimized TCP | 8/12 | 0.435 | 0.0037 | 9.49 | 28.75 | 4.71 | 102.2 | 839.2 | 10000.6 | 1979.5 | 66 |
| 93 / 5 | Strict Hybrid | 6/12 | 0.048 | 0.0032 | 66.75 | 27.31 | 4.75 | 108.2 | 1271.6 | 10001.2 | 1572.5 | 70 |

All rates and resource figures are medians of three run statistics. Counts sum all attempts. CPU includes process user and system time on both sides, hashing and the driver. The arms achieved different rates, so these costs cannot establish a CPU win at identical throughput. Setup, input generation and metrics collection are outside the timed interval. RSS and Go heap are maxima of end-of-operation snapshots per run. Retransmissions sum both namespaces' TCP segment counter deltas. Gap is the largest interval without receiver read progress, including the first read and, for duplex, the final digest. At 15 or four observations per run nearest-rank p95, p99 and p99.9 all select the maximum. Use the larger echo sample for tail comparisons.

### Why the high-delay runs failed

At 93 ms without loss all 36 transactions passed. At 5% loss all 18 small transactions passed. Of 18 large ones only 4 passed. All 14 failures had an incomplete receiver, a timed-out digest read and zero digest writes. None was an ACK timeout after verified receipt. TCP retransmissions ranged from 20 to 41 in those transactions. The injected loss reduced delivered progress below the 0.839 Mbit/s minimum needed to finish 1 MiB within ten seconds, even before digest overhead.

Hybrid download subflow receive deltas were 897440, 773900 and 1026660 bytes. The socket never received a full MiB of ciphertext. Upload acknowledged-byte deltas at the client were 572704, 576600 and 1029580. The receivers exposed 524288, 524288 and 983040 application bytes. Kernel counters include framing and TLS, and bytes accepted by a sender can still be queued. A full application write does not establish remote delivery. The lossless control isolates a loss-dependent deadline failure here. These counters cannot identify a specific dropped WAN packet or apportion every delay between retransmission and window waits.

### Echo and path recovery

| Payload | Arm | Verified | p50 ms | p95 ms | p99 ms | p99.9 ms |
|---|---|---|---|---|---|---|
| 16 KiB | Original | 3075 | 7.44 | 7.96 | 8.50 | 10.30 |
| 16 KiB | Optimized TCP | 3075 | 7.45 | 7.99 | 8.32 | 8.80 |
| 16 KiB | Strict Hybrid | 3075 | 7.48 | 7.92 | 10.25 | 36.60 |
| 256 KiB | Original | 483 | 95.07 | 96.43 | 104.72 | 197.29 |
| 256 KiB | Optimized TCP | 483 | 95.06 | 96.38 | 98.12 | 199.73 |
| 256 KiB | Strict Hybrid | 483 | 96.39 | 97.59 | 103.64 | 201.64 |
| 256 KiB faults | Strict Hybrid | 483 | 81.64 | 100.20 | 169.78 | 1001.22 |

For 16 KiB echo, strict Hybrid p99 was 23% above optimized TCP. The counts over 20 ms were 0, 5 and 9 by Hybrid repetition versus 0, 0 and 1 for optimized TCP and zero throughout for the release. The clusters need scheduling and packet traces before attributing them to a particular layer.

Each 16 KiB run included 1024 consecutive round trips and an idle-stream probe on the clean link. The 256 KiB runs used 160 consecutive round trips and an idle-stream probe at 20 ms nominal RTT. Both directions were SHA-256 checked. The latter sample's p99.9 is its maximum. The dual case added a second virtual 60 Mbit/s link. After 32 rounds the second server egress dropped 100% of packets. After 64 the endpoint was withdrawn. At round 96 it was advertised again. All three repetitions observed 2 → 1 → 2 established subflows on the same socket, then payload progress on the rejoined path. Recovery still showed long pauses. These virtual links share one guest. They cannot establish physical path independence.

### Resource and shutdown checks

| Open streams | Arm | Seconds | Cores | RSS MiB | Heap MiB | Allocs/stream | Goroutines | FDs |
|---|---|---|---|---|---|---|---|---|
| 10K | Original | 0.86 | 1.91 | 66.27 | 41.27 | 68.4 | 20 | 9 |
| 10K | Optimized TCP | 0.79 | 1.78 | 66.59 | 40.43 | 66.0 | 18 | 9 |
| 10K | Strict Hybrid | 0.85 | 1.77 | 68.54 | 42.39 | 66.0 | 18 | 9 |
| 25K | Original | 2.39 | 1.97 | 131.24 | 97.79 | 68.2 | 20 | 9 |
| 25K | Optimized TCP | 2.30 | 1.79 | 129.21 | 92.31 | 65.9 | 18 | 9 |
| 25K | Strict Hybrid | 2.51 | 1.60 | 127.23 | 92.39 | 65.9 | 18 | 9 |

Each stream exchanged a distinct SHA-256-verified 32-byte payload and digest before the barrier. Up to 64 transactions were in flight, with all stream handles retained and the session count checked. These are simultaneous logical streams on one unshaped carrier. They do not measure 25,000 active transfers or independent kernel connections. The descriptor snapshot includes the proc directory used to enumerate it.

The cancellation test withheld receive credit, expired the blocked write, reused the caller's buffer and verified the exact admitted prefix followed by an independent marker. Three sets of 24 carrier replacements after warm-up returned to six descriptors and at most the initial goroutine count. Abrupt carrier closure woke 16 outstanding readers and a second carrier survived. Cached health sampling took 166.1 ms wall and 388.3 ms process CPU per two million calls versus 163.9 and 395.0 ms for the TCP pressure control, medians across nine samples. This measures cached lookups on two carriers.

Linux race detection passed for the smux short suite with concurrent shaper stress, selected network and pool tests, and three repeated namespace fault suites. The initial short run logged 11 skips. The two 8 GiB smux transfers passed separately without race instrumentation. The namespace-specific checks, digest fixture, buffered-frame profile and automatic transition tests passed with their prerequisites enabled. The older optional TestHybridSample benchmark was not run. Its historical numbers remain separate from this matrix. The [additional race log](https://github.com/dr-hoseyn/BackPack/blob/7fac8126376492a4cea30c52371d14f26764f48f/production-audit/extra13x.log) includes three strict duplex matrix reruns and three live primary-link removals in the separate TLS Mux namespace fixture. All three automatic policy tests observed a target of 2 → 14 → 2 under injected delay. The target calculation does not prove that fourteen carriers were established.

Go vet passed for smux, network and client transport. The previous GitHub SHA had a [WS entry-port refusal](https://github.com/dr-hoseyn/BackPack/actions/runs/49234834360/job/151467104283), a [WSSMux stress timeout](https://github.com/dr-hoseyn/BackPack/actions/runs/49234834490/job/151467100645) and a [NUM3 CPU gate failure](https://github.com/dr-hoseyn/BackPack/actions/runs/49234834284/job/151467099936). The WS and WSSMux eight-generation churn checks passed three times each in the guest. The hosted failures are not cleared by the local checks. The WHPX host reported an MSI injection warning in guest stderr. Each guest reached its result marker. The warning is retained with the measurements and adds uncertainty to the tail timings.

### Historical WAN evidence and unresolved causes

The [earlier paired samples](https://github.com/dr-hoseyn/BackPack/blob/7fac8126376492a4cea30c52371d14f26764f48f/historical/wan-results.json) used f71e3b39 on a single-interface route. They are separate from the current guest results.

* Every 64, 256 and 1024 KiB upload failed across all four historical arms. Native MPTCP itself delivered only a prefix. In the three Hybrid 1 MiB attempts the receiving subflow had 34660, 30400 and 33240 cumulative bytes, below a full bulk frame. smux waits for the entire PSH before exposing it, explaining zero application bytes in these samples.
* WSSMux aligned the configured 65535 ceiling to 65520 bytes. Twice that is 131040. This is below the 262144 initial peer window. A TLS/WebSocket regression deliberately withholds the last byte of a third PSH. The reader exposes exactly the first two frames, times out and completes without corruption after the last byte arrives. This explains the visible boundary. It does not show why WAN progress stopped.
* All three historical Hybrid 1 MiB downloads verified locally at the receiver in 0.695–0.711 seconds. The sender timed out with 306–323 segments marked lost. Local digest submission and remote digest receipt are different events. A separate regression expires the sender read deadline, restores it, then verifies a split digest. No evidence proves whether the historical reverse-path failure occurred before or after socket transmission.
* Historical 256 KiB Hybrid echo stopped after five rounds in all three trials. Even native MPTCP stopped after six or seven. The longer guest run did not reproduce that failure. No physical retest was authorized for this lab-only pass. A synchronized two-endpoint trace with frame, digest, FIN and kernel timestamps is still needed for a definitive WAN cause.

The transport trace separates smux buffer admission and window credit from application acknowledgement. A queued write owns a copy through cancellation. A PSH becomes readable after a complete frame. WriteTo returns receive capacity for dequeued bytes even on destination error and reports the short count to its caller. Credit is never treated as proof of application processing. WebSocket message completion drains staged TLS records, including odd tails. The first failing write stays terminal. There is no new retry, extra staging, scheduler or fallback to plain TCP.

## Controlled follow-up on eight virtual CPUs

**Decision.** Keep PR 317 open. This round changes test coverage and the presentation of measurements. No transport defaults changed. Real independent physical paths and resolution of the earlier WAN failures remain unverified. Only the disposable lab was used. The [earlier disruption tests](#reliability-under-disruption) used virtual links.

### Separating congestion control from transport

The [runner](controlled_lab.sh) uses two isolated namespaces in a local Linux 6.18.60 guest with eight vCPUs and no external NIC. Each attempt creates a fresh veth pair. The paths experiment below adds a second pair. Elsewhere each successful MPTCP socket had a single subflow. CUBIC was set in both namespaces and read back with TCP_CONGESTION on every connected and accepted data socket (591 pairs in successful invocations, including digest trials). A mismatch fails setup. This verifies socket-level settings, without attributing differences to MPTCP alone.

The WSSMux on MPTCP control (hybrid-old in the logs) keeps the WSSMux sender and WebSocket framing and changes the underlying carrier to verified MPTCP. Hybrid auto additionally uses its record layer, sender and automatic sizing. All encrypted modes used TLS 1.3 with certificate verification. Native MPTCP used 16 independent plaintext connections in the performance trials. The four mux profiles shared a width of 14 for loss, 2 for paced and 3 for bulk. Auto began with two carriers and the profile width as its ceiling. All mux modes used two verified pilot windows and new timed streams. The production dial ramp and idle retirement were outside the timed interval.

Three repetitions per profile and arm, with order varied. Group medians use successful attempts. Echo Mbps counts both directions, bulk counts verified bytes once. CPU/Gbps is process cores per delivered Gbps including both peers and generator. Max is the median run maximum, Worst the largest operation. Ready heap is sampled before the timed cohort starts transferring, RSS during the run. The two memory metrics include both endpoints and the driver.

### Two simulated paths

Separate one-way download trials limited each virtual link to 60 Mbps with 10 ms delay per direction. The second link doubles the available aggregate capacity. The MPTCP server advertised the second address to the client. Before and after the timed transfer the harness checked the number of established subflows per carrier. Hybrid auto below is the one-link comparison. The table shows guest performance on simulated links, without independent NICs or physical routing domains.

| Mode | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | Ready heap MiB | ≥500 ms per 10k | ≥1 s total |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Hybrid two veth pairs | 3/3 | 110.97 | 1.608 | 92.607 | 1453.68 | 1458.44 | 25.26 | 3.48 | 31.93 | 10 |
| Hybrid auto | 3/3 | 55.64 | 2.873 | 294.071 | 943.61 | 1178.68 | 25.24 | 3.15 | 20.58 | 4 |
| WSSMux | 3/3 | 56.70 | 3.122 | 192.407 | 498.96 | 662.28 | 23.20 | 2.75 | 0.00 | 0 |

The same 16-stream download with 4 KiB blocks reached 55.64 Mbps on one link and 110.97 Mbps on two. Each dual run used three carriers with two established subflows each at both snapshots. The received-byte counters increased in all 18 subflow observations, by at least 1,556,334 bytes each. The counters are indexed by kernel enumeration order, without attributing individual slots to named interfaces. The median Write p99 fell, but the count of writes lasting a second or longer rose from 4 to 10. This demonstrates use of additional virtual capacity, with a remaining long-tail risk.

### Loss and stalls

Sixteen closed-loop 4 KiB streams for seven seconds plus drain. Netem in each direction from setup applied 46.5 ms delay, 2 ms jitter, 5% loss and 60 Mbps. Both namespaces used a 10 ms route minimum RTO and tcp_recovery=3.

| Mode | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | Ready heap MiB | ≥500 ms per 10k | ≥1 s total |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Hybrid auto | 3/3 | 6.06 | 8.211 | 512.345 | 757.72 | 793.65 | 29.89 | 6.94 | 103.24 | 0 |
| WSSMux | 3/3 | 6.09 | 8.423 | 518.344 | 901.27 | 953.10 | 29.69 | 6.08 | 187.05 | 0 |
| WSSMux on MPTCP | 3/3 | 6.26 | 8.364 | 509.179 | 874.87 | 4446.71 | 29.56 | 6.03 | 108.70 | 1 |
| MPTCP TLS Mux | 3/3 | 6.39 | 7.972 | 510.425 | 825.44 | 1012.88 | 28.89 | 5.93 | 126.58 | 1 |
| Native MPTCP | 3/3 | 6.49 | 4.487 | 548.011 | 1667.27 | 5842.43 | 19.00 | 1.11 | 167.60 | 5 |

Hybrid versus WSSMux by group medians gave -0.5% speed and -1.2% p99. There were 23 half-second echoes for Hybrid and 38 for WSSMux across all three runs. Half-second pauses persist. Switching only the carrier to MPTCP also produced a 4.45 s outlier. Neither this run nor the earlier mixed-CC runs establish a consistent latency advantage.

### Paced traffic

Sixteen streams, 4 KiB echoes at 100 per stream per second for five seconds. The offered rate was about 105 Mbps. This is the matched-throughput CPU control.

| Mode | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | Ready heap MiB | ≥500 ms per 10k | ≥1 s total |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Hybrid auto | 3/3 | 105.04 | 1.594 | 0.652 | 0.96 | 1.04 | 25.36 | 3.33 | 0.00 | 0 |
| WSSMux | 3/3 | 105.04 | 1.715 | 0.642 | 0.95 | 1.92 | 24.84 | 2.65 | 0.00 | 0 |
| WSSMux on MPTCP | 3/3 | 105.05 | 1.865 | 0.704 | 1.60 | 22.71 | 24.72 | 2.55 | 0.00 | 0 |
| MPTCP TLS Mux | 3/3 | 105.04 | 1.626 | 0.591 | 2.52 | 2.66 | 23.90 | 2.37 | 0.00 | 0 |
| Native MPTCP | 3/3 | 105.04 | 1.129 | 0.443 | 0.75 | 0.82 | 20.90 | 1.12 | 0.00 | 0 |

At about 105 Mbps Hybrid used 1.594 CPU cores/Gbps versus 1.715 for WSSMux. Hybrid p99 was 0.652 ms versus 0.642 ms. The gap was much smaller than the earlier mixed-CC result, but these runs also differ in load timing and order. The change cannot be attributed solely to congestion control.

### Bulk memory and throughput

Sixteen streams, 64 KiB verified blocks, unshaped link, five seconds plus drain. Each bulk p99 measures local Write time using up to the last 4,096 observations per stream. Maxima and stalls cover every block. The additional Hybrid arm lowers only the maximum stream window to 256 KiB. This is a sensitivity test. Virtual rates do not predict WAN capacity.

Download

| Mode | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | Ready heap MiB | ≥500 ms per 10k | ≥1 s total |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Hybrid auto | 3/3 | 22815.92 | 0.251 | 4.448 | 30.13 | 200.19 | 47.55 | 6.96 | 0.00 | 0 |
| WSSMux | 3/3 | 22423.40 | 0.241 | 0.765 | 37.14 | 67.71 | 43.52 | 6.86 | 0.00 | 0 |
| WSSMux on MPTCP | 3/3 | 18589.04 | 0.286 | 4.150 | 26.20 | 89.58 | 43.58 | 5.81 | 0.00 | 0 |
| Hybrid 256 KiB | 3/3 | 19804.14 | 0.263 | 3.595 | 24.73 | 28.66 | 39.48 | 7.42 | 0.00 | 0 |
| MPTCP TLS Mux | 3/3 | 22019.99 | 0.246 | 1.033 | 27.63 | 207.58 | 38.76 | 5.51 | 0.00 | 0 |
| Native MPTCP | 3/3 | 13044.59 | 0.069 | 0.155 | 2114.16 | 3531.75 | 20.95 | 2.93 | 1.62 | 41 |

Upload

| Mode | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | Ready heap MiB | ≥500 ms per 10k | ≥1 s total |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Hybrid auto | 3/3 | 16043.96 | 0.353 | 6.421 | 51.19 | 51.75 | 43.57 | 10.58 | 0.00 | 0 |
| WSSMux | 3/3 | 16355.15 | 0.347 | 5.334 | 24.58 | 83.80 | 41.42 | 5.71 | 0.00 | 0 |
| WSSMux on MPTCP | 3/3 | 15961.90 | 0.323 | 7.459 | 50.15 | 64.56 | 43.55 | 6.03 | 0.00 | 0 |
| Hybrid 256 KiB | 3/3 | 17979.44 | 0.306 | 4.147 | 18.13 | 20.06 | 37.52 | 10.15 | 0.00 | 0 |
| MPTCP TLS Mux | 3/3 | 18713.48 | 0.275 | 2.232 | 205.89 | 208.78 | 38.73 | 5.66 | 0.00 | 0 |
| Native MPTCP | 3/3 | 11107.29 | 0.070 | 0.210 | 1247.71 | 2490.98 | 22.86 | 2.93 | 1.80 | 21 |

Hybrid RSS minus TLS Mux was +8.79 MiB for download and +4.84 MiB for upload. For download the window experiment gave +8.07 MiB of RSS (1 MiB arm minus 256 KiB arm), -13.2% speed and -19.2% write p99 when reducing the window. For upload it gave +6.05 MiB of RSS (1 MiB arm minus 256 KiB arm), +12.1% speed and -35.4% write p99 when reducing the window. A process RSS difference is not a leak measurement. See the [earlier flow-control and queue analysis](#why-download-p99-and-rss-increased). The test does not isolate all retained memory.

### SHA-256 return path

A fresh socket and stream for each size and direction. The receiver authorizes one deterministic pseudorandom write after synchronization. The sender must receive the entire 32-byte SHA-256 digest and verify it within ten seconds. Logs separate payload sent, payload received, digest written and digest received. Each direction used 46.5 ms delay, 2 ms jitter, 1% loss and 60 Mbps. Down and up are median milliseconds for verified transactions.

| Mode | Valid bursts | 64 KiB ↓ / ↑ ms | 256 KiB ↓ / ↑ ms | 1 MiB ↓ / ↑ ms |
|---|---:|---:|---:|---:|
| Hybrid auto | 18/18 | 306.4 / 291.0 | 480.7 / 485.0 | 1558.8 / 3685.1 |
| WSSMux | 18/18 | 290.9 / 287.4 | 480.9 / 479.8 | 1170.7 / 4150.3 |
| WSSMux on MPTCP | 18/18 | 290.1 / 288.3 | 481.2 / 485.2 | 1453.5 / 1057.5 |
| MPTCP TLS Mux | 18/18 | 289.5 / 291.0 | 478.4 / 483.8 | 1262.4 / 3790.6 |
| Native MPTCP | 18/18 | 289.5 / 288.4 | 484.6 / 482.0 | 2821.4 / 3308.7 |

All 90 bursts verified, including all 18 Hybrid bursts. The 1 MiB Hybrid medians were 1.559 s for download and 3.685 s for upload. No sender timed out waiting for the digest in this fixture. Both peers ran in a single guest. The hosts, kernel versions, route, packet treatment and independent endpoint scheduling of the [earlier WAN tests](#direct-single-interface-wan-follow-up) were absent. This test cannot clear those failures.

### Sample accounting

90 invocations, 90 successful. Each digest invocation contains six separate bursts. The longest invocation took 21.50 seconds including setup, below the 120-second external guard. All logs and failed attempts were retained.

All test invocations passed.

See the [controlled measurements and computation scripts](https://github.com/dr-hoseyn/BackPack/tree/4cdd66eb2c16b52af1876c9a515587e788727f8d/controlled) for run-level evidence. The twelve previous result exports remain pinned to [commit 115d6460](https://github.com/dr-hoseyn/BackPack/tree/115d6460f88ddf7217f0577521c4523a1d214839/tools/hybrid) with a [SHA-256 manifest](results.sha256). The original PR history retains the data. The current source diff omits the generated JSON files. See [reproduction instructions](README.md#matched-congestion-control-and-digest-verification).

## Carrier isolation and burst scheduling

**Decision.** Leave PR 317 open. Keep automatic selection opt-in. The selected high-delay setting of 14 carriers improved median echo speed over the previous automatic choice of 10, with no one-second echoes in the four final runs. It still trailed WSSMux at the same width, cost more CPU and did not reliably reduce shorter stalls. A trial change to light-message scheduling was removed. The production defaults and active tunnels are untouched.

### How to read the measurements

Only disposable Linux 6.18.60 guests were used, one at a time, with eight virtual CPUs, GOMAXPROCS=8, no external NIC, a single veth pair and fresh namespaces for each attempt. Successful MPTCP sockets had one established subflow. WSSMux is the original TCP-based protocol in this checkout. See the historical f7c84a5f comparison later in the repository report. All mux transports used TLS 1.3 with certificate verification. Native MPTCP used 16 plaintext connections. Client CC is read back on the mux sockets or first native socket. Server congestion control was not measured.

Each trial used 16 simultaneous streams. Encrypted arms began with two carriers and two one-second pilot windows plus drain. Only automatic arms consumed the live byte rate, stream count and subflow observations to choose a target. After closing the pilot streams the fixture established the requested width and assigned new timed streams round-robin. Native MPTCP skipped the pilot. Setup includes the pilot and is outside steady-state CPU and latency. This tests the real sizing policy and steady-state widths. It bypasses the production dial ramp, CPU gate and idle retirement loop. Live application sampling is passive.

Except for worst values, totals and counts, columns are medians of valid runs. Max is the median of run maxima and Worst the largest operation. CPU/Gbps is process CPU cores per delivered Gbps across both peers and generator. Kernel cores are system CPU charged to this process. RSS is a mid-run reading. Echo speed counts verified traffic in both directions. Bulk speed counts verified bytes once. Both include drain. The matched-rate CPU comparison is in G.

Paired tables show the median within-pair change followed by the number of improvements in parentheses. Positive speed and negative costs or delays indicate improvement. Dashes indicate a fixed rate, a zero denominator or fewer than three pairs. This calculation differs from the ratio of medians. Equal seeds do not imply identical dropped bytes. Results compare complete profiles including different congestion controls.

### J. Final severe-loss comparison

Verified 4 KiB echoes for seven seconds plus drain. Netem in each direction applied 46.5 ms delay, 2 ms jitter, 5% independent loss and 60 Mbps from setup onward. Both guest namespaces used a 10 ms route minimum RTO and tcp_recovery=3. Four fresh repetitions per arm. Three additional Native MPTCP trials followed two setup failures. All valid native trials contribute to its group medians. The paired comparisons use only matching seeds.

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | Setup s | ≥500 ms per 10k | ≥500 ms total | ≥1s total | RTO | Spurious RTO | Retransmits |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Hybrid auto | 14 | cubic | 4/4 | 6.19 | 8.719 | 512.235 | 723.09 | 950.91 | 29.71 | 9.54 | 115.03 | 29 | 0 | 22.50 | 7.00 | 232.50 |
| Hybrid prior | 10 | cubic | 4/4 | 6.04 | 8.028 | 509.704 | 666.26 | 831.57 | 28.58 | 7.15 | 104.10 | 32 | 0 | 25.00 | 12.50 | 211.00 |
| WSSMux | 14 | bbr | 4/4 | 6.38 | 8.254 | 482.239 | 729.25 | 860.47 | 29.46 | 8.96 | 82.33 | 23 | 0 | 20.50 | 7.00 | 232.50 |
| MPTCP TLS Mux | 14 | cubic | 4/4 | 6.22 | 8.820 | 518.399 | 1151.96 | 3167.98 | 26.82 | 9.99 | 142.45 | 39 | 4 | 24.00 | 7.50 | 229.50 |
| Native MPTCP | 16 | bbr | 5/7 | 4.99 | 6.200 | 513.606 | 769.05 | 4007.33 | 21.11 | 1.83 | 126.13 | 43 | 5 | 27.00 | 7.00 | 215.00 |

| Compare Auto to | Pairs | Mbps | CPU/Gbps | p99 | Max | ≥500 ms per 10k |
|---|---:|---:|---:|---:|---:|---:|
| Hybrid prior | 4 | +4.8% (3) | +15.2% (1) | +0.4% (2) | +3.2% (2) | -14.7% (3) |
| WSSMux | 4 | -0.9% (2) | +16.4% (2) | +3.3% (1) | -1.1% (2) | +40.4% (1) |
| MPTCP TLS Mux | 4 | +0.7% (2) | +8.1% (1) | -3.6% (2) | -46.0% (4) | -9.1% (2) |
| Native MPTCP | 2 | — | — | — | — | — |

Changes in group medians against previous Hybrid were speed +2.5%, CPU/Gbps +8.6%, p99 +0.5%, median maximum +8.5%. Against WSSMux they were speed -2.9%, CPU/Gbps +5.6%, p99 +6.2%, median maximum -0.8%. Auto won three of four throughput pairs against prior and two of four against WSSMux. The median half-second stall rate increased from 104.10 to 115.03 per 10,000 versus prior. The within-pair median fell by 14.7%. With this sample size neither warrants a claim that the pauses are fixed. The previous selector and WSSMux also had zero one-second stalls here.

| Rep | Pilot Mbps | Delayed sockets | Targets | Selected | Timed Mbps |
|---|---:|---:|---:|---:|---:|
| 491 | 3 / 3 | 2 / 2 | 2 / 14 | 14 | 6.04 |
| 492 | 3 / 1 | 2 / 2 | 2 / 14 | 14 | 6.34 |
| 493 | 3 / 3 | 2 / 2 | 2 / 14 | 14 | 6.75 |
| 494 | 3 / 2 | 2 / 2 | 2 / 14 | 14 | 6.03 |

### G. Final paced 4 KiB comparison

Four repetitions on an unshaped link, five seconds each. Sixteen synchronized streams issued 100 echoes/s each. Two carriers for each encrypted arm. The original responder-only scheduler was retained.

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | Setup s | Read/s | Write/s | Kernel cores | B/op | Alloc/op |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Hybrid auto | 2 | cubic | 4/4 | 105.03 | 1.638 | 0.915 | 2.69 | 26.51 | 26.86 | 2.02 | 2407 | 2284 | 0.083 | 70.66 | 0.95 |
| WSSMux | 2 | bbr | 4/4 | 105.03 | 1.650 | 0.547 | 1.05 | 10.40 | 24.70 | 2.01 | 3676 | 3371 | 0.091 | 102.26 | 1.47 |
| MPTCP TLS Mux | 2 | cubic | 4/4 | 105.04 | 1.659 | 0.688 | 4.38 | 8.77 | 23.98 | 2.01 | 2765 | 2698 | 0.093 | 48.34 | 1.04 |
| Native MPTCP | 16 | bbr | 4/4 | 105.05 | 1.242 | 1.165 | 14.91 | 34.97 | 20.19 | 0.00 | 6451 | 3253 | 0.104 | 11.84 | 0.03 |

| Compare Auto to | Pairs | Mbps | CPU/Gbps | p99 | Max | ≥500 ms per 10k |
|---|---:|---:|---:|---:|---:|---:|
| WSSMux | 4 | — | -2.3% (2) | +50.3% (1) | +68.7% (1) | — |
| MPTCP TLS Mux | 4 | — | -1.9% (3) | +50.3% (1) | +50.0% (1) | — |
| Native MPTCP | 4 | — | +28.0% (0) | -20.2% (3) | +27.2% (2) | — |

At 105.03 Mbps, CPU/Gbps was 0.7% lower than WSSMux and p99 was 67.4% higher. The prior 4 KiB p99 regression remains. Auto lost three of four pairs against WSSMux despite similar CPU cost. Repetition 464 had seven retransmissions and a 26.51 ms maximum. The other three Hybrid runs had no retransmissions. All four had zero measured GC cycles. The maximum in this series cannot be attributed to GC. No tested scheduler change demonstrated a repeatable improvement.

### E and F. Continuous bulk transfer

Three repetitions per arm in each direction, 16 streams, 64 KiB blocks, five seconds plus drain, unshaped link. The pilot runs the same one-way workload as the timed cohort. The receiver checks every block for contents and sequence. Latency is Write duration. The ring stores the last 4,096 observations per stream for p99 when a stream exceeds that count. Maxima and stall counts cover all operations. The two fixed Hybrid alternatives use the normal queue and CUBIC. All three primary encrypted profiles used three carriers. These are local virtual link rates and do not predict WAN capacity.

**E. Download**

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | Setup s | Read/s | Write/s | Kernel cores | B/op | Alloc/op |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Hybrid auto | 3 | cubic | 3/3 | 21953.54 | 0.278 | 4.496 | 19.31 | 49.10 | 45.76 | 2.05 | 35997 | 45991 | 2.061 | 120.88 | 2.26 |
| Hybrid fixed ×4 | 4 | cubic | 3/3 | 21876.32 | 0.282 | 5.158 | 83.00 | 127.80 | 47.82 | 2.05 | 34487 | 44881 | 2.048 | 139.02 | 2.27 |
| Hybrid fixed ×2 | 2 | cubic | 3/3 | 23220.23 | 0.195 | 3.061 | 12.07 | 202.42 | 41.50 | 2.04 | 50041 | 49572 | 1.468 | 72.44 | 2.13 |
| WSSMux | 3 | bbr | 3/3 | 20068.75 | 0.256 | 7.216 | 107.96 | 110.32 | 41.50 | 2.03 | 131485 | 196205 | 1.907 | 137.53 | 2.86 |
| MPTCP TLS Mux | 3 | cubic | 3/3 | 20224.86 | 0.262 | 1.203 | 207.08 | 248.91 | 40.76 | 2.02 | 147055 | 188636 | 2.176 | 124.23 | 3.03 |
| Native MPTCP | 16 | bbr | 3/3 | 9316.01 | 0.053 | 0.118 | 2292.92 | 2915.80 | 21.19 | 0.00 | 19565 | 17882 | 0.629 | 12.47 | 0.00 |

| Compare Auto to | Pairs | Mbps | CPU/Gbps | p99 | Max | ≥500 ms per 10k |
|---|---:|---:|---:|---:|---:|---:|
| Hybrid fixed ×4 | 3 | +3.5% (2) | -7.2% (2) | -15.6% (3) | -76.7% (3) | — |
| Hybrid fixed ×2 | 3 | -4.9% (1) | +37.6% (0) | +48.2% (0) | +60.0% (1) | — |
| WSSMux | 3 | +9.4% (2) | +4.9% (1) | -37.7% (2) | -82.1% (2) | — |
| MPTCP TLS Mux | 3 | +8.5% (2) | +6.2% (1) | +313.5% (0) | -90.7% (3) | — |
| Native MPTCP | 3 | +135.7% (3) | +390.6% (0) | +3342.6% (0) | -99.2% (3) | -100.0% (3) |

| Rep | Pilot Mbps | Delayed sockets | Targets | Selected | Timed Mbps |
|---|---:|---:|---:|---:|---:|
| 441 | 15301 / 15119 | 0 / 0 | 2 / 3 | 3 | 21147.58 |
| 442 | 21512 / 21942 | 0 / 0 | 2 / 3 | 3 | 21953.54 |
| 443 | 16305 / 19337 | 0 / 0 | 2 / 3 | 3 | 22637.14 |

Auto moved from 2 to 3 in all three trials. Against WSSMux it delivered 9.4% more median throughput with lower write p99 and higher CPU/Gbps. The two-carrier fixed profile had better group medians for speed, CPU and p99 than Auto. Its worst single write was longer.

**F. Upload**

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | Setup s | Read/s | Write/s | Kernel cores | B/op | Alloc/op |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Hybrid auto | 3 | cubic | 3/3 | 17598.29 | 0.310 | 5.480 | 104.64 | 186.88 | 49.68 | 2.06 | 30857 | 36847 | 1.655 | 120.22 | 2.25 |
| WSSMux | 3 | bbr | 3/3 | 15435.73 | 0.356 | 10.491 | 223.76 | 705.37 | 41.54 | 2.05 | 76532 | 150913 | 1.710 | 159.03 | 2.50 |
| MPTCP TLS Mux | 3 | cubic | 3/3 | 17538.04 | 0.282 | 1.508 | 224.40 | 243.81 | 38.70 | 2.03 | 115789 | 164608 | 2.062 | 138.91 | 2.87 |
| Native MPTCP | 16 | bbr | 3/3 | 18209.78 | 0.087 | 0.264 | 481.28 | 1246.09 | 22.73 | 0.02 | 35686 | 34954 | 1.401 | 6.51 | 0.00 |

| Compare Auto to | Pairs | Mbps | CPU/Gbps | p99 | Max | ≥500 ms per 10k |
|---|---:|---:|---:|---:|---:|---:|
| WSSMux | 3 | +14.0% (3) | -13.0% (3) | -47.8% (2) | -53.2% (2) | — |
| MPTCP TLS Mux | 3 | -2.4% (1) | +16.1% (1) | +249.6% (1) | -53.4% (2) | — |
| Native MPTCP | 3 | -3.4% (1) | +281.6% (0) | +1895.5% (0) | -85.0% (3) | — |

| Rep | Pilot Mbps | Delayed sockets | Targets | Selected | Timed Mbps |
|---|---:|---:|---:|---:|---:|
| 451 | 15896 / 19028 | 0 / 0 | 2 / 3 | 3 | 19564.35 |
| 452 | 14240 / 14419 | 0 / 0 | 2 / 3 | 3 | 17109.59 |
| 453 | 21469 / 14228 | 0 / 0 | 2 / 3 | 3 | 17598.29 |

The selector again moved from 2 to 3 in all trials. Throughput was close to TLS Mux, with higher CPU/Gbps and write p99. Single-trial speed varied widely.

**I. Confirming two versus three carriers.** Four additional trials per direction with the same automatic binary, either allowed to grow or held at two. Both ran the verified pilot. Direction and profile order varied.

Download

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | Setup s | Read/s | Write/s | Kernel cores | B/op | Alloc/op |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Hybrid auto | 3 | cubic | 4/4 | 20606.46 | 0.279 | 5.060 | 14.55 | 40.13 | 43.98 | 2.05 | 34590 | 43012 | 2.046 | 134.73 | 2.25 |
| Hybrid cap 2 | 2 | cubic | 4/4 | 21210.25 | 0.214 | 3.153 | 19.27 | 51.62 | 39.11 | 2.03 | 47421 | 45357 | 1.460 | 80.39 | 2.13 |

| Compare Auto to | Pairs | Mbps | CPU/Gbps | p99 | Max | ≥500 ms per 10k |
|---|---:|---:|---:|---:|---:|---:|
| Hybrid cap 2 | 4 | -3.3% (2) | +31.7% (1) | +96.8% (1) | +11.2% (2) | — |

Upload

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | Setup s | Read/s | Write/s | Kernel cores | B/op | Alloc/op |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Hybrid auto | 3 | cubic | 4/4 | 19976.64 | 0.289 | 5.153 | 30.98 | 206.21 | 46.59 | 2.04 | 36374 | 41947 | 1.740 | 126.84 | 2.24 |
| Hybrid cap 2 | 2 | cubic | 4/4 | 17513.87 | 0.243 | 1.291 | 13.06 | 19.11 | 38.70 | 2.03 | 48028 | 37866 | 1.220 | 85.66 | 2.13 |

| Compare Auto to | Pairs | Mbps | CPU/Gbps | p99 | Max | ≥500 ms per 10k |
|---|---:|---:|---:|---:|---:|---:|
| Hybrid cap 2 | 4 | +10.1% (3) | +20.3% (1) | +294.0% (0) | +429.0% (1) | — |

Two carriers lowered group-median CPU/Gbps and write p99 in both directions. Three delivered higher upload speed in three of four pairs and higher download speed in two of four. Consider a ceiling of two for this unshaped workload if resource cost or write p99 dominates. The bulk preference remains three. The controller does not distinguish direction.

### Why the selected limits changed

**A. Scheduling screen.** Four four-second runs per arm on e9ecc81a. The previous Auto used responder-only yielding on two carriers. Other arms disabled yielding, allowed both endpoints to yield, or increased the width to four. The four-carrier arm has too few streams per carrier for the eight-stream handoff rule.

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | Setup s | Read/s | Write/s | Kernel cores | B/op | Alloc/op |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Hybrid prior | 2 | cubic | 4/4 | 105.09 | 1.578 | 0.668 | 1.39 | 1.69 | 25.84 | 2.02 | 2434 | 2271 | 0.079 | 102.20 | 0.96 |
| Hybrid 4 | 4 | cubic | 4/4 | 105.09 | 1.835 | 0.786 | 1.43 | 2.22 | 25.39 | 2.03 | 3709 | 3092 | 0.101 | 201.24 | 1.35 |
| Hybrid no yield | 2 | cubic | 4/4 | 105.08 | 1.634 | 0.707 | 2.32 | 15.82 | 25.26 | 2.02 | 2593 | 2529 | 0.083 | 55.42 | 1.02 |
| Hybrid both | 2 | cubic | 4/4 | 105.09 | 1.542 | 0.806 | 1.19 | 2.45 | 25.32 | 2.02 | 1961 | 1716 | 0.075 | 44.58 | 0.81 |

**C. Rejected scheduler.** Five repetitions under G conditions. The experimental scheduler limited the responder to one optional handoff per millisecond for eligible medium frames. It raised median p99 and CPU/Gbps versus the previous build. Its worst 30.29 ms echo occurred in repetition 423, which also logged one retransmission. Both automatic versions recorded zero GC cycles during measurement. These counters do not identify the cause of an individual spike. The experimental code is preserved in candidate.patch only.

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | Setup s | Read/s | Write/s | Kernel cores | B/op | Alloc/op |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Hybrid auto | 2 | cubic | 5/5 | 105.04 | 1.644 | 0.655 | 1.18 | 30.29 | 25.18 | 2.02 | 2543 | 2418 | 0.087 | 57.01 | 1.00 |
| Hybrid prior | 2 | cubic | 5/5 | 105.04 | 1.608 | 0.643 | 1.11 | 3.90 | 27.23 | 2.02 | 2417 | 2286 | 0.085 | 45.28 | 0.95 |
| WSSMux | 2 | bbr | 5/5 | 105.03 | 1.732 | 0.664 | 1.42 | 2.08 | 24.55 | 2.02 | 3568 | 3375 | 0.093 | 118.24 | 1.45 |
| MPTCP TLS Mux | 2 | cubic | 5/5 | 105.05 | 1.662 | 0.609 | 1.34 | 4.36 | 24.25 | 2.01 | 2772 | 2675 | 0.093 | 53.97 | 1.05 |
| Native MPTCP | 16 | bbr | 5/5 | 105.04 | 1.150 | 0.451 | 1.10 | 53.34 | 21.06 | 0.00 | 6445 | 3257 | 0.099 | 11.52 | 0.02 |

| Compare Auto to | Pairs | Mbps | CPU/Gbps | p99 | Max | ≥500 ms per 10k |
|---|---:|---:|---:|---:|---:|---:|
| Hybrid prior | 5 | — | +3.0% (2) | +0.6% (2) | -9.1% (3) | — |
| WSSMux | 5 | — | -9.7% (4) | -3.8% (3) | -16.8% (3) | — |
| MPTCP TLS Mux | 5 | — | -0.1% (3) | +6.2% (1) | -14.6% (4) | — |
| Native MPTCP | 5 | — | +35.1% (0) | +25.7% (0) | +3.7% (2) | — |

**B. Carrier screen.** Four seven-second repetitions under J conditions on e9ecc81a. Both arms used CUBIC, direct batches and private medium buffers. The 16-carrier arm used fixed settings. The 10-carrier arm selected its width automatically. The wider arm improved median speed by about 14% but increased half-second stalls per 10,000 by about 24%.

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | Setup s | ≥500 ms per 10k | ≥500 ms total | ≥1s total | RTO | Spurious RTO | Retransmits |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Hybrid prior | 10 | cubic | 4/4 | 5.78 | 8.281 | 501.690 | 712.02 | 1015.13 | 28.59 | 8.39 | 109.69 | 27 | 1 | 21.50 | 11.00 | 215.50 |
| Hybrid 16 | 16 | cubic | 4/4 | 6.58 | 8.796 | 515.310 | 930.72 | 2029.94 | 29.63 | 10.93 | 136.47 | 41 | 2 | 19.50 | 3.50 | 231.50 |

**D. Initial four-mode comparison.** Four repetitions under J conditions. The experimental Auto requested up to 16 carriers when at least two measured sockets were all stalled or delayed. It won all four throughput pairs against WSSMux at the same width, with four one-second stalls versus two. The scheduler experiment was compiled into C and D. High-delay mode disables handoffs.

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | Setup s | ≥500 ms per 10k | ≥500 ms total | ≥1s total | RTO | Spurious RTO | Retransmits |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Hybrid auto | 16 | cubic | 4/4 | 6.59 | 9.588 | 522.378 | 1276.35 | 2657.69 | 31.59 | 11.78 | 134.68 | 38 | 4 | 20.50 | 3.00 | 240.00 |
| Hybrid prior | 10 | cubic | 4/4 | 5.76 | 9.133 | 517.978 | 720.32 | 1893.11 | 27.67 | 8.50 | 118.82 | 34 | 2 | 22.50 | 8.00 | 210.50 |
| WSSMux ×16 | 16 | bbr | 4/4 | 6.16 | 9.150 | 518.748 | 843.22 | 1052.61 | 29.57 | 10.88 | 135.36 | 37 | 2 | 17.00 | 3.00 | 238.00 |
| WSSMux | 10 | bbr | 4/4 | 6.01 | 8.583 | 505.511 | 765.28 | 832.07 | 27.45 | 8.02 | 105.51 | 28 | 0 | 26.50 | 15.00 | 218.50 |
| MPTCP TLS Mux | 10 | cubic | 4/4 | 5.93 | 7.940 | 519.719 | 807.99 | 2886.57 | 26.77 | 9.43 | 141.25 | 38 | 3 | 19.00 | 9.50 | 207.50 |
| Native MPTCP | 16 | bbr | 4/4 | 4.89 | 5.427 | 559.924 | 899.20 | 2533.62 | 20.16 | 1.20 | 220.39 | 46 | 1 | 29.50 | 5.50 | 219.00 |

| Compare Auto to | Pairs | Mbps | CPU/Gbps | p99 | Max | ≥500 ms per 10k |
|---|---:|---:|---:|---:|---:|---:|
| Hybrid prior | 4 | +12.1% (4) | +3.6% (2) | +1.1% (2) | +70.0% (1) | +21.0% (2) |
| WSSMux ×16 | 4 | +7.6% (4) | +10.9% (1) | -2.9% (3) | +69.1% (2) | +1.0% (2) |
| WSSMux | 4 | +9.3% (3) | +21.6% (1) | +3.8% (2) | +83.7% (1) | +57.7% (2) |
| MPTCP TLS Mux | 4 | +12.7% (4) | +21.1% (1) | -3.2% (3) | +73.1% (1) | -13.0% (3) |
| Native MPTCP | 4 | +35.0% (4) | +70.8% (0) | -6.4% (4) | +27.5% (2) | -47.8% (3) |

**H. Width sensitivity.** Four fresh comparisons with 10, 14 and 16 carriers. The middle arm used a ceiling of 14. The other arms used an upper bound of 16 with either the original or experimental selector. The 14-carrier arm reduced the median run maximum from 1,177 ms at 10 to 756 ms. Its maxima were smaller than at 16 in all four pairs, at higher CPU cost. This informed the selected 14-carrier preference. J tested it independently. E, F, H and I used the build after the handoff limit was removed. G and J used the selected build. The low-delay and bulk branches are identical across those two builds.

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | Setup s | ≥500 ms per 10k | ≥500 ms total | ≥1s total | RTO | Spurious RTO | Retransmits |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Hybrid auto | 16 | cubic | 4/4 | 6.81 | 7.486 | 520.935 | 1699.98 | 3285.86 | 31.67 | 11.18 | 138.37 | 40 | 3 | 21.00 | 3.50 | 228.50 |
| Hybrid cap 14 | 14 | cubic | 4/4 | 6.41 | 9.832 | 510.593 | 755.66 | 838.87 | 29.66 | 11.00 | 133.41 | 35 | 0 | 21.00 | 5.00 | 226.00 |
| Hybrid prior | 10 | cubic | 4/4 | 5.98 | 8.539 | 510.078 | 1176.68 | 1547.44 | 28.58 | 8.44 | 145.81 | 35 | 5 | 26.50 | 12.50 | 216.50 |

| Compare Auto to | Pairs | Mbps | CPU/Gbps | p99 | Max | ≥500 ms per 10k |
|---|---:|---:|---:|---:|---:|---:|
| Hybrid cap 14 | 4 | +3.5% (4) | -18.9% (4) | +2.0% (1) | +138.7% (0) | +6.3% (2) |
| Hybrid prior | 4 | +14.3% (4) | -12.3% (3) | +1.7% (1) | +72.6% (1) | -3.6% (2) |

**Stream sharing.** Initial and final MPTCP subflow counters on the dialing side are differenced per socket and divided by assigned streams. This includes protocol overhead. Within-run sockets are correlated. The ten-carrier assignment places two streams on six carriers and one on each of four. In B and D the shared sockets delivered fewer acknowledged bytes per stream. This is consistent with sharing the same ordered connection during loss recovery. Wider placement uses additional resources and cannot eliminate transport retransmission delays.

| Series and build | Streams per socket | Sockets | Mean KiB per stream | Median KiB per stream | Mean retransmits per stream |
|---|---:|---:|---:|---:|---:|
| B Hybrid prior | 1 | 16 | 194.6 | 197.8 | 7.6 |
| B Hybrid prior | 2 | 24 | 157.6 | 161.5 | 6.2 |
| B Hybrid 16 | 1 | 64 | 185.6 | 183.7 | 7.4 |
| D Hybrid prior | 1 | 16 | 184.6 | 189.8 | 8.8 |
| D Hybrid prior | 2 | 24 | 157.4 | 154.4 | 6.5 |
| D Hybrid auto | 1 | 64 | 185.7 | 189.8 | 8.0 |
| H Hybrid cap 14 | 1 | 48 | 191.2 | 193.2 | 8.4 |
| H Hybrid cap 14 | 2 | 8 | 153.3 | 158.5 | 6.8 |
| J Hybrid auto | 1 | 48 | 187.6 | 185.7 | 7.1 |
| J Hybrid auto | 2 | 8 | 157.0 | 157.1 | 6.2 |

### Verification and failures

Three live tests kept 16 verified streams on two carriers while adding and removing 95 ms one-way delay. The target changed from 2 to 14 and back to 2. All four sender flags switched and recovered, with median observation times of 3.002 s and 3.001 s. No stream was migrated. The test did not time opening twelve additional carriers. Linux go vet passed for smux, network and client transport. Selected Linux race tests reported 449 top-level passes including repetitions and 10 skips with no detected race. The guest-dependent tests were run separately where specified. Full carrier failure and rejoin were outside this round.

170 completed benchmark attempts with 168 successes. The longest test took 24.54 seconds including setup. Each benchmark had a 120-second process guard. One additional WSSMux attempt in J was interrupted by a lab session stop during repetition 493 before MEASURE or test exit. Its original console is preserved in lab11j-interrupted.log. The same seed was resumed from that arm. Only completed attempts enter the tables.

- lab11j mptcp, run 492, exit 1. hybrid_sample_linux_test.go:796: setup worker 8: SOL_MPTCP option 1: operation not supported
- lab11j mptcp, run 494, exit 1. hybrid_sample_linux_test.go:796: setup worker 6: read tcp 10.221.0.1:45022->10.221.0.2:6375: read: connection reset by peer

Native run 492 recorded 16 MP_CAPABLE sends and 15 replies with a blackhole counter increment. Run 494 recorded one client data fallback and one server fallback ACK. Neither had an MPFallbackTokenInit increment. These are setup failures, without evidence of token allocation failure. No fallback was enabled to mask them.

[Measurements and pilot decisions](https://github.com/dr-hoseyn/BackPack/blob/115d6460f88ddf7217f0577521c4523a1d214839/tools/hybrid/hybrid11-summary.json) · [Automatic settings](README.md#automatic-hybrid). The accompanying local lab-evidence.zip contains console logs, scripts, hashes and extracted trials. The bundle excludes guest images and compiled binaries.

## Automatic Hybrid pool and sender

**Decision.** Leave PR 317 open. The new controller is optional. It selects settings without a workload label and saves CPU against WSSMux in the main comparisons. The severe-loss speed target is still unproven. Light-message p99 and negotiation failures need attention. No live hosts, tunnels or host networking settings were touched in this round.

### Eight-vCPU results

Measurements used local Linux 6.18.60 with eight virtual CPUs, GOMAXPROCS=8, no external NIC, two fresh namespaces per attempt and a single veth pair. All successful MPTCP sockets had one established subflow. WSSMux uses the original TCP-based protocol in this checkout. The historical f7c84a5f comparison appears later in the full report. The three muxes used TLS 1.3 and certificate verification. Native MPTCP used 16 plaintext connections. Client CC is read back on the mux sockets or first native socket. Server CC was not instrumented. The different congestion controls make this a comparison of complete profiles.

Each trial used 16 streams and verified 4 KiB echo payloads. Throughput counts both directions, including final drain time. CPU/Gbps is process CPU cores per delivered Gbps including both peers and generator. Read and write calls come from process I/O counters. Kernel cores refer to system CPU charged to this process. Max is the median of run maxima, Worst the largest observed. Except for totals, worst values and counts, columns are medians of valid runs. Setup includes the pilot and is outside steady-state CPU and latency. RSS covers the shared process. In paired tables, parentheses give the number of improvements. The change is the median of within-pair changes. It can differ from a ratio of group medians. A dash indicates a fixed rate, a zero denominator or fewer than three pairs.

**A. Severe loss, four repetitions per arm.** Netem applied 46.5 ms delay, 2 ms jitter, 5% independent loss and 60 Mbps per direction from setup. All arms used a 10 ms minimum route RTO and tcp_recovery=3 inside the guest. The timed interval was seven seconds plus drain. All muxes used ten carriers. Hybrid fixed used direct batches and private medium buffers on both peers without yielding.

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | Setup s | ≥500 ms per 10k | ≥500 ms total | ≥1s total | RTO | Spurious RTO | Retransmits | OFO |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Hybrid auto | 10 | cubic | 4/4 | 6.05 | 6.723 | 505.278 | 675.71 | 1073.75 | 27.5 | 8.52 | 118.05 | 32 | 1 | 22.0 | 10.5 | 215.5 | 0.0 |
| Hybrid fixed | 10 | cubic | 4/4 | 6.08 | 7.702 | 503.987 | 732.76 | 1009.63 | 29.4 | 9.38 | 118.44 | 32 | 1 | 30.5 | 15.0 | 213.5 | 0.0 |
| WSSMux | 10 | bbr | 4/4 | 6.26 | 7.222 | 507.057 | 725.60 | 797.41 | 25.5 | 8.58 | 101.30 | 27 | 0 | 29.5 | 13.0 | 235.0 | 0.0 |
| MPTCP TLS Mux | 10 | cubic | 4/4 | 5.96 | 6.337 | 519.564 | 828.34 | 1064.64 | 26.6 | 8.82 | 133.79 | 38 | 1 | 19.0 | 9.5 | 214.5 | 0.0 |
| Native MPTCP | 16 | bbr | 4/4 | 4.89 | 6.084 | 600.613 | 1371.90 | 9168.44 | 20.9 | 1.99 | 157.40 | 36 | 6 | 26.5 | 7.0 | 204.0 | 0.0 |

Auto was 3.3% slower than WSSMux by group medians. It used 6.9% less CPU/Gbps and had 0.4% lower p99, but 16.5% more half-second stalls per 10,000 echoes. The worst Auto echo exceeded one second. CPU at different delivered rates is a normalized cost, not a matched-throughput experiment.

| Compare Hybrid to | Pairs | Mbps | CPU/Gbps | p99 | Max | ≥500 ms per 10k |
|---|---:|---:|---:|---:|---:|---:|
| Hybrid fixed | 4 | +0.9% (3) | -9.2% (3) | +1.7% (2) | +9.5% (1) | -0.6% (2) |
| WSSMux | 4 | -0.9% (1) | -9.2% (4) | -1.6% (3) | -2.9% (3) | +13.1% (2) |
| MPTCP TLS Mux | 4 | +4.0% (3) | +2.4% (2) | -4.3% (3) | -12.0% (3) | -21.1% (3) |
| Native MPTCP | 4 | +23.5% (4) | +11.0% (0) | -15.7% (3) | -34.7% (4) | -24.5% (2) |

**B. Paced messages, five repetitions per arm.** On an unshaped link, each stream scheduled one echo per 10 ms for five seconds. The muxes used two carriers. Hybrid fixed used the regular queue with responder-only yielding and normal storage. This is a separate manual setting appropriate for the paced workload.

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | Setup s | Read/s | Write/s | Kernel cores | B/op | Alloc/op |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Hybrid auto | 2 | cubic | 5/5 | 105.04 | 1.639 | 1.162 | 10.36 | 30.43 | 24.9 | 2.02 | 2551 | 2337 | 0.092 | 45.8 | 0.99 |
| Hybrid fixed | 2 | cubic | 5/5 | 105.04 | 1.563 | 0.926 | 8.23 | 27.52 | 26.3 | 2.02 | 2545 | 2320 | 0.087 | 52.5 | 0.97 |
| WSSMux | 2 | bbr | 5/5 | 105.04 | 1.904 | 1.025 | 2.56 | 30.01 | 24.3 | 2.02 | 3574 | 3370 | 0.099 | 128.5 | 1.46 |
| MPTCP TLS Mux | 2 | cubic | 5/5 | 105.05 | 1.581 | 1.036 | 3.40 | 40.02 | 24.2 | 2.01 | 2787 | 2705 | 0.093 | 55.6 | 1.04 |
| Native MPTCP | 16 | bbr | 5/5 | 105.04 | 1.217 | 0.597 | 8.34 | 9.93 | 20.9 | 0.00 | 6446 | 3253 | 0.105 | 11.0 | 0.02 |

At about 105 Mbps, Auto used 13.9% less CPU/Gbps than WSSMux and had 13.3% higher p99. Compared with the manual Hybrid profile, Auto had higher group medians for both CPU and p99. The manual and automatic senders converged on the same settings. These short trials do not isolate the cost of polling from timing variance.

| Compare Hybrid to | Pairs | Mbps | CPU/Gbps | p99 | Max | ≥500 ms per 10k |
|---|---:|---:|---:|---:|---:|---:|
| Hybrid fixed | 5 | — | +5.4% (2) | -4.8% (4) | +25.8% (2) | — |
| WSSMux | 5 | — | -4.9% (4) | +7.9% (2) | +1.4% (2) | — |
| MPTCP TLS Mux | 5 | — | -3.9% (3) | -7.1% (3) | +43.9% (2) | — |
| Native MPTCP | 5 | — | +25.1% (0) | +34.5% (1) | +11.2% (2) | — |

**C. Independent check.** Six fresh loss seeds, three runs per order, same settings as A. Same-seed comparisons do not guarantee the same dropped bytes because packetization differs.

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | Setup s | ≥500 ms per 10k | ≥500 ms total | ≥1s total | RTO | Spurious RTO | Retransmits | OFO |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Hybrid auto | 10 | cubic | 5/6 | 5.75 | 8.943 | 522.297 | 956.36 | 1194.77 | 28.9 | 7.21 | 140.41 | 49 | 5 | 26.0 | 12.0 | 227.0 | 0.0 |
| WSSMux | 10 | bbr | 6/6 | 5.98 | 10.864 | 512.311 | 781.07 | 3629.89 | 27.3 | 7.73 | 139.87 | 65 | 2 | 20.0 | 10.0 | 219.0 | 0.0 |

| Compare Hybrid to | Pairs | Mbps | CPU/Gbps | p99 | Max | ≥500 ms per 10k |
|---|---:|---:|---:|---:|---:|---:|
| WSSMux | 5 | -4.1% (1) | -14.9% (4) | +5.9% (1) | +24.7% (2) | +0.6% (2) |

**A and C pooled.** All successful Auto (9/10) and WSSMux (10/10) loss trials are included in the group medians. Paired columns use the 9 seeds with both arms successful. Higher throughput and lower costs or delays count as improvements.

| Metric | Auto, all valid | WSSMux, all valid | Ratio change | Paired median change | Auto wins |
|---|---:|---:|---:|---:|---:|
| Mbps | 5.893 | 6.053 | -2.6% | -1.0% | 2/9 |
| cpu_per_Gbps | 7.297 | 9.291 | -21.5% | -13.0% | 8/9 |
| p99_ms | 521.271 | 512.311 | +1.7% | +2.0% | 4/9 |
| max_ms | 741.050 | 769.048 | -3.6% | -1.3% | 5/9 |
| per10k_ge_500ms | 140.406 | 111.900 | +25.5% | +0.6% | 4/9 |
| rss_MiB | 27.512 | 27.260 | +0.9% | +6.4% | 0/9 |
| setup_s | 8.078 | 7.980 | +1.2% | -0.4% | 5/9 |

The speed gap persisted in C. Auto won two of nine throughput pairs. CPU/Gbps improved in eight of nine, although the group medians shifted substantially between A and C. Pooling masks that variance. Auto used more resident memory in every matched pair. The half-second stall result was sensitive to aggregation. The paired median difference was +0.6% while the ratio of group medians was +25.5%. There is no reliable improvement in pauses or throughput. Earlier 8, 10, 12 and 16-carrier experiments also gave inconsistent speed and tail rankings, so the ten-carrier preference is experimental.

In repetition 372, both pilot carriers worked and the third connection ended in EOF during WebSocket setup. The raw counters showed three MP_CAPABLE attempts, two server MP_CAPABLE acknowledgments, one server MPCapableFallbackACK and one client MPCapableDataFallback. Neither namespace recorded MPFallbackTokenInit. This is consistent with a negotiation fallback, without establishing which packet triggered it. No retry or insecure fallback was introduced to mask the failed attempt.

### How selection was verified

Each encrypted arm began with 16 extra warmup streams over two actual carriers for two one-second windows plus drain. Only Auto passed live socket metrics, stream counts and byte rates to the pool policy with floor 2 and ceiling 16. The median Auto pilot took 2.82 s in A and 2.00 s in B. It selected 10 on the severe link and 2 on the paced link in all successful trials. All 20 sender flags were in delayed mode at the end of successful loss tests. All four were clear for paced traffic. The harness closed the warmup streams and opened the remaining carriers directly before assigning timed streams round-robin. Native MPTCP skipped the pilot.

This measures selection and the resulting steady state. It bypasses the production dial ramp, CPU gate and idle retirement loop. The running service uses passive observations without generating a pilot. Existing streams stay on their original carrier. The controller checks at most 16 active sockets per sizing tick and falls back to existing growth logic above 64 active streams or without usable observations. Per-sender checks run at setup and at most once per second while writing. The three-carrier bulk preference and high-fan-out fallback were unit tested only in this round. See [settings and thresholds](README.md#automatic-hybrid).

**Live RTT change.** Three independent tests held the same 16 verified streams on two MPTCP carriers. Adding 95 ms to one direction changed the target from 2 to 10 and switched all four sender flags to delayed mode. Removing the delay restored target 2 and cleared all four flags. Median observation times were 3.002 s for entry and 3.001 s for recovery, measured at one-second intervals. All three tests passed without reconnecting the streams. They verified the new target and live sender behavior, without opening eight extra carriers. Actual steady-state widths were exercised separately in A, B and C.

### Validation and preserved attempts

57 benchmark attempts, 56 successful. The longest test took 17.84 s including setup, below the 120 s process guard. Timeout and setup failures remain in the denominator. No failed trial was replaced.

- lab10c hybrid long, repetition 372, exit 1. hybrid_sample_linux_test.go:62: EOF

The Linux race builds ran smux short tests plus selected network and client transport tests, including repeated ownership, adaptive delivery, short write, timeout, yield and shutdown cases. There were 449 top-level passes counting repetitions, ten skips, no detected races and no failures. The live delay transition ran separately without the race detector. Carrier failure, path rejoin, health cost and long transfers were among the skipped tests. The 50,000-entry unit test verifies a cap on inspections, without opening 50,000 connections. Linux go vet passed for all three packages. The three timed series used the same binary hash. The transition run used a separate build with additional test code.

[Run-level metrics and decisions](https://github.com/dr-hoseyn/BackPack/blob/115d6460f88ddf7217f0577521c4523a1d214839/tools/hybrid/hybrid10-summary.json) include failure details. The local lab-evidence.zip contains complete logs, scripts, SHA-256 hashes, extracted samples, validation results and a reproducible summary. The bundle excludes the guest image and compiled binaries.

## Medium writes and lossy link throughput

**Decision.** At ten carriers the optional sender increased median throughput by 3.9% over the previous direct path. It still trailed WSSMux at the same carrier count by 0.8%. Hybrid used less CPU and had fewer long stalls in that comparison. For paced messages, the existing scheduler had the best Hybrid medians in the final series. Keep the new threshold opt-in and retain the original defaults. PR 317 remains open. This work only used local source and disposable guests. No live tunnel or host networking setting changed.

### Four-mode confirmation on eight virtual CPUs

The test used verified 4 KiB echoes on 16 concurrent streams. WSSMux is the WSSMux-over-TCP engine from the same checkout, with the same WebSocket read buffer and TLS requirements as Hybrid. It provides the direct protocol baseline. The separate comparison against historical release f7c84a5f remains in the full report. Native MPTCP used 16 plaintext connections. All three muxes used TLS 1.3 and certificate verification. Every successful MPTCP socket had a single established subflow.

**E. Severe loss.** Five fresh repetitions. Each encrypted mode used 12 carriers. A separate WSSMux ×8 arm preserves the earlier reference width. The two Hybrid arms used direct batching without yielding, CUBIC on the dialing side, and identical flow control. Previous direct retained the old 8 KiB threshold for writing from privately owned payload storage. Hybrid used 4 KiB on both ends. WSSMux retained its observed BBR client setting. This comparison therefore measures entire transport profiles. The Hybrid-to-Hybrid comparison isolates the code change.

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | ≥500 ms per 10k | ≥500 ms total | ≥1s total | RTO | Spurious RTO | Retransmits | OFO |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Previous direct | 12 | cubic | 5/5 | 6.08 | 8.269 | 493.863 | 685.53 | 1054.61 | 29.5 | 68.03 | 37 | 1 | 19.0 | 7.0 | 225.0 | 0.0 |
| Hybrid | 12 | cubic | 5/5 | 6.15 | 7.928 | 525.437 | 841.72 | 4773.35 | 29.4 | 179.64 | 52 | 4 | 24.0 | 8.0 | 212.0 | 0.0 |
| WSSMux | 12 | bbr | 5/5 | 6.29 | 8.587 | 502.373 | 713.02 | 917.70 | 27.2 | 100.72 | 34 | 0 | 18.0 | 7.0 | 231.0 | 0.0 |
| MPTCP TLS Mux | 12 | cubic | 5/5 | 6.21 | 8.015 | 501.192 | 800.75 | 1155.09 | 26.5 | 126.23 | 45 | 1 | 24.0 | 7.0 | 225.0 | 0.0 |
| Native MPTCP | 16 | bbr | 5/5 | 5.06 | 5.752 | 495.761 | 761.48 | 1166.98 | 20.6 | 72.46 | 37 | 2 | 28.0 | 11.0 | 220.0 | 0.0 |
| WSSMux ×8 | 8 | bbr | 5/5 | 6.04 | 8.108 | 505.357 | 766.99 | 812.47 | 26.8 | 103.40 | 31 | 0 | 26.0 | 15.0 | 226.0 | 0.0 |

Against WSSMux at the same width, the new sender lost four of five throughput pairs. Its group median throughput was 2.2% lower and CPU/Gbps was 7.7% lower. Both p99 and the half-second stall rate were worse in every pair. Against the eight-carrier WSSMux reference it delivered 1.9% more throughput at the cost of four extra sockets and 73.7% more half-second stalls per 10,000 echoes. The 1.2% gain in median throughput over Previous direct did not hold in most individual pairs. The 12-carrier setting is unsuitable as a general speed fix.

The worst Hybrid echo was 4.77 s in repetition 324. This trial had three echoes above one second, zero measured GC pause and 15.49 CPU/Gbps. The seventh and eighth carriers advanced by 76.7 and 48.8 KiB in acknowledged client bytes. All ten others advanced by at least 150 KiB. These outliers are consistent with individual subflow delays. The counters do not identify which carrier carried each delayed echo or establish the exact cause.

**F. Paced 4 KiB traffic.** Six fresh repetitions on an unshaped link. Each encrypted mode used two carriers. Every successful trial delivered 8,000 round trips over five seconds, about 105 Mbps. Scheduler and Previous direct are the two preceding Hybrid configurations with the new option disabled. All Hybrid profiles in F allowed only the responder to yield. Hybrid used the lower threshold with scheduler batching to isolate the change against Scheduler. Owned direct paired the same change with the previous direct path. Compare it to Previous direct.

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | Read/s | Write/s | Kernel cores | B/op | Alloc/op |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Scheduler | 2 | cubic | 6/6 | 105.05 | 1.420 | 1.068 | 7.26 | 34.74 | 24.0 | 2583 | 2346 | 0.081 | 164.3 | 1.05 |
| Previous direct | 2 | cubic | 6/6 | 105.04 | 1.892 | 3.159 | 16.30 | 140.34 | 25.0 | 2403 | 2288 | 0.099 | 173.1 | 1.01 |
| Hybrid | 2 | cubic | 6/6 | 105.04 | 1.795 | 2.265 | 9.11 | 32.26 | 27.0 | 2451 | 2314 | 0.089 | 164.7 | 1.02 |
| WSSMux | 2 | bbr | 6/6 | 105.04 | 1.662 | 1.026 | 9.96 | 69.45 | 24.7 | 3592 | 3366 | 0.087 | 133.5 | 1.51 |
| MPTCP TLS Mux | 2 | cubic | 6/6 | 105.04 | 1.529 | 0.639 | 2.78 | 24.86 | 23.9 | 2789 | 2706 | 0.085 | 98.2 | 1.10 |
| Native MPTCP | 16 | bbr | 6/6 | 105.05 | 1.079 | 0.742 | 12.66 | 45.16 | 20.6 | 6448 | 3254 | 0.089 | 10.9 | 0.02 |
| Owned direct | 2 | cubic | 6/6 | 105.04 | 1.942 | 2.871 | 17.69 | 65.50 | 27.0 | 2388 | 2253 | 0.097 | 170.0 | 1.01 |

For paced 4 KiB traffic, prefer Scheduler with two carriers, BP_HYBRID_YIELD=responder, BP_HYBRID_DIRECT=0 and BP_HYBRID_OWN_MEDIUM=0. At approximately 105 Mbps, CPU/Gbps was 1.420 and p99 was 1.068 ms. Against Previous direct, this reduced the respective group medians by 25.0% and 66.2%. The individual paired counts were only 4/6 for CPU and 3/6 for p99. Previous direct's p99 varied from 0.594 to 9.420 ms. The two shorter screens B and D had favored Previous direct, so the current ranking is not a robust general rule.

At equal offered rate, Scheduler used 14.6% less CPU/Gbps than WSSMux but had 4.1% higher p99. TLS Mux had the best encrypted p99. The new buffer option on its own raised CPU and p99 in five of six pairs relative to Scheduler. With direct batching it raised CPU in five of six comparisons against Previous direct despite slightly fewer I/O calls. The lower threshold is not recommended for this traffic. The improved group medians above came from selection among existing settings. They cannot be attributed to the new code.

**Paired checks.** Each entry is the median of within-pair changes, followed by the number of pairs where Hybrid improved. Only paired successes enter this calculation. A positive change helps throughput. Negative changes help costs or delays. Dashes mark a fixed offered load, zero denominator or fewer than three pairs. This calculation differs from the ratio of the two group medians above.

E, loss

| Compare Hybrid to | Pairs | Mbps | CPU/Gbps | p99 | Max | ≥500 ms per 10k |
|---|---:|---:|---:|---:|---:|---:|
| Previous direct | 5 | -0.2% (2) | +22.3% (2) | +11.0% (2) | +22.8% (1) | +22.2% (0) |
| WSSMux | 5 | -2.2% (1) | -13.9% (3) | +8.3% (0) | +11.7% (2) | +65.5% (0) |
| MPTCP TLS Mux | 5 | -1.3% (2) | +21.5% (2) | -0.2% (3) | +7.3% (2) | +16.1% (2) |
| Native MPTCP | 5 | +24.1% (5) | +74.9% (0) | -7.9% (3) | -11.8% (3) | +0.8% (2) |
| WSSMux ×8 | 5 | +1.4% (3) | -10.8% (4) | +11.7% (1) | +9.7% (2) | +112.7% (1) |

F, paced

| Compare Hybrid to | Pairs | Mbps | CPU/Gbps | p99 | Max | ≥500 ms per 10k |
|---|---:|---:|---:|---:|---:|---:|
| Scheduler | 6 | — | +17.3% (1) | +109.9% (1) | +3.5% (3) | — |
| Previous direct | 6 | — | -4.1% (3) | +8.5% (3) | +31.9% (3) | — |
| WSSMux | 6 | — | +8.0% (2) | +79.1% (3) | -3.2% (3) | — |
| MPTCP TLS Mux | 6 | — | +7.7% (0) | +148.6% (0) | +143.3% (2) | — |
| Native MPTCP | 6 | — | +56.5% (1) | +122.7% (2) | +102.3% (3) | — |
| Owned direct | 6 | — | -11.5% (4) | -24.8% (4) | -32.6% (5) | — |

**G. Independent follow-up at ten carriers.** The 12-carrier setting did not reproduce the speed advantage suggested by A and C. This follow-up compares the three matched profiles from C on six fresh seed pairs. Each arm appears in each position twice. The link settings, seven-second window and sender policies are identical to E. G is a separate sensitivity test. It does not replace E.

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | ≥500 ms per 10k | ≥500 ms total | ≥1s total | RTO | Spurious RTO | Retransmits | OFO |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Previous direct | 10 | cubic | 6/6 | 5.88 | 7.849 | 521.428 | 916.00 | 4196.33 | 27.4 | 122.08 | 58 | 5 | 24.0 | 8.0 | 223.5 | 0.0 |
| Hybrid | 10 | cubic | 6/6 | 6.11 | 7.300 | 500.359 | 773.42 | 971.93 | 27.5 | 102.36 | 43 | 0 | 20.0 | 10.0 | 210.5 | 0.0 |
| WSSMux | 10 | bbr | 6/6 | 6.16 | 7.747 | 532.789 | 772.09 | 1031.50 | 27.3 | 147.92 | 69 | 1 | 23.5 | 7.5 | 215.5 | 0.0 |

| Compare Hybrid to | Pairs | Mbps | CPU/Gbps | p99 | Max | ≥500 ms per 10k |
|---|---:|---:|---:|---:|---:|---:|
| Previous direct | 6 | +1.5% (5) | -13.7% (4) | -6.4% (5) | -29.4% (5) | -22.8% (5) |
| WSSMux | 6 | -0.6% (2) | -7.2% (5) | -7.5% (5) | +0.9% (3) | -32.5% (5) |

At ten carriers, Hybrid improved throughput in five of six pairs against Previous direct. The group medians changed by +3.9% for speed, −7.0% for CPU/Gbps and −4.0% for p99. The previous direct arm recorded five echoes lasting at least a second, including one at 4.20 seconds. The candidate recorded none. Its worst was 972 ms. This result is limited to the six short trials.

Against matched WSSMux, Hybrid had 0.8% lower median throughput, 5.8% lower CPU/Gbps, 6.1% lower p99 and 30.8% fewer half-second stalls per 10,000 echoes. The candidate won only two of six throughput pairs. The small speed advantage in C did not replicate. For further loss testing, prefer the ten-carrier direct path with BP_HYBRID_OWN_MEDIUM=1 and yielding disabled. Avoid interpreting G as a paired comparison against the 12-carrier series, which used different seeds. No automatic workload switching was added.

### What changed

At c2757a1c, 4 KiB writes were copied once to isolate the caller from timeout or close, and again into WebSocket staging even when sent individually. The experimental BP_HYBRID_OWN_MEDIUM policy extends existing owned-frame support to eligible 4,096 through 8,191 byte payloads on framed smux v2 carriers. It reserves 32 bytes before the private payload for the headers. The WebSocket client can mask that copy in place. Multi-request batches still use their shared vector path. No new timer, goroutine, admission slot, retransmission, TLS change or packet format was introduced.

This costs buffer capacity. A 4,096 byte payload with the prefix crosses the allocator boundary into the 8 KiB pool. Bytes allocated per operation and RSS are therefore reported separately. No timed hot-path hit counter was added. These measurements compare effective configurations, without estimating the proportion of solo writes. The guest logged the actual sender policies on every Hybrid carrier after setup.

### Selection experiments

**A. Carrier count and frame size.** Three six-second trials each using the previous binary. All Hybrid arms enabled direct batching. The 2 KiB frame limit tried to shorten individual sends. It raised median process write calls from 214 to 417 per second and dropped speed from 5.95 to 5.22 Mbps against eight carriers. Twelve carriers reached 6.21 Mbps with a worse p99. This motivated a matched comparison at the wider setting.

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | ≥500 ms per 10k | ≥500 ms total | ≥1s total | RTO | Spurious RTO | Retransmits | OFO |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| WSSMux | 8 | bbr | 3/3 | 6.03 | 7.704 | 514.743 | 765.72 | 795.20 | 25.3 | 139.62 | 23 | 0 | 24.0 | 11.0 | 192.0 | 0.0 |
| Direct ×8 | 8 | cubic | 3/3 | 5.95 | 8.248 | 477.745 | 602.33 | 819.67 | 27.4 | 87.87 | 14 | 0 | 18.0 | 10.0 | 183.0 | 0.0 |
| 2 KiB frames | 8 | cubic | 3/3 | 5.22 | 9.324 | 516.180 | 711.37 | 792.60 | 27.2 | 156.86 | 27 | 0 | 20.0 | 10.0 | 213.0 | 0.0 |
| Direct ×10 | 10 | cubic | 3/3 | 5.94 | 7.253 | 545.563 | 734.16 | 1399.96 | 27.5 | 153.06 | 27 | 2 | 19.0 | 4.0 | 186.0 | 0.0 |
| Direct ×12 | 12 | cubic | 3/3 | 6.21 | 7.779 | 606.515 | 864.50 | 907.17 | 29.5 | 187.71 | 30 | 0 | 18.0 | 6.0 | 194.0 | 0.0 |

**B. Buffer ownership and batching.** Four four-second trials each. Owned used the lower threshold with scheduler batching. Owned direct combined the lower threshold with direct batching. Wide temporarily allowed a 32 KiB ready batch starting at 4 KiB. Owned wide combined both changes. Wide increased p99 and was removed before confirmation. In this noisy series Previous direct had the lowest p99. Owned reduced CPU and p99 against Scheduler in all four pairs, warranting another comparison.

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | Read/s | Write/s | Kernel cores | B/op | Alloc/op |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Scheduler | 2 | cubic | 4/4 | 105.06 | 2.010 | 1.982 | 18.51 | 54.09 | 25.0 | 2291 | 2237 | 0.109 | 191.6 | 1.02 |
| Previous direct | 2 | cubic | 4/4 | 105.09 | 1.664 | 0.911 | 1.83 | 10.74 | 25.0 | 2431 | 2280 | 0.089 | 212.6 | 1.04 |
| Owned | 2 | cubic | 4/4 | 105.08 | 1.654 | 1.379 | 21.70 | 54.03 | 25.0 | 2474 | 2313 | 0.080 | 211.4 | 1.07 |
| Wide | 2 | cubic | 4/4 | 105.09 | 1.850 | 2.159 | 13.92 | 23.40 | 25.0 | 2254 | 2219 | 0.092 | 243.2 | 0.96 |
| Owned direct | 2 | cubic | 4/4 | 105.07 | 1.691 | 1.242 | 8.77 | 128.16 | 26.9 | 2437 | 2264 | 0.085 | 210.9 | 1.04 |
| Owned wide | 2 | cubic | 4/4 | 105.05 | 2.104 | 9.127 | 17.65 | 52.43 | 26.0 | 1930 | 2274 | 0.105 | 247.9 | 0.88 |

**C. Loss at ten carriers.** Three initial repetitions followed by two extra complete repetitions in X because setup failed in several arms. Every trial is included. Each trial had a six-second data window. The 12-carrier and BBR options vary only width or the client algorithm from Owned direct. Owned direct won three of four successful throughput pairs against WSSMux at ten carriers, with medians of 6.50 vs 6.43 Mbps. Hybrid setup failed once in five attempts. Its worst echo was longer than WSSMux. This is exploratory evidence, with different seeds from E.

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | ≥500 ms per 10k | ≥500 ms total | ≥1s total | RTO | Spurious RTO | Retransmits | OFO |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Previous direct | 10 | cubic | 4/5 | 5.76 | 7.471 | 579.082 | 724.09 | 2595.21 | 27.4 | 161.89 | 34 | 2 | 23.5 | 10.0 | 181.5 | 0.0 |
| WSSMux | 10 | bbr | 5/5 | 6.43 | 9.168 | 512.254 | 709.26 | 1004.93 | 27.2 | 130.08 | 35 | 1 | 20.0 | 11.0 | 196.0 | 0.0 |
| Owned direct | 10 | cubic | 4/5 | 6.50 | 7.508 | 472.730 | 749.58 | 1977.54 | 27.4 | 82.89 | 22 | 2 | 17.5 | 8.5 | 166.5 | 0.0 |
| Owned direct BBR | 10 | bbr | 3/5 | 5.20 | 8.776 | 503.269 | 673.93 | 1486.72 | 27.5 | 113.21 | 17 | 2 | 15.0 | 7.0 | 153.0 | 0.0 |
| Owned direct ×12 | 12 | cubic | 3/5 | 6.53 | 7.353 | 524.017 | 633.53 | 845.07 | 27.5 | 137.46 | 25 | 0 | 19.0 | 10.0 | 177.0 | 0.0 |

**D. Direction of the copy saving.** The same pace and carrier count as B. Responder owned and Responder direct lowered the threshold only at the masking client, without and with direct batching. Responder ×1 used direct batching and one carrier without yielding. The remaining arms used responder-only yielding.

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | Read/s | Write/s | Kernel cores | B/op | Alloc/op |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Scheduler | 2 | cubic | 4/4 | 105.08 | 1.654 | 0.688 | 1.35 | 2.03 | 24.9 | 2490 | 2300 | 0.087 | 212.5 | 1.06 |
| Previous direct | 2 | cubic | 4/4 | 105.09 | 1.550 | 0.650 | 0.89 | 3.02 | 26.0 | 2486 | 2294 | 0.082 | 200.5 | 1.04 |
| Owned | 2 | cubic | 4/4 | 105.09 | 1.746 | 0.672 | 1.63 | 8.39 | 24.1 | 2573 | 2332 | 0.095 | 226.3 | 1.09 |
| Owned direct | 2 | cubic | 4/4 | 105.08 | 1.688 | 0.708 | 1.28 | 5.56 | 25.0 | 2511 | 2322 | 0.087 | 212.6 | 1.06 |
| Responder owned | 2 | cubic | 4/4 | 105.08 | 1.711 | 0.790 | 1.72 | 2.69 | 25.0 | 2431 | 2277 | 0.088 | 214.1 | 1.04 |
| Responder direct | 2 | cubic | 4/4 | 105.10 | 1.649 | 0.719 | 1.38 | 2.45 | 26.1 | 2475 | 2305 | 0.087 | 184.9 | 1.05 |
| Responder ×1 | 1 | cubic | 4/4 | 105.08 | 1.347 | 0.829 | 1.80 | 19.94 | 24.8 | 1601 | 1613 | 0.066 | 200.9 | 0.86 |

Previous direct retained the lowest two-carrier CPU/Gbps and p99. Moving to a single carrier reduced CPU/Gbps in all four paired comparisons against Previous direct, but increased p99 in all four. Keep two for the confirmation. The direction-specific variant did not beat the existing direct profile.

### Reliability and method

All 182 attempts were preserved. 176 succeeded. The longest TestHybridSample including setup was 23.42 seconds. The Go test timeout was 110 seconds and the process limit 120 seconds per attempt. Each median requires at least three successful measurements. Failed trials have no invented throughput value. They are counted in denominators and recorded below.

- lab9c bbr long, repetition 302, exit 1. hybrid_sample_linux_test.go:60: EOF
- lab9c dozen long, repetition 302, exit 1. hybrid_sample_linux_test.go:60: EOF
- lab9c fast long, repetition 302, exit 1. hybrid_sample_linux_test.go:60: EOF
- lab9c old long, repetition 302, exit 1. hybrid_sample_linux_test.go:60: EOF
- lab9c dozen long, repetition 303, exit 1. hybrid_sample_linux_test.go:60: read tcp 10.221.0.1:34694->10.221.0.2:3313: read: connection reset by peer
- lab9c bbr long, repetition 303, exit 1. hybrid_sample_linux_test.go:60: SOL_MPTCP option 1: operation not supported

In C repetition 302, each of the four Hybrid profiles established six carriers before the next handshake failed. The client namespace recorded one MPCapableDataFallback and the server one MPCapableFallbackACK per trial. The strict transport did not admit the fallback as MPTCP. The previous sender also failed on that seed. In repetition 303, the 12-carrier profile showed the same counter pair. The BBR profile recorded a SYN drop and Blackhole event. These are setup failures before the measured data workload. No fallback or automatic retry was introduced to mask them. Every E trial completed. The separate F preflight initially failed three loopback WebSocket checks because the enclosing network namespace had its loopback interface down. This occurred before any timed attempt. Enabling only that namespace's loopback interface fixed the checks. The original guest log, stderr and script remain in the archive.

Linux 6.18.60 in QEMU WHPX with eight vCPUs and no external NIC, Go 1.26.12 with GOMAXPROCS=8. One guest ran at a time. Each process included both endpoints and the driver. Fresh namespaces and one veth pair per attempt. Loss tests used independent netem seeds per direction and the same pair across arms in each repetition. Both directions used 46.5 ms delay, 2 ms jitter, 5% loss and 60 Mbit/s from initial setup onward. Both guest namespaces used a 10 ms minimum route retransmit timeout and tcp_recovery=3, as in the previous round. Packetization affects which bytes are lost. Paced workers started on aligned 10 ms periods, with latency measured after the pacing wait. Each worker held one outstanding request. Both workloads counted verified payload in both directions and included final drain. These are echo rates under load, not bulk download rates. Stream assignment was static.

Tables give medians across successful trials, except explicit totals and Worst. Max is the median of individual trial maxima. Worst is the largest measured operation. RTO, spurious RTO, retransmits and OFO are namespace counter deltas. CPU/Gbps is process CPU seconds per delivered gigabit. Kernel cores use process system time, excluding softirq CPU not charged to this process. Read/s and write/s are process I/O accounting rates. RSS is a midpoint snapshot. The WHPX logs contain interrupt injection warnings. VM scheduling noise and short runs limit the precision of small differences.

**Verification.** Linux go vet passed for github.com/xtaci/smux and ./internal/utils/network. The separate Linux race guest recorded 301 smux and 165 network PASS lines plus 170 focused repeat passes. No data race was reported. Medium-frame ownership and owned-frame isolation each passed 11 times. Tests exercise the threshold boundaries, private storage, short writes, WebSocket readback on both peers, policy selection, fallback and shutdown. Nine tests skipped under short mode or missing fixture conditions, including live namespace peer, health-cost, full carrier failure, rejoin and large transfers. These checks do not certify long-term stability.

See [results by trial](https://github.com/dr-hoseyn/BackPack/blob/115d6460f88ddf7217f0577521c4523a1d214839/tools/hybrid/hybrid9-summary.json) and [sender settings](README.md#medium-frame-ownership). The local evidence bundle contains all serial and hypervisor logs, guest scripts, build hashes, parsed measurements and validation code.

## Same-interface recovery and ready batches

**Decision.** The optional sender lowered the frequency of long echoes in the eight-carrier comparison. WSSMux still delivered more throughput at that width. Ten Hybrid carriers matched WSSMux speed with a CPU cost. For paced messages the benefit depended on payload size. Keep direct batching disabled by default. Keep PR 317 open. This round used only disposable guests without an external NIC. No running tunnel, host route or kernel setting changed.

### Single-interface comparison on eight virtual CPUs

Tested against d73a2963. The Hybrid baseline uses the same binary as the candidate with the new option disabled. WSSMux is the existing WSSMux-over-TCP path in this checkout, using the same fixture as Hybrid. It is the protocol baseline for this comparison. The separately measured historical release f7c84a5f is not a new run here.

All four modes used 16 concurrent streams. Each encrypted mode used verified TLS 1.3 and the same number of carriers in the matched comparisons. Native MPTCP used 16 plaintext connections. Each MPTCP socket had one established subflow in F and G. Client congestion control was observed on the sockets and differs by mode. The comparison covers whole transport profiles. Only comparisons against Hybrid baseline isolate the new sender.

**High delay and loss (G).** Nominal RTT 93 ms, independent 5% loss and 2 ms jitter in each direction, 60 Mbit/s per direction from connection setup onward. Workers exchanged verified 4 KiB echoes for seven seconds plus drain. All modes used a 10 ms minimum route RTO and tcp_recovery=3 in both namespaces. Eight carriers form the controlled comparison. Six and ten show how fewer or more sockets change the result with uneven stream placement. Yield was off in all G arms. Hybrid, Direct ×6 and Direct ×10 enabled BP_HYBRID_DIRECT.

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | ≥500 ms per 10k | ≥500 ms total | ≥1s total | RTO | Spurious RTO | Retransmits | OFO |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Hybrid baseline | 8 | cubic | 4/4 | 5.67 | 8.060 | 563.966 | 815.94 | 1834.84 | 27.5 | 159.30 | 45 | 2 | 22.0 | 8.5 | 211.5 | 0.0 |
| Hybrid | 8 | cubic | 4/4 | 5.60 | 8.481 | 505.681 | 829.74 | 1361.85 | 27.5 | 119.90 | 28 | 2 | 22.0 | 15.0 | 217.0 | 0.0 |
| WSSMux | 8 | bbr | 4/4 | 5.83 | 9.625 | 559.164 | 939.07 | 1673.54 | 26.0 | 160.24 | 42 | 2 | 34.0 | 16.5 | 239.5 | 0.0 |
| MPTCP TLS Mux | 8 | cubic | 4/4 | 5.51 | 8.323 | 536.400 | 769.03 | 876.45 | 26.2 | 135.20 | 37 | 0 | 25.5 | 13.0 | 216.5 | 0.0 |
| Native MPTCP | 16 | bbr | 4/4 | 4.87 | 7.828 | 592.181 | 2492.03 | 5873.98 | 19.6 | 175.28 | 40 | 10 | 32.0 | 7.5 | 221.5 | 0.0 |
| Direct ×6 | 6 | cubic | 4/4 | 4.76 | 8.627 | 602.945 | 908.97 | 7953.29 | 25.4 | 219.34 | 52 | 3 | 14.5 | 7.5 | 182.0 | 0.0 |
| Direct ×10 | 10 | cubic | 4/4 | 5.83 | 10.045 | 550.541 | 860.92 | 1047.90 | 27.5 | 139.01 | 33 | 1 | 24.5 | 11.0 | 222.0 | 0.0 |

Eight carriers gave the lowest median p99 and half-second stall rate. With direct batching, the stall rate fell in all four pairings against each of Hybrid baseline, WSSMux and TLS Mux. Versus WSSMux it fell 25.2% and CPU/Gbps fell 11.9%, at 4.0% lower throughput. Two Hybrid echoes still crossed one second. TLS Mux had none. Against Hybrid baseline, p99 fell 10.3% but CPU/Gbps rose 5.2% and median throughput fell 1.3%. The median of run maxima increased slightly despite a shorter worst observed echo.

With ten carriers, Hybrid delivered 5.831 Mbps vs 5.830 for eight-carrier WSSMux, winning two of four throughput pairs. Treat this as a tie. Relative to eight-carrier Hybrid, the extra sockets raised CPU/Gbps in every pair (+18.4% in the medians) and raised p99 by 8.9%. Against Hybrid baseline this wider option improved throughput in all four trials (+2.8% in the medians), at 24.6% higher CPU/Gbps. For these 16 streams, favor eight when stalls and CPU matter. No automatic width or path policy was added.

**A localized stall.** In G repetition 262 with six carriers, three operations crossed one second and the worst reached 7.95 s. The fourth carrier, shared by three streams, advanced by only 23 KiB in the client-side acknowledged byte counters. Its peers advanced by 254–501 KiB. Its final smoothed RTT was 236 ms compared with roughly 95–102 ms elsewhere. The process recorded zero GC pause during that run. This is consistent with head-of-line blocking behind a single stalled TCP subflow. No per-echo carrier trace was collected, so the exact retransmission sequence and affected stream IDs remain unproven.

**Paced 512 B (F).** At a fixed rate of 1,600 exchanges per second, each trial completed 6,400 echoes on an unshaped link. Each encrypted mode used two carriers. Both Hybrid arms used responder-only yielding. Only Hybrid enabled direct batching.

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | Read/s | Write/s | Kernel cores | B/op | Alloc/op |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Hybrid baseline | 2 | cubic | 4/4 | 13.14 | 10.335 | 0.695 | 1.76 | 13.01 | 24.9 | 2230 | 2017 | 0.073 | 150.9 | 0.91 |
| Hybrid | 2 | cubic | 4/4 | 13.14 | 10.904 | 0.563 | 1.16 | 1.85 | 23.9 | 2268 | 2077 | 0.076 | 159.1 | 0.92 |
| WSSMux | 2 | bbr | 4/4 | 13.14 | 11.920 | 0.859 | 7.93 | 35.04 | 23.7 | 3033 | 3347 | 0.076 | 124.5 | 1.24 |
| MPTCP TLS Mux | 2 | cubic | 4/4 | 13.14 | 11.389 | 0.523 | 1.06 | 14.94 | 23.6 | 2593 | 2619 | 0.084 | 65.1 | 1.04 |
| Native MPTCP | 16 | bbr | 4/4 | 13.13 | 8.149 | 0.427 | 0.87 | 1.22 | 20.6 | 6469 | 3259 | 0.084 | 13.6 | 0.03 |

**Paced 4 KiB (F).** Same timing, sockets and TLS settings. Both CPU comparisons use identical offered payload rates within their respective workload.

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | Read/s | Write/s | Kernel cores | B/op | Alloc/op |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Hybrid baseline | 2 | cubic | 4/4 | 105.08 | 1.535 | 0.605 | 1.01 | 6.97 | 26.0 | 2499 | 2303 | 0.086 | 222.3 | 1.06 |
| Hybrid | 2 | cubic | 4/4 | 105.09 | 1.576 | 0.686 | 1.09 | 3.27 | 25.0 | 2506 | 2288 | 0.086 | 185.2 | 1.05 |
| WSSMux | 2 | bbr | 4/4 | 105.08 | 1.716 | 0.652 | 0.97 | 1.25 | 22.9 | 3599 | 3381 | 0.099 | 146.9 | 1.54 |
| MPTCP TLS Mux | 2 | cubic | 4/4 | 105.09 | 1.589 | 0.616 | 1.30 | 2.01 | 24.0 | 2792 | 2703 | 0.090 | 114.8 | 1.12 |
| Native MPTCP | 16 | bbr | 4/4 | 105.08 | 1.123 | 0.445 | 0.82 | 1.07 | 20.7 | 6451 | 3255 | 0.095 | 14.0 | 0.03 |

At 512 B the 19.0% lower p99 came with a 5.5% CPU/Gbps increase against Hybrid baseline. Only two of four paired p99 values improved. The worst echo fell from 13.01 to 1.85 ms. Against WSSMux, CPU/Gbps and p99 were 8.5% and 34.5% lower. Against TLS Mux, CPU/Gbps was 4.3% lower and p99 was 7.5% higher. At 4 KiB, p99 rose in all four pairs against Hybrid baseline despite lower median allocated bytes per operation. The screen's CPU advantage did not repeat. The two-carrier reference remains preferable to the direct option for this 4 KiB workload.

**Paired checks.** Entries give the percentage change in the separate medians and, in parentheses, the number of matched repetitions where the candidate improved. A positive change helps throughput. Negative changes help costs and delays. A dash indicates a zero reference rate or insufficient observations. Profile E tests the backup subflow separately.

| Series | Hybrid candidate | Reference | Pairs | Mbps | CPU/Gbps | p99 | Max | ≥500 ms per 10k |
|---|---|---|---:|---:|---:|---:|---:|---:|
| F 512 B | Hybrid | Hybrid baseline | 4 | fixed load | +5.5% (1) | -19.0% (2) | -33.8% (3) | — |
| F 512 B | Hybrid | WSSMux | 4 | fixed load | -8.5% (3) | -34.5% (3) | -85.3% (2) | — |
| F 512 B | Hybrid | MPTCP TLS Mux | 4 | fixed load | -4.3% (4) | +7.5% (1) | +10.1% (2) | — |
| F 4 KiB | Hybrid | Hybrid baseline | 4 | fixed load | +2.6% (2) | +13.5% (0) | +7.7% (2) | — |
| F 4 KiB | Hybrid | WSSMux | 4 | fixed load | -8.2% (4) | +5.3% (2) | +12.0% (1) | — |
| F 4 KiB | Hybrid | MPTCP TLS Mux | 4 | fixed load | -0.8% (2) | +11.5% (1) | -16.0% (3) | — |
| G loss | Hybrid | Hybrid baseline | 4 | -1.3% (3) | +5.2% (2) | -10.3% (3) | +1.7% (1) | -24.7% (4) |
| G loss | Hybrid | WSSMux | 4 | -4.0% (1) | -11.9% (3) | -9.6% (2) | -11.6% (3) | -25.2% (4) |
| G loss | Hybrid | MPTCP TLS Mux | 4 | +1.5% (3) | +1.9% (1) | -5.7% (2) | +7.9% (1) | -11.3% (4) |
| G loss | Direct ×6 | Hybrid | 4 | -14.9% (0) | +1.7% (2) | +19.2% (0) | +9.5% (1) | +82.9% (0) |
| G loss | Direct ×10 | Hybrid | 4 | +4.2% (3) | +18.4% (0) | +8.9% (1) | +3.8% (2) | +15.9% (1) |
| E loss | Backup | Hybrid baseline | 4 | -5.7% (0) | -3.9% (3) | +10.1% (0) | +28.0% (2) | +117.0% (1) |
| E loss | Backup | WSSMux | 4 | -12.8% (0) | -9.2% (4) | +6.0% (1) | +17.4% (1) | +28.0% (1) |
| E loss | Backup | MPTCP TLS Mux backup | 4 | -3.8% (2) | -4.5% (3) | -9.1% (2) | +18.9% (1) | -5.5% (2) |

### Why a second subflow did not resolve stalls

There was only one veth pair and one address per side. For the two-subflow runs the guest advertised an additional endpoint on the same address at port 24000. This adds a TCP sequence space without adding an independent route. The driver checked MPTCP negotiation, initial and final subflows on mux carriers and final counts across native sockets. Path counters are sampled outside the timed interval.

**A, active pair.** Three six-second trials per arm with the original fixture. With eight carriers, two active subflows drove up out-of-order queuing. The worst echo took 5.04 s. The single-subflow control peaked at 804 ms.

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | ≥500 ms per 10k | ≥500 ms total | ≥1s total | RTO | Spurious RTO | Retransmits | OFO |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Hybrid baseline | 8 | cubic | 3/3 | 5.85 | 7.598 | 500.747 | 626.09 | 804.21 | 25.4 | 106.38 | 18 | 0 | 17.0 | 9.0 | 176.0 | 0.0 |
| Dual active | 8 | cubic | 3/3 | 5.73 | 6.852 | 543.279 | 638.51 | 5043.90 | 27.3 | 181.16 | 39 | 2 | 17.0 | 3.0 | 192.0 | 234.0 |

**C, earlier stale detection.** With two subflows, both namespaces used stale_loss_cnt=1. The four-carrier arm and the eight-carrier Dual stale=1 arm used two active subflows. Backup kept the extra subflow in reserve. The screen suggested fewer half-second stalls for Backup. It also showed higher p99.

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | ≥500 ms per 10k | ≥500 ms total | ≥1s total | RTO | Spurious RTO | Retransmits | OFO |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Four carriers | 4 | cubic | 3/3 | 4.23 | 6.576 | 630.339 | 716.98 | 747.56 | 25.1 | 675.00 | 86 | 0 | 18.0 | 7.0 | 154.0 | 360.0 |
| Hybrid baseline | 8 | cubic | 3/3 | 5.52 | 7.288 | 562.691 | 754.26 | 770.44 | 27.3 | 192.31 | 29 | 0 | 23.0 | 14.0 | 180.0 | 0.0 |
| Dual stale=1 | 8 | cubic | 3/3 | 5.21 | 6.830 | 594.127 | 786.16 | 2169.25 | 27.3 | 370.37 | 48 | 2 | 21.0 | 5.0 | 201.0 | 239.0 |
| Backup | 8 | cubic | 3/3 | 5.53 | 7.461 | 577.579 | 810.16 | 983.50 | 27.5 | 153.58 | 24 | 0 | 17.0 | 10.0 | 179.0 | 0.0 |

**E, independent confirmation with the corrected fixture.** Hybrid, Native MPTCP and MPTCP TLS Mux each had the extra backup subflow. Hybrid baseline, Native single and TLS Mux single had one subflow. WSSMux used ordinary TCP. All Hybrid sender experiments for direct batching and yielding were off here.

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | ≥500 ms per 10k | ≥500 ms total | ≥1s total | RTO | Spurious RTO | Retransmits | OFO |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Hybrid baseline | 8 | cubic | 4/4 | 5.68 | 7.219 | 498.259 | 734.14 | 1037.74 | 27.4 | 77.74 | 25 | 2 | 22.5 | 11.5 | 218.0 | 0.0 |
| Hybrid | 8 | cubic | 4/4 | 5.35 | 6.939 | 548.566 | 939.38 | 998.35 | 26.4 | 168.70 | 38 | 0 | 25.0 | 14.0 | 223.0 | 0.0 |
| WSSMux | 8 | bbr | 4/4 | 6.14 | 7.640 | 517.513 | 800.30 | 1065.39 | 25.3 | 131.77 | 34 | 2 | 32.0 | 17.0 | 226.0 | 0.0 |
| MPTCP TLS Mux | 8 | cubic | 4/4 | 5.56 | 7.265 | 603.705 | 790.33 | 2070.54 | 26.2 | 178.57 | 45 | 3 | 23.5 | 10.0 | 220.5 | 0.0 |
| Native MPTCP | 16 | bbr | 4/4 | 4.99 | 5.109 | 545.099 | 839.30 | 1269.54 | 19.6 | 144.99 | 32 | 1 | 29.5 | 9.5 | 217.0 | 0.0 |
| Native single | 16 | bbr | 4/4 | 5.01 | 5.128 | 533.936 | 1031.19 | 1201.02 | 20.6 | 145.15 | 29 | 2 | 30.0 | 7.0 | 213.5 | 0.0 |
| TLS Mux single | 8 | cubic | 3/4 | 5.83 | 7.166 | 492.541 | 735.05 | 816.07 | 24.3 | 87.46 | 15 | 0 | 22.0 | 8.0 | 208.0 | 0.0 |

The backup lost all four pairs on throughput and p99. Its median rate of half-second stalls rose 117% even though none crossed a full second. The second returned path accounted for approximately 1–2.4% of the growth in acknowledged bytes across Hybrid carriers, assuming stable path order. The counters show why a successful join alone is a poor performance signal. Reject this profile on this link. Loss and correlated delays persist even with one subflow. These measurements do not identify a unique cause of each stall or evaluate independent-path failover.

### Light traffic experiments and fixture checks

The sole framed v2 sender can skip the round-robin queue when it is empty and ready frames belong to distinct streams. The opt-in inspects up to 16 already available requests within 16 KiB, starting with a payload above 256 B and at most 8,184 B. It returns the consumed prefix to the scheduler on a repeated stream, ID hash collision, control frame or byte overflow. Existing completion and buffer-release code remains responsible for write results. The option adds no waiting period, wire message or goroutine. It does not retransmit application data. The driver logged the requested direct setting and the effective yield policy. No hot-path hit counter was added, so attribution is limited to enabled versus disabled trials.

**B, original fixture.** Hybrid baseline and Direct both used responder-only yielding. No yield used direct batching without yielding.

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | Read/s | Write/s | Kernel cores | B/op | Alloc/op |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Hybrid baseline | 2 | cubic | 3/3 | 13.14 | 10.669 | 0.691 | 3.76 | 16.42 | 24.7 | 2150 | 1985 | 0.079 | 149.9 | 0.88 |
| Direct | 2 | cubic | 3/3 | 13.14 | 12.217 | 0.829 | 2.19 | 40.07 | 22.7 | 2094 | 1995 | 0.075 | 135.8 | 0.86 |
| No yield | 2 | cubic | 3/3 | 13.14 | 10.824 | 0.620 | 0.92 | 1.45 | 24.5 | 2458 | 2504 | 0.078 | 150.0 | 1.01 |

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | Read/s | Write/s | Kernel cores | B/op | Alloc/op |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Hybrid baseline | 2 | cubic | 3/3 | 105.10 | 1.586 | 0.646 | 1.12 | 4.63 | 24.9 | 2429 | 2307 | 0.086 | 192.9 | 1.04 |
| Direct | 2 | cubic | 3/3 | 105.10 | 1.572 | 0.663 | 1.36 | 1.52 | 25.0 | 2400 | 2286 | 0.083 | 193.0 | 1.02 |
| No yield | 2 | cubic | 3/3 | 105.09 | 1.555 | 0.687 | 1.09 | 2.38 | 24.9 | 2632 | 2607 | 0.086 | 185.4 | 1.12 |

**D, buffer and carrier controls.** The previous WebSocket fixture left read-buffer sizing to the library. Both isolated WSSMux and Hybrid now request the production 16 KiB read buffer on both peers. Old buffers is the uncorrected fixture with direct batching off. Compare that arm only to Hybrid baseline. No yield and One carrier both enabled direct batching with yielding off. B and D use distinct repetitions.

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | Read/s | Write/s | Kernel cores | B/op | Alloc/op |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Hybrid baseline | 2 | cubic | 3/3 | 13.14 | 10.379 | 0.595 | 1.83 | 3.32 | 24.9 | 2262 | 2034 | 0.075 | 151.8 | 0.93 |
| Direct | 2 | cubic | 3/3 | 13.14 | 10.406 | 0.610 | 0.93 | 2.48 | 24.6 | 2232 | 2048 | 0.074 | 145.4 | 0.90 |
| No yield | 2 | cubic | 3/3 | 13.14 | 11.529 | 0.758 | 1.74 | 1.94 | 24.8 | 2332 | 2420 | 0.083 | 147.1 | 0.97 |
| One carrier | 1 | cubic | 3/3 | 13.14 | 7.759 | 1.110 | 1.72 | 6.72 | 22.8 | 1173 | 1108 | 0.049 | 152.4 | 0.58 |
| Old buffers | 2 | cubic | 3/3 | 13.14 | 10.965 | 0.813 | 2.03 | 15.24 | 24.9 | 2155 | 2003 | 0.079 | 159.6 | 0.89 |

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | Read/s | Write/s | Kernel cores | B/op | Alloc/op |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Hybrid baseline | 2 | cubic | 3/3 | 105.09 | 1.636 | 0.692 | 1.47 | 3.36 | 25.1 | 2425 | 2249 | 0.087 | 194.6 | 1.05 |
| Direct | 2 | cubic | 3/3 | 105.09 | 1.503 | 0.587 | 1.17 | 1.28 | 25.1 | 2457 | 2277 | 0.082 | 199.0 | 1.05 |
| No yield | 2 | cubic | 3/3 | 105.09 | 1.545 | 0.624 | 1.72 | 2.72 | 24.9 | 2652 | 2641 | 0.086 | 238.2 | 1.14 |
| One carrier | 1 | cubic | 3/3 | 105.08 | 1.236 | 0.928 | 2.38 | 5.00 | 24.6 | 1571 | 1594 | 0.059 | 167.7 | 0.86 |
| Old buffers | 2 | cubic | 3/3 | 105.09 | 1.535 | 0.651 | 1.09 | 3.79 | 25.0 | 2445 | 2287 | 0.084 | 181.0 | 1.05 |

The 4 KiB D screen favored Direct in all three pairs on CPU and p99. Its median differences were −8.1% and −15.3%. At 512 B both medians were slightly higher. Compared with No yield, one carrier lowered CPU but raised median p99 for both sizes. Keep two for the paced comparison. Short exploratory results alone do not justify enabling a new sender by default.

### Follow-up on CPU and handoff policy (H)

The independent H run paired each candidate with a control at identical carrier count and handoff policy. Hybrid baseline and Hybrid used two carriers with responder-only yielding, as in F. Both reference and Both direct allowed both ends to yield on two carriers. One reference and One direct used only one carrier with responder-only yielding. The reference in each pair disabled direct batching. This separates the change in sender code from a change in socket count or scheduling.

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | Read/s | Write/s | Kernel cores | B/op | Alloc/op |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Hybrid baseline | 2 | cubic | 4/4 | 13.14 | 11.321 | 0.623 | 1.20 | 1.89 | 22.9 | 2260 | 2062 | 0.077 | 150.3 | 0.92 |
| Hybrid | 2 | cubic | 4/4 | 13.14 | 10.847 | 0.602 | 1.29 | 2.47 | 24.9 | 2222 | 2037 | 0.075 | 155.6 | 0.91 |
| One reference | 1 | cubic | 4/4 | 13.14 | 7.738 | 0.712 | 1.22 | 4.14 | 24.8 | 1113 | 930 | 0.047 | 185.7 | 0.58 |
| One direct | 1 | cubic | 4/4 | 13.14 | 8.063 | 0.731 | 1.11 | 22.13 | 23.8 | 1067 | 929 | 0.048 | 171.5 | 0.55 |
| Both reference | 2 | cubic | 4/4 | 13.14 | 11.294 | 1.006 | 1.88 | 20.41 | 24.8 | 1799 | 1323 | 0.077 | 139.9 | 0.74 |
| Both direct | 2 | cubic | 4/4 | 13.14 | 11.642 | 0.905 | 2.00 | 2.93 | 24.6 | 1833 | 1347 | 0.070 | 145.1 | 0.76 |

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | Read/s | Write/s | Kernel cores | B/op | Alloc/op |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Hybrid baseline | 2 | cubic | 4/4 | 105.08 | 1.686 | 0.659 | 1.09 | 2.12 | 25.0 | 2537 | 2306 | 0.089 | 190.9 | 1.06 |
| Hybrid | 2 | cubic | 4/4 | 105.09 | 1.746 | 0.675 | 2.47 | 3.88 | 25.0 | 2559 | 2327 | 0.094 | 206.0 | 1.07 |
| One reference | 1 | cubic | 4/4 | 105.08 | 1.316 | 0.860 | 1.15 | 3.30 | 23.7 | 1548 | 1518 | 0.063 | 162.2 | 0.82 |
| One direct | 1 | cubic | 4/4 | 105.09 | 1.391 | 0.860 | 1.37 | 3.38 | 23.7 | 1525 | 1507 | 0.069 | 172.2 | 0.80 |
| Both reference | 2 | cubic | 4/4 | 105.09 | 1.543 | 0.760 | 1.05 | 1.31 | 26.0 | 2170 | 1782 | 0.079 | 185.0 | 0.93 |
| Both direct | 2 | cubic | 4/4 | 105.09 | 1.613 | 0.807 | 1.74 | 2.99 | 25.1 | 2126 | 1761 | 0.085 | 176.5 | 0.92 |

**Replication across F and H.** Only matched two-carrier responder-only pairs from the same binary and corrected fixture are pooled below. Percentage changes are computed within each pair before taking the median. Lower is better for all rows.

| Payload | Metric | Baseline | Direct | Median paired change | Improvements |
|---|---|---:|---:|---:|---:|
| 512 B | CPU/Gbps | 10.842 | 10.847 | -1.6% | 4/8 |
| 512 B | p99 ms | 0.659 | 0.581 | -2.8% | 6/8 |
| 512 B | Max ms | 1.388 | 1.165 | -14.0% | 5/8 |
| 512 B | Writes/s | 2032.502 | 2037.265 | -0.8% | 5/8 |
| 512 B | B/op | 150.337 | 159.143 | +7.5% | 4/8 |
| 4 KiB | CPU/Gbps | 1.586 | 1.590 | +2.4% | 3/8 |
| 4 KiB | p99 ms | 0.644 | 0.685 | +10.9% | 2/8 |
| 4 KiB | Max ms | 1.057 | 1.157 | +12.0% | 2/8 |
| 4 KiB | Writes/s | 2304.206 | 2312.452 | +0.5% | 3/8 |
| 4 KiB | B/op | 205.725 | 202.441 | -3.9% | 5/8 |

In H alone, the two-carrier candidate lowered CPU/Gbps by 4.2% and p99 by 3.4% for 512 B. Across F and H, the median CPU costs were virtually equal. The p99 improvement occurred in six of eight paired trials. The 4 KiB p99 increased in six of eight. Reducing the reference from two carriers to one saved 31.7% CPU/Gbps at 512 B and 22.0% at 4 KiB in H, while increasing p99 by 14.3% and 30.5% respectively. Yielding on both peers also raised p99. Keep two carriers and responder-only yielding when comparing short bursts. For 4 KiB, leave direct batching off. No single setting reliably reduced both metrics across payload sizes.

### Measurement and verification

QEMU WHPX, Linux 6.18.60, eight vCPUs, Go 1.26.12, GOMAXPROCS=8. One guest ran at a time. Each process included both endpoints and the driver. Fresh namespaces and links per trial. Each worker held one outstanding echo, and paced workers targeted aligned 10 ms periods. The latency clock started after the pacing wait. The driver counted verified payload in both directions and included final drain in elapsed time. Setup was separate. Stream assignment was static. The requested mux frame limit was 65,535 B before per-transport alignment. Hybrid also enabled the pre-existing compact, short-write and window-growth options. Loss repetitions used identical per-direction netem seed pairs across arms within the same repetition. Different packetization can change which payloads suffer loss.

Columns are medians of successful per-trial measurements unless marked total or worst. Max is the median of run maxima and Worst is the largest individual echo. Stall rates count completed operations. RTO, spurious RTO, retransmits and OFO are namespace counter deltas for TCPTimeouts, TCPSpuriousRTOs, RetransSegs and MPTcpExt OFOQueue. CPU/Gbps is process CPU seconds per delivered gigabit. Kernel cores use process system time. Read/s and write/s come from process I/O accounting. RSS is a midpoint snapshot. Background softirq work outside this process is excluded. Four short repeats cannot establish a production stability bound. The WHPX stderr logs include interrupt injection warnings. Small changes can reverse with scheduling noise.

210 attempts, 209 successful, longest recorded TestHybridSample including setup 16.08 s. Each measurement had a 110 s test timeout and a separate 120 s process cap. No retries replaced failures. All failed observations follow.

- lab8e tls1 long, repetition 243, exit 1. hybrid_sample_linux_test.go:37: mptcpmux TLS 1.3: context deadline exceeded

**Code checks.** Linux go vet passed for github.com/xtaci/smux and ./internal/utils/network. In a separate eight-vCPU Linux race guest, the smux short suite and selected network tests completed with 300 and 164 PASS lines. Ten focused repetitions added 150 PASS lines. Each of the five new smux tests passed 11 times. They check byte limits and order, collision/control fallback, partial writes and buffer ownership, mixed-size delivery, and shutdown with three in-flight writes and another queued. No race was reported. The new negotiation test passed in the network suite. Nine tests skipped under short mode or missing fixture conditions, including full carrier failure, path rejoin, health cost, live namespace peer, large transfers and the long concurrent queue stress test. These runs do not establish leak freedom under prolonged load or revalidate those fault scenarios.

See [run summaries](https://github.com/dr-hoseyn/BackPack/blob/115d6460f88ddf7217f0577521c4523a1d214839/tools/hybrid/hybrid8-summary.json) and [sender configuration](README.md#ready-frame-batching). The local evidence archive contains the full logs, stderr, guest scripts, parsed samples, validation, hashes and dashboard builder.

## Tail latency and high-delay recovery

**Decision.** The optional responder-only policy improved the median 512-byte p99 in the screen and confirmation. The 4 KiB effect was inconsistent. On the high-delay link Hybrid showed lower median p99 than WSSMux but did not reliably exceed its throughput. Keep the option off by default. The PR stays open. No external interface was attached to the guest. The experiment made no changes to any deployed tunnel, physical route or host TCP default.

### Final implementation and four-mode confirmation (F)

The retained option is BP_HYBRID_YIELD=responder. It applies the existing scheduler handoff only to the peer that accepts reverse streams. The opener's announcement and admission paths proceed immediately. This is decided once per session, with no new per-write timer, packet inspection, retry or synchronization. The unset default remains off. The prior value of 1 still enables the original behavior. The final guest recorded and checked both effective peer settings on each Hybrid carrier before measurement.

The final comparison used three fresh repetitions per arm. Each light workload used 16 paced streams over two carriers. Hybrid reference enabled both-sided yielding. Hybrid used responder only. On the long path each encrypted mode used eight carriers and yielding was disabled. The Hybrid client used CUBIC. All modes ran under the same 10 ms minimum route retransmission timeout, and the same tcp_recovery value of 3 in both guest namespaces, verified before each loss test. This is a guest network setting and is not changed by the tunnel. Series F measured seven seconds of echoes after startup on the lossy path. Series E below shows results under the guest's original recovery setting with separate seeds. Do not combine them.

#### 512-byte messages at 13 Mbps

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | Read/s | Write/s | Kernel cores | B/op | Alloc/op |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Hybrid reference | 2 | cubic | 3/3 | 13.14 | 10.758 | 1.306 | 3.52 | 22.69 | 24.9 | 1787 | 1315 | 0.068 | 156.3 | 0.75 |
| Hybrid | 2 | cubic | 3/3 | 13.14 | 10.643 | 0.763 | 1.75 | 3.34 | 22.8 | 2133 | 1976 | 0.081 | 165.4 | 0.88 |
| WSSMux | 2 | bbr | 3/3 | 13.14 | 11.862 | 0.773 | 1.68 | 1.75 | 22.6 | 3005 | 3347 | 0.079 | 130.1 | 1.22 |
| MPTCP TLS Mux | 2 | cubic | 3/3 | 13.13 | 12.705 | 1.733 | 26.82 | 50.65 | 21.7 | 2526 | 2609 | 0.090 | 64.7 | 1.02 |
| Native MPTCP | 16 | bbr | 3/3 | 13.14 | 8.293 | 0.502 | 1.14 | 1.28 | 20.6 | 6470 | 3260 | 0.084 | 13.7 | 0.03 |

Median p99 dropped 41.6% relative to the prior Hybrid policy and the median maximum dropped 50.3%. CPU/Gbps was within 1.1% of the prior setting. Hybrid beat its prior p99 in two of three pairs. Its absolute worst observation was 3.34 ms versus 1.75 ms for WSSMux.

#### 4 KiB messages at 105 Mbps

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | Read/s | Write/s | Kernel cores | B/op | Alloc/op |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Hybrid reference | 2 | cubic | 3/3 | 105.10 | 1.622 | 0.934 | 1.51 | 3.10 | 23.2 | 2014 | 1741 | 0.081 | 181.6 | 0.91 |
| Hybrid | 2 | cubic | 3/3 | 105.09 | 1.629 | 0.759 | 2.28 | 2.45 | 25.0 | 2423 | 2272 | 0.089 | 225.8 | 1.06 |
| WSSMux | 2 | bbr | 3/3 | 105.09 | 1.834 | 0.883 | 2.64 | 3.72 | 22.8 | 3524 | 3383 | 0.098 | 132.4 | 1.53 |
| MPTCP TLS Mux | 2 | cubic | 3/3 | 105.09 | 1.665 | 0.809 | 1.43 | 1.64 | 21.8 | 2706 | 2641 | 0.094 | 115.0 | 1.11 |
| Native MPTCP | 16 | bbr | 3/3 | 105.10 | 1.163 | 0.523 | 1.15 | 4.45 | 20.5 | 6452 | 3255 | 0.097 | 14.0 | 0.03 |

The median p99 was 18.7% lower than the prior policy, but only one of three matched pairs improved. CPU/Gbps increased 0.4% and median maximum rose from 1.51 to 2.28 ms. Series G tested this again.

#### 93 ms RTT with 5% loss in each direction

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | ≥500 ms per 10k | ≥500 ms total | ≥1s total | RTO | Spurious RTO | Retransmits |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Hybrid | 8 | cubic | 3/3 | 5.51 | 7.080 | 514.430 | 1042.87 | 1198.59 | 25.4 | 148.03 | 25 | 3 | 24.0 | 12.0 | 213.0 |
| WSSMux | 8 | bbr | 3/3 | 6.13 | 8.353 | 582.364 | 848.79 | 1018.00 | 25.3 | 149.03 | 36 | 1 | 34.0 | 22.0 | 227.0 |
| MPTCP TLS Mux | 8 | cubic | 3/3 | 5.88 | 7.461 | 490.514 | 615.69 | 724.15 | 24.2 | 76.22 | 16 | 0 | 22.0 | 10.0 | 206.0 |
| Native MPTCP | 16 | bbr | 3/3 | 4.91 | 5.597 | 556.564 | 861.08 | 2025.67 | 20.5 | 184.16 | 27 | 1 | 38.0 | 8.0 | 226.0 |

Hybrid achieved 11.7% lower median p99 and 15.2% lower CPU/Gbps than WSSMux. Its median throughput was 10.0% lower. Its worst observed echo took 1.20 seconds and it had three echoes lasting at least one second versus one for WSSMux. Half-second stall rates differed by only one per 10,000. MPTCP TLS Mux had the best p99 and the fewest long stalls in this run. No sender-side fix was enabled for this loss profile.

#### Paired wins in F

| Load | Compare Hybrid to | Pairs | Lower CPU/Gbps | Lower p99 | Lower ≥500 ms rate | Lower maximum | Higher Mbps |
|---|---|---:|---:|---:|---:|---:|---:|
| pace | Hybrid reference | 3 | 1 | 1 | — | 1 | — |
| pace | WSSMux | 3 | 3 | 1 | — | 2 | — |
| pace | MPTCP TLS Mux | 3 | 2 | 1 | — | 0 | — |
| pace | Native MPTCP | 3 | 0 | 1 | — | 1 | — |
| small | Hybrid reference | 3 | 2 | 2 | — | 2 | — |
| small | WSSMux | 3 | 2 | 1 | — | 1 | — |
| small | MPTCP TLS Mux | 3 | 3 | 3 | — | 3 | — |
| small | Native MPTCP | 3 | 0 | 0 | — | 1 | — |
| long | WSSMux | 3 | 3 | 2 | 2 | 1 | 2 |
| long | MPTCP TLS Mux | 3 | 2 | 0 | 0 | 0 | 1 |
| long | Native MPTCP | 3 | 1 | 2 | 3 | 2 | 3 |

### Light-traffic policy selection (D)

Series D held socket count, offered rate and payload size fixed across the encrypted modes. Each trial issued 6,400 verified echoes on 16 streams over four seconds with synchronized 10 ms request periods. Final drain contributes to elapsed time. The 512-byte and 4 KiB tests offered about 13 and 105 Mbps respectively, counting both directions. Each mux used two carriers. Native MPTCP used 16 sockets with no TLS. The three muxes used TLS 1.3 with verified test certificates. Client CC is the observed socket algorithm on every mux carrier or on the first native socket. Hybrid used CUBIC on the dialing side in D.

* Hybrid reference used the previous two-sided handoff policy. Hybrid no yield disabled the scheduler handoff at both ends. Responder only kept the previous policy on the stream acceptor and disabled it on the opener.
* In D the Hybrid row tests the discarded burst policy at both ends. The sole sender may yield at its first eligible opportunity after a gap of at least one millisecond between opportunities. The code checks the clock. It does not sleep for one millisecond. Subsequent qualifying writes reset the gap even if they do not yield. Eligibility still requires framed v2, 8 through 16 registered streams, an empty admission queue and a data payload of 257 through 8,184 bytes. No extra buffers, new background task, changed deadlines or wire changes were introduced.
* Timing results are specific to this guest. Use paired controls in D rather than comparing absolute CPU or p99 with historical runs from different host conditions. The 49 ms outlier remains in the first 4 KiB candidate sample. The process also recorded two TCP timeouts in that run. These counters do not identify a causal link.

#### 512-byte policy screen

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | Read/s | Write/s | Kernel cores | B/op | Alloc/op |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Hybrid reference | 2 | cubic | 4/4 | 13.14 | 10.439 | 1.268 | 6.00 | 43.30 | 23.7 | 1716 | 1263 | 0.068 | 125.5 | 0.72 |
| Hybrid no yield | 2 | cubic | 4/4 | 13.14 | 11.765 | 0.855 | 2.08 | 16.86 | 24.7 | 2402 | 2431 | 0.078 | 159.1 | 0.99 |
| Hybrid | 2 | cubic | 4/4 | 13.14 | 10.499 | 0.943 | 2.77 | 5.73 | 23.7 | 1842 | 1614 | 0.070 | 154.6 | 0.80 |
| WSSMux | 2 | bbr | 4/4 | 13.14 | 12.975 | 1.722 | 13.92 | 26.54 | 24.4 | 2921 | 3332 | 0.083 | 155.5 | 1.21 |
| MPTCP TLS Mux | 2 | cubic | 4/4 | 13.14 | 11.546 | 0.610 | 1.37 | 10.74 | 21.8 | 2538 | 2591 | 0.082 | 63.6 | 1.02 |
| Native MPTCP | 16 | bbr | 4/4 | 13.14 | 8.622 | 0.473 | 0.82 | 2.63 | 19.5 | 6471 | 3261 | 0.090 | 13.7 | 0.03 |
| Responder only | 2 | cubic | 4/4 | 13.13 | 11.421 | 0.723 | 2.18 | 8.68 | 24.5 | 2161 | 1974 | 0.079 | 156.7 | 0.88 |

The responder-only median p99 was 0.723 ms versus 1.268 ms with the prior policy. CPU/Gbps increased from 10.439 to 11.421. The burst arm was cheaper but had higher p99 than responder only.

#### 4 KiB policy screen

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | Read/s | Write/s | Kernel cores | B/op | Alloc/op |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Hybrid reference | 2 | cubic | 4/4 | 105.08 | 1.540 | 0.761 | 1.18 | 1.74 | 25.0 | 2081 | 1756 | 0.081 | 192.5 | 0.93 |
| Hybrid no yield | 2 | cubic | 4/4 | 105.08 | 1.635 | 0.738 | 2.15 | 2.43 | 24.9 | 2656 | 2630 | 0.089 | 211.0 | 1.13 |
| Hybrid | 2 | cubic | 4/4 | 105.08 | 1.624 | 1.049 | 4.35 | 48.93 | 24.9 | 2146 | 2039 | 0.082 | 172.7 | 0.97 |
| WSSMux | 2 | bbr | 4/4 | 105.08 | 1.723 | 0.652 | 0.94 | 1.66 | 24.8 | 3568 | 3386 | 0.094 | 154.2 | 1.54 |
| MPTCP TLS Mux | 2 | cubic | 4/4 | 105.08 | 1.659 | 0.722 | 1.47 | 1.98 | 23.6 | 2747 | 2682 | 0.088 | 118.2 | 1.11 |
| Native MPTCP | 16 | bbr | 4/4 | 105.08 | 1.188 | 0.500 | 1.73 | 2.95 | 20.5 | 6452 | 3256 | 0.100 | 14.0 | 0.03 |
| Responder only | 2 | cubic | 4/4 | 105.10 | 1.589 | 0.658 | 0.95 | 1.85 | 25.0 | 2405 | 2265 | 0.085 | 193.0 | 1.04 |

Responder only reduced p99 from 0.761 to 0.658 ms for a 3.2% CPU/Gbps increase. The burst arm regressed to 1.049 ms and also used more CPU. The earlier screen and this matrix motivated selecting responder only for the final build. Burst was removed.

### Original guest recovery at 93 ms RTT with 5% loss (E)

Series E uses eight carriers per encrypted mode and 16 concurrent workers sending 4 KiB echoes. A single bidirectional veth link received 46.5 ms delay, 2 ms jitter, a 60 Mbps ceiling and 5% random loss in each direction, starting before setup. A 10 ms minimum retransmission timeout was applied to both virtual routes for every mode. The same seed pair was reused per repetition. Different packetization and timing change which payloads suffer loss. Each trial measured eight seconds after setup. Setup failures count against reliability.

The Hybrid reference requested CUBIC on its dialing socket. The Hybrid candidate requested BBR there, matching WSSMux. Neither Hybrid profile yielded on this path. This comparison tests a congestion-control choice already available to Hybrid. It does not measure a transport-level loss fix from the new sender code.

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | ≥500 ms per 10k | ≥500 ms total | ≥1s total | RTO | Spurious RTO | Retransmits |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Hybrid reference | 8 | cubic | 4/4 | 5.69 | 7.894 | 526.150 | 742.40 | 1157.61 | 26.3 | 126.70 | 34 | 2 | 27.5 | 13.0 | 254.0 |
| Hybrid | 8 | bbr | 4/4 | 5.17 | 8.316 | 529.783 | 660.90 | 1304.14 | 27.3 | 147.29 | 41 | 2 | 17.0 | 8.0 | 221.5 |
| WSSMux | 8 | bbr | 4/4 | 5.62 | 8.421 | 572.892 | 907.82 | 965.33 | 27.2 | 157.32 | 48 | 0 | 37.5 | 21.0 | 277.5 |
| MPTCP TLS Mux | 8 | cubic | 4/4 | 5.48 | 7.230 | 501.784 | 825.28 | 1311.45 | 25.2 | 106.90 | 29 | 1 | 33.0 | 16.5 | 251.0 |
| Native MPTCP | 16 | bbr | 4/4 | 4.94 | 5.361 | 578.076 | 813.75 | 1071.11 | 19.6 | 145.92 | 39 | 1 | 37.5 | 9.5 | 254.5 |

Under the guest's original recovery setting, the CUBIC reference delivered 5.69 Mbps with 526 ms p99 versus WSSMux at 5.62 Mbps and 573 ms. The throughput gap was small. The CUBIC reference recorded two echoes lasting at least one second versus none for WSSMux. Switching to BBR did not improve the rate or p99 over CUBIC. We kept CUBIC for the final test and used the same recovery setting for every mode in F.

### Paired results for the D and E candidates

Counts show how many matched successful repetitions favored the Hybrid candidate over the listed comparator. Same-rate rows omit throughput and half-second counts. Ties are not wins. A lower median with few paired wins is weak evidence.

| Load | Compare Hybrid to | Pairs | Lower CPU/Gbps | Lower p99 | Lower ≥500 ms rate | Lower maximum | Higher Mbps |
|---|---|---:|---:|---:|---:|---:|---:|
| pace | Hybrid reference | 4 | 2 | 0 | — | 0 | — |
| pace | Hybrid no yield | 4 | 2 | 0 | — | 1 | — |
| pace | Responder only | 4 | 2 | 0 | — | 0 | — |
| pace | WSSMux | 4 | 3 | 0 | — | 0 | — |
| pace | MPTCP TLS Mux | 4 | 2 | 0 | — | 0 | — |
| pace | Native MPTCP | 4 | 0 | 0 | — | 0 | — |
| small | Hybrid reference | 4 | 2 | 3 | — | 3 | — |
| small | Hybrid no yield | 4 | 4 | 2 | — | 2 | — |
| small | Responder only | 4 | 4 | 2 | — | 2 | — |
| small | WSSMux | 4 | 4 | 3 | — | 4 | — |
| small | MPTCP TLS Mux | 4 | 4 | 0 | — | 2 | — |
| small | Native MPTCP | 4 | 0 | 0 | — | 0 | — |
| long | Hybrid reference | 4 | 1 | 2 | 2 | 2 | 0 |
| long | WSSMux | 4 | 1 | 3 | 3 | 3 | 0 |
| long | MPTCP TLS Mux | 4 | 1 | 0 | 0 | 3 | 0 |
| long | Native MPTCP | 4 | 0 | 4 | 2 | 3 | 4 |

### Screens used to choose candidates

**A. Congestion and recovery.** Each row used eight Hybrid carriers, a 10 ms route floor and a six-second measurement. Hybrid reference used CUBIC on the dialer. BBR client changed the dialer only. BBR both also changed the isolated server namespace default. Server socket readback was not available. Recovery 3 set tcp_recovery to 3 in both test namespaces with CUBIC. It increased throughput in this screen but also increased process CPU/Gbps and did not improve p99. Client BBR reduced the median frequency of half-second stalls at a throughput cost. This motivated a separate test against WSSMux with fresh seeds.

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | ≥500 ms per 10k | ≥500 ms total | ≥1s total | RTO | Spurious RTO | Retransmits |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Hybrid reference | 8 | cubic | 3/3 | 5.65 | 6.697 | 505.676 | 840.58 | 1027.98 | 25.4 | 125.22 | 24 | 1 | 20.0 | 13.0 | 179.0 |
| BBR client | 8 | bbr | 3/3 | 5.43 | 6.821 | 481.342 | 910.63 | 1003.62 | 27.3 | 77.97 | 13 | 1 | 18.0 | 4.0 | 154.0 |
| Recovery 3 | 8 | cubic | 3/3 | 6.07 | 9.502 | 516.569 | 703.89 | 850.46 | 27.3 | 120.27 | 22 | 0 | 21.0 | 9.0 | 173.0 |
| BBR both | 8 | bbr | 3/3 | 4.83 | 11.272 | 537.667 | 782.27 | 887.61 | 27.1 | 150.86 | 19 | 0 | 16.0 | 11.0 | 134.0 |

**B. Sender scheduling.** Each four-second paced arm used two carriers. Hybrid reference enabled the previous yield on both peers. Opener only and Responder only used that option on one peer. Burst required a gap at both ends. The responder-only and burst arms were both retained for confirmation. Their rankings varied by payload size.

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | Read/s | Write/s | Kernel cores | B/op | Alloc/op |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Hybrid reference | 2 | cubic | 3/3 | 13.14 | 10.871 | 0.899 | 3.21 | 3.58 | 22.9 | 1695 | 1248 | 0.061 | 146.2 | 0.71 |
| Hybrid no yield | 2 | cubic | 3/3 | 13.14 | 12.013 | 0.832 | 2.41 | 4.20 | 24.6 | 2332 | 2380 | 0.082 | 162.6 | 0.97 |
| Opener only | 2 | cubic | 3/3 | 13.14 | 10.695 | 0.804 | 3.17 | 27.60 | 24.7 | 2054 | 1789 | 0.069 | 139.7 | 0.85 |
| Responder only | 2 | cubic | 3/3 | 13.14 | 11.153 | 0.664 | 1.41 | 2.55 | 24.9 | 2159 | 1994 | 0.075 | 150.6 | 0.89 |
| Burst | 2 | cubic | 3/3 | 13.14 | 10.165 | 0.778 | 1.43 | 1.77 | 24.9 | 1918 | 1680 | 0.063 | 169.8 | 0.81 |

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | Read/s | Write/s | Kernel cores | B/op | Alloc/op |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Hybrid reference | 2 | cubic | 3/3 | 105.10 | 1.281 | 0.816 | 15.31 | 24.89 | 25.1 | 2276 | 1815 | 0.071 | 187.3 | 0.96 |
| Hybrid no yield | 2 | cubic | 3/3 | 105.08 | 1.742 | 0.797 | 1.52 | 1.88 | 25.0 | 2637 | 2597 | 0.088 | 195.4 | 1.12 |
| Opener only | 2 | cubic | 3/3 | 105.08 | 1.604 | 1.233 | 3.10 | 14.34 | 25.0 | 2417 | 2148 | 0.081 | 180.5 | 1.03 |
| Responder only | 2 | cubic | 3/3 | 105.09 | 1.599 | 0.751 | 1.52 | 1.66 | 25.0 | 2435 | 2276 | 0.081 | 202.0 | 1.04 |
| Burst | 2 | cubic | 3/3 | 105.08 | 1.523 | 0.962 | 3.19 | 3.29 | 25.1 | 2145 | 2044 | 0.079 | 170.1 | 0.97 |

**C. Additional control traffic.** An isolated diagnostic build changed only the smux keepalive interval from 20 seconds to 40 or 80 ms. More frequent NOPs changed loss recovery, with additional writes and fewer delivered payload bytes. At 40 ms the median half-second stall rate decreased about 40%, but CPU/Gbps rose roughly 92% and throughput fell 19%. The diagnostic code was removed before D and E.

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | ≥500 ms per 10k | ≥500 ms total | ≥1s total | RTO | Spurious RTO | Retransmits |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Hybrid reference | 8 | cubic | 3/3 | 5.58 | 6.528 | 550.165 | 828.32 | 1052.31 | 27.2 | 150.38 | 21 | 2 | 20.0 | 9.0 | 182.0 |
| 40 ms NOP | 8 | cubic | 3/3 | 4.53 | 12.504 | 499.602 | 644.31 | 857.89 | 27.5 | 90.29 | 13 | 0 | 29.0 | 16.0 | 233.0 |
| 80 ms NOP | 8 | cubic | 3/3 | 5.07 | 9.802 | 502.316 | 682.61 | 711.19 | 27.3 | 120.48 | 18 | 0 | 35.0 | 23.0 | 242.0 |

### Five further matched comparisons (G)

After F, two results warranted additional paired checks. The median 4 KiB p99 fell, but only one of three matched pairs improved. Hybrid had lower median loss throughput than WSSMux despite winning two of three pairs. We therefore ran five new pairs for each of those two comparisons with the same final executable, the same namespace settings and the same workload durations. Order alternated between repetitions. These follow-ups are kept separate from F.

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | Read/s | Write/s | Kernel cores | B/op | Alloc/op |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Hybrid reference | 2 | cubic | 5/5 | 105.09 | 1.540 | 0.790 | 1.57 | 14.72 | 25.0 | 2032 | 1742 | 0.076 | 197.2 | 0.92 |
| Hybrid | 2 | cubic | 5/5 | 105.09 | 1.626 | 0.811 | 3.40 | 6.36 | 25.0 | 2417 | 2268 | 0.089 | 194.9 | 1.05 |

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | ≥500 ms per 10k | ≥500 ms total | ≥1s total | RTO | Spurious RTO | Retransmits |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Hybrid | 8 | cubic | 5/5 | 5.61 | 8.181 | 506.473 | 713.73 | 1500.53 | 27.4 | 143.08 | 58 | 2 | 27.0 | 12.0 | 213.0 |
| WSSMux | 8 | bbr | 5/5 | 5.67 | 8.243 | 620.178 | 1030.45 | 1804.73 | 26.7 | 207.67 | 60 | 5 | 29.0 | 15.0 | 225.0 |

In G the responder-only 4 KiB p99 was lower in four of five pairs but the group median rose 2.6%, from 0.790 to 0.811 ms. CPU/Gbps increased 5.5% and the median maximum rose to 3.40 ms. The two statistics answer different questions. The median of each group need not be the same trial, and paired win counts omit effect size. Across the eight comparable F and G pairs the descriptive 4 KiB p99 medians were 0.785 versus 0.862 ms with 5.3% higher CPU/Gbps. The result is not consistent enough to promise an improvement.

On the lossy path G showed 18.3% lower p99, 30.7% lower median maximum and 1.1% lower throughput for Hybrid versus WSSMux. Across all eight matched F and G tests, using identical durations, carrier counts and guest recovery settings, Hybrid delivered 5.59 versus 5.77 Mbps, 510 versus 601 ms p99, and 8.07 versus 8.31 CPU/Gbps. It won three of eight throughput pairs, five of eight p99 pairs and seven of eight CPU/Gbps pairs. The median rate of half-second stalls was 146 versus 178 per 10,000 but only four of eight pairs improved. These combined figures are supplementary. The dashboard shows the four-mode confirmation F only.

### Measurement and checks

189 attempts, 189 successful. Series A through C used three repetitions per arm. F used three, G used five, and D and E used four each, with reordered arms and independent seed groups. Medians require three successes. Failed runs are preserved and excluded from medians. The longest TestHybridSample time was 24.09 seconds. The Go and external limits were 110 and 120 seconds per sample. Linux go vet passed for smux and the network package. The first race link exhausted disk space. After compressing existing lab binaries and verifying their hashes, the race suites ran. One repeat of TestHybridCompactQueue failed its queue-full assertion. Observing an empty channel allowed the sender to collect further admissions before starting its first blocked write. The revised test reads the header and leaves one payload byte blocked before filling the queue. No production queue logic changed. A subsequent guest boot encountered an IO-APIC timer error before running tests. On reboot the short smux and selected network suites passed with no race report, including 111 consecutive passes of the corrected queue test. The scope, delivery and timeout tests passed 11 runs each. Nine tests skipped under short mode or missing scenario prerequisites, including carrier failure, path rejoin, shaper stress and health sampling. The failed test and guest logs are preserved separately from timed trials.

* CPU/Gbps counts process CPU cores per delivered Gbps for both peers plus the driver. Kernel cores use process system time. Calls/s use syscr and syscw from /proc/self/io. B/op and Alloc/op use Go runtime allocation counters. RSS was sampled during the run. Max is the median of run maxima, Worst the longest operation seen. Stall rates report median counts per 10,000 completed operations, and totals sum all successful runs. Retransmit and timeout counters combine both namespaces.
* The environment used QEMU WHPX with Linux 6.18.60, eight virtual CPUs, Go 1.26.12 and GOMAXPROCS 8 on an i7-11370H host. Each MPTCP socket required one established subflow. No physical multipath claims are made. Short synchronized trials and WHPX interrupt warnings limit the precision of small differences. The settings were fixed before each measurement. All modes used the same topology. Every mux carried TLS 1.3 with verified test certificates. Native MPTCP used plaintext with one socket per worker. In each light workload, 16 synchronized workers sent 100 messages per second each for four seconds. Echo throughput counts both directions. Each long-path test injected 5% loss and 46.5 ms delay with 2 ms jitter and a 60 Mbps ceiling per direction from startup. No external servers were involved.
* [Run-level results](https://github.com/dr-hoseyn/BackPack/blob/115d6460f88ddf7217f0577521c4523a1d214839/tools/hybrid/hybrid7-summary.json) and [configuration notes](README.md#light-traffic-tail-latency) accompany the report. Raw timings, scripts, hashes and failed attempts are preserved in the lab evidence archive.

## Paced CPU and long-delay loss

**Decision.** For the tested paced bursts, two carriers and the opt-in scheduler handoff reduced CPU at an identical offered rate. Higher p99 limits its use for latency-sensitive traffic. On a lossy link the CUBIC client improved throughput versus the prior BBR profile. A lower route floor reduced the longest observed stalls but raised timeout counts. WSSMux still had the best loss result. Keep the scheduler option disabled by default and leave the PR open. This test series changed only local source and disposable guests.

### Equal-rate tests on eight virtual CPUs

In series D every successful trial carried 8,000 verified echoes. Each of 16 workers issued 100 requests per second for five seconds. Traffic started at the same time on all workers. The rate counts both directions, including final drain. The 4 KiB and 512-byte loads have the same operation rate. Compare CPU/Gbps within each message size. CPU includes both peers and the driver.

The same candidate binary implemented every D and E arm. “Hybrid prior settings” reproduces the previous profile with the new switch off. It is not a separate binary comparison. The paced control uses two carriers without yielding. The candidate uses two with yielding enabled. Both use CUBIC on the dialing socket. The prior paced profile used eight with CUBIC. All other muxes in D use two. Native MPTCP has a separate connection for each worker and no TLS. The three muxes use verified TLS 1.3. All use one virtual link.

#### 4 KiB at about 105 Mbps

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | Read/s | Write/s | Kernel cores | B/op | Alloc/op |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Hybrid prior settings | 8 | cubic | 3/3 | 105.05 | 1.603 | 0.469 | 1.26 | 1.45 | 29.4 | 5033 | 3317 | 0.089 | 230.1 | 1.81 |
| Hybrid control | 2 | cubic | 3/3 | 105.04 | 1.399 | 0.473 | 0.80 | 1.75 | 24.9 | 2879 | 2737 | 0.084 | 153.3 | 1.15 |
| Hybrid | 2 | cubic | 3/3 | 105.05 | 1.288 | 0.513 | 0.73 | 0.80 | 25.0 | 2371 | 1839 | 0.071 | 154.2 | 0.95 |
| WSSMux | 2 | bbr | 3/3 | 105.05 | 1.535 | 0.543 | 30.76 | 47.79 | 24.6 | 3731 | 3365 | 0.086 | 145.9 | 1.54 |
| MPTCP TLS Mux | 2 | cubic | 3/3 | 105.05 | 1.364 | 0.453 | 1.15 | 1.56 | 23.7 | 2931 | 2758 | 0.079 | 93.8 | 1.13 |
| Native MPTCP | 16 | bbr | 3/3 | 105.04 | 1.006 | 0.371 | 0.70 | 1.45 | 20.5 | 6451 | 3253 | 0.084 | 10.9 | 0.02 |

Versus prior settings, CPU/Gbps changed by -19.7% and p99 by +9.2%. Against the two-carrier control the code change alone shifted CPU/Gbps by -7.9% and writes/s by -32.8%. Against MPTCP TLS Mux the CPU difference was -5.6%. Hybrid used the least CPU per Gbps among the encrypted modes. The gap versus TLS Mux came with higher p99 (0.513 versus 0.453 ms) and more allocated bytes per echo (154 versus 94). Native MPTCP carried no TLS or WebSocket overhead and used the least CPU overall.

#### 512 bytes at about 13 Mbps

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | Read/s | Write/s | Kernel cores | B/op | Alloc/op |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Hybrid prior settings | 8 | cubic | 3/3 | 13.13 | 11.150 | 0.419 | 0.88 | 0.95 | 27.4 | 5057 | 3260 | 0.078 | 133.1 | 1.79 |
| Hybrid control | 2 | cubic | 3/3 | 13.13 | 9.567 | 0.434 | 1.56 | 1.63 | 24.8 | 2716 | 2652 | 0.070 | 145.6 | 1.06 |
| Hybrid | 2 | cubic | 3/3 | 13.13 | 8.281 | 0.521 | 2.28 | 36.26 | 24.8 | 2043 | 1393 | 0.057 | 105.6 | 0.79 |
| WSSMux | 2 | bbr | 3/3 | 13.13 | 10.146 | 0.437 | 0.89 | 0.97 | 24.3 | 3192 | 3334 | 0.070 | 130.8 | 1.25 |
| MPTCP TLS Mux | 2 | cubic | 3/3 | 13.13 | 9.577 | 0.423 | 0.78 | 0.98 | 23.6 | 2777 | 2718 | 0.069 | 58.9 | 1.06 |
| Native MPTCP | 16 | bbr | 3/3 | 13.13 | 7.306 | 0.374 | 3.35 | 11.69 | 18.6 | 6465 | 3257 | 0.071 | 11.2 | 0.02 |

Versus prior settings, CPU/Gbps changed by -25.7% and p99 by +24.4%. Against the two-carrier control, CPU/Gbps changed by -13.4% and writes/s by -47.5%. Against MPTCP TLS Mux the CPU difference was -13.5%. The candidate's run maxima were 36.26, 2.28 and 1.05 ms. The outlying run reported no GC cycle, TCP timeout or retransmission. The counter data cannot identify the cause of the delay. Against TLS Mux, p99 was 0.521 versus 0.423 ms. For latency-sensitive short messages, retaining the two-carrier control avoids most of the p99 increase at the cost of more CPU.

### Long path at 93 ms RTT with 5% loss from startup

Series E uses eight carriers per encrypted transport, 16 workers, 4 KiB echoes and an eight-second measurement window. Loss starts before the first handshake. Each direction has 46.5 ms delay, 2 ms jitter and a 60 Mbps ceiling. Four seed pairs are shared across arms, derived from 81 through 84. Differences in segmentation and scheduling preclude matching individual packet drops.

The prior profile used BBR on the dialing socket with a 40 ms route floor. The Hybrid control used CUBIC with 40 ms. The candidate used CUBIC with 10 ms. The same 10 ms floor applied to WSSMux, MPTCP TLS Mux and native MPTCP. The new sender feature stayed off for all E trials. The Linux route setting is not a tunnel feature. There was no global sysctl or application timeout change in the final comparison.

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | ≥500 ms per 10k | ≥500 ms total | ≥1s total | RTO | Spurious RTO | Retransmits |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Hybrid prior settings | 8 | bbr | 4/4 | 5.20 | 6.427 | 555.595 | 899.81 | 3143.47 | 27.3 | 153.81 | 46 | 3 | 15.5 | 5.0 | 197.5 |
| Hybrid control | 8 | cubic | 4/4 | 5.76 | 5.980 | 520.655 | 814.14 | 1246.08 | 27.3 | 149.65 | 50 | 4 | 16.0 | 6.5 | 230.0 |
| Hybrid | 8 | cubic | 4/4 | 5.74 | 6.093 | 538.298 | 777.93 | 823.74 | 27.3 | 139.55 | 40 | 0 | 31.5 | 13.5 | 237.5 |
| WSSMux | 8 | bbr | 4/4 | 6.13 | 5.889 | 483.691 | 634.69 | 751.37 | 27.1 | 64.72 | 21 | 0 | 27.0 | 14.5 | 234.5 |
| MPTCP TLS Mux | 8 | cubic | 4/4 | 5.73 | 5.817 | 537.317 | 920.20 | 1093.96 | 25.1 | 157.41 | 44 | 1 | 31.0 | 12.5 | 233.0 |
| Native MPTCP | 16 | bbr | 4/4 | 4.91 | 4.065 | 499.623 | 891.92 | 2258.26 | 20.5 | 102.42 | 29 | 2 | 38.0 | 9.5 | 247.0 |

The candidate delivered 10.2% more Mbps than the prior settings, with 5.2% less CPU per Gbps, a 3.1% lower p99 and a 13.5% lower median maximum. Half-second stalls fell from 153.81 to 139.55 per 10,000 echoes (−9.3%). There were 40 such operations in four runs. No candidate echo took a full second and the worst measured delay was 824 ms, versus 3.14 seconds under prior settings. The maximum improved in only two of four matched pairs. Four short runs do not establish an upper bound.

CUBIC at 40 ms alone delivered 5.76 Mbps and a lower median p99 than CUBIC at 10 ms. Reducing the floor further cut the median half-second rate by 6.7% relative to the CUBIC control, but only two seed pairs improved. TCP timeouts increased from 16 to 31.5 and spurious timeouts from 6.5 to 13.5. Relative to prior settings, retransmissions rose by 20.3%. These trade-offs do not support a universal 10 ms recommendation.

WSSMux led on rate and stalled about half as often. Hybrid and TLS Mux were effectively tied on throughput and p99. Hybrid's worst stall was shorter, but TLS Mux used less CPU. The application cannot prevent drops introduced by the path. Do not attribute loss recovery to the scheduling switch.

### Consistency across repetitions

Counts below show how many matched successful repetitions favored the candidate for each metric. Ties do not count as wins. “Pace” means 4 KiB and “small” means 512 bytes. For both, the candidate used less CPU/Gbps than TLS Mux in all three repetitions but also had higher p99 in all three. No half-second stalls occurred in the fixed-rate trials. These are descriptive comparisons, not significance tests.

| Load | Compare Hybrid to | Pairs | Lower CPU/Gbps | Lower p99 | Lower ≥500 ms rate | Lower maximum | Higher Mbps |
|---|---|---:|---:|---:|---:|---:|---:|
| pace | Hybrid prior settings | 3 | 3 | 0 | — | 3 | — |
| pace | Hybrid control | 3 | 3 | 1 | — | 2 | — |
| pace | WSSMux | 3 | 3 | 3 | — | 3 | — |
| pace | MPTCP TLS Mux | 3 | 3 | 0 | — | 3 | — |
| pace | Native MPTCP | 3 | 0 | 0 | — | 1 | — |
| small | Hybrid prior settings | 3 | 3 | 0 | — | 0 | — |
| small | Hybrid control | 3 | 3 | 0 | — | 1 | — |
| small | WSSMux | 3 | 3 | 0 | — | 0 | — |
| small | MPTCP TLS Mux | 3 | 3 | 0 | — | 0 | — |
| small | Native MPTCP | 3 | 0 | 0 | — | 2 | — |
| long | Hybrid prior settings | 4 | 3 | 3 | 3 | 2 | 4 |
| long | Hybrid control | 4 | 1 | 2 | 2 | 3 | 3 |
| long | WSSMux | 4 | 1 | 1 | 1 | 1 | 1 |
| long | MPTCP TLS Mux | 4 | 1 | 2 | 2 | 3 | 2 |
| long | Native MPTCP | 4 | 0 | 0 | 1 | 2 | 4 |

### What the controlled trials showed

**A. Carrier width and congestion choice.** The previous build at 0898b50c provided the starting measurements. Decreasing width from eight to two reduced read calls from about 5,036 to 2,844 per second but raised p99. CUBIC cut median half-second stall frequency on the longer path, yet its single worst echo took 2.92 s. The separate quick ACK trial kept BBR.

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | Read/s | Write/s | Kernel cores | B/op | Alloc/op |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Control | 2 | cubic | 3/3 | 105.09 | 1.432 | 0.588 | 1.58 | 12.80 | 25.1 | 2844 | 2729 | 0.081 | 227.7 | 1.18 |
| Control | 4 | cubic | 3/3 | 105.09 | 1.506 | 0.438 | 0.79 | 2.84 | 25.2 | 3918 | 3124 | 0.086 | 215.1 | 1.47 |
| Control | 8 | cubic | 3/3 | 105.10 | 1.573 | 0.467 | 0.82 | 7.44 | 27.4 | 5036 | 3323 | 0.081 | 312.3 | 1.84 |

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | ≥500 ms per 10k | ≥500 ms total | ≥1s total | RTO | Spurious RTO | Retransmits |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Control | 8 | bbr | 3/3 | 5.08 | 10.310 | 580.913 | 644.32 | 644.82 | 27.3 | 276.13 | 37 | 0 | 12.0 | 1.0 | 167.0 |
| BBR + quick ACK | 8 | bbr | 3/3 | 5.14 | 9.314 | 546.600 | 693.33 | 1799.01 | 25.3 | 139.44 | 22 | 2 | 9.0 | 2.0 | 172.0 |
| CUBIC | 8 | cubic | 3/3 | 5.59 | 9.482 | 501.431 | 1241.85 | 2918.15 | 25.3 | 110.09 | 20 | 4 | 8.0 | 1.0 | 172.0 |

**B. Unrestricted scheduling experiment.** On an empty queue, one scheduling turn lets other runnable writers submit work for the existing framed batch. With eight carriers the reduction in write calls did not offset scheduler overhead. CPU/Gbps rose from 1.594 to 1.675. With two carriers it fell from 1.395 to 1.286. This observation motivated limiting the feature to the tested range of 8 to 16 registered streams per carrier. There is no timer, retry, new buffer lease or extra worker. The sender only yields when a PSH payload exceeds 256 bytes and two frames of that size would fit in a 16 KiB batch. The control path, large writes and high fan-out retain the preceding behavior.

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | Read/s | Write/s | Kernel cores | B/op | Alloc/op |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Control | 2 | cubic | 3/3 | 105.09 | 1.395 | 0.487 | 0.82 | 17.43 | 25.0 | 2840 | 2726 | 0.079 | 178.8 | 1.16 |
| Yield | 2 | cubic | 3/3 | 105.09 | 1.286 | 0.554 | 1.49 | 2.19 | 24.8 | 2312 | 1810 | 0.068 | 184.2 | 0.97 |
| Control | 4 | cubic | 3/3 | 105.09 | 1.552 | 0.633 | 2.44 | 10.26 | 27.2 | 3870 | 3126 | 0.085 | 220.1 | 1.47 |
| Yield | 4 | cubic | 3/3 | 105.09 | 1.518 | 0.608 | 1.16 | 25.32 | 27.1 | 3385 | 2220 | 0.087 | 195.2 | 1.26 |
| Control | 8 | cubic | 3/3 | 105.09 | 1.594 | 0.508 | 1.44 | 1.74 | 29.4 | 4993 | 3317 | 0.082 | 318.3 | 1.83 |
| Yield | 8 | cubic | 3/3 | 105.09 | 1.675 | 0.623 | 0.95 | 1.94 | 29.4 | 4708 | 2720 | 0.089 | 327.8 | 1.72 |

With CUBIC and the 40 ms floor, quick ACK reduced the median frequency of half-second waits, but the three trials had 30 such echoes overall versus 24 on the control. Linear backoff for thin streams did not lower the median frequency. Neither experiment entered the final comparison.

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | ≥500 ms per 10k | ≥500 ms total | ≥1s total | RTO | Spurious RTO | Retransmits |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| CUBIC | 8 | cubic | 3/3 | 5.62 | 5.896 | 524.039 | 658.39 | 901.89 | 27.3 | 195.73 | 24 | 0 | 10.0 | 3.0 | 180.0 |
| CUBIC + quick ACK | 8 | cubic | 3/3 | 5.81 | 6.143 | 501.855 | 657.87 | 1299.51 | 27.3 | 125.22 | 30 | 2 | 17.0 | 7.0 | 186.0 |
| CUBIC + thin linear | 8 | cubic | 3/3 | 5.48 | 6.182 | 545.826 | 651.05 | 825.46 | 27.3 | 236.36 | 33 | 0 | 14.0 | 5.0 | 178.0 |

**C. Restricted scheduling and timer screen.** A single carrier saved more CPU but the median p99 with yielding was 0.850 ms, versus 0.510 ms with two carriers. Two also avoid concentrating every logical stream on one socket. These trials informed the D configuration.

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | Read/s | Write/s | Kernel cores | B/op | Alloc/op |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Control | 1 | cubic | 3/3 | 105.05 | 1.188 | 0.582 | 1.13 | 1.54 | 22.7 | 1853 | 2072 | 0.067 | 153.9 | 0.91 |
| Yield | 1 | cubic | 3/3 | 105.05 | 1.057 | 0.850 | 3.97 | 19.45 | 24.6 | 1497 | 1470 | 0.055 | 132.7 | 0.77 |
| Control | 2 | cubic | 3/3 | 105.05 | 1.389 | 0.507 | 1.29 | 19.18 | 25.0 | 2849 | 2736 | 0.083 | 147.3 | 1.13 |
| Yield | 2 | cubic | 3/3 | 105.04 | 1.287 | 0.510 | 0.85 | 0.96 | 24.9 | 2388 | 1846 | 0.072 | 161.5 | 0.96 |

Earlier retransmission can cost additional timeouts. The 10 ms floor reduced median half-second waits and the median maximum in this screen, but the median number of spurious timeouts increased from 5 to 13. E retested the choice with new seeds and longer runs.

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | ≥500 ms per 10k | ≥500 ms total | ≥1s total | RTO | Spurious RTO | Retransmits |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 40 ms | 8 | cubic | 3/3 | 5.26 | 6.066 | 578.697 | 945.42 | 1195.35 | 27.3 | 189.47 | 30 | 1 | 13.0 | 5.0 | 178.0 |
| 20 ms | 8 | cubic | 3/3 | 5.44 | 6.305 | 529.348 | 855.56 | 924.83 | 27.3 | 156.56 | 28 | 0 | 22.0 | 10.0 | 197.0 |
| 10 ms | 8 | cubic | 3/3 | 5.67 | 6.010 | 540.015 | 713.48 | 970.45 | 27.4 | 144.40 | 27 | 0 | 23.0 | 13.0 | 190.0 |

### Independent check of immediate ACKs (F)

With CUBIC and the 40 ms route floor held fixed, four additional paired runs varied only the route quick ACK setting on both ends. They reused the final loss seeds. The control was rerun in F and the order reversed across repetitions. No system-wide setting changed. Interpret this as a separate Hybrid-only diagnostic, not an extra candidate inserted into the main four-mode table.

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | ≥500 ms per 10k | ≥500 ms total | ≥1s total | RTO | Spurious RTO | Retransmits |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Hybrid control | 8 | cubic | 4/4 | 5.47 | 6.112 | 543.804 | 862.81 | 1222.34 | 27.3 | 158.94 | 46 | 1 | 16.0 | 7.0 | 233.5 |
| CUBIC + quick ACK | 8 | cubic | 4/4 | 5.58 | 6.137 | 555.710 | 820.41 | 1053.98 | 27.4 | 184.53 | 49 | 1 | 23.5 | 9.5 | 239.0 |

The median maximum fell from 863 to 820 ms, but half-second stalls increased from 159 to 185 per 10,000 and p99 rose from 544 to 556 ms. Quick ACK did not reproduce its earlier median stall-rate improvement. Leave it out of the selected profile.

### Validation and interpretation

134 attempts, 134 successful. All samples, including failures, are retained. The longest recorded TestHybridSample duration was 14.53 seconds. The Go and external guards were 110 and 120 seconds per attempt. Each group has three attempts except E and F with four. Failed trials are counted and excluded from performance medians. A median needs three successful runs. Linux go vet passed for smux and the network package. The Linux race detector reported no race in the short smux and selected network suites. Each new scope, concurrent delivery and timeout test passed 11 runs including the ten-repeat subset. The timeout test reads only the header, expires the write, immediately overwrites the caller's buffer and checks the original payload through the peer. Nine cases were skipped in the race guest, including 8 GiB transfers, concurrent shaper stress, dedicated carrier failure, path rejoin, health-cost and live namespace tests. This series did not revalidate those scenarios. The separately timed samples ran without race instrumentation.

* Every table shows medians except the two stall totals and worst observed operation. Max is the median of each run's maximum. Stall rates use each run's completed operation count and cover all operations. A rate can improve while the worst single delay grows. CPU/Gbps is process CPU cores per delivered Gbps. Kernel cores use process system time. Reads and writes come from /proc/self/io. RSS is sampled mid-run. RTO and retransmission counters combine both namespaces. Spurious RTO is the kernel TCPSpuriousRTOs counter. It does not classify every retransmission.
* Hardware and software were QEMU WHPX with no external NIC, a single veth pair between fresh client and server namespaces, Linux 6.18.60, eight virtual CPUs, Go 1.26.12 and GOMAXPROCS 8. One established subflow was required per MPTCP socket. The guest used an i7-11370H host. The short trials, host scheduling, WHPX warnings and synchronized traffic limit extrapolation to physical links and independent arrivals. The test did not simulate physical multipath or switch production routes.
* Carrier counts and client algorithm choices were specified before each trial. Client CC is read back on the actual mux sockets or first native socket. Server-side congestion choices were not measured. The compact queue and previous short-write and window experiments remained enabled for Hybrid. Laboratory assignments are static. More streams can be registered than actively writing.
* [Per-run metrics](https://github.com/dr-hoseyn/BackPack/blob/115d6460f88ddf7217f0577521c4523a1d214839/tools/hybrid/hybrid6-summary.json) and [switch documentation](README.md#paced-traffic-and-high-delay-loss-experiments) accompany this report. The evidence archive preserves guest scripts, raw measurements, failed attempts, binary hashes and the independent analyzer.

## Adaptive sender queue and per-dial congestion choice

**Decision.** Keep both controls optional. The memory reduction is repeatable. No single configuration leads every transport on throughput, tail latency, memory and CPU. No live machines, kernel defaults or deployment settings were changed. The evidence applies to one isolated virtual link. Leave the PR open.

### Final comparison

Prior Hybrid uses the 90832098 binary with the short-write and growth flags. Candidate Hybrid uses those same flags plus the compact queue. The client requests CUBIC for clean echo, paced echo and download, and BBR for the 5% loss experiment. This is explicit profile selection. There is no automatic classification. The clean and loss cases use eight carriers for every mux. The download uses three. Plain native MPTCP uses one connection per worker. The requested algorithm is a hint. Client CC is read back from every mux client socket before the measurement, or just the first native socket. The previous binary did not record this value. Server congestion algorithms were not instrumented.

* **Clean echo.** Candidate rate changed by +23.7% versus the previous build. Its p99 changed by -22.9% and CPU per delivered Gbps by -16.2%. The candidate and MPTCP TLS Mux were separated by just 0.17 Mbps. WSSMux used less CPU per Gbps. The congestion screen below suggests the choice of client algorithm accounts for much of the clean-link gain.
* **5% loss.** Median RSS changed by -37.2% and throughput by -1.4%. The median maximum fell from 242 to 218 ms, but the worst observed Hybrid echo increased from 295 to 441 ms. Neither Hybrid group recorded a half-second stall. WSSMux had slightly more throughput and a lower p99 than Hybrid. TLS Mux recorded two half-second stalls but had the lowest CPU/Gbps among encrypted transports. Neither the 40 ms route floor nor the chosen client hint guarantees short recovery.
* **Download.** Delivered Mbps changed by -0.3% and CPU/Gbps by -3.2%. WSSMux still had the best rate and p99. Hybrid used 21.5% fewer CPU cores per Gbps than TLS Mux at a 0.6% lower delivered rate. The absolute CPU measurement includes both ends. This comparison alone cannot establish equal-rate savings.
* **Matched offered rate.** The paced workload issued exactly 6,400 verified 4 KiB echoes in every run. Throughput includes the final drain. At about 105.1 Mbps the candidate used 12.4% more CPU/Gbps than MPTCP TLS Mux and 8.1% more than WSSMux. Neither request pacing nor client algorithm selection closed that gap.
* **High concurrency.** At 50k, throughput rose 9.5% and CPU/Gbps fell 8.6% with about 6.26 cores in use on both builds. RSS fell 15.3% and the median half-second stall rate dropped from 1,942 to 1,420 per 10,000 echoes. However, p99 rose 1.1% and the single longest echo rose from 1.93 to 2.11 s. At 10k on two carriers the expanded queue was within 0.9% of prior throughput, with a 6.1% lower p99 but a 14.3% higher median maximum. This test compares the two Hybrid builds only.

The main matrices report medians across three repetitions. The long-link holdout below used four attempts per arm. Max is the median of each run's longest measured operation. The final column is a total across the successful repetitions. CPU/Gbps includes both peers and the driver. B/op is cumulative Go allocation per completed operation. RSS is a mid-run sample, not the peak. The smaller queue can reduce resident storage while allocation per operation increases.

#### Clean 4 KiB echo

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | RSS MiB | B/op | ≥500 ms |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Prior Hybrid | 8 | unrecorded | 3/3 | 68.53 | 5.043 | 17.38 | 21.96 | 45.3 | 273.0 | 0 |
| Hybrid | 8 | cubic | 3/3 | 84.77 | 4.226 | 13.40 | 21.39 | 27.4 | 185.9 | 0 |
| Native MPTCP | 16 | bbr | 3/3 | 57.99 | 2.284 | 20.46 | 24.79 | 20.6 | 18.7 | 0 |
| MPTCP TLS Mux | 8 | cubic | 3/3 | 84.61 | 4.131 | 13.56 | 21.13 | 24.2 | 111.5 | 0 |
| WSSMux | 8 | bbr | 3/3 | 83.17 | 3.902 | 14.07 | 20.77 | 25.2 | 195.8 | 0 |

#### 4 KiB echo under 5% loss

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | RSS MiB | B/op | ≥500 ms |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Prior Hybrid | 8 | unrecorded | 3/3 | 41.86 | 5.497 | 93.58 | 242.29 | 43.3 | 500.5 | 0 |
| Hybrid | 8 | bbr | 3/3 | 41.29 | 5.724 | 94.94 | 217.88 | 27.2 | 602.0 | 0 |
| Native MPTCP | 16 | bbr | 3/3 | 39.80 | 2.995 | 120.57 | 417.95 | 20.7 | 25.0 | 0 |
| MPTCP TLS Mux | 8 | cubic | 3/3 | 39.18 | 5.406 | 101.33 | 225.96 | 24.3 | 196.8 | 2 |
| WSSMux | 8 | bbr | 3/3 | 41.73 | 5.696 | 93.24 | 409.01 | 25.1 | 306.8 | 0 |

#### Continuous verified download at 93 ms RTT

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | RSS MiB | B/op | ≥500 ms |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Prior Hybrid | 3 | unrecorded | 3/3 | 444.93 | 0.634 | 156.50 | 292.49 | 37.3 | 584.1 | 0 |
| Hybrid | 3 | cubic | 3/3 | 443.69 | 0.613 | 156.57 | 261.33 | 29.3 | 640.3 | 0 |
| Native MPTCP | 16 | bbr | 3/3 | 301.96 | 0.624 | 467.47 | 1616.44 | 20.8 | 307.4 | 109 |
| MPTCP TLS Mux | 3 | cubic | 3/3 | 446.45 | 0.781 | 159.93 | 281.16 | 26.1 | 449.2 | 0 |
| WSSMux | 3 | bbr | 3/3 | 455.03 | 0.817 | 146.42 | 238.40 | 29.0 | 605.2 | 0 |

#### Paced echo at a common offered rate

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | RSS MiB | B/op | ≥500 ms |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Prior Hybrid | 8 | unrecorded | 3/3 | 105.08 | 2.152 | 0.83 | 4.08 | 45.3 | 331.6 | 0 |
| Hybrid | 8 | cubic | 3/3 | 105.08 | 2.181 | 0.85 | 2.54 | 29.4 | 307.8 | 0 |
| Native MPTCP | 16 | bbr | 3/3 | 105.09 | 1.268 | 0.51 | 0.87 | 20.5 | 13.9 | 0 |
| MPTCP TLS Mux | 8 | cubic | 3/3 | 105.09 | 1.941 | 0.75 | 4.53 | 26.2 | 108.7 | 0 |
| WSSMux | 8 | bbr | 3/3 | 105.10 | 2.017 | 0.78 | 1.73 | 27.1 | 155.5 | 0 |

### Cold start with a 93 ms RTT and 5% loss (I)

Both directions had 46.5 ms delay with 2 ms jitter, a 60 Mbps ceiling, a 40 ms route floor and loss from the first packet. Each arm ran with seeds derived from 14 through 17 and a six-second measurement window after connection setup. Both Hybrid widths used BBR on the dialing side. Each worker used one logical stream. The wide arm dedicates a carrier per stream. Setup failures count against reliability even when they produce no throughput result. A median needs at least three successful measurements.

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | RSS MiB | B/op | ≥500 ms |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Hybrid wide | 16 | bbr | 4/4 | 4.94 | 10.669 | 562.09 | 747.97 | 30.5 | 3308.3 | 41 |
| Hybrid | 8 | bbr | 4/4 | 5.24 | 10.149 | 571.96 | 869.68 | 25.4 | 2656.2 | 30 |
| Native MPTCP | 16 | bbr | 4/4 | 5.05 | 6.819 | 571.42 | 1230.43 | 20.5 | 138.5 | 41 |
| MPTCP TLS Mux | 8 | cubic | 4/4 | 5.55 | 8.569 | 564.33 | 744.32 | 24.2 | 601.0 | 39 |
| WSSMux | 8 | bbr | 4/4 | 5.65 | 9.096 | 573.90 | 974.53 | 27.0 | 1336.4 | 45 |

Eight Hybrid carriers had the lowest median rate of half-second echoes (150 per 10,000, against 200 for WSSMux and 206 for TLS Mux). The longest Hybrid echo still took 1.25 seconds. TLS Mux had a lower p99, a lower median maximum and higher throughput than the eight-carrier Hybrid. Increasing Hybrid to 16 carriers cut the median maximum by 14.0% but reduced throughput by 5.6% and raised the half-second rate to 216 per 10,000. Favor eight for this traffic mix. Neither width eliminated prolonged stalls.

### Fan-out and overload

Fifty thousand logical streams shared 64 carriers. Ten thousand shared only two to expose a saturated admission queue. Both use unshaped 64-byte echoes. A carrier starts with a 1,024-entry channel and upgrades once it reaches 1,024 registered streams and the sender can acquire the admission lock without blocking. This threshold matches the starting capacity. The sole consumer transfers outstanding items in order. The sender drains the old queue and retries if producers hold the lock. The old queue stays in service until the transition. Per-stripe capacity, deadlines, cancellation, ownership and result delivery are unchanged. No shrinking or background worker was added. This policy restores the previous size under concentrated load. It does not impose a new limit on registered streams.

**Final adaptive queue (H)**

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | RSS MiB | B/op | ≥500 ms |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Prior Hybrid 50k | 64 | unrecorded | 3/3 | 137.40 | 45.706 | 986.16 | 1891.71 | 916.2 | 93.7 | 323070 |
| Hybrid 50k | 64 | bbr | 3/3 | 150.50 | 41.784 | 996.65 | 1657.35 | 776.0 | 87.0 | 290729 |
| Prior Hybrid 10k | 2 | unrecorded | 3/3 | 149.70 | 39.658 | 103.63 | 170.11 | 175.6 | 27.7 | 0 |
| Hybrid 10k | 2 | bbr | 3/3 | 148.45 | 40.738 | 97.27 | 194.42 | 175.9 | 26.7 | 0 |

**Discarded fixed queue (C)**

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | RSS MiB | B/op | ≥500 ms |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Prior Hybrid 50k | 64 | unrecorded | 3/3 | 159.35 | 38.847 | 1000.58 | 1388.75 | 914.2 | 81.3 | 289284 |
| Fixed compact 50k | 64 | unrecorded | 3/3 | 155.06 | 40.152 | 702.38 | 1722.05 | 774.0 | 85.8 | 242301 |
| Prior Hybrid 10k | 2 | unrecorded | 3/3 | 136.23 | 37.891 | 117.27 | 231.64 | 175.6 | 29.8 | 0 |
| Fixed compact 10k | 2 | unrecorded | 3/3 | 73.59 | 43.388 | 202.52 | 352.45 | 169.7 | 53.2 | 0 |

The small fixed queue reduced RSS but cut throughput from 136.23 to 73.59 Mbps with 5,000 streams per carrier. That regression prompted the one-time expansion. Compare variants within each run. VM scheduling varied across runs.

### CPU, allocation and stall diagnostics

Read and write call rates use process-wide syscr and syscw in /proc/self/io. Kernel cores are process system time from getrusage divided by wall time. These counters include the driver and exclude unattributed interrupt work. GC cycles cover the measurement interval only. The last column is the worst operation in any successful run, in contrast to the median maxima above. The timeout counter combines the two namespaces. In the download, Hybrid made about 1,303 write calls/s versus 4,546 for TLS Mux at similar payload rates. Hybrid also used fewer kernel cores (0.137 versus 0.171). At a common paced rate, writes were much closer (3,301 versus 3,253) and Hybrid allocated about 308 versus 109 bytes per operation. These counters identify where the savings occur without attributing all CPU differences to any one call. Median measured GC cycles were zero for both in those short tests. This pass did not remeasure mutex wait profiles.

| Profile | Arm | Cores | Kernel cores | Read calls/s | Write calls/s | Allocs/op | GC cycles | TCP timeouts | ≥500 ms per 10k | Worst ms |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| clean | Prior Hybrid | 0.346 | 0.203 | 8391.4 | 2419.4 | 4.029 | 0.0 | 0.0 | 0.00 | 68.24 |
| clean | Hybrid | 0.358 | 0.209 | 10302.2 | 2992.1 | 3.991 | 0.0 | 0.0 | 0.00 | 21.43 |
| clean | Native MPTCP | 0.132 | 0.102 | 7094.5 | 2666.1 | 0.037 | 0.0 | 0.0 | 0.00 | 51.48 |
| clean | MPTCP TLS Mux | 0.348 | 0.209 | 8726.3 | 3011.3 | 3.368 | 0.0 | 0.0 | 0.00 | 25.48 |
| clean | WSSMux | 0.325 | 0.193 | 8924.2 | 2944.9 | 3.529 | 0.0 | 0.0 | 0.00 | 22.27 |
| drop | Prior Hybrid | 0.235 | 0.130 | 5030.3 | 1476.3 | 3.977 | 0.0 | 36.0 | 0.00 | 295.47 |
| drop | Hybrid | 0.236 | 0.123 | 4920.8 | 1458.3 | 3.975 | 0.0 | 32.0 | 0.00 | 441.20 |
| drop | Native MPTCP | 0.120 | 0.088 | 5190.3 | 1829.6 | 0.050 | 0.0 | 85.0 | 0.00 | 465.83 |
| drop | MPTCP TLS Mux | 0.210 | 0.125 | 4798.3 | 1428.0 | 3.841 | 0.0 | 37.0 | 0.00 | 859.07 |
| drop | WSSMux | 0.235 | 0.125 | 4674.2 | 1519.4 | 3.480 | 0.0 | 29.0 | 0.00 | 431.54 |
| pace | Prior Hybrid | 0.226 | 0.112 | 4875.4 | 3310.8 | 1.796 | 0.0 | 0.0 | 0.00 | 8.71 |
| pace | Hybrid | 0.229 | 0.113 | 4850.7 | 3300.8 | 1.801 | 0.0 | 0.0 | 0.00 | 5.55 |
| pace | Native MPTCP | 0.133 | 0.109 | 6453.0 | 3255.8 | 0.031 | 0.0 | 0.0 | 0.00 | 5.72 |
| pace | MPTCP TLS Mux | 0.204 | 0.104 | 4959.4 | 3252.9 | 1.762 | 0.0 | 0.0 | 0.00 | 15.37 |
| pace | WSSMux | 0.212 | 0.101 | 5041.6 | 3351.0 | 1.827 | 0.0 | 0.0 | 0.00 | 8.53 |
| wan | Prior Hybrid | 0.282 | 0.133 | 4675.0 | 1323.1 | 3.180 | 0.0 | 0.0 | 0.00 | 295.08 |
| wan | Hybrid | 0.274 | 0.137 | 4525.0 | 1303.2 | 3.006 | 0.0 | 0.0 | 0.00 | 295.61 |
| wan | Native MPTCP | 0.173 | 0.134 | 10808.4 | 695.3 | 0.062 | 0.0 | 0.0 | 73.39 | 2842.76 |
| wan | MPTCP TLS Mux | 0.348 | 0.171 | 6834.0 | 4545.9 | 4.009 | 0.0 | 0.0 | 0.00 | 325.87 |
| wan | WSSMux | 0.368 | 0.184 | 7049.8 | 4764.8 | 4.160 | 0.0 | 0.0 | 0.00 | 239.18 |
| fan | Prior Hybrid | 6.259 | 0.257 | 1032.9 | 4813.7 | 0.686 | 0.0 | 0.0 | 1941.67 | 1930.65 |
| fan | Hybrid | 6.259 | 0.250 | 1131.9 | 5259.9 | 0.641 | 0.0 | 0.0 | 1419.96 | 2111.71 |
| pressure | Prior Hybrid | 5.782 | 0.257 | 451.8 | 5029.3 | 0.217 | 0.0 | 0.0 | 0.00 | 174.73 |
| pressure | Hybrid | 6.048 | 0.243 | 435.6 | 5011.8 | 0.217 | 0.0 | 0.0 | 0.00 | 233.15 |
| long | Hybrid wide | 0.052 | 0.025 | 741.0 | 174.9 | 6.575 | 0.0 | 12.0 | 215.91 | 1105.66 |
| long | Hybrid | 0.052 | 0.027 | 711.8 | 181.3 | 5.143 | 0.0 | 11.0 | 150.19 | 1252.56 |
| long | Native MPTCP | 0.034 | 0.023 | 849.7 | 293.1 | 0.300 | 0.0 | 10.0 | 213.55 | 3274.85 |
| long | MPTCP TLS Mux | 0.047 | 0.024 | 625.6 | 194.3 | 4.790 | 0.0 | 10.0 | 205.64 | 955.72 |
| long | WSSMux | 0.052 | 0.025 | 646.9 | 195.0 | 4.907 | 0.0 | 12.5 | 200.14 | 3674.37 |

### Controlled screens

**Client congestion algorithm (E)**

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | RSS MiB | B/op | ≥500 ms |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| BBR 0% | 8 | bbr | 3/3 | 67.93 | 5.016 | 20.12 | 28.60 | 29.4 | 365.4 | 0 |
| CUBIC 0% | 8 | cubic | 3/3 | 84.28 | 4.718 | 14.40 | 22.30 | 27.5 | 256.8 | 0 |
| BBR 5% | 8 | bbr | 3/3 | 42.44 | 5.060 | 90.01 | 169.67 | 29.4 | 448.2 | 0 |
| CUBIC 5% | 8 | cubic | 3/3 | 39.71 | 5.375 | 100.18 | 222.94 | 27.4 | 560.1 | 0 |
| BBR download | 3 | bbr | 3/3 | 444.25 | 0.542 | 153.82 | 263.17 | 29.2 | 613.2 | 0 |
| CUBIC download | 3 | cubic | 3/3 | 447.13 | 0.530 | 155.71 | 241.79 | 30.8 | 562.7 | 0 |

A diagnostic build requested one algorithm for the trial, with the expandable queue and the same carrier count in each pair. The two clean medians differed by 24.1%. BBR handled 5% loss better than CUBIC in this screen. The final implementation confines the new hint to strict WSSMux data dials. It leaves the global TCP setting, control connections, other transports and listeners alone. The hint is evaluated once per new connection, never on a frame write.

**Window size and width in downloads (A)**

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | RSS MiB | B/op | ≥500 ms |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1024 KiB | 3 | unrecorded | 3/3 | 447.46 | 0.655 | 156.07 | 290.64 | 37.2 | 561.3 | 0 |
| 1024 KiB | 4 | unrecorded | 3/3 | 447.95 | 0.654 | 233.79 | 436.43 | 39.4 | 533.3 | 7 |
| 1024 KiB | 8 | unrecorded | 3/3 | 395.76 | 0.736 | 337.02 | 1049.06 | 55.4 | 539.8 | 54 |
| 640 KiB | 8 | unrecorded | 3/3 | 433.92 | 0.671 | 253.36 | 1036.69 | 53.4 | 600.8 | 30 |
| 512 KiB | 8 | unrecorded | 3/3 | 433.80 | 0.697 | 158.62 | 782.12 | 55.3 | 586.6 | 20 |

Smaller stream credit reduced p99 at width eight but lagged three carriers in maximum latency and throughput. At 1 MiB, four carriers added only 0.49 Mbps versus three, while p99 increased from 156 to 234 ms. Keep three for this download workload. There is no measured reason to impose the 512 KiB window on all streams.

**Queue and buffer ownership screen (B)**

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | RSS MiB | B/op | ≥500 ms |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Prior Hybrid 0% | 8 | unrecorded | 3/3 | 68.99 | 3.834 | 17.32 | 22.90 | 45.3 | 198.3 | 0 |
| Fixed compact 0% | 8 | unrecorded | 3/3 | 68.39 | 5.005 | 17.47 | 22.89 | 29.1 | 269.2 | 0 |
| Compact + owned 0% | 8 | unrecorded | 3/3 | 68.79 | 4.917 | 17.20 | 21.63 | 27.3 | 295.6 | 0 |
| Prior Hybrid 1% | 8 | unrecorded | 3/3 | 61.04 | 5.227 | 40.19 | 89.98 | 45.3 | 425.8 | 0 |
| Fixed compact 1% | 8 | unrecorded | 3/3 | 62.25 | 4.757 | 38.47 | 97.21 | 27.3 | 438.2 | 0 |
| Compact + owned 1% | 8 | unrecorded | 3/3 | 61.50 | 5.035 | 39.52 | 103.46 | 29.3 | 528.9 | 0 |
| Prior Hybrid 5% | 8 | unrecorded | 3/3 | 42.31 | 4.823 | 90.59 | 212.87 | 45.3 | 525.7 | 0 |
| Fixed compact 5% | 8 | unrecorded | 3/3 | 41.70 | 5.362 | 93.94 | 207.91 | 27.3 | 678.6 | 0 |
| Compact + owned 5% | 8 | unrecorded | 3/3 | 42.81 | 4.740 | 92.22 | 213.08 | 27.2 | 692.0 | 0 |

The additional owned-buffer path for medium frames did not give consistent gains. It was removed. The fixed queue screen below isolates the smaller initial queue without changing the congestion hint. It is an intermediate build. Its CPU results varied by workload.

### Intermediate fixed queue versus peers (D)

#### Clean 4 KiB echo

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | RSS MiB | B/op | ≥500 ms |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Prior Hybrid | 8 | unrecorded | 3/3 | 68.84 | 4.068 | 17.22 | 22.89 | 43.4 | 160.8 | 0 |
| Fixed compact | 8 | unrecorded | 3/3 | 68.65 | 4.755 | 17.38 | 21.72 | 27.2 | 265.2 | 0 |
| Native MPTCP | 16 | unrecorded | 3/3 | 57.91 | 2.336 | 19.61 | 22.49 | 20.9 | 16.5 | 0 |
| MPTCP TLS Mux | 8 | unrecorded | 3/3 | 84.41 | 3.865 | 13.68 | 21.63 | 24.3 | 106.0 | 0 |
| WSSMux | 8 | unrecorded | 3/3 | 83.51 | 3.816 | 13.97 | 21.54 | 25.2 | 161.8 | 0 |

#### 4 KiB echo under 5% loss

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | RSS MiB | B/op | ≥500 ms |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Prior Hybrid | 8 | unrecorded | 3/3 | 41.96 | 4.536 | 91.24 | 248.89 | 45.3 | 433.3 | 0 |
| Fixed compact | 8 | unrecorded | 3/3 | 41.92 | 4.447 | 93.60 | 221.55 | 27.3 | 534.5 | 2 |
| Native MPTCP | 16 | unrecorded | 3/3 | 41.54 | 2.629 | 110.85 | 236.99 | 20.9 | 22.5 | 0 |
| MPTCP TLS Mux | 8 | unrecorded | 3/3 | 40.59 | 4.959 | 102.22 | 224.13 | 24.4 | 192.8 | 0 |
| WSSMux | 8 | unrecorded | 3/3 | 43.02 | 4.201 | 96.04 | 203.72 | 27.1 | 333.7 | 0 |

#### Continuous verified download at 93 ms RTT

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | RSS MiB | B/op | ≥500 ms |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Prior Hybrid | 3 | unrecorded | 3/3 | 446.21 | 0.564 | 154.94 | 263.34 | 35.3 | 575.2 | 0 |
| Fixed compact | 3 | unrecorded | 3/3 | 445.06 | 0.550 | 152.98 | 240.99 | 31.0 | 758.8 | 0 |
| Native MPTCP | 16 | unrecorded | 3/3 | 273.39 | 0.559 | 417.81 | 1881.15 | 20.7 | 303.1 | 103 |
| MPTCP TLS Mux | 3 | unrecorded | 3/3 | 446.91 | 0.645 | 156.42 | 268.04 | 26.2 | 464.7 | 0 |
| WSSMux | 3 | unrecorded | 3/3 | 451.24 | 0.707 | 143.68 | 270.97 | 26.9 | 672.2 | 13 |

#### Paced echo at a common offered rate

| Arm | Sockets | Client CC | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | RSS MiB | B/op | ≥500 ms |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Prior Hybrid | 8 | unrecorded | 3/3 | 105.08 | 2.129 | 0.80 | 2.30 | 45.4 | 342.3 | 0 |
| Fixed compact | 8 | unrecorded | 3/3 | 105.08 | 1.748 | 0.58 | 1.74 | 29.3 | 344.3 | 0 |
| Native MPTCP | 16 | unrecorded | 3/3 | 105.10 | 1.147 | 0.78 | 2.10 | 20.7 | 14.1 | 0 |
| MPTCP TLS Mux | 8 | unrecorded | 3/3 | 105.09 | 1.830 | 0.72 | 1.40 | 26.2 | 106.8 | 0 |
| WSSMux | 8 | unrecorded | 3/3 | 105.08 | 1.812 | 0.61 | 1.35 | 27.1 | 185.2 | 0 |

### Validation and limitations

224 benchmark attempts, 224 successful. All raw samples and both intermediate patches are preserved in the evidence archive. The longest TestHybridSample duration was 17.58 seconds. The Go and external limits were 110 and 120 seconds per case. One high-concurrency script (F) failed to parse before any benchmark started. A subsequent H VM failed during IO-APIC initialization before userspace. A fresh boot reran the corrected H script in full. Both failures are archived separately from measured samples. Linux go vet passed for smux and the network package. The race-enabled guest completed the short smux and selected network suites without a reported race. Nine tests skipped under short mode or missing scenario prerequisites, including the dedicated carrier failure, health-cost and rejoin tests. Those scenarios were not revalidated by this pass. The compact queue, tiny-write and bulk-start selection also passed ten consecutive race-enabled repetitions. New tests exercise FIFO transfer, a full queue with a blocked writer and a deadline, shutdown completion, payload release and growth under concurrent stream opens. The three compact tests also ran in the first smux pass.

The lab used QEMU WHPX with no external NIC, Linux 6.18.60, eight vCPUs on an i7-11370H and Go 1.26.12 with GOMAXPROCS 8. One client and one server namespace used a single veth pair. Each MPTCP socket required exactly one established path in this topology. No physical multipath claims are made. Both directions used the same route configuration within each workload. The short-link loss and clean echo runs used 4 ms delay with 2 ms jitter and 60 Mbps per direction with a 40 ms route RTO floor. They counted both directions of verified 4 KiB payload. In these short-link cases loss was enabled after warmup. Seeds were shared across modes within each repetition. Packetization affects which bytes are lost. The download used 46.5 ms each way, 500 Mbps and a 200 ms floor. It counted verified 64 KiB blocks once, including drain, and timed Write calls. Paced echo used unshaped veth and 100 requests per worker per second. There were 16 workers except for high fan-out. The mux transports used TLS with verified test certificates. Native MPTCP used plaintext. Streams were assigned statically. Each final matrix sample lasted 5 s except paced at 4 s. The fan-out cases used 4 s at 50k and 3 s at 10k. Short samples and host WHPX interrupt warnings limit precision. Small differences between competitors may reverse.

[Compact metrics and per-run rates](https://github.com/dr-hoseyn/BackPack/blob/115d6460f88ddf7217f0577521c4523a1d214839/tools/hybrid/hybrid5-summary.json) include all series. See [the configuration notes](README.md) for the opt-in settings. The evidence archive includes the raw logs, failures, guest scripts, analyzer and hashes.

## Packet loss and long stalls on eight virtual CPUs

**Lab decision.** Use eight carriers for this 16-stream echo workload. The strongest reduction in long stalls came from lowering the minimum TCP retransmission timeout on the two isolated routes. No application timer, retry policy, live host or production default changed. This experiment provides a route and pool configuration for a particular short-RTT link. It does not establish a universal transport fix. Keep the PR open.

### Results and trade-offs

* At 5% loss in the four-mode matrix, changing only the floor for eight Hybrid carriers changed throughput from 34.86 to 41.73 Mbps (+19.7%). The median p99 changed from 253.94 to 94.71 ms (-62.7%). The median of the longest echoes changed from 703.65 to 256.14 ms. Across the three runs, 11 versus 0 echoes took at least 500 ms. The longest observed echo in these groups was 705.39 versus 368.52 ms.
* The minimum timeout is a floor on recovery, independent of application read/write deadlines. The actual TCP timeout can be longer. Multiple streams share each ordered carrier, so a delayed segment can stall several echoes. The factorial check below separates fewer streams per socket from shorter recovery waits. TCP timeout events can rise while the application spends less time waiting. Counters aggregate the two isolated namespaces. The runs do not trace each individual stall back to a specific lost segment.
* Linux 6.18.60 accepted TCP_RTO_MIN_US on ordinary TCP sockets in the guest probe. The MPTCP socket rejected the setter and getter on both ends. The tested workaround sets rto_min on the guest veth routes only. It never silently downgrades Hybrid to TCP. The TOML template specifies pool and mux settings but cannot set the TCP floor. Without the route change, the timer benefit cannot be assumed.
* In the short 5% run at the 40 ms floor, Hybrid had the lowest median p99. Its 94.71 ms versus MPTCP TLS Mux at 96.77 ms is a small difference across only three samples. WSSMux led on throughput at 43.89 Mbps. Hybrid improved CPU/Gbps by 21.6% relative to the 200 ms Hybrid arm, but its TCP timeout count rose from 28 to 38. The rate of echoes lasting at least 250 ms fell from 130.19 to 3.19 per 10,000. Both the throughput change and additional retransmissions matter. Native MPTCP used the fewest cores per Gbps in this loss test. With no added loss, MPTCP TLS Mux led on echo throughput. WSSMux led on 1% echo and 93 ms download throughput.

### Four-mode matrix

Three repetitions per row with rotated order. Each repetition uses different netem seeds with separate seeds per direction and reuses them across arms. Packet counts and timing differ between transports. Identical seeds do not produce identical application-level drops. The matrix applies loss after all handshakes and verified warmups. The cold-start screen below includes loss during setup.

Rates are verified application Mbps. Echo counts both directions and measures round trips. Downloads count payload once and time sender Write calls. CPU/Gbps is total process CPU cores per delivered Gbps at achieved rates, including both endpoints and the driver. This is not a fixed-rate CPU experiment. Max is the median of run maxima, and the 250 ms column is a median rate. The 500 ms column counts all completed operations meeting that threshold across successful runs. These counters and maxima cover every operation. Percentiles use the driver's bounded per-worker latency history. Failed attempts never enter medians. Rows with fewer than three successes have no medians.

#### 5% loss with a 200 ms floor

| Mode | Sockets | Floor ms | Passed | Mbps | CPU/Gbps | p99 ms | Max ms | ≥250 ms per 10k | ≥500 ms total | RSS MiB | TCP timeouts |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| WSSMux | 8 | 200 | 3/3 | 39.26 | 6.077 | 256.07 | 711.55 | 131.44 | 11 | 25.2 | 27 |
| Native MPTCP | 16 | 200 | 3/3 | 23.11 | 3.643 | 444.06 | 678.98 | 269.41 | 11 | 19.1 | 47 |
| Hybrid | 8 | 200 | 3/3 | 34.86 | 6.382 | 253.94 | 703.65 | 130.19 | 11 | 45.3 | 28 |
| MPTCP TLS Mux | 8 | 200 | 3/3 | 33.46 | 5.483 | 259.84 | 708.71 | 160.75 | 9 | 26.3 | 30 |

#### 5% loss with a 40 ms floor

| Mode | Sockets | Floor ms | Passed | Mbps | CPU/Gbps | p99 ms | Max ms | ≥250 ms per 10k | ≥500 ms total | RSS MiB | TCP timeouts |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| WSSMux | 8 | 40 | 3/3 | 43.89 | 5.155 | 103.71 | 220.22 | 0.00 | 0 | 27.1 | 37 |
| Native MPTCP | 16 | 40 | 3/3 | 40.77 | 2.750 | 121.40 | 247.11 | 0.00 | 0 | 20.8 | 80 |
| Hybrid | 8 | 40 | 3/3 | 41.73 | 5.003 | 94.71 | 256.14 | 3.19 | 0 | 45.3 | 38 |
| MPTCP TLS Mux | 8 | 40 | 3/3 | 39.61 | 5.151 | 96.77 | 209.14 | 0.00 | 0 | 24.4 | 33 |

#### 1% loss with a 40 ms floor

| Mode | Sockets | Floor ms | Passed | Mbps | CPU/Gbps | p99 ms | Max ms | ≥250 ms per 10k | ≥500 ms total | RSS MiB | TCP timeouts |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| WSSMux | 8 | 40 | 3/3 | 73.35 | 4.283 | 35.14 | 96.41 | 0.00 | 0 | 27.2 | 2 |
| Native MPTCP | 16 | 40 | 3/3 | 56.39 | 2.374 | 76.78 | 134.49 | 0.00 | 0 | 18.9 | 5 |
| Hybrid | 8 | 40 | 3/3 | 61.51 | 4.627 | 40.02 | 116.58 | 0.00 | 0 | 45.3 | 2 |
| MPTCP TLS Mux | 8 | 40 | 3/3 | 69.70 | 5.063 | 39.74 | 85.73 | 0.00 | 0 | 24.4 | 1 |

#### 0% loss with a 40 ms floor

| Mode | Sockets | Floor ms | Passed | Mbps | CPU/Gbps | p99 ms | Max ms | ≥250 ms per 10k | ≥500 ms total | RSS MiB | TCP timeouts |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| WSSMux | 8 | 40 | 3/3 | 82.21 | 4.522 | 17.44 | 25.86 | 0.00 | 0 | 26.7 | 0 |
| Native MPTCP | 16 | 40 | 3/3 | 57.70 | 2.519 | 20.04 | 22.08 | 0.00 | 0 | 20.8 | 0 |
| Hybrid | 8 | 40 | 3/3 | 68.23 | 4.958 | 17.64 | 28.02 | 0.00 | 0 | 45.4 | 0 |
| MPTCP TLS Mux | 8 | 40 | 3/3 | 84.30 | 4.250 | 13.68 | 20.14 | 0.00 | 0 | 24.4 | 0 |

#### Verified 64 KiB download at 93 ms RTT

| Mode | Sockets | Floor ms | Passed | Mbps | CPU/Gbps | p99 ms | Max ms | ≥250 ms per 10k | ≥500 ms total | RSS MiB | TCP timeouts |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| WSSMux | 8 | 200 | 3/3 | 446.21 | 0.736 | 154.74 | 534.79 | 22.32 | 3 | 31.1 | 0 |
| Native MPTCP | 16 | 200 | 3/3 | 283.43 | 0.590 | 577.74 | 1665.75 | 346.82 | 144 | 22.7 | 0 |
| Hybrid | 8 | 200 | 3/3 | 402.51 | 0.720 | 419.27 | 839.86 | 183.26 | 65 | 53.4 | 0 |
| MPTCP TLS Mux | 8 | 200 | 3/3 | 428.36 | 0.773 | 238.65 | 600.38 | 91.93 | 21 | 30.4 | 0 |

### Hybrid diagnosis

**Cold-start carrier screen.** The 5% impairment began before connecting. The minimum timeout was 40 ms. Eight carriers provided the lowest p99 at 97.36 ms. Adding four more carriers increased throughput from 39.41 to 40.54 Mbps while p99 rose to 110.84 ms and median TCP timeouts increased from 29 to 61. This is a workload-specific trade-off. The high fan-out fixture in the preceding work used a different width.

| Mode | Sockets | Floor ms | Passed | Mbps | CPU/Gbps | p99 ms | Max ms | ≥250 ms per 10k | ≥500 ms total | RSS MiB | TCP timeouts |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Hybrid | 3 | 40 | 3/3 | 20.99 | 6.082 | 147.03 | 232.47 | 0.00 | 0 | 31.2 | 8 |
| Hybrid | 4 | 40 | 3/3 | 26.71 | 6.308 | 111.25 | 254.43 | 4.65 | 0 | 33.2 | 10 |
| Hybrid | 6 | 40 | 3/3 | 33.88 | 6.445 | 103.06 | 215.15 | 0.00 | 0 | 39.4 | 19 |
| Hybrid | 8 | 40 | 3/3 | 39.41 | 6.179 | 97.36 | 217.77 | 0.00 | 0 | 43.6 | 29 |
| Hybrid | 12 | 40 | 3/3 | 40.54 | 6.540 | 110.84 | 247.14 | 0.00 | 0 | 55.5 | 61 |

**Independent, established sockets.** Three fresh seed pairs, 6 s each, 1 MiB stream limit. Increasing width from three to eight at 200 ms raised throughput while median maximum delay rose. With eight carriers and a 40 ms floor, the total number of echoes lasting at least half a second fell from ten to zero. This result was evaluated separately from the four-mode run.

| Mode | Sockets | Floor ms | Passed | Mbps | CPU/Gbps | p99 ms | Max ms | ≥250 ms per 10k | ≥500 ms total | RSS MiB | TCP timeouts |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Hybrid | 3 | 200 | 3/3 | 20.74 | 5.737 | 303.02 | 374.73 | 182.48 | 5 | 31.2 | 8 |
| Hybrid | 3 | 40 | 3/3 | 22.24 | 5.501 | 149.25 | 243.22 | 0.00 | 0 | 31.2 | 10 |
| Hybrid | 8 | 200 | 3/3 | 36.10 | 5.041 | 256.86 | 710.60 | 125.71 | 10 | 45.3 | 31 |
| Hybrid | 8 | 40 | 3/3 | 40.23 | 5.083 | 93.54 | 290.55 | 5.07 | 0 | 45.3 | 34 |

**Initial cold-start check.** The initial check and width screen used 32 MiB stream limits and 5 s echoes. One six-carrier setup was reset by its peer under loss. The two remaining observations are retained in the archive.

| Mode | Sockets | Floor ms | Passed | Mbps | CPU/Gbps | p99 ms | Max ms | ≥250 ms per 10k | ≥500 ms total | RSS MiB | TCP timeouts |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Hybrid | 3 | 200 | 3/3 | 18.01 | 7.691 | 284.05 | 752.82 | 183.37 | 13 | 31.1 | 6 |
| Hybrid | 3 | 40 | 3/3 | 20.74 | 6.572 | 167.46 | 272.74 | 12.10 | 0 | 31.1 | 9 |
| Hybrid | 6 | 200 | 3/3 | 31.57 | 6.513 | 260.80 | 731.67 | 122.87 | 5 | 39.3 | 15 |
| Hybrid | 6 | 40 | 2/3 | — | — | — | — | — | — | — | — |

**Longer RTT holdout.** The 93 ms model used 46.5 ms delay and 2 ms jitter per direction, 5% loss from startup, a 60 Mbps ceiling per direction, 1 MiB stream windows and 6 s echoes. With eight carriers, the default arm had one EOF during setup. On successful runs the median maximum fell from 997 to 647 ms. The longest observed echo fell from 1,415 to 713 ms. The rate of echoes lasting at least 500 ms fell from 209.92 to 98.28 per 10,000. Even when restricted to the three seeds where both arms connected, p99 fell from 604 to 501 ms. The 40 ms floor did not eliminate half-second waits at this RTT.

| Mode | Sockets | Floor ms | Passed | Mbps | CPU/Gbps | p99 ms | Max ms | ≥250 ms per 10k | ≥500 ms total | RSS MiB | TCP timeouts |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Hybrid | 8 | 200 | 3/4 | 5.44 | 8.596 | 603.53 | 997.10 | 2041.98 | 31 | 43.5 | 4 |
| Hybrid | 8 | 40 | 4/4 | 5.63 | 8.290 | 498.30 | 647.44 | 1850.05 | 22 | 45.3 | 10.0 |

**Fewer carriers at 93 ms.** The separate three-, four- and six-carrier checks use the same three seeds as the successful default-floor runs above. For those three seeds the eight-carrier 40 ms group reached 5.60 Mbps with p99 of 501 ms. Reducing the number of carriers hurt throughput and p99. The remaining stalls are substantial, so the short-link gains do not imply that a long and lossy link is fixed.

| Mode | Sockets | Floor ms | Passed | Mbps | CPU/Gbps | p99 ms | Max ms | ≥250 ms per 10k | ≥500 ms total | RSS MiB | TCP timeouts |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Hybrid | 3 | 40 | 3/3 | 2.96 | 7.197 | 763.47 | 916.41 | 7210.88 | 109 | 31.2 | 3 |
| Hybrid | 4 | 40 | 3/3 | 3.99 | 8.437 | 681.28 | 829.61 | 4455.96 | 67 | 33.2 | 2 |
| Hybrid | 6 | 40 | 3/3 | 4.87 | 7.588 | 625.46 | 906.79 | 2993.63 | 35 | 39.2 | 8 |

**Download width check.** On the separate 500 Mbps download with no injected loss and default route timers, three carriers delivered 445.02 Mbps versus 400.63 Mbps with eight. The median maximum Write fell from 1,111 to 256 ms. Keep three for this bulk workload. The loss-oriented eight-carrier template is an alternative for busy short RTT links. The existing hybrid-io8.toml retains the three-carrier limits.

| Mode | Sockets | Floor ms | Passed | Mbps | CPU/Gbps | p99 ms | Max ms | ≥250 ms per 10k | ≥500 ms total | RSS MiB | TCP timeouts |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Hybrid | 3 | 200 | 3/3 | 445.02 | 0.596 | 154.37 | 255.91 | 4.59 | 0 | 35.4 | 0 |
| Hybrid | 8 | 200 | 3/3 | 400.63 | 0.808 | 338.30 | 1110.77 | 125.90 | 68 | 53.5 | 0 |

### Method and evidence

All experiments used QEMU WHPX without an external adapter on an i7-11370H, Linux 6.18.60, eight vCPUs and GOMAXPROCS 8. This is a virtual single-link lab. A single Go 1.26.12 test process used two network namespaces. Each verified MPTCP socket had one established subflow. WSSMux used TCP, Hybrid used MPTCP and WSSMux framing, and MPTCP TLS Mux used the separate secure smux engine. These three encrypted transports used TLS test certificates and shared eight carriers in the matrix. Native MPTCP used 16 independent plaintext sockets. It is an unencrypted control.

The short route used 4 ms delay with 2 ms jitter and 60 Mbps each way. Each of 16 workers exchanged verified 4096-byte echoes. The four-mode series used 5 s windows, a requested 65,535-byte frame limit (each mux retains its record alignment) and 1 MiB stream settings. Download used 500 Mbps and 46.5 ms per direction with no added loss. Both experimental Hybrid flags for short writes and receive growth were enabled. The driver fixes stream placement. It does not exercise production pool growth. The guest initially listed Reno and CUBIC. BBR became available during the four-mode series. We did not confirm the algorithm selected on each socket. Compare timer arms within each series. WHPX emitted interrupt warnings. These short trials cannot establish long-term reliability.

120 of 122 benchmark attempts succeeded. Go reported at most 11.63 s for an individual sample. The timeout was 110 s inside the test and 120 s outside. A separate launch stopped at the isolation guard before any benchmark because the guest contained two inactive IFB interfaces. The rerun used a fresh outer namespace with loopback only. Both logs are preserved. All 60 four-mode attempts passed. The stall counter, isolation guard and transfer-verification tests passed three times each. Linux go vet passed for the network package. The analysis checked each successful sample for worker count, subflow count, completed downloads, consistent stall counts and the warm netem settings.

[Compact results](https://github.com/dr-hoseyn/BackPack/blob/115d6460f88ddf7217f0577521c4523a1d214839/tools/hybrid/loss8-summary.json) include per-run throughput, maximum delay and cumulative long-stall counts. The evidence archive includes raw JSON, console logs including failures, route verification, scripts, hashes and the analysis utility. The [lab guide](README.md) describes the reproduction steps.

## Follow-up on 50,000 streams, downloads and loss

**Decision — retain both changes as lab opt-ins.** The short-frame optimization reduced kernel work and tail latency in the six-pair experiment. The bulk credit change shortened write stalls near the rate ceiling. For 5% loss, only the wider carrier configuration demonstrated a clear throughput gain in the main comparison. A matched three-carrier regression and occasional long stalls remain open. No merge or deployment.

### Measurements against the previous experiment

The control is be11236b with `BP_HYBRID_SHORT_WRITES=1` and `BP_HYBRID_GROW_WINDOW=1`. The candidate uses the same switches. Series C alternates six pairs at 50k. Series D rotates the order over five rounds. The 6-carrier row reuses the candidate binary. Rates are verified application Mbps. CPU cost is process cores per delivered Gbps. Times are milliseconds. Max is the median of each run's longest measured operation. RSS is MiB.

| Workload | Version | Carriers | Passed | Mbps | CPU/Gbps | p99 | Max | RSS |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| 50k | Prior Hybrid | 64 | 6/6 | 131.61 | 46.709 | 1225.30 | 1895.88 | 910.1 |
| 50k | Candidate | 64 | 6/6 | 164.83 | 37.588 | 792.39 | 1412.06 | 914.4 |
| Download | Prior Hybrid | 3 | 5/5 | 447.43 | 0.687 | 128.25 | 301.39 | 37.2 |
| Download | Candidate | 3 | 5/5 | 448.93 | 0.525 | 103.20 | 177.33 | 35.3 |
| 5% loss | Prior Hybrid | 3 | 5/5 | 20.12 | 6.504 | 290.97 | 787.44 | 31.1 |
| 5% loss | Candidate | 3 | 5/5 | 17.58 | 6.646 | 330.20 | 694.42 | 31.1 |
| 5% loss | Candidate, wider pool | 6 | 5/5 | 30.38 | 5.713 | 263.46 | 926.28 | 39.3 |

* **50k** — throughput rose 25.2%, CPU/Gbps fell 19.5% and p99 fell 35.3%. RSS grew about 4.4 MiB. Process write calls per echo fell from 1.021 to 0.036 and kernel CPU from 1.055 to 0.236 cores. These counters come from Linux process I/O accounting and getrusage. They include both endpoints and the driver. CPU/Gbps was measured at achieved rates. There was no fixed-throughput CPU test in this series.
* **Bulk download** — throughput rose only 0.34%. CPU/Gbps fell about 24%, write p99 fell 19.5% and the median maximum fell 41.2%. Four of five controls and all five candidates delivered more than 440 Mbps. The 370.5 Mbps control remains included. The latency measure covers the sender's Write call, including flow control. It cannot measure end-to-end download latency.
* **Loss** — at three carriers, Mbps fell 12.6% and p99 increased 13.5%. The 4 KiB echo at 16 streams triggers neither new fast path. Netem used random drops and jitter without a paired seed. These results rule out claiming a code-level fix for loss. Six carriers raised throughput by 51.0% over the previous three-carrier control and lowered p99 by 9.5%, with 26.4% more RSS and 17.6% longer median maximum. TCP retransmission counters were 586, 561 and 926 and timeout counters 9, 11 and 23 for control, candidate and wide. Each counter sums the client and server namespaces over a run, and the wide case transferred more bytes. Independent carriers reduce the number of streams waiting behind a lost segment on one ordered connection. They share the same single path and cannot provide link redundancy.

### Direct comparison with the original WSSMux

Series E uses three rotated rounds with the original f7c84a5f WSSMux sources, verified against Git, and the same workload limits and TLS test fixture. It also repeats the 50k control. Only successful verified observations enter medians. Fewer than three successful attempts are labelled incomplete. Keep this series separate from C and D.

| Workload | Version | Carriers | Passed | Mbps | CPU/Gbps | p99 | Max | RSS |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| 50k | Original WSSMux | 64 | 3/3 | 124.71 | 49.487 | 1226.21 | 2035.96 | 792.3 |
| 50k | Prior Hybrid | 64 | 3/3 | 158.26 | 39.723 | 1245.84 | 1782.54 | 910.5 |
| 50k | Candidate | 64 | 3/3 | 176.39 | 35.291 | 557.41 | 1567.81 | 914.1 |
| Download | Original WSSMux | 3 | 3/3 | 457.01 | 0.645 | 98.34 | 139.40 | 29.1 |
| Download | Candidate | 3 | 3/3 | 449.51 | 0.573 | 101.83 | 237.13 | 37.2 |
| 5% loss | Original WSSMux | 3 | 3/3 | 28.54 | 6.334 | 120.81 | 691.89 | 24.9 |
| 5% loss | Candidate | 3 | 3/3 | 25.34 | 5.826 | 126.72 | 325.06 | 31.3 |
| 5% loss | Candidate | 4 | 3/3 | 29.91 | 5.545 | 144.47 | 323.08 | 35.2 |

The 50k replication gave 11.5% more throughput and 55.3% lower p99 than prior Hybrid. Both paired series favored the new sender, with different effect sizes. Against original WSSMux, the candidate delivered 41.4% more 50k throughput at 28.7% lower CPU/Gbps, with 15.4% higher RSS. For bulk, WSSMux delivered 1.6% more throughput and a shorter maximum stall. With equal carrier counts, original WSSMux also led on loss throughput and p99. Four Hybrid carriers improved throughput in this round but raised p99. Three-carrier Hybrid loss results varied considerably between D and E. Avoid basing a general pool policy on these short trials.

### Investigated causes and discarded variants

1. **CPU profile** — three instrumented 50k trials including setup and shutdown showed 28.44% cumulative CPU under Go select, 13.84% under syscall.Write and 16.01% flat in the Linux syscall trampoline. The syscall categories overlap. No timed 50k GC cycle was observed in series C. The aggregate blocked profile includes idle readers and preparation. Its summed goroutine time cannot establish an active bottleneck by itself.
2. **Trial A** — combining termination signals and probing completions made the 50k median worse, 154.24 to 140.76 Mbps over five rounds. That code was discarded. The reference 803ef3f5 scored 132.07 Mbps in this run. The separate bulk first-credit change lowered median maximum write time from 279.74 to 186.63 ms. D tested that change again without the termination changes.
3. **Trial B** — one scheduler yield on a lightly filled high-fan-out sender reduced writes per echo from 1.011 to 0.048 but reduced throughput from 123.29 to 117.14 Mbps in four rounds. Yielding alone was insufficient.
4. **Final sender** — on a v2 framed carrier with at least 256 registered streams, the short-write experiment gives ready producers one scheduling turn if fewer than four requests are waiting. An empty scheduler can then take up to 62 ready data frames of 256 bytes or less, one per distinct stream. A duplicate, hash collision, large frame or control transfers the entire inspected prefix to the normal scheduler. The same completion path handles errors and returns private buffers. There is no timer waiting for the batch to fill.
5. **Final receiver** — the old first update advertised 256 KiB and required rapid half-window drains to grow. At 500 Mbps and 93 ms RTT the nominal bandwidth-delay product is 5.81 MB, about 363 kB per stream with an even 16-way split. If the first read drains at least 16 KiB and at least half the session budget is available, the first update now grants up to 2 MiB bounded by the configured stream limit. The initial peer limit, small reads, low-budget behavior and session token accounting remain in place. Advertised credit does not preallocate that amount per stream.
6. **Carrier screens** — original experimental Hybrid at 8, 16, 32 and 64 carriers delivered 130.84, 130.94, 135.87 and 152.56 Mbps at 50k. The 32-carrier screen had the lowest p99 at 695 ms. Under loss, 3 and 6 carriers passed 3/3 each. Eight passed 2/3 and sixteen passed 1/3. Two setups ended in EOF and one reported unsupported SOL_MPTCP. The failed handshakes remain in the data. A larger pool raises startup exposure. The wider profile is for lab evaluation only.

### Scope and reproducibility

* QEMU WHPX, Linux 6.18.60, 8 virtual CPUs on an i7-11370H, Go 1.26.12, GOMAXPROCS 8, GOGC 100. No guest network adapter. Two namespaces communicate over one veth pair. Each Hybrid carrier requires an established MPTCP subflow. WSSMux uses regular TCP. The fixture uses smux v2, TLS, a 65,535-byte frame ceiling and 32 MiB session and stream limits. Stream placement is static. No backend sockets, live pool tuning or real servers were exercised.
* 50k means 50,000 logical streams over 64 carriers with unshaped 64-byte echoes for 4 s. Downloads use 16 streams of verified 64 KiB blocks at 500 Mbps and 46.5 ms delay each way. Loss uses 16 streams of verified 4 KiB echoes with 4 ms delay, 2 ms jitter, 5% loss and a 60 Mbps ceiling in each direction including connection setup. Both shaped confirmation windows are 6 s. Echo throughput counts both directions, transfer throughput counts delivered bytes once and includes drain. Per-stream latency histories retain at most max(4, floor(65536 / workers)) recent samples. Go timeout 110 s, external kill 120 s for each benchmark.
* This host emitted WHPX interrupt injection warnings and showed substantial variance. The measured changes are local evidence. Short tests cannot establish long-term reliability. Keep the defaults off. No operational configuration was changed.
* 129/132 benchmark attempts passed including nine profiled attempts. All 61 runs in C, D and E passed. The longest TestHybridSample duration reported by Go was 9.93 seconds. A separate Linux race build ran the smux short suite, selected network tests and ten additional repetitions of four focused tests. There were 275 top-level passes including repeats, 9 skips and no failures or race reports. Coverage includes short writes, buffer ownership, fallback order, window caps, low session budget and shutdown with queued writers. Linux go vet passed for smux and the network package.
* [Series medians and individual rates](https://github.com/dr-hoseyn/BackPack/blob/115d6460f88ddf7217f0577521c4523a1d214839/tools/hybrid/lab3-summary.json) include profiles P, carrier screens F/S, trials A/B, comparisons C/D and replication E. The accompanying archive contains all raw observations including failures, guest and host logs, pprof files, SHA-256 hashes, scripts and the analyzer. Run `python analyze.py` from its extracted evidence directory to regenerate runs.json and summary.json.

## Adaptive Hybrid experiments in the isolated lab

**Keep the experimental flags off by default.** The confirmation run found lower p99 at 25k with 64 carriers, but higher latency at 50k, higher CPU per Gbps under loss, and worse download write latency. These results do not qualify the changes for a production rollout or merge. This section uses lab data exclusively.

All 138 transport runs completed with verified payloads. Each workload used three repetitions. Tables show medians, including medians of the per-run p99 values. Four series used 36, 36, 54 and 12 runs. Each test process had a 110-second Go timeout and a 120-second external limit. The earlier series disabled flags in the candidate binary for the control. Series 3 and 4 compiled the 803ef3f5 transport sources with exactly the same instrumented workload file as the candidate. Treat series 3 as the main comparison.

The lab ran Linux 6.18.60 in QEMU WHPX with eight virtual CPUs, Go 1.26.12, GOMAXPROCS 8, smux v2, TLS, a 65,535-byte frame ceiling and a 32 MiB stream and session limit. Each carrier had one established subflow on a veth pair. Both endpoints and the driver shared a process. CPU/Gbps is total process cores divided by delivered Gbps. RSS is a mid-run sample in MiB. The host emitted WHPX interrupt warnings, and some compilation overlapped VM work. Results show substantial scheduling variability. These are short stress samples and do not estimate 24-hour stability.

### Confirmation against 803ef3f5

The candidate in this table enabled short-write preference and window growth together. CPU cost varies with delivered throughput. The echo cases measure full round trips and count both directions. Upload and download measure write time, and only count verified payload once. The mixed case uses 64 streams of 64, 512, 4096 or 65536 bytes. Mixed and transfer cases had 46.5 ms delay and 500 Mbps per direction. Loss used 16 streams, 4 KiB echoes, 4 ms delay with 2 ms jitter, 5% loss and 60 Mbps per direction. Fan-out used 64-byte echoes on an unshaped link. Timed windows were 3 seconds for fan-out and 4 seconds otherwise.

| Case | Carriers | Ref Mbps | New Mbps | Speed Δ | Ref CPU/Gbps | New CPU/Gbps | Cost Δ | Ref p99 ms | New p99 ms | p99 Δ | Ref RSS | New RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| mixed | 3 | 185.21 | 184.28 | -0.5% | 1.164 | 1.175 | +1.0% | 109.54 | 106.65 | -2.6% | 40.7 | 41.3 |
| download | 3 | 441.95 | 436.72 | -1.2% | 0.492 | 0.516 | +4.9% | 104.12 | 136.93 | +31.5% | 35.2 | 37.2 |
| upload | 3 | 443.33 | 440.52 | -0.6% | 0.517 | 0.564 | +9.0% | 126.36 | 135.78 | +7.5% | 35.2 | 35.4 |
| loss | 3 | 20.35 | 17.65 | -13.3% | 5.558 | 5.756 | +3.6% | 316.91 | 340.38 | +7.4% | 31.0 | 31.1 |
| c25k | 32 | 152.70 | 128.32 | -16.0% | 40.483 | 45.966 | +13.5% | 442.04 | 644.13 | +45.7% | 468.6 | 468.8 |
| c25k | 64 | 171.44 | 176.16 | +2.8% | 39.049 | 36.728 | -5.9% | 454.42 | 352.18 | -22.5% | 554.9 | 557.7 |
| c50k | 64 | 172.54 | 144.55 | -16.2% | 36.794 | 44.239 | +20.2% | 893.09 | 1278.69 | +43.2% | 907.7 | 911.9 |

At 25k with 64 carriers the median of the maximum delays increased from 753 to 860 ms despite the lower p99. The 50k result reversed the earlier same-binary comparison. Short uniform echoes rarely exercise either new mechanism. Do not attribute differences there to scheduling priority. The isolated window-only screen on an unshaped link reduced download p99 from 3.32 to 1.64 ms. Under the capped 93 ms model the 256 KiB start raised it from 104.12 to 127.16 ms. A growth rule requiring a half-window to drain in 100 ms can be sensitive to the RTT and offered load.

### Separate starting-window experiment

Series 4 used a test overlay with an initial advertised window of 1 MiB after the first read, the same 32 MiB ceiling and no short-write preference. Its interleaved reference is local to this series. The overlay is retained with the evidence.

| Case | Build | Mbps | CPU/Gbps | p99 write ms | Median maximum ms |
| --- | --- | ---: | ---: | ---: | ---: |
| download | Reference | 441.62 | 0.527 | 101.10 | 181.30 |
| download | 1 MiB start | 442.06 | 0.500 | 101.68 | 235.96 |
| upload | Reference | 443.14 | 0.553 | 127.50 | 195.30 |
| upload | 1 MiB start | 442.70 | 0.581 | 132.86 | 237.75 |

### Reliability and remaining limits

All three two-path withdrawal/rejoin attempts and all three carrier-failure tests passed with all features enabled. A dead carrier still terminates its own streams. The sibling carrier and replacement accepted traffic. One million two-candidate cached health decisions took median 154.32 ms wall and 364.20 ms CPU versus 150.45 ms and 389.73 ms with TCP pressure. A separate Linux race run passed 328 top-level tests, skipped 9 and failed none across smux and selected networking and client tests. A guest boot failed in the virtual timer setup before any test and was retained alongside the successful rerun.

The high-concurrency driver uses static stream placement. It does not measure live carrier selection, pool growth or the cost of the new pool probe under load. A single port cannot identify application type. The short-write experiment schedules by queued frame size within a carrier. The lab has no evidence of an overall advantage for enabling all three flags. The [series summaries](https://github.com/dr-hoseyn/BackPack/blob/115d6460f88ddf7217f0577521c4523a1d214839/tools/hybrid/adaptive-summary.json) retain each workload. The local evidence bundle contains raw logs, individual observations, scripts and hashes.

## Two real Linux hosts, one external interface each

The endpoints have six and eight logical processors. The median of three three-packet mean RTTs was 92.998 ms. There was no loss in those nine probes. Both hosts have just one external interface. All benchmark traffic used their direct IPv4 route. The management proxy was outside the measured path. Redundant physical paths were unavailable. Failover results below use an isolated virtual network.

On the older 5.15 host, six small probes returned data and the other endpoint observed the peer key. The 5.15 side returned EOPNOTSUPP for MPTCP_INFO. This is a known [pre-5.16 limitation](https://www.mptcp.dev/mptcp-info.html). Strict admission must reject an unverifiable connection. After the approved Ubuntu HWE update to 6.8, both endpoints reported protocol 262, peer key received, fallback clear and one established subflow. The second host ran Linux 7.0.

Three 16 KiB native echoes succeeded. Three preliminary 1 MiB attempts failed on each of native MPTCP and TCP. In a separate equal-timeout check, three further 1 MiB transfers per protocol stalled. The receiver got 51,264 / 42,720 / 51,264 bytes over MPTCP and 49,232 / 52,128 / 37,648 over TCP before the ten-second idle limit. This identifies a shared path symptom. Its cause is unresolved.

The live BackPack carrier test used one stream, four sequential verified 4 KiB echoes, a rotating order and three repetitions. TLS 1.3 checked a temporary server certificate in all encrypted cases. The native control had no TLS. The table measures the initiating server from first send to final response. It excludes connection setup and teardown. This measures a short interaction and cannot establish link capacity.

| Mode | Elapsed per four echoes in ms | Median ms | Median Mbps | MPTCP subflows per socket |
| --- | ---: | ---: | ---: | ---: |
| WSSMux | 449.96 / 423.75 / 435.62 | 435.62 | 0.6018 | 0 |
| Native MPTCP | 392.61 / 397.16 / 389.87 | 392.61 | 0.6677 | 1 |
| Hybrid | 446.03 / 437.29 / 439.54 | 439.54 | 0.5964 | 1 |
| MPTCP TLS Mux | 376.19 / 408.49 / 396.59 | 396.59 | 0.6610 | 1 |

In the first run the server verified all data. The client failed to read a final receipt on three WSSMux and two TLS Mux samples after the sender closed immediately. The second run used a two-way receipt and a 250 ms client hold outside the timer. The error did not recur. Both raw runs are retained. The final round passed 12/12 on both peers. No 10k or 25k load was applied to live servers.

## Direct single-interface WAN follow-up

The same two hosts ran commit f71e3b39 on 13 December 2026. **65/120 one-way transactions and 0/12 extended echo trials passed both peers.** No mode completed an upload of 64 KiB or more in these trials. MPTCP TLS Mux was the only encrypted mode to complete all three 1 MiB downloads. The result rules out recommending Hybrid as the default on this route.

Download means listener to dialer. Upload means dialer to listener. The same host initiated every connection. Each cell gives paired passes out of three and median payload Mbps where all three passed. A blank rate means insufficient complete samples. WSSMux here uses the PR build. The separate release comparison below uses f7c84a5f.

| Direction | Payload | WSSMux | Native MPTCP | Hybrid | MPTCP TLS Mux |
| --- | ---: | ---: | ---: | ---: | ---: |
| Download | 16 KiB | 3/3 · 1.0741 | 3/3 · 0.6903 | 3/3 · 0.6896 | 3/3 · 0.6816 |
| Download | 32 KiB | 3/3 · 1.1620 | 3/3 · 1.1590 | 3/3 · 1.2585 | 3/3 · 1.1386 |
| Download | 64 KiB | 1/3 | 2/3 | 3/3 · 1.6780 | 3/3 · 1.7115 |
| Download | 256 KiB | 0/3 | 3/3 · 3.8822 | 2/3 | 3/3 · 4.2988 |
| Download | 1 MiB | 0/3 | 3/3 · 11.4167 | 0/3 | 3/3 · 11.2286 |
| Upload | 16 KiB | 3/3 · 1.1481 | 3/3 · 0.7124 | 3/3 · 1.0709 | 3/3 · 1.0543 |
| Upload | 32 KiB | 1/3 | 3/3 · 1.1935 | 2/3 | 0/3 |
| Upload | 64 KiB | 0/3 | 0/3 | 0/3 | 0/3 |
| Upload | 256 KiB | 0/3 | 0/3 | 0/3 | 0/3 |
| Upload | 1 MiB | 0/3 | 0/3 | 0/3 | 0/3 |

### Where transfers stopped

- **Hybrid 1 MiB downloads** delivered all 1,048,576 bytes with the correct digest in all three trials. The receiver finished its local digest write in 695–711 ms. The sender timed out waiting for that digest in every trial. Its subflow recorded 596,350 / 616,668 / 620,602 acknowledged bytes and five retransmissions each. The failed 256 KiB trial delivered 131,072 application bytes.
- **WSSMux downloads** stopped at 131,040 application bytes in all six 256 KiB and 1 MiB trials. All three 64 KiB downloads reached the receiver, but only one completed both peers. A separate native 64 KiB download rejected a protocol 6 socket at setup. It stays in the denominator.
- **Uploads** failed in 36/36 attempts at 64 KiB, 256 KiB and 1 MiB. For 1 MiB, native MPTCP delivered 42,600 / 48,280 / 49,700 bytes before timeout. All mux receivers returned zero application bytes. Kernel counters still showed partial reception on MPTCP carriers. A partial frame can leave a stream reader with zero bytes. Neither a successful local write nor an incomplete read determines how many bytes reached the peer's kernel.
- The observations show strong directional asymmetry. Retransmissions and stalled acknowledgements cannot by themselves locate the fault. The hosts had unrelated traffic. These small bursts do not support a WAN CPU/Gbps ranking, a saturation estimate or a tail latency comparison.

### Repeated traffic on the same connection

The listener attempted 32 sequential 4 KiB challenges on one stream with a 14-second stream deadline. Each reply had to match before the next request. Counts below are fully verified round trips per trial. Each trial required a further two-way receipt.

| Metric | WSSMux | Native MPTCP | Hybrid | MPTCP TLS Mux |
| --- | ---: | ---: | ---: | ---: |
| Completed rounds out of 32 | 4 / 4 / 4 | 7 / 6 / 7 | 5 / 5 / 5 | 8 / 6 / 5 |
| Median rounds | 4 | 7 | 5 | 6 |
| Paired passes | 0/3 | 0/3 | 0/3 | 0/3 |

### Method and verification

One fresh carrier and one stream per trial, three rotated repetitions, one established subflow on successful MPTCP sockets. Linux 6.8 and 7.0 used the direct IPv4 path. WSSMux, Hybrid and MPTCP TLS Mux verified the same temporary server certificate with TLS 1.3. Native MPTCP was a plaintext control. The mux frame limit was 65,535 bytes, with 32 MiB receive and 1 MiB stream buffers. These are transport tests without backend sockets.

Each burst used one deterministic pseudorandom write and a 10-second transfer deadline. Timing started after synchronization and included sender hashing, payload transmission and receipt of the receiver's SHA-256 digest. Separate final receipts occurred outside the timer. Both subtests had to pass with complete verified data and, for MPTCP, a verified subflow on both ends. The longest 12-trial invocation took 171.70 seconds. The Go test and external process limits were 470 and 490 seconds respectively.

[Paired measurements and failure messages](https://github.com/dr-hoseyn/BackPack/blob/115d6460f88ddf7217f0577521c4523a1d214839/tools/hybrid/wan-results.json) retain the 132 paired trials and a separate aborted launch after a local port collision. Endpoint addresses are redacted. The local bundle also retains both raw logs, harnesses and checksums. Separately, seven Linux test groups in short mode with selected CLI and end-to-end cases yielded 887 top-level passes and 17 skips. An earlier guest lacked source files for 12 checks. Running the same binaries from populated package directories resolved those failures.

## Direct comparison with the original WSSMux release

The release overlay uses the original production sources at f7c84a5f with the same measurement harness. Only the original WSSMux path is available in that binary. The audit build uses the PR Hybrid implementation and tls uses MPTCP TLS Mux. Each test ran three times in a rotated order, with three carriers for 3-second bulk cases and two carriers for 2-second fan-out cases. The frame ceilings were 65,535 and 16,384 respectively. All three perform certificate verification and use TLS 1.3. The application driver excludes reverse pairing and backend sockets.

| Build | Case | n | Mbps | Cores | System cores | Cores/Gbps | RSS MiB | Heap MiB | p99 ms | Read calls/Gbit | Write calls/Gbit | Alloc/op | B/op | GC |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| release | bulk | 3 | 19,155.12 | 4.894 | 2.234 | 0.2555 | 31.16 | 11.34 | 2.403 | 5,882 | 9,775 | 5.00 | 159.9 | 1.0 |
| release | c10k | 3 | 75.55 | 3.731 | 1.226 | 49.6811 | 173.95 | 69.03 | 253.293 | 87,270 | 1,953,145 | 0.68 | 91.3 | 0.0 |
| release | c25k | 3 | 57.77 | 3.299 | 1.132 | 57.0988 | 390.40 | 156.76 | 1,024.493 | 87,306 | 1,953,148 | 1.35 | 171.4 | 0.0 |
| release | download | 3 | 23,526.44 | 5.596 | 2.184 | 0.2425 | 41.27 | 19.23 | 1.641 | 7,261 | 9,777 | 3.05 | 150.9 | 2.0 |
| release | pacedBulk | 3 | 4,197.22 | 1.236 | 0.550 | 0.2944 | 31.18 | 9.55 | 1.379 | 6,557 | 9,870 | 5.35 | 235.2 | 0.0 |
| audit | bulk | 3 | 23,318.35 | 5.229 | 1.853 | 0.2172 | 41.20 | 23.91 | 2.243 | 2,728 | 2,137 | 4.42 | 133.7 | 0.0 |
| audit | c10k | 3 | 235.17 | 6.594 | 0.736 | 28.0393 | 173.71 | 68.04 | 73.282 | 4,269 | 549,201 | 0.20 | 25.1 | 0.0 |
| audit | c25k | 3 | 223.86 | 6.536 | 0.716 | 29.1953 | 388.29 | 154.52 | 159.964 | 2,822 | 524,118 | 0.46 | 52.9 | 0.0 |
| audit | download | 3 | 29,255.94 | 6.046 | 1.965 | 0.2124 | 49.49 | 33.58 | 2.844 | 1,907 | 2,103 | 2.22 | 133.8 | 1.0 |
| audit | pacedBulk | 3 | 4,197.75 | 1.004 | 0.405 | 0.2393 | 39.15 | 18.05 | 1.112 | 3,293 | 2,196 | 4.77 | 265.5 | 0.0 |
| tls | bulk | 3 | 17,545.58 | 4.533 | 2.249 | 0.2584 | 30.38 | 9.26 | 2.160 | 5,995 | 9,460 | 5.02 | 136.4 | 1.0 |
| tls | c10k | 3 | 70.53 | 3.111 | 0.917 | 44.0924 | 173.12 | 67.10 | 258.761 | 47,664 | 232,040 | 0.66 | 88.5 | 0.0 |
| tls | c25k | 3 | 53.51 | 2.646 | 0.877 | 51.7377 | 387.61 | 154.06 | 1,163.194 | 47,324 | 177,950 | 1.41 | 168.5 | 0.0 |
| tls | download | 3 | 21,194.88 | 5.186 | 2.200 | 0.2447 | 38.52 | 17.74 | 1.381 | 7,322 | 9,310 | 3.02 | 151.1 | 2.0 |
| tls | pacedBulk | 3 | 4,197.70 | 1.157 | 0.604 | 0.2757 | 28.34 | 8.76 | 1.288 | 6,671 | 9,478 | 5.38 | 187.5 | 0.0 |

| Hybrid relative to original | Throughput | Total CPU | CPU/Gbps | RSS | p99 |
| --- | ---: | ---: | ---: | ---: | ---: |
| bulk | +21.7% | +6.9% | -15.0% | +32.2% | -6.7% |
| c10k | +211.3% | +76.7% | -43.6% | -0.1% | -71.1% |
| c25k | +287.5% | +98.1% | -48.9% | -0.5% | -84.4% |
| download | +24.4% | +8.0% | -12.4% | +19.9% | +73.3% |
| pacedBulk | +0.0% | -18.7% | -18.7% | +25.6% | -19.4% |

At matched 4.197 Gbps, CPU/Gbps was 0.2393 on Hybrid, 0.2944 on the original release and 0.2757 on TLS Mux. Hybrid used 18.7% less CPU/Gbps than the original release and 13.2% less than TLS Mux. The 16-stream download gained speed and increased p99 and RSS. At 25k the throughput gain came with nearly double total CPU relative to original WSSMux.

## Main four-mode comparison

WSSMux runs smux over a TLS WebSocket on TCP. Native establishes a separate unencrypted MPTCP connection per worker. Hybrid keeps the WebSocket framing and shares verified MPTCP carriers. TLS Mux runs smux over TLS on MPTCP without WebSockets. The WSSMux column here runs the PR build with Hybrid disabled. Use the previous table for the historical release.

The Windows host has an i7-11370H with four physical cores and eight logical processors. The isolated QEMU WHPX Linux 6.18.60 guest had 8 vCPUs, 1920 MiB and two veth links between network namespaces. AES and PCLMULQDQ were enabled for all modes. Go 1.26.12 linux/amd64, CGO disabled for timed tests, GOMAXPROCS=8 and GOGC=100 except gc=25. Short runs are sensitive to host scheduling. Individual benchmark processes had a 575 second Go limit and 590 second external limit.

Each cell uses three repetitions. 279/288 passed. Only verified samples enter medians. A missing value is never replaced with zero. Each MPTCP carrier or native socket had to demonstrate at least two established subflows at setup. Established paths may be idle. Throughput counts both directions of an echo and counts only delivered bytes in continuous upload and download. The latter verify every block, stream, sequence, body and end marker, including drain time. Their percentiles time Write calls including flow control. Echo latency times a complete request and reply. Each worker keeps its last max(4, floor(65536 / workers)) samples.

The bulk and transfer runs are 4 seconds except sustained at 20 seconds. Other cases ran for 2 seconds except 25k, loss and unequal at 4 seconds and failure at 8 seconds. Three carriers were used except for 25k with two, capped by the number of workers. Separate CPU, path and profile experiments are kept out of this matrix.

| Workload | Workers | Mux carriers¹ | WSSMux Mbps | Native Mbps | Hybrid Mbps | TLS Mux Mbps | Speed Δ | CPU/Gbps Δ | RSS Δ | p99 Δ |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| uploadSingle | 1 | 1 | 5,518.84 | 2,274.95 | 8,557.77 | 4,843.28 | +55.1% | -24.5% | +8.3% | +1.8% |
| downloadSingle | 1 | 1 | 5,607.49 | 11,129.29 | 9,574.28 | 4,815.88 | +70.7% | -28.8% | +8.9% | -37.8% |
| upload | 16 | 3 | 15,426.02 | 809.08 | 15,789.16 | 15,354.11 | +2.4% | -3.0% | +26.1% | +3.5% |
| download | 16 | 3 | 16,518.68 | 5,423.70 | 17,686.39 | 15,425.40 | +7.1% | -3.3% | +25.9% | +37.7% |
| single | 1 | 1 | 3,404.15 | 24,618.42 | 3,047.21 | 3,437.95 | -10.5% | -8.4% | +7.7% | -2.4% |
| pacedSingle | 1 | 1 | 1,048.66 | 1,048.68 | 1,048.46 | 1,048.68 | -0.0% | -8.3% | +1.1% | +44.1% |
| pacedBulk | 16 | 3 | 4,196.21 | 4,196.85 | 4,196.56 | 4,195.86 | +0.0% | -8.9% | +35.0% | -21.6% |
| pacedNear | 16 | 3 | 12,479.96 | 15,098.91 | 14,716.97 | 12,295.35 | +17.9% | -6.9% | +24.5% | -7.4% |
| bulk | 16 | 3 | 13,688.59 | 67,533.76 | 15,278.50 | 14,339.98 | +11.6% | -8.1% | +29.9% | +2.8% |
| sustained | 16 | 3 | 14,720.88 | 64,421.34 | 14,960.66 | 11,931.55 | +1.6% | +0.9% | +38.0% | +35.8% |
| multi | 32 | 3 | 15,773.49 | 57,549.94 | 17,644.37 | 13,994.46 | +11.9% | -8.7% | +27.5% | -8.1% |
| mixed | 32 | 3 | 11,583.48 | 53,267.76 | 17,850.50 | 11,328.26 | +54.1% | -25.1% | +24.7% | -50.4% |
| paced | 8 | 3 | 52.66 | 52.67 | 52.68 | 52.67 | +0.0% | -6.0% | +26.1% | -6.9% |
| idle | 1,000 | 3 | 0.00 | 0.00 | 0.00 | 0.00 | — | — | +15.4% | — |
| churn | 8 | 3 | 282.91 | 215.16 | 355.09 | 318.15 | +25.5% | -19.8% | +75.7% | -44.2% |
| gc | 128 | 3 | 16,517.66 | 42,527.02 | 13,207.97 | 10,264.79 | -20.0% | +21.3% | +33.9% | +62.8% |
| c100 | 100 | 3 | 147.47 | 362.92 | 211.63 | 197.92 | +43.5% | -26.7% | +29.9% | -28.7% |
| c1k | 1,000 | 3 | 130.36 | 197.18 | 251.56 | 231.95 | +93.0% | -42.4% | +14.8% | -15.8% |
| c10k | 10,000 | 3 | 108.44 | — | 148.70 | 92.31 | +37.1% | -27.8% | -1.2% | -42.2% |
| paced25k | 25,000 | 2 | 25.79 | — | 25.82 | 25.74 | +0.1% | -38.6% | -1.2% | -82.7% |
| c25k | 25,000 | 2 | 52.09 | — | 174.07 | 49.66 | +234.2% | -45.9% | -0.0% | -77.8% |
| loss | 16 | 3 | 110.04 | 127.41 | 179.18 | 183.28 | +62.8% | -24.1% | +32.8% | -39.2% |
| unequal | 16 | 3 | 111.31 | 109.72 | 105.35 | 145.11 | -5.4% | -36.4% | +24.7% | +34.5% |
| failure | 8 | 3 | 2,204.63 | 10,265.54 | 4,229.22 | 4,661.86 | +91.8% | -2.6% | +44.2% | -12.6% |

¹ Initial mux connections. Native creates one socket per worker. Deltas compare Hybrid with WSSMux. Missing measurements appear as —.

### Hybrid compared with MPTCP TLS Mux

| Case | Hybrid Gbps | TLS Mux Gbps | Speed Δ | Hybrid cores | TLS Mux cores | CPU Δ | Hybrid cores/Gbps | TLS Mux cores/Gbps | Cost Δ | p99 Δ |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| uploadSingle | 8.558 | 4.843 | +76.7% | 1.883 | 1.483 | +27.0% | 0.2201 | 0.3035 | -27.5% | -11.9% |
| downloadSingle | 9.574 | 4.816 | +98.8% | 1.873 | 1.476 | +26.9% | 0.1960 | 0.3064 | -36.0% | -41.1% |
| upload | 15.789 | 15.354 | +2.8% | 5.583 | 5.345 | +4.5% | 0.3536 | 0.3488 | +1.4% | +79.1% |
| download | 17.686 | 15.425 | +14.7% | 5.637 | 5.340 | +5.6% | 0.3258 | 0.3461 | -5.9% | +93.4% |
| single | 3.047 | 3.438 | -11.4% | 0.980 | 1.199 | -18.3% | 0.3215 | 0.3578 | -10.2% | +22.1% |
| pacedSingle | 1.048 | 1.049 | -0.0% | 0.462 | 0.514 | -10.3% | 0.4403 | 0.4905 | -10.2% | +88.2% |
| pacedBulk | 4.197 | 4.196 | +0.0% | 1.542 | 1.659 | -7.0% | 0.3674 | 0.3952 | -7.0% | +2.4% |
| pacedNear | 14.717 | 12.295 | +19.7% | 4.108 | 4.114 | -0.1% | 0.3156 | 0.3366 | -6.2% | -3.1% |
| bulk | 15.279 | 14.340 | +6.5% | 4.836 | 4.505 | +7.4% | 0.3165 | 0.3106 | +1.9% | +15.6% |
| sustained | 14.961 | 11.932 | +25.4% | 4.722 | 3.828 | +23.3% | 0.3156 | 0.3452 | -8.6% | -26.1% |
| multi | 17.644 | 13.994 | +26.1% | 5.197 | 4.612 | +12.7% | 0.2945 | 0.3338 | -11.8% | -21.2% |
| mixed | 17.851 | 11.328 | +57.6% | 5.227 | 4.611 | +13.3% | 0.2928 | 0.3904 | -25.0% | -32.7% |
| paced | 0.053 | 0.053 | +0.0% | 0.110 | 0.103 | +6.7% | 2.0833 | 1.9526 | +6.7% | -1.9% |
| idle | 0.000 | 0.000 | — | 0.001 | 0.001 | -5.5% | — | — | — | — |
| churn | 0.355 | 0.318 | +11.6% | 4.260 | 4.495 | -5.2% | 11.9957 | 14.1301 | -15.1% | -24.2% |
| gc | 13.208 | 10.265 | +28.7% | 5.072 | 4.740 | +7.0% | 0.3901 | 0.4618 | -15.5% | -10.5% |
| c100 | 0.212 | 0.198 | +6.9% | 4.815 | 5.005 | -3.8% | 22.7523 | 24.7589 | -8.1% | -13.6% |
| c1k | 0.252 | 0.232 | +8.5% | 5.682 | 5.531 | +2.7% | 24.7299 | 23.8448 | +3.7% | +69.8% |
| c10k | 0.149 | 0.092 | +61.1% | 5.299 | 3.724 | +42.3% | 34.8952 | 39.7619 | -12.2% | -45.5% |
| paced25k | 0.026 | 0.026 | +0.3% | 0.829 | 1.213 | -31.6% | 32.1281 | 47.0667 | -31.7% | -49.4% |
| c25k | 0.174 | 0.050 | +250.5% | 6.070 | 2.742 | +121.4% | 34.8729 | 57.4255 | -39.3% | -81.3% |
| loss | 0.179 | 0.183 | -2.2% | 0.187 | 0.187 | +0.4% | 1.0547 | 1.0316 | +2.2% | -5.9% |
| unequal | 0.105 | 0.145 | -27.4% | 0.103 | 0.158 | -34.9% | 0.9489 | 1.0914 | -13.1% | +75.4% |
| failure | 4.229 | 4.662 | -9.3% | 3.310 | 3.589 | -7.8% | 0.7828 | 0.7698 | +1.7% | -22.5% |

CPU covers the process hosting both endpoints and the driver. CPU/Gbps is computed per run before taking its median. Cores are process seconds per wall second. Kernel time outside the process and kernel socket memory are excluded. RSS is sampled during traffic. RSS per worker is an amortized ratio.

With both runtimes at eight, sustained Hybrid achieved 25.4% more throughput and used 8.6% less CPU/Gbps than TLS Mux. It also used 23.3% more total CPU and 44.3% more RSS. The original advantage over TLS Mux does not extend to all cases. Short bulk used 1.9% more CPU/Gbps and stop-and-wait single-stream echo was 11.4% slower. At 15.1 Gbps offered load, drain differed and CPU should be interpreted alongside delivered speed. Native one-way sends sometimes stalled for up to 10 seconds, extending the nominal 4-second window.

### 10k and 25k reliability

Three multiplexed modes completed all attempted high concurrency runs. Native failed setup in all nine 10k, 25k and paced-25k attempts. Each logged one MPFallbackTokenInit before setup stopped. The VM reported 2048 token hash buckets. Buckets are not a hard connection limit. Strict mode correctly rejected fallback. No throughput can be inferred for failed native setups. Multiplexing removes per-worker MPTCP token demand. The 25k Hybrid median was 174.07 Mbps with 6.07 cores. At matched 25.8 Mbps, Hybrid used 0.829 cores versus 1.349 for WSSMux and 1.213 for TLS Mux. RSS per stream was similar. A monitored pilot is warranted on a prepared host.

### Resources and latency

| Case | Mode | RSS MiB | RSS B/worker | Heap MiB | Alloc/op | B/echo | GCs | Goroutines | FDs | p50 ms | p95 ms | p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| uploadSingle | WSSMux | 26.82 | 28,123,136 | 5.72 | 3.49 | 156.5 | 2.0 | 23 | 8 | 0.083 | 0.176 | 0.250 |
| uploadSingle | Native MPTCP | 18.96 | 19,886,080 | 1.23 | 0.00 | 7.2 | 0.0 | 14 | 8 | 0.009 | 0.040 | 0.145 |
| uploadSingle | Hybrid | 29.06 | 30,470,144 | 7.44 | 2.53 | 120.0 | 2.0 | 21 | 8 | 0.050 | 0.113 | 0.254 |
| uploadSingle | MPTCP TLS Mux | 24.05 | 25,214,976 | 4.45 | 3.71 | 146.9 | 2.0 | 24 | 8 | 0.097 | 0.198 | 0.289 |
| downloadSingle | WSSMux | 24.84 | 26,046,464 | 5.69 | 3.55 | 149.0 | 2.0 | 23 | 8 | 0.079 | 0.177 | 0.265 |
| downloadSingle | Native MPTCP | 18.82 | 19,738,624 | 1.23 | 0.00 | 1.1 | 0.0 | 14 | 8 | 0.012 | 0.047 | 0.138 |
| downloadSingle | Hybrid | 27.06 | 28,372,992 | 9.98 | 2.28 | 98.3 | 1.0 | 21 | 8 | 0.049 | 0.097 | 0.165 |
| downloadSingle | MPTCP TLS Mux | 24.05 | 25,214,976 | 4.16 | 3.75 | 138.6 | 2.0 | 24 | 8 | 0.099 | 0.198 | 0.280 |
| upload | WSSMux | 39.29 | 2,574,592 | 21.48 | 2.35 | 159.1 | 2.0 | 73 | 14 | 0.092 | 2.657 | 6.353 |
| upload | Native MPTCP | 22.92 | 1,501,952 | 4.11 | 0.02 | 73.7 | 0.0 | 44 | 38 | 0.018 | 0.085 | 1.724 |
| upload | Hybrid | 49.52 | 3,245,312 | 31.36 | 2.31 | 165.8 | 1.0 | 67 | 14 | 0.074 | 2.722 | 6.572 |
| upload | MPTCP TLS Mux | 36.59 | 2,397,952 | 19.19 | 2.46 | 146.7 | 2.0 | 76 | 14 | 0.394 | 1.436 | 3.669 |
| download | WSSMux | 39.27 | 2,573,824 | 21.44 | 2.48 | 157.1 | 2.0 | 73 | 14 | 0.141 | 2.237 | 4.863 |
| download | Native MPTCP | 22.96 | 1,505,024 | 4.12 | 0.00 | 17.3 | 0.0 | 44 | 38 | 0.017 | 0.054 | 0.553 |
| download | Hybrid | 49.45 | 3,240,448 | 32.76 | 2.27 | 175.1 | 1.0 | 67 | 14 | 0.062 | 2.827 | 6.695 |
| download | MPTCP TLS Mux | 38.52 | 2,524,160 | 17.05 | 2.49 | 140.1 | 2.0 | 76 | 14 | 0.401 | 1.360 | 3.461 |
| single | WSSMux | 24.88 | 26,087,424 | 3.60 | 7.98 | 327.1 | 2.0 | 23 | 8 | 0.284 | 0.462 | 0.784 |
| single | Native MPTCP | 18.79 | 19,697,664 | 1.22 | 0.00 | 0.7 | 0.0 | 14 | 8 | 0.034 | 0.072 | 0.142 |
| single | Hybrid | 26.80 | 28,106,752 | 6.91 | 5.27 | 224.3 | 0.0 | 21 | 8 | 0.309 | 0.506 | 0.765 |
| single | MPTCP TLS Mux | 24.11 | 25,284,608 | 4.11 | 7.69 | 253.7 | 1.0 | 24 | 8 | 0.283 | 0.472 | 0.626 |
| pacedSingle | WSSMux | 24.61 | 25,808,896 | 3.60 | 8.02 | 609.1 | 1.0 | 23 | 8 | 0.345 | 0.709 | 1.259 |
| pacedSingle | Native MPTCP | 18.73 | 19,636,224 | 1.23 | 0.02 | 15.7 | 0.0 | 14 | 8 | 0.122 | 0.327 | 0.492 |
| pacedSingle | Hybrid | 24.89 | 26,095,616 | 6.05 | 5.37 | 443.5 | 0.0 | 21 | 8 | 0.378 | 0.898 | 1.814 |
| pacedSingle | MPTCP TLS Mux | 23.82 | 24,977,408 | 2.74 | 8.28 | 437.4 | 1.0 | 24 | 8 | 0.365 | 0.696 | 0.964 |
| pacedBulk | WSSMux | 30.59 | 2,004,736 | 9.93 | 5.14 | 193.2 | 0.0 | 73 | 14 | 0.873 | 2.186 | 3.983 |
| pacedBulk | Native MPTCP | 21.14 | 1,385,216 | 4.09 | 0.01 | 5.2 | 0.0 | 44 | 38 | 0.234 | 0.668 | 1.098 |
| pacedBulk | Hybrid | 41.30 | 2,706,688 | 18.73 | 4.70 | 257.2 | 0.0 | 67 | 14 | 0.712 | 1.728 | 3.125 |
| pacedBulk | MPTCP TLS Mux | 30.33 | 1,987,840 | 9.24 | 5.20 | 162.5 | 0.0 | 76 | 14 | 0.937 | 1.867 | 3.051 |
| pacedNear | WSSMux | 33.20 | 2,175,488 | 10.58 | 5.01 | 150.0 | 1.0 | 73 | 14 | 1.055 | 2.385 | 3.726 |
| pacedNear | Native MPTCP | 21.16 | 1,387,008 | 4.10 | 0.00 | 1.5 | 0.0 | 44 | 38 | 0.180 | 0.567 | 0.960 |
| pacedNear | Hybrid | 41.34 | 2,709,504 | 23.09 | 4.43 | 146.5 | 0.0 | 67 | 14 | 0.841 | 2.244 | 3.450 |
| pacedNear | MPTCP TLS Mux | 30.36 | 1,989,888 | 9.67 | 4.94 | 134.1 | 1.0 | 76 | 14 | 1.106 | 2.340 | 3.559 |
| bulk | WSSMux | 33.34 | 2,184,960 | 10.62 | 4.94 | 157.4 | 1.0 | 73 | 14 | 1.081 | 2.439 | 3.714 |
| bulk | Native MPTCP | 21.16 | 1,386,752 | 4.12 | 0.00 | 0.5 | 0.0 | 44 | 38 | 0.159 | 0.587 | 2.122 |
| bulk | Hybrid | 43.30 | 2,837,504 | 23.12 | 4.38 | 147.4 | 0.0 | 67 | 14 | 0.921 | 2.409 | 3.817 |
| bulk | MPTCP TLS Mux | 32.32 | 2,118,400 | 9.18 | 4.98 | 139.1 | 1.0 | 76 | 14 | 1.041 | 2.216 | 3.302 |
| sustained | WSSMux | 36.04 | 2,361,600 | 12.86 | 5.00 | 133.3 | 5.0 | 73 | 14 | 1.038 | 2.302 | 3.446 |
| sustained | Native MPTCP | 21.15 | 1,386,240 | 4.13 | 0.00 | 0.1 | 0.0 | 44 | 38 | 0.166 | 0.609 | 2.229 |
| sustained | Hybrid | 49.73 | 3,258,880 | 29.02 | 4.38 | 116.2 | 2.0 | 67 | 14 | 0.854 | 2.373 | 4.681 |
| sustained | MPTCP TLS Mux | 34.46 | 2,258,432 | 9.87 | 4.94 | 125.7 | 4.0 | 76 | 14 | 1.123 | 3.089 | 6.333 |
| multi | WSSMux | 29.15 | 955,136 | 8.88 | 1.50 | 50.9 | 1.0 | 105 | 14 | 0.512 | 0.920 | 1.164 |
| multi | Native MPTCP | 21.14 | 692,608 | 2.65 | 0.00 | 0.3 | 0.0 | 76 | 70 | 0.121 | 0.311 | 0.722 |
| multi | Hybrid | 37.16 | 1,217,792 | 18.04 | 1.40 | 42.6 | 0.0 | 99 | 14 | 0.449 | 0.807 | 1.070 |
| multi | MPTCP TLS Mux | 28.24 | 925,440 | 5.94 | 1.46 | 42.2 | 1.0 | 108 | 14 | 0.574 | 1.032 | 1.358 |
| mixed | WSSMux | 33.12 | 1,085,184 | 9.13 | 1.46 | 52.6 | 1.0 | 105 | 14 | 0.558 | 1.312 | 2.539 |
| mixed | Native MPTCP | 23.08 | 756,352 | 4.21 | 0.00 | 0.2 | 0.0 | 76 | 70 | 0.115 | 0.283 | 0.542 |
| mixed | Hybrid | 41.29 | 1,352,960 | 20.60 | 1.38 | 44.1 | 0.0 | 99 | 14 | 0.399 | 0.796 | 1.259 |
| mixed | MPTCP TLS Mux | 30.51 | 999,680 | 7.62 | 1.33 | 40.0 | 1.0 | 108 | 14 | 0.522 | 1.108 | 1.871 |
| paced | WSSMux | 24.87 | 3,259,392 | 3.29 | 2.09 | 398.0 | 0.0 | 57 | 14 | 0.184 | 0.352 | 0.468 |
| paced | Native MPTCP | 18.91 | 2,478,080 | 1.16 | 0.09 | 51.2 | 0.0 | 28 | 22 | 0.135 | 0.313 | 0.431 |
| paced | Hybrid | 31.36 | 4,110,848 | 10.31 | 2.01 | 822.5 | 0.0 | 51 | 14 | 0.173 | 0.339 | 0.436 |
| paced | MPTCP TLS Mux | 24.18 | 3,169,280 | 2.86 | 1.95 | 314.4 | 0.0 | 60 | 14 | 0.162 | 0.311 | 0.445 |
| idle | WSSMux | 39.55 | 41,476 | 8.17 | — | — | 0.0 | 2,041 | 14 | — | — | — |
| idle | Native MPTCP | 30.50 | 31,982 | 3.24 | — | — | 0.0 | 2,012 | 2,006 | — | — | — |
| idle | Hybrid | 45.65 | 47,870 | 14.43 | — | — | 0.0 | 2,035 | 14 | — | — | — |
| idle | MPTCP TLS Mux | 36.90 | 38,695 | 7.68 | — | — | 0.0 | 2,044 | 14 | — | — | — |
| churn | WSSMux | 28.93 | 3,791,360 | 4.60 | 53.28 | 4,996.0 | 103.0 | 56 | 14 | 0.197 | 0.484 | 0.986 |
| churn | Native MPTCP | 22.66 | 2,970,624 | 1.89 | 58.01 | 3,108.9 | 71.0 | 35 | 27 | 0.213 | 0.789 | 1.314 |
| churn | Hybrid | 50.82 | 6,661,120 | 17.16 | 50.35 | 4,539.8 | 31.0 | 52 | 14 | 0.164 | 0.336 | 0.550 |
| churn | MPTCP TLS Mux | 27.54 | 3,610,112 | 5.30 | 52.99 | 4,765.6 | 123.0 | 61 | 14 | 0.185 | 0.380 | 0.726 |
| gc | WSSMux | 35.60 | 291,648 | 12.97 | 1.21 | 61.9 | 4.0 | 297 | 14 | 1.929 | 3.534 | 4.712 |
| gc | Native MPTCP | 27.48 | 225,152 | 7.34 | 0.00 | 0.3 | 0.0 | 268 | 262 | 0.645 | 2.901 | 5.137 |
| gc | Hybrid | 47.68 | 390,624 | 24.98 | 1.19 | 108.5 | 2.0 | 291 | 14 | 2.129 | 5.085 | 7.670 |
| gc | MPTCP TLS Mux | 34.83 | 285,344 | 12.86 | 1.21 | 62.8 | 2.0 | 300 | 14 | 2.826 | 6.498 | 8.573 |
| c100 | WSSMux | 27.13 | 284,508 | 5.39 | 0.49 | 14.0 | 1.0 | 241 | 14 | 0.627 | 1.161 | 1.487 |
| c100 | Native MPTCP | 21.22 | 222,536 | 1.29 | 0.00 | 0.1 | 0.0 | 212 | 206 | 0.198 | 0.468 | 0.891 |
| c100 | Hybrid | 35.23 | 369,459 | 13.66 | 0.35 | 10.3 | 0.0 | 235 | 14 | 0.448 | 0.844 | 1.061 |
| c100 | MPTCP TLS Mux | 26.28 | 275,579 | 3.29 | 0.36 | 10.1 | 2.0 | 244 | 14 | 0.479 | 0.937 | 1.228 |
| c1k | WSSMux | 41.66 | 43,684 | 11.87 | 0.18 | 13.0 | 0.0 | 2,041 | 14 | 7.348 | 13.871 | 16.992 |
| c1k | Native MPTCP | 30.60 | 32,084 | 3.27 | 0.01 | 0.8 | 0.0 | 2,012 | 2,006 | 5.322 | 10.164 | 14.096 |
| c1k | Hybrid | 47.82 | 50,139 | 17.58 | 0.07 | 7.1 | 0.0 | 2,035 | 14 | 2.927 | 8.999 | 14.301 |
| c1k | MPTCP TLS Mux | 40.71 | 42,693 | 10.64 | 0.09 | 7.0 | 0.0 | 2,044 | 14 | 4.231 | 7.112 | 8.423 |
| c10k | WSSMux | 177.87 | 18,651 | 70.99 | 0.51 | 70.0 | 0.0 | 20,041 | 14 | 96.872 | 149.407 | 186.151 |
| c10k | Native MPTCP | — | — | — | — | — | — | — | — | — | — | — |
| c10k | Hybrid | 175.71 | 18,425 | 69.81 | 0.30 | 37.7 | 0.0 | 20,035 | 14 | 47.756 | 83.168 | 107.580 |
| c10k | MPTCP TLS Mux | 173.14 | 18,156 | 68.06 | 0.52 | 70.6 | 0.0 | 20,044 | 14 | 104.250 | 176.181 | 197.332 |
| paced25k | WSSMux | 376.14 | 15,776 | 143.41 | 0.68 | 84.3 | 0.0 | 50,031 | 11 | 6.306 | 14.026 | 45.395 |
| paced25k | Native MPTCP | — | — | — | — | — | — | — | — | — | — | — |
| paced25k | Hybrid | 371.66 | 15,588 | 138.83 | 0.41 | 71.3 | 0.0 | 50,027 | 11 | 2.939 | 5.583 | 7.853 |
| paced25k | MPTCP TLS Mux | 375.34 | 15,743 | 142.95 | 0.43 | 82.9 | 0.0 | 50,033 | 11 | 7.002 | 12.787 | 15.521 |
| c25k | WSSMux | 390.50 | 16,379 | 157.69 | 0.85 | 106.5 | 0.0 | 50,031 | 11 | 486.049 | 960.379 | 1,182.273 |
| c25k | Native MPTCP | — | — | — | — | — | — | — | — | — | — | — |
| c25k | Hybrid | 390.36 | 16,373 | 156.03 | 0.32 | 35.8 | 0.0 | 50,027 | 11 | 136.094 | 247.112 | 262.277 |
| c25k | MPTCP TLS Mux | 387.76 | 16,264 | 154.83 | 0.85 | 99.4 | 0.0 | 50,033 | 11 | 423.771 | 1,084.038 | 1,403.350 |
| loss | WSSMux | 25.06 | 1,642,240 | 4.26 | 3.54 | 492.9 | 0.0 | 73 | 14 | 35.658 | 58.596 | 68.404 |
| loss | Native MPTCP | 21.07 | 1,380,864 | 1.83 | 0.07 | 34.8 | 0.0 | 44 | 38 | 32.648 | 41.694 | 54.178 |
| loss | Hybrid | 33.28 | 2,180,864 | 11.86 | 3.11 | 436.5 | 0.0 | 67 | 14 | 22.417 | 31.265 | 41.609 |
| loss | MPTCP TLS Mux | 23.89 | 1,565,696 | 3.93 | 3.65 | 218.6 | 0.0 | 76 | 14 | 21.478 | 34.703 | 44.201 |
| unequal | WSSMux | 25.16 | 1,649,152 | 4.38 | 4.41 | 552.0 | 0.0 | 73 | 14 | 37.450 | 41.894 | 46.594 |
| unequal | Native MPTCP | 20.87 | 1,367,808 | 1.83 | 0.09 | 40.0 | 0.0 | 44 | 38 | 38.483 | 43.578 | 46.350 |
| unequal | Hybrid | 31.37 | 2,055,680 | 11.81 | 2.73 | 656.2 | 0.0 | 67 | 14 | 41.160 | 56.399 | 62.668 |
| unequal | MPTCP TLS Mux | 24.22 | 1,587,456 | 3.89 | 3.90 | 247.8 | 0.0 | 76 | 14 | 29.165 | 33.415 | 35.730 |
| failure | WSSMux | 27.30 | 3,578,368 | 5.18 | 1.61 | 41.5 | 4.0 | 57 | 14 | 0.098 | 0.202 | 0.281 |
| failure | Native MPTCP | 21.08 | 2,763,264 | 1.20 | 0.00 | 0.1 | 0.0 | 28 | 22 | 0.031 | 0.122 | 0.231 |
| failure | Hybrid | 39.38 | 5,160,960 | 12.32 | 1.36 | 35.9 | 2.0 | 51 | 14 | 0.110 | 0.193 | 0.246 |
| failure | MPTCP TLS Mux | 25.28 | 3,313,152 | 3.57 | 1.36 | 34.8 | 8.0 | 60 | 14 | 0.101 | 0.217 | 0.317 |

### Variation by run

| Case | Mode | Gbps in execution order | Cores in execution order | Cores/Gbps in execution order | p99 in ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| bulk | Hybrid | 15.28 / 8.90 / 20.70 | 4.84 / 3.80 / 5.15 | 0.317 / 0.427 / 0.249 | 3.82 / 10.41 / 3.04 |
| bulk | MPTCP TLS Mux | 13.90 / 14.34 / 16.90 | 4.50 / 4.45 / 4.74 | 0.324 / 0.311 / 0.280 | 3.55 / 3.30 / 2.34 |
| sustained | Hybrid | 13.17 / 17.76 / 14.96 | 4.44 / 4.89 / 4.72 | 0.337 / 0.275 / 0.316 | 6.31 / 4.68 / 4.32 |
| sustained | MPTCP TLS Mux | 12.13 / 11.93 / 9.53 | 4.19 / 3.83 / 3.48 | 0.345 / 0.321 / 0.365 | 4.94 / 6.85 / 6.33 |
| single | Hybrid | 3.05 / 2.97 / 3.84 | 0.98 / 0.97 / 0.98 | 0.322 / 0.326 / 0.255 | 0.77 / 0.88 / 0.61 |
| single | MPTCP TLS Mux | 3.21 / 3.44 / 4.38 | 1.18 / 1.23 / 1.20 | 0.367 / 0.358 / 0.274 | 0.67 / 0.63 / 0.46 |
| upload | Hybrid | 15.79 / 12.98 / 16.29 | 5.58 / 5.17 / 5.63 | 0.354 / 0.398 / 0.345 | 6.51 / 9.12 / 6.57 |
| upload | MPTCP TLS Mux | 15.42 / 11.74 / 15.35 | 5.34 / 4.81 / 5.36 | 0.347 / 0.409 / 0.349 | 3.39 / 6.27 / 3.67 |
| download | Hybrid | 15.55 / 17.77 / 17.69 | 5.42 / 5.64 / 5.76 | 0.349 / 0.317 / 0.326 | 7.78 / 6.06 / 6.69 |
| download | MPTCP TLS Mux | 16.44 / 15.06 / 15.43 | 5.43 / 5.27 / 5.34 | 0.330 / 0.350 / 0.346 | 2.90 / 3.53 / 3.46 |
| c10k | Hybrid | 0.15 / 0.15 / 0.24 | 5.30 / 5.19 / 6.56 | 36.525 / 34.895 / 27.591 | 193.02 / 107.58 / 67.00 |
| c10k | MPTCP TLS Mux | 0.09 / 0.09 / 0.09 | 3.83 / 3.72 / 3.53 | 41.455 / 39.762 / 39.086 | 197.33 / 183.94 / 258.85 |
| c25k | Hybrid | 0.17 / 0.11 / 0.21 | 6.07 / 5.44 / 6.26 | 34.873 / 48.883 / 30.543 | 262.28 / 491.28 / 170.84 |
| c25k | MPTCP TLS Mux | 0.05 / 0.06 / 0.05 | 2.85 / 2.74 / 2.73 | 57.425 / 49.485 / 58.477 | 1,418.85 / 1,321.60 / 1,403.35 |

## Why download p99 and RSS increased

In the main 16-stream download the p99 was 6.69 ms versus 3.46 ms on TLS Mux. In the release comparison it was 2.84 versus 1.38 ms. A smaller per-stream flow-control window changed both the latency and throughput distributions. This is evidence for buffering and flow-control waits as contributors. We did not isolate every scheduling delay.

Three 4-second Hybrid runs per direction and window with otherwise identical settings. Small is 256 KiB, net is 1 MiB, wide is 16 MiB. The session budget stays at 32 MiB.

| Build | Case | n | Mbps | Cores | System cores | Cores/Gbps | RSS MiB | Heap MiB | p99 ms | Read calls/Gbit | Write calls/Gbit | Alloc/op | B/op | GC |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| small | download | 3 | 22,959.54 | 5.371 | — | 0.2438 | 43.45 | 21.27 | 2.935 | 2,558 | 2,566 | 2.23 | 82.9 | 1.0 |
| small | upload | 3 | 17,285.09 | 5.254 | — | 0.3039 | 45.50 | 23.83 | 3.589 | 2,524 | 2,535 | 2.23 | 94.7 | 1.0 |
| net | download | 3 | 19,289.53 | 5.587 | — | 0.2966 | 51.70 | 34.44 | 6.016 | 1,623 | 2,080 | 2.26 | 158.3 | 1.0 |
| net | upload | 3 | 21,036.74 | 5.736 | — | 0.2727 | 51.50 | 34.52 | 4.476 | 1,863 | 2,099 | 2.24 | 146.5 | 1.0 |
| wide | download | 3 | 2,518.10 | 0.670 | — | 0.2596 | 47.53 | 28.70 | 2.149 | 1,753 | 1,936 | 2.08 | 199.1 | 1.0 |
| wide | upload | 3 | 10,944.29 | 2.323 | — | 0.2187 | 47.43 | 32.07 | 1.839 | 2,092 | 1,940 | 2.06 | 123.6 | 1.0 |

The 256 KiB setting reduced download p99 by 51.2% and increased throughput by 19.0% relative to 1 MiB. It also cost 17.8% in upload throughput. At 16 MiB, median download elapsed time rose to 14.14 seconds, including drain, and peak Write duration exceeded 12 seconds. The lower p99 masks rare long stalls. Do not select this setting by p99 alone. No automatic change to existing windows was made.

In the direct download comparison the ready heaps were 13.76 MiB for Hybrid and 5.38 MiB for TLS Mux. The corresponding end heaps were 33.58 and 17.74 MiB. Extra live storage is already visible before traffic. With more than two Go processors, the Hybrid sender reserves 16,384 small admission slots plus 2,049 regular slots, versus the 1,024-entry shaper. Three duplex carriers create six sender queues. Private ciphertext staging is bounded by 67,584 bytes per active writing endpoint, so it cannot explain the full RSS delta.

The sample-based download heap profiles across three processes attributed 34.3% of retained sample bytes to smux session creation and 31.6% to smux allocator pools. TLS Mux showed 72.7% in allocator pools. The shift in heap size, session allocation and window sensitivity supports a combination of fixed queues and in-flight payloads. Heap samples and RSS refer to different times. This evidence does not establish an exact partition of the earlier 44.3% increase.

### CPU, allocation, GC and lock profiles

| Build | Case | n | Mbps | Cores | System cores | Cores/Gbps | RSS MiB | Heap MiB | p99 ms | Read calls/Gbit | Write calls/Gbit | Alloc/op | B/op | GC |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| audit | bulk | 3 | 28,505.44 | 5.848 | 2.068 | 0.2054 | 45.67 | 19.26 | 1.710 | 2,620 | 2,138 | 4.12 | 123.4 | 1.0 |
| audit | download | 3 | 25,003.96 | 5.788 | 1.942 | 0.2315 | 51.91 | 33.58 | 3.461 | 1,796 | 2,090 | 2.23 | 135.0 | 1.0 |
| tls | bulk | 3 | 17,120.94 | 4.552 | 2.183 | 0.2623 | 32.93 | 10.98 | 2.762 | 6,043 | 9,458 | 5.04 | 136.4 | 1.0 |
| tls | download | 3 | 21,220.35 | 5.238 | 2.209 | 0.2498 | 40.91 | 18.20 | 1.656 | 7,436 | 9,307 | 3.06 | 147.6 | 2.0 |

Separate 4-second repetitions collected CPU, heap, block and mutex profiles, 48 files total. Aggregated CPU samples for Hybrid bulk showed 35.6% in the syscall wrapper, 13.9% in memmove, 25.0% in AES-GCM encrypt/decrypt and 4.7% in masking. Download showed 33.1%, 20.9% and 26.2% for syscall, copy and AES-GCM respectively. Syscall wrapper samples do not measure total kernel work. System cores use process getrusage. The median for profiled downloads was 1.94 vs 2.21 cores for TLS Mux. Per-Gbit call counts use Linux process read/write accounting. They exclude unrelated syscalls.

Download block profiles attributed 95.2% of cumulative blocked time to select. That includes idle goroutines. The merged Hybrid download mutex profile sampled 605.7 ms of delay, 60.2% at runtime unlock and 39.6% at sync.Mutex.Unlock. The receiver verification stack carried most of the latter cumulative time. Bulk mutex delay was 96.8% runtime unlock. These figures do not demonstrate that one application mutex caused p99. Median GC counts were one for Hybrid download and two for TLS Mux during profiling.

### Tail coalescing versus the previous implementation

Prior uses ae5a9173 plus transfer instrumentation, net uses the joined frame implementation and tls is TLS Mux. Each case ran for five seconds three times. The 64 KiB write used to leave a 16-byte remainder. Two smux PSHs can now share a binary message. Four full encrypted records plus a short tail can use one vectored socket write. No second application write is awaited.

| Build | Case | n | Mbps | Cores | System cores | Cores/Gbps | RSS MiB | Heap MiB | p99 ms | Read calls/Gbit | Write calls/Gbit | Alloc/op | B/op | GC |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| prior | download | 3 | 22,078.98 | 5.315 | — | 0.2407 | 53.46 | 38.75 | 5.357 | 2,325 | 5,904 | 2.27 | 135.8 | 1.0 |
| prior | sustained | 3 | 18,597.65 | 4.615 | — | 0.2482 | 45.48 | 21.90 | 3.178 | 3,109 | 5,948 | 4.24 | 126.1 | 0.0 |
| prior | upload | 3 | 18,630.73 | 5.299 | — | 0.2839 | 51.77 | 34.15 | 6.074 | 2,081 | 5,912 | 2.26 | 150.0 | 1.0 |
| net | download | 3 | 27,162.06 | 5.820 | — | 0.2143 | 55.42 | 35.47 | 4.675 | 1,802 | 2,090 | 2.23 | 121.3 | 2.0 |
| net | sustained | 3 | 20,701.40 | 4.819 | — | 0.2328 | 41.38 | 22.24 | 2.843 | 2,524 | 2,138 | 4.10 | 123.9 | 0.0 |
| net | upload | 3 | 17,955.82 | 5.354 | — | 0.2881 | 53.64 | 39.22 | 6.088 | 1,661 | 2,073 | 2.26 | 158.3 | 1.0 |
| tls | download | 3 | 21,145.78 | 5.215 | — | 0.2473 | 38.54 | 24.34 | 2.438 | 6,858 | 9,368 | 2.91 | 123.5 | 2.0 |
| tls | sustained | 3 | 15,227.23 | 4.341 | — | 0.2851 | 30.51 | 11.87 | 3.557 | 5,938 | 9,441 | 4.96 | 136.0 | 1.0 |
| tls | upload | 3 | 16,020.93 | 5.001 | — | 0.3184 | 38.31 | 21.77 | 4.811 | 5,602 | 9,449 | 2.57 | 139.2 | 2.0 |

In this comparison the change cut write calls per Gbit by about 64%. Download and echo throughput rose, but upload fell 3.6% relative to prior. No blanket improvement is claimed.

### Alternative runtime settings

Four alternating runs, Hybrid at five Go processors versus TLS Mux at eight on the same VM. One-way windows were 4 s and echo windows 8 s. The shared process limit affects both endpoints and the driver. This is a separate deployment experiment with unequal settings. The write p99 tradeoff remains pronounced.

| Build | Case | n | Mbps | Cores | System cores | Cores/Gbps | RSS MiB | Heap MiB | p99 ms | Read calls/Gbit | Write calls/Gbit | Alloc/op | B/op | GC |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| hybrid | download | 4 | 28,081.90 | 4.531 | — | 0.1615 | 57.39 | 33.02 | 6.248 | 1,484 | 2,039 | 2.25 | 150.7 | 2.0 |
| hybrid | sustained | 4 | 24,753.54 | 4.204 | — | 0.1685 | 45.39 | 23.79 | 1.875 | 2,369 | 2,142 | 4.06 | 107.3 | 1.0 |
| hybrid | upload | 4 | 26,063.81 | 4.548 | — | 0.1750 | 54.49 | 35.06 | 6.035 | 1,477 | 2,038 | 2.25 | 159.7 | 1.5 |
| mptcpmux | download | 4 | 23,415.77 | 5.405 | — | 0.2317 | 36.39 | 19.76 | 0.741 | 7,999 | 9,253 | 3.21 | 122.8 | 2.0 |
| mptcpmux | sustained | 4 | 17,673.24 | 4.582 | — | 0.2614 | 32.49 | 10.59 | 2.087 | 5,953 | 9,450 | 4.98 | 130.5 | 2.0 |
| mptcpmux | upload | 4 | 21,828.26 | 5.256 | — | 0.2401 | 37.53 | 22.02 | 1.261 | 7,078 | 9,333 | 2.97 | 128.3 | 2.0 |

## Reliability under disruption

Loss uses 4 ms delay with 2 ms variation, 0.2% loss and 60 Mbit/s per interface. Unequal uses 3 and 13 ms per direction with 60 Mbit/s. Failure takes down the primary link for approximately four seconds. The outage progress counter excludes the initial 250 ms. Max is the median of each run’s worst operation, not a failover timer.

| Case | Transport | Mbps | p99 ms | Max ms | Outage replies | Minimum per worker | TCP retransmits | MPTCP OFO | End subflows |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| loss | WSSMux | 110.04 | 68.404 | 95.94 | — | — | 86 | 0 | 0 |
| loss | Native MPTCP | 127.41 | 54.178 | 282.57 | — | — | 127 | 283 | 32 |
| loss | Hybrid | 179.18 | 41.609 | 61.62 | — | — | 121 | 6,920 | 6 |
| loss | MPTCP TLS Mux | 183.28 | 44.201 | 62.51 | — | — | 149 | 8,703 | 6 |
| unequal | WSSMux | 111.31 | 46.594 | 59.02 | — | — | 0 | 0 | 0 |
| unequal | Native MPTCP | 109.72 | 46.350 | 51.89 | — | — | 0 | 4,407 | 32 |
| unequal | Hybrid | 105.35 | 62.668 | 82.01 | — | — | 2 | 5,691 | 6 |
| unequal | MPTCP TLS Mux | 145.11 | 35.730 | 79.76 | — | — | 0 | 5,148 | 6 |
| failure | WSSMux | 2,204.63 | 0.281 | 4,375.34 | 0 | 0 | 17 | 0 | 0 |
| failure | Native MPTCP | 10,265.54 | 0.231 | 415.30 | 598,582 | 71,006 | 34 | 0 | 16 |
| failure | Hybrid | 4,229.22 | 0.246 | 420.26 | 243,369 | 28,054 | 18 | 48 | 6 |
| failure | MPTCP TLS Mux | 4,661.86 | 0.317 | 209.05 | 276,558 | 29,915 | 23 | 53 | 6 |

TLS Mux sustained 145.1 Mbps on unequal links compared with 105.3 for Hybrid. During withdrawal every MPTCP worker made progress. WSSMux stopped until the original link recovered. A separate path-manager test withdrew and re-advertised an endpoint three times per encrypted MPTCP transport and observed 2 → 1 → 2 → 2 established paths on the same socket. It also verified single-path admission, waiting for two and delayed rejoin.

A complete Hybrid carrier close interrupted 16 pending reads promptly. A sibling still carried old and new streams and a replacement carrier accepted traffic. No replay or migration of affected streams is provided. In the single-interface deployment a cut to the only usable link removes the redundancy seen with two virtual paths.

### Single-interface control

One veth path, one initial subflow per MPTCP socket, 46.5 ms delay and 60 Mbit/s per direction, three 3-second runs. This models the observed RTT only. These are aggregate echo rates in both directions. The single-path validator requires an established subflow and uses the same strict transport verification.

| Case | Hybrid Gbps | TLS Mux Gbps | Speed Δ | Hybrid cores | TLS Mux cores | CPU Δ | Hybrid cores/Gbps | TLS Mux cores/Gbps | Cost Δ | p99 Δ |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| bulk | 0.106 | 0.080 | +31.3% | 0.125 | 0.103 | +21.3% | 1.1808 | 1.4027 | -15.8% | -55.0% |

| Workload | Workers | Mux carriers¹ | WSSMux Mbps | Native Mbps | Hybrid Mbps | TLS Mux Mbps | Speed Δ | CPU/Gbps Δ | RSS Δ | p99 Δ |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| bulk | 16 | 3 | 105.89 | 77.04 | 105.62 | 80.46 | -0.3% | +5.7% | +35.2% | -10.3% |

¹ Initial mux connections. Native creates one socket per worker. Deltas compare Hybrid with WSSMux. Missing measurements appear as —.

### Admission cost and lifecycle review

Two live carriers, eight concurrent callers, one million two-candidate decisions per trial, three repetitions. Hybrid took 134.33 ms wall and 346.95 ms CPU at the median versus 135.30 ms and 350.18 ms for the TCP pressure control. This is about 8.67 ms of CPU per 25k two-candidate decisions. It is a microbenchmark of cached selection. The high fan-out fixture statically assigns streams and cannot independently measure live selection. Health checks are serialized per carrier and sampled at most once per 50 ms during selection.

Reviewed copied admission payloads, private prefix and tail insertion, mask ownership, request cancellation, partial socket writes, FIN ordering, notification, shaper drain and pool release. The sender retains ownership until completion, including after the caller times out. Short writes terminate the session. Credits exclude header bytes. Targeted Linux race suites passed for smux, networking, MPTCP, server and end-to-end paths. CLI and settings round trips passed in a Linux guest. Four lifecycle generations returned to 11 goroutines and 5 FDs with 1.46–1.47 MB retained heap. This is bounded test evidence, not proof of leak freedom over months.

### Caveats and reproducibility

Use tools/hybrid/README.md and tools/hybrid/run.sh. The 288-run matrix uses the same primary binary, reindexing supplemental repetitions and using the complete disturbance series. The first shorter disturbance results remain in the evidence. The [high-concurrency measurements](https://github.com/dr-hoseyn/BackPack/blob/115d6460f88ddf7217f0577521c4523a1d214839/tools/hybrid/fanout-results.json) retain each 10k and 25k sample. The report lists each failed cell and the machine-readable results retain every failed attempt. Raw trial logs, environment and profile data are in the separate local evidence bundle. An interrupted window run, a guest boot failure, a loader failure in the first race launcher and a Windows-only syscall build error were retained. Linux reruns passed. The host emitted WHPX interrupt warnings. Run order, warm-up, host load and short durations can change rankings.

For strict TCP or WSSMux, use mptcp_required with mptcp_min_subflows set to 1 on single-path hosts. Zero preserves legacy behavior. Higher values through 32 wait up to five seconds at admission, bounded by the surrounding context. This counts established subflows, not independent interfaces. Do not require two on a host with only one available path. For rollback, drain streams, restore the previous binaries or disable both strict MPTCP options and remove the minimum on both peers. Keep the existing TLS settings.

### Failed main samples

- c10k / mptcp / repetition 1 / exit 1 / token fallbacks 1
- paced25k / mptcp / repetition 1 / exit 1 / token fallbacks 1
- c25k / mptcp / repetition 1 / exit 1 / token fallbacks 1
- paced25k / mptcp / repetition 2 / exit 1 / token fallbacks 1
- c25k / mptcp / repetition 2 / exit 1 / token fallbacks 1
- c10k / mptcp / repetition 2 / exit 1 / token fallbacks 1
- c10k / mptcp / repetition 3 / exit 1 / token fallbacks 1
- paced25k / mptcp / repetition 3 / exit 1 / token fallbacks 1
- c25k / mptcp / repetition 3 / exit 1 / token fallbacks 1
