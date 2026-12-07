# WSSMux Carrier ready-write batching experiment

**Recommendation: abandon this implementation for the production Carrier path.** Mixed successful writes/GiB fell by only 0.33% for the contiguous write and 0.34% for writev. Neither improved paired total CPU/GiB. The writev variant raised paired Mixed open- and fresh-connection p99 by 9.47% and 10.34%. Keep the experiment and evidence available for review.

The baseline was the actual repository main, `a759598d0153d8537786ed7e07c806b60b5f38c3`, verified again after the runs. PRs [#274](https://github.com/dr-hoseyn/BackPack/pull/274), [#275](https://github.com/dr-hoseyn/BackPack/pull/275) and [#276](https://github.com/dr-hoseyn/BackPack/pull/276) were open drafts. The #275 fixture is pinned at `4c395fa0`. Its historical numbers were context only. [Independent main baseline](https://github.com/dr-hoseyn/BackPack/actions/runs/47846458888) · [Paired measurement and race logs](https://github.com/dr-hoseyn/BackPack/actions/runs/47850096546)

## Architecture and readiness

The shaper can have multiple scheduled requests ready. Its single sender pops one request, passes the separate header and payload through `muxVectorSocket.WriteBuffers`, and waits for completion. The socket wrapper maintains the write deadline and updates progress. `webSocketStream.WriteBuffers` serializes writes and calls Gorilla, which obtains a pooled buffer, frames and masks the message if required, and sends it under the connection write lock. Reverse server SYN and following address already share a message. The pool releases its buffer once the write completes. [smux send and shaper loops](https://github.com/dr-hoseyn/BackPack/blob/a759598d/third_party/smux/session.go#L629) · [Socket wrapper](https://github.com/dr-hoseyn/BackPack/blob/a759598d/internal/utils/network/mux_socket.go#L146) · [WebSocket path](https://github.com/dr-hoseyn/BackPack/blob/a759598d/internal/utils/network/ws_stream.go#L200)

The server uses Go TLS and the client uTLS. Both hold the TLS output lock. Their record loops encrypt one record into one scratch buffer, write it synchronously, then reuse the buffer for the next. Adjacent syscalls therefore do not identify two independently ready ciphertext buffers. A below-TLS shim collecting across calls would delay a write or change what its successful completion guarantees. The current `WSMuxFrameSize` already aligns a 32 KiB configured limit to 32,752 smux payload bytes to avoid header-sized tails. Small TLS writes can come from smux open, FIN, keepalive and window updates, small data messages and tails of larger writes. Encrypted syscall sizes do not identify the proportion from each opcode. [Send-side alignment](https://github.com/dr-hoseyn/BackPack/blob/a759598d/internal/utils/network/ws_tls_size.go#L11) · [Go TLS records](https://github.com/golang/go/blob/go1.26.11/src/crypto/tls/conn.go#L980) · [uTLS records](https://github.com/refraction-networking/utls/blob/v1.8.2/conn.go#L975)

The old shaper prototype under `tools/wssmuxbatch` puts multiple smux frames inside one WebSocket message. That can reduce submissions, but moves WebSocket and TLS boundaries and is outside this experiment. The #276 writer can remove a Gorilla handle allocation and still enters the same synchronous TLS loop. Neither change exposes a ready-ciphertext queue.

## Scratch implementation and measured alternatives

The experiment only considers the **current** TLS 1.3 application write on direct TCP. Once record sizing is steady, a full record may be followed by a plaintext tail of 1–512 bytes already present in the same call. If spare capacity in the same pooled ciphertext array can hold both, existing TLS routines seal the tail with its own header, sequence number and tag. The implementation then submits both records through a contiguous TCP write or through a two-element `net.Buffers` vector on the original TCP socket. In either case all submission and byte accounting remain synchronous. The array stays owned by the TLS write call. Connections with a raw wrapper and cases with insufficient capacity use the original path. This prototype does not combine distinct WebSocket writes, change message boundaries, or add timed collection.

The experiment is opt-in via `BP_READY_WRITE` only in scratch binaries. The production tree, installed Go toolchain and dependency cache are untouched. The eligible guard and submission helper are identical in both TLS libraries. `readyWriteTail` seals the tail, `readySubmit` selects transport submission, and `readyPlaintextAccepted` maps short progress to completed TLS records. The vector needs temporary slice descriptors. Go 1.26.11 escape diagnostics on Windows show that those descriptors can escape. On Linux the clean allocation totals were nearly unchanged because batches were rare.

## Method

The standalone baseline ran on AMD EPYC 9V74. The paired run used AMD EPYC 9V45 with Go 1.26.11 on Linux and GOMAXPROCS=4. Each workload used ten alternating blocks, in forward and reverse order across the baseline and both variants. Each clean run byte-verified 1 GiB of bidirectional application payload. Mixed also verified 512 64-byte request/reply probes, for an additional 64 KiB. CPU and throughput came from untraced windows. Peak RSS sums both per-process high-water marks. HeapAlloc is sampled after a separate forced GC. Goroutines and FDs are process totals at the end of the window, not peaks. p50, p95 and p99 are medians of the corresponding per-run quantiles. The paired percentage is the median of within-block changes and can differ from comparing marginal medians. Profiles and traces were collected in separate passes. Each trace uses a shorter transfer and gives a single successful-write/GiB observation per variant and workload.

## Independent current-main baseline

| Workload | Metric | main |
| --- |  ---: | ---: |
| Bulk | Carrier writes/GiB | 70,176 |
| Bulk | Write calls ≤512 B (%) | 6.566 |
| Bulk | Carrier write CPU-s/GiB (sampled) | 0.630 |
| Bulk | CPU-s/GiB | 2.884 |
| Bulk | Goodput Gbit/s | 9.459 |
| Bulk | Bulk p99 ms | 6.358 |
| Mixed | Carrier writes/GiB | 107,511 |
| Mixed | Write calls ≤512 B (%) | 38.507 |
| Mixed | Carrier write CPU-s/GiB (sampled) | 0.640 |
| Mixed | CPU-s/GiB | 2.994 |
| Mixed | Goodput Gbit/s | 8.946 |
| Mixed | Bulk p99 ms | 6.949 |

## Bulk

| Metric | main | Contiguous | writev |
| --- |  ---: | ---: | ---: |
| CPU-s/GiB | 2.225 | 2.226 | 2.232 |
| Goodput Gbit/s | 11.476 | 11.477 | 11.366 |
| Allocations/GiB | 303,245 | 303,352 | 303,150 |
| Allocated MiB/GiB | 13.125 | 13.015 | 13.082 |
| Peak RSS MiB | 61.326 | 60.898 | 60.928 |
| Post-GC live heap MiB | 9.261 | 8.833 | 9.000 |
| Goroutines at end | 79 | 79 | 79 |
| FDs at end | 28 | 30 | 29 |
| Bulk p50 ms | 2.701 | 2.651 | 2.712 |
| Bulk p95 ms | 4.575 | 4.473 | 4.483 |
| Bulk p99 ms | 5.879 | 5.513 | 5.703 |
| Carrier writes/GiB | 70,464 | 70,176 | 70,176 |
| Carrier reads/GiB | 40,576 | 40,576 | 39,792 |
| Carrier write CPU-s/GiB (sampled) | 0.540 | 0.570 | 0.470 |
| Carrier read CPU-s/GiB (sampled) | 0.170 | 0.130 | 0.130 |
| Write calls ≤512 B (%) | 5.450 | 4.856 | 5.860 |
| Write calls >16406 B | 0 | 0 | 0 |
| Writev calls (attempts) | 0 | 0 | 0 |
| Write EAGAIN/GiB | 0.000 | 0.000 | 0.000 |
| Short positive writes (trace) | 0 | 0 | 0 |

Paired median changes and min/max across ten pairs.

| Metric | Contiguous | writev |
| --- |  ---: | ---: |
| CPU-s/GiB | -0.15% [-3.82, +4.54] | +0.43% [-3.97, +3.16] |
| Goodput Gbit/s | +0.00% [-9.03, +13.34] | -0.10% [-15.97, +12.94] |
| Allocations/GiB | +0.04% [-0.15, +0.12] | -0.02% [-0.11, +0.18] |
| Allocated MiB/GiB | -1.17% [-7.51, +8.50] | -1.26% [-6.12, +5.87] |
| Peak RSS MiB | -1.11% [-2.20, +3.70] | -0.34% [-2.94, +2.93] |
| Post-GC live heap MiB | -5.14% [-16.39, +4.65] | -0.11% [-8.69, +3.35] |
| Goroutines at end | +0.00% [-1.27, +2.53] | +0.00% [-2.47, +2.56] |
| FDs at end | +3.51% [-6.67, +7.14] | +0.00% [-6.67, +3.57] |
| Bulk p50 ms | -0.25% [-16.19, +2.04] | +0.63% [-14.80, +9.78] |
| Bulk p95 ms | -2.17% [-14.05, +14.27] | -1.16% [-14.33, +20.80] |
| Bulk p99 ms | -2.37% [-19.21, +26.50] | -1.08% [-13.09, +32.40] |

Successful Carrier write sizes in the separate trace, in operations.

| Bytes | main | Contiguous | writev |
| --- |  ---: | ---: | ---: |
| 1-128 | 52 | 34 | 34 |
| 129-512 | 188 | 179 | 223 |
| 513-1024 | 0 | 0 | 0 |
| 1025-4096 | 29 | 19 | 12 |
| 4097-8192 | 39 | 58 | 21 |
| 8193-16384 | 68 | 77 | 33 |
| 16385-16406 | 4,028 | 4,019 | 4,063 |
| 16407-32768 | 0 | 0 | 0 |
| 32769-65536 | 0 | 0 | 0 |
| 65537+ | 0 | 0 | 0 |

## Mixed

| Metric | main | Contiguous | writev |
| --- |  ---: | ---: | ---: |
| CPU-s/GiB | 2.301 | 2.318 | 2.314 |
| Goodput Gbit/s | 11.152 | 10.928 | 11.067 |
| Allocations/GiB | 352,847 | 353,029 | 352,965 |
| Allocated MiB/GiB | 16.124 | 15.781 | 15.900 |
| Peak RSS MiB | 62.826 | 62.648 | 62.705 |
| Post-GC live heap MiB | 8.888 | 8.610 | 9.034 |
| Goroutines at end | 79 | 79 | 79 |
| FDs at end | 28 | 29 | 29 |
| Bulk p50 ms | 2.803 | 2.766 | 2.808 |
| Bulk p95 ms | 4.751 | 4.735 | 4.758 |
| Bulk p99 ms | 5.885 | 5.859 | 6.024 |
| Open p50 ms | 2.007 | 2.047 | 2.057 |
| Open p95 ms | 3.666 | 3.766 | 3.930 |
| Open p99 ms | 4.650 | 4.850 | 5.138 |
| Fresh p50 ms | 2.701 | 2.765 | 2.851 |
| Fresh p95 ms | 4.825 | 4.909 | 5.006 |
| Fresh p99 ms | 6.215 | 6.063 | 6.722 |
| Carrier writes/GiB | 107,447 | 107,095 | 107,079 |
| Carrier reads/GiB | 63,874 | 63,906 | 65,936 |
| Carrier write CPU-s/GiB (sampled) | 0.690 | 0.600 | 0.670 |
| Carrier read CPU-s/GiB (sampled) | 0.180 | 0.150 | 0.090 |
| Write calls ≤512 B (%) | 38.560 | 38.448 | 38.200 |
| Write calls >16406 B | 0 | 8 | 22 |
| Writev calls (attempts) | 0 | 0 | 22 |
| Write EAGAIN/GiB | 0.000 | 0.000 | 0.000 |
| Short positive writes (trace) | 0 | 0 | 0 |

Paired median changes and min/max across ten pairs.

| Metric | Contiguous | writev |
| --- |  ---: | ---: |
| CPU-s/GiB | +0.07% [-2.63, +3.79] | +0.64% [-2.05, +3.27] |
| Goodput Gbit/s | -0.05% [-4.82, +3.61] | +0.03% [-3.62, +4.36] |
| Allocations/GiB | +0.06% [-0.27, +0.32] | -0.02% [-0.09, +0.25] |
| Allocated MiB/GiB | -1.07% [-9.45, +9.02] | -0.00% [-5.41, +7.19] |
| Peak RSS MiB | -0.09% [-1.94, +2.60] | -0.25% [-1.96, +1.72] |
| Post-GC live heap MiB | -1.15% [-21.15, +17.01] | +1.66% [-12.42, +7.23] |
| Goroutines at end | +0.00% [+0.00, +3.85] | +0.00% [-2.50, +2.56] |
| FDs at end | +0.00% [-3.45, +7.14] | +0.00% [-3.45, +10.71] |
| Bulk p50 ms | -1.80% [-6.28, +2.19] | -0.11% [-3.74, +3.45] |
| Bulk p95 ms | +0.01% [-7.01, +7.27] | +1.53% [-3.07, +4.21] |
| Bulk p99 ms | -0.34% [-8.89, +7.52] | +3.56% [-7.85, +12.64] |
| Open p50 ms | +2.36% [-5.85, +13.03] | +2.22% [-6.31, +14.64] |
| Open p95 ms | +3.68% [-9.01, +17.65] | +6.36% [-2.48, +18.23] |
| Open p99 ms | +1.79% [-15.14, +49.00] | +9.47% [-10.96, +113.56] |
| Fresh p50 ms | +1.40% [-5.97, +8.91] | +4.28% [-2.90, +9.28] |
| Fresh p95 ms | -0.29% [-9.21, +7.26] | +3.59% [-6.28, +14.54] |
| Fresh p99 ms | +2.81% [-17.11, +17.09] | +10.34% [-6.04, +34.63] |

Successful Carrier write sizes in the separate trace, in operations.

| Bytes | main | Contiguous | writev |
| --- |  ---: | ---: | ---: |
| 1-128 | 2,370 | 2,348 | 2,347 |
| 129-512 | 222 | 228 | 212 |
| 513-1024 | 0 | 0 | 0 |
| 1025-4096 | 19 | 10 | 38 |
| 4097-8192 | 15 | 18 | 6 |
| 8193-16384 | 34 | 28 | 44 |
| 16385-16406 | 4,062 | 4,060 | 4,030 |
| 16407-32768 | 0 | 8 | 22 |
| 32769-65536 | 0 | 0 | 0 |
| 65537+ | 0 | 0 | 0 |

## Interpreting the results

In Bulk the trace saw zero writes larger than 16,406 bytes and zero vector syscalls for both variants. The nominal write-count change there cannot be attributed to batching. In Mixed there were only eight successful contiguous writes larger than one full TLS record and 22 vector calls, out of more than 6,600 successful Carrier writes in each trace. The observed small-write fraction stayed near 38%. Most small writes are not eligible under this guard. Even the baseline count of adjacent timestamps with suitable sizes is an upper bound on opportunity. It does not show simultaneous ownership of the records or prove which smux command generated them.

For Mixed, total CPU/GiB was +0.07% for contiguous and +0.64% for writev by the paired median. The single CPU-profile pass had Carrier write samples of 0.690, 0.600 and 0.670 CPU-s/GiB respectively. The observed CPU attribution did not translate into a reduction in clean whole-process CPU. Neither variant demonstrated a goodput gain. The Mixed peak RSS and allocation totals were close, and sampled post-GC live heap moved −1.15% and +1.66% by paired medians. These short loopback runs do not establish WAN latency or sustained retention.

## Correctness

Targeted Linux race tests passed for Go TLS and uTLS. They compared encrypted bytes, sequence numbers and buffer identity against individual record writes on a direct TCP pair. They exercised single-write fallback, no-spare-capacity fallback, wrapped sockets, injected partial and nil-error short writes, expired deadlines, local close and peer reset.

Both candidate modes passed the existing selected WSSMux race suites for the network, relay, client and server transports and end-to-end packages. Those include blocked frame deadlines, live concurrent streams, half-close, control handling and Carrier replacement. WAN tests requiring a network namespace or netem were skipped under the standard fixture. No short Carrier writes or write EAGAIN occurred in the performance traces. A separate direct TCP test with the peer deliberately stalled observed a kernel EAGAIN for both write and writev in the Linux guest. Both returned at the write deadline. [Native validation](https://github.com/dr-hoseyn/BackPack/actions/runs/47850096546/job/146736186607)

The first experimental revision also allowed contiguous batching on a raw connection wrapper. An unchanged test then counted the combined socket call as one TLS record. The final experiment scopes both modes to direct TCP, preserves wrapper call semantics and passes the original test. The independent wire comparison counts distinct TLS records even when one TCP call delivers both.

## Files and reproduction

- `tools/carrierready/overlay.py` injects the experimental branch into `writeRecordLocked` in the scratch builds. `tls-experiment.go.txt` contains the three helpers and `tls-experiment_test.go.txt` the tests.
- `prototype.sh` builds an overlay for Go TLS and a temporary copy of uTLS, then runs the targeted and existing race tests.
- `fixture.py`, `run.sh` and `measure.py` extend the pinned test fixture and report clean, syscall and sampled CPU metrics. `ARCHITECTURE.md` records the design decision before implementation. The workflow schedules the Linux experiment.
- `4bac59a3` is the tested prototype commit for the paired benchmark. A supplemental test commit adds the stalled-receiver EAGAIN case without changing the prototype. There is no production integration or merge request for enabling batching.

```bash
bash tools/carrierready/run.sh ./baseline baseline
bash tools/carrierready/run.sh ./paired paired
python3 tools/carrierready/measure.py ./baseline
python3 tools/carrierready/measure.py ./paired
```

The attached evidence contains all 60 clean same-host measurements and the 20 standalone baseline measurements, socket histograms and raw strace, CPU profiles and summarized allocation counters, and the Linux regression and backpressure logs.
