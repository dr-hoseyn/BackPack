# PR 317 pacing experiment

Isolated 8-vCPU Linux 6.18.60-0-virt guest, no external NIC. All timing
profiles use three repetitions. See tools/hybrid/BENCHMARK_REPORT.md in
the PR. Verify data with sha256sum -c SHA256SUMS. Run python3 analyze.py
beside the logs to rebuild the tables and failed.json.

* lab15a isolates order, record staging and window growth using b1482724
  with the initial sampler. AppLimited was not yet recorded in this run.
* lab15b uses probe.patch against b1482724. The defer arm starts with
  CUBIC and switches once just before the first upload in the fixture.
  Diagnosis only. Both sampled profiles include overhead from instrumentation.
* lab15c uses 6a62edde with c37f43d0 fixtures for the 93 ms one-way subset.
* lab15d covers clean through 5% loss and 10K and 25K held streams.
* No new full93, echo, dual, tail, race or raw socket result at this
  checkpoint. raw.sh and raw_pacing_linux_test.go are the unrun draft
  control without TLS, WebSocket and smux. In a separate c37f43d0
  checkout add raw_pacing_linux_test.go to internal/utils/network before
  compiling net.test. Replace transport_audit.sh in the disposable guest
  with raw.sh. Set HY_RAW=1 and HY_AUDIT_CC=bbr for controlled_lab.sh audit.

Transfer logs retain endpoint receipts, kernel counters and verification.
One-way stalls use payload reads at the receiving end. Duplex includes the
digest. CPU/Gbps uses verified payload. Counters for failures and trials
are totals. Other summary metrics are medians across repetitions. Per-size
values have three observations each and no tail estimate. Client/server
fields refer to pre-transfer socket algorithms. The automatic bulk-bbr arm
starts with CUBIC and requests BBR once. The server stays on BBR. The raw
TCP_INFO pacing and delivery fields are in bytes per second. VMs reported
WHPX interrupts in stderr, retained in .err. These logs preserve test output
and measurements without the VM boot inventory.
