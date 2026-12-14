# PR 317 congestion audit

The original baseline is f7c84a5f. Each measurement was made in an isolated
Linux guest, with no external network. The production checkpoint is fb9c8ff0
and the revised code is d24676b9. See tools/hybrid/BENCHMARK_REPORT.md in
the PR for methodology. Run python3 analyze.py here to regenerate the two CSV
tables and failed.json. Verify stored files with sha256sum -c SHA256SUMS.

- lab14a and lab14b are pre-change diagnostics with matched BBR and CUBIC,
  respectively. The diagnostic test changes provide time stamps on both builds.
- lab14c runs the paired automatic policy, then repeats the short BBR matrix
  and a zero-loss control on the revised build.
- lab14d covers 0–5% loss at 2–20 ms RTT and the held stream cohorts.
- lab14e records short and long echoes and 2 → 1 → 2 subflow transitions.
- lab14f repeats the full size/direction matrix at 93 ms and 5% loss.
- lab14r records race detection, lifecycle tests and injected return-path loss.
  Diagnostic fault tests do not contribute to throughput statistics.
- extra14x contains additional race-enabled namespace and automatic policy checks.

Each MATRIX block identifies profile, repetition and arm. LAB_CC records
observed congestion algorithms. AUDIT rows retain both endpoint receipts
for transfer tests. Timings ending US are microseconds from transaction start
except StallUS, the largest read gap. Missing events have value zero. No
timeout was replaced. failed.json contains each failed matrix transaction.
The CSV files count failures and timeouts across repetitions. Other per-group
figures are medians, with CPU/Gbps left blank if a repetition verified zero
payload. A held stream trial counts as a single cohort. The released logs
retain measurements, tests and errors without host inventory.
