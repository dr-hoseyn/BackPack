# BackPack testing

## Validation paths

```mermaid
flowchart TD
    PR["Pull request, main push, or manual CI"] --> Fast["Fast checks: format, modules, vet, build, short tests"]
    PR --> Audit["Pinned static and vulnerability scans"]
    PR --> Regression["Three full runners: plain, race, coverage"]
    PR --> Live["Isolated live paths, helper variants, previous-release interoperability, cross-build"]
    PR --> Fuzz["Short fuzz sessions"]
    Schedule["Weekly schedule, v*-rc* tag, or manual performance run"] --> Stability["120-second soak plus longer fuzz sessions"]
    Schedule --> Bench["Five benchmark samples and L3 profiles"]
```

The standard, race and coverage runners all discover packages through
`./...`, with ordinary test selection. The packet-path performance gate is
also run independently to avoid contention with other package test binaries.
The coverage runner installs the pinned sing-box helper to preserve coverage
of the native helper paths. Built-in and managed carriers, IPv4/IPv6 paths,
kernel interfaces, packet loss, protocol compatibility and fault recovery
also use their existing dedicated workflows. The top-level CI uses no
changed-file filters. The IPv4/IPv6 path matrix partitions environments and
scenarios, so every original command runs once in its required environment.

## Local commands

Run these commands from the module root. For a local run through the same
entry points without GNU Make, use `bash tools/testing/check.sh` with
`fast`, `audit`, `test`, `race`, `coverage`, `fuzz`, `bench` or `soak`.

```bash
make test-fast test-audit
make test-test test-race test-coverage
FUZZ_TIME=30s make test-fuzz
make test-bench
BACKPACK_SOAK_SECONDS=120 make test-soak
```

Race instrumentation needs a supported CGO toolchain. Workspace builds
target Linux, including the seven Linux target/ABI combinations in
`make release-linux`. Tests that exercise the real configuration store need
private permissions for `/etc/backpack` and `/etc/backpack.restore.lock`. CI
creates these on disposable runners. Use an isolated environment when
running the live suites. For real TUN ports, raw sockets and namespace
fixtures, use the matching `.github/workflows/` job, which defines the required
capabilities, helper versions and environment variables.

Test summaries count Go pass, fail and skip events, including subtests.
Cached test output can replay these events. Use `-count=1` for repeated
experiments. Coverage profiles include cross-package execution.
`coverage-packages.tsv` is statement-weighted. The existing per-package gates
continue to compare the mean of function percentages against the existing
floors, and the total gate remains at 50%.

## Benchmarks and stress

Use identical Go, OS, CPU count and fixture settings for paired comparisons.
`make test-bench` warms up the selected data paths, collects five samples
at two logical CPUs, and writes the revision, environment, timings, bytes
and allocations into the report directory. Use `benchstat` on the two
`benchmark.txt` files, and open the CPU or heap profile with
`go tool pprof dist/test-results/l3.cpu.pprof` or
`go tool pprof dist/test-results/l3.mem.pprof`. CI retains the sample files,
profiles and matching test binary.

The connection-churn soak records loopback connection plus echo latency
(p50/p95/p99), echoed payload throughput, sampled peak heap, and sustained
changes in goroutine and open descriptor counts. The first quarter is warm-up.
Compare latency only at similar load and hardware. Run the existing throughput,
network-loss, relay-worker and scale workflows for high-capacity, stressed
or WAN-like profiles. Shared-runner timings are diagnostic, and the existing
allocation and performance gates continue to enforce their established budgets.

See the [repository test audit](testing-audit.md) for the package map and recorded results.

## Reading CI timings

Use a run on the same commit and runner image as the reference where possible.
Wall time includes runner queueing. Job and step durations are visible in
GitHub Actions. A setup-go archive hit and a Go cached test result measure
different layers. Compare the same job or suite across runs. For a sharded
suite, report both elapsed time and the sum of runner durations. A single
before/after run is a sample, and network flakes need repeated runs under
comparable conditions to measure frequency.
