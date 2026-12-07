# WSSMux Carrier and TLS profiling

This fixture compares the current main snapshot with the explicit candidate
from PR #274. It compiles each production commit unchanged with the same
temporary Linux test fixture. It runs only loopback TCP traffic using the
configured production TLS and WebSocket path.

Run on Linux with Go 1.26.11, Git, Python 3, strace and tcpdump:

    bash tools/wssmuxprofile/run.sh ./carrier-study-results

The script accepts full baseline and candidate SHAs as optional arguments.
Its defaults reproduce the revisions in the report. CI compares the follow-up
revision of PR #274 with its updated base using 15 clean pairs per workload.
Set `BP_IO_CLEAN_PAIRS` to change the default of five.
It separates untraced timing, traced I/O, CPU sampling and allocation sampling.
Profiling is performed in the two BackPack processes. The fixture generates and
verifies the traffic in a separate process. The clean pairs alternate
revision order for Bulk and Mixed independently.

`BP_IO_MEASURE_HEAP=1` adds HeapAlloc snapshots after one and two forced
collections, after both peers finish timing. `BP_IO_SUSTAINED_PAIRS` adds
paired 16 GiB Mixed runs with fresh and open-stream probes throughout the
bulk transfer. The peers sample heap usage once per second during those
runs and take both post-GC snapshots at the end.

The trace analyzer classifies TCP descriptors from the known entry, backend
and tunnel endpoints. It attributes entry and backend independently even if
one process owns both. In this reverse-tunnel fixture the server accepts the
entry connection, the BackPack client dials the backend, and the synthetic
echo server runs in the harness. Byte accounting is checked at each Relay
endpoint and between Carrier peers.

Each disposable trace peer uses `PR_SET_PTRACER` for its own benchmark
parent, allowing its sibling strace process under Linux Yama mode 1. The
runner uses sudo for handshake capture only. It does not write Yama settings.
[Yama documentation](https://docs.kernel.org/admin-guide/LSM/Yama.html)

The tunnel, forwarded entry and echo backend bind to IPv4 loopback. The
capture filter records only handshake packets from the fixture's tunnel
listener. The report requires a ServerHello in every trace case.

Both timing and I/O counts use application payload in both directions.
Traced syscall duration is elapsed time
under ptrace and can include waiting. It uses a different measurement pass from
CPU time. The trace pass uses smaller payload volumes to limit tracing cost.

The splitter assigns each sample to exactly one component before writing the
individual pprof files. Shared runtime, unclassified stacks, and profiler
overhead have separate buckets. TLS record and crypto details are subsets of the TLS
bucket. The memmove view is a cross-cutting view of the same sampled CPU.
Allocation deltas are statistical estimates. Clean process allocation counts
and byte volumes come from independent MemStats snapshots.

[Measured results, hypotheses and validation plan](REPORT.md)
