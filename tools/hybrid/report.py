"""Preserve failures, merge disjoint runs, and compute per-workload medians."""
import collections
import json
import math
import pathlib
import statistics
import sys

MODES = ("wssmux", "mptcp", "hybrid", "mptcpmux")
TRANSFERS = ("upload", "download", "uploadSingle", "downloadSingle")
PAIRED = ("hybrid-old", "hybrid")
LABELS = dict(zip(MODES, ("WSSMux", "MPTCP", "Hybrid", "MPTCP TLS Mux")))
LABELS["hybrid-old"] = "Hybrid without batching"
METRICS = {
    "Mbps": "Payload throughput in Mbps",
    "ops": "Completed echoes or one-way blocks",
    "verified_bytes": "Verified one-way bytes",
    "cpu_cores": "CPU cores",
    "kernel_cores": "Process system time in cores",
    "user_cores": "Process user time in cores",
    "voluntary_switches": "Voluntary context switches",
    "involuntary_switches": "Involuntary context switches",
    "ready_heap_MiB": "Ready heap in MiB",
    "heap_inuse_MiB": "Heap spans in use in MiB",
    "stack_MiB": "Stack spans in use in MiB",
    "heap_idle_MiB": "Idle heap retained in MiB",
    "cpu_pct": "CPU percent of one core",
    "cpu_per_Gbps": "Cores per Gbps",
    "rss_MiB": "RSS in MiB",
    "rss_B_per_conn": "RSS per connection in bytes",
    "heap_MiB": "End heap in MiB",
    "setup_B_per_conn": "Setup bytes allocated per connection",
    "setup_allocs_per_conn": "Setup allocations per connection",
    "allocs_op": "Allocations per operation",
    "B_op": "Bytes allocated per operation",
    "goroutines": "Goroutines",
    "syscr_s": "Read-family calls per second",
    "syscw_s": "Write-family calls per second",
    "fds": "Open descriptors",
    "p50_ms": "p50 in ms",
    "p95_ms": "p95 in ms",
    "p99_ms": "p99 in ms",
    "max_ms": "Longest timed operation in ms",
    "gc": "GC cycles",
    "gc_pause_ms": "Total GC pause in ms",
    "Tcp:RetransSegs": "TCP retransmitted segments",
    "TcpExt:TCPOFOQueue": "TCP out-of-order queue events",
    "MPTcpExt:OFOQueue": "MPTCP out-of-order queue events",
    "MPTcpExt:MPFallbackTokenInit": "Token allocation fallbacks during measurement",
    "MPTcpExt:MPJoinAckRx": "MP_JOIN ACKs during measurement",
    "frame_limit": "Configured mux frame limit in bytes (ignored by native MPTCP)",
    "carriers": "Initial physical connections",
    "subflows": "Established subflows at end",
    "outage_ops": "Echoes while primary was down",
    "min_outage_ops": "Fewest outage echoes on any worker",
    "setup_s": "Setup in seconds",
    "elapsed_s": "Timed interval including drain in seconds",
}


def verified_transfer(data):
    ops = data.get("ops")
    elapsed = data.get("elapsed_s")
    rate = data.get("Mbps")
    return (data.get("verified_transfer") is True and data.get("latency_kind") == "write"
            and type(ops) is int and ops > 0
            and data.get("verified_bytes") == ops * data["size"]
            and isinstance(elapsed, (int, float)) and math.isfinite(elapsed) and elapsed > 0
            and isinstance(rate, (int, float)) and math.isfinite(rate) and rate > 0
            and math.isclose(rate, data["verified_bytes"] * 8e-6 / elapsed))


def parse(path):
    runs, errors, env = [], [], []
    active = None
    complete = False
    width = 1
    frame_limit = 16384
    for line in path.read_text(errors="replace").splitlines():
        if line.startswith("HY_CARRIERS="):
            width = int(line.split("=", 1)[1])
            env.append(line)
        elif line.startswith("HY_FRAME_SIZE="):
            frame_limit = int(line.split("=", 1)[1])
            env.append(line)
        elif line.startswith("BEGIN "):
            if active is not None:
                errors.append(f"{path.name} missing END before {line}")
            _, rep, case, mode, n, size, duration = line.split()
            active = dict(log=path.name, rep=int(rep), case=case, mode=mode,
                          n=int(n), size=int(size), duration=duration,
                          width=width, frame_limit=frame_limit, exit=None, valid=False, metrics=None)
            runs.append(active)
        elif line.startswith("GOGC=") and active:
            active["gogc"] = line.split("=", 1)[1]
        elif line.startswith("SETUP_COUNTERS map[") and active:
            items = line.split("[", 1)[1].rstrip("]").split()
            active["setup_counters"] = {
                k: int(v) for k, v in (item.rsplit(":", 1) for item in items)
            }
        elif line.startswith("MEASURE ") and active:
            try:
                active["metrics"] = json.loads(line[8:])
            except ValueError:
                errors.append(f"{path.name} invalid JSON for {case} {mode}")
        elif line.startswith("END ") and active:
            _, rep, case, mode, rc = line.split()
            active["exit"] = int(rc)
            data = active["metrics"] or {}
            expected = active["n"] if mode == "mptcp" else min(width, active["n"])
            paths = data.get("initial_carrier_paths", [data.get("initial_paths", [])])
            active["valid"] = (rc == "0" and data.get("errors") == 0
                and data.get("frame_limit", 16384) == frame_limit
                and data.get("carriers", expected if width == 1 else None) == expected
                and (mode in ("wssmux", "mptcp") or
                     (len(paths) == expected and all(len(p) >= 2 for p in paths)))
                and all(active[k] == data.get(k) for k in ("case", "mode", "n", "size"))
                and (case, mode, int(rep)) == (active["case"], active["mode"], active["rep"])
                and data.get("window_s") == int(active["duration"][:-1])
                and (case not in TRANSFERS or verified_transfer(data))
                and (case != "pacedSingle" or data.get("ops") == active["n"] * 1000 * data["window_s"])
                and (case != "pacedNear" or data.get("ops") == active["n"] * 900 * data["window_s"])
                and (case != "pacedBulk" or data.get("ops") == active["n"] * 250 * data["window_s"])
                and (case != "paced25k" or data.get("ops") == active["n"] * data["window_s"])
                and (mode == "wssmux" or len(data.get("initial_paths", [])) >= 2))
            active = None
        elif line == "SUITE_DONE":
            complete = True
        elif not runs and line.strip():
            env.append(line)
    if not complete or not runs or active is not None:
        errors.append(f"{path.name} incomplete or empty suite")
    return runs, errors, env


def aggregate(rows, modes=MODES):
    groups = collections.defaultdict(list)
    configs = collections.defaultdict(set)
    for r in rows:
        configs[r["case"]].add((r["n"], r["size"], r["duration"], r.get("width", 1), r.get("frame_limit", 16384)))
        if r["valid"]:
            groups[r["case"], r["mode"]].append(r["metrics"])
    result = {}
    procs = {r["metrics"].get("procs") for r in rows if r["valid"]}
    if len(procs) > 1:
        raise ValueError("Mixed GOMAXPROCS settings. Report separately.")
    for case, settings in configs.items():
        if len(settings) != 1:
            raise ValueError(f"{case} has incompatible workloads. Report separately.")
        result[case] = {}
        for mode in modes:
            samples = groups[case, mode]
            d = {"samples": len(samples)}
            for key in METRICS:
                v = [s[key] for s in samples if key in s]
                if v and len(v) == len(samples):
                    d[key] = statistics.median(v)
            result[case][mode] = d
    return result


def display(v):
    return "—" if v is None else f"{v:,.5g}"


def delta(x, base):
    if x is None or not base:
        return "—"
    return f"{100 * (x / base - 1):+.1f}%"


def main(out, *logs):
    rows, errors, environment = [], [], {}
    for log in logs:
        runs, issues, env = parse(log)
        rows.extend(runs)
        errors.extend(issues)
        environment[log.name] = env
    for r in rows:
        if not r["valid"]:
            info = "{log} / {case} / {mode} / rep {rep} / exit {exit}".format(**r)
            counts = r.get("setup_counters", {})
            if counts.get("MPTcpExt:MPFallbackTokenInit"):
                info += f" / token allocation fallbacks {counts['MPTcpExt:MPFallbackTokenInit']}"
            errors.append(info)
    modes = PAIRED if any(r["mode"] == "hybrid-old" for r in rows) else MODES
    seen = set()
    for r in rows:
        key = (r["case"], r["rep"], r["mode"])
        if key in seen or r["mode"] not in modes:
            raise ValueError(f"duplicate or unexpected sample {key}")
        seen.add(key)
    for case, rep in sorted({(case, rep) for case, rep, _ in seen}):
        for other in modes:
            if (case, rep, other) not in seen:
                errors.append(f"{case} rep {rep} missing {other}")
    medians = aggregate(rows, modes)
    for case, group in medians.items():
        if not all(g["samples"] for g in group.values()):
            errors.append(f"{case} lacks a complete comparison")
    build = out / "build.txt"
    data = dict(build=build.read_text() if build.exists() else None,
                environment=environment, runs=rows, medians=medians, errors=errors)
    (out / "results.json").write_text(json.dumps(data, indent=2) + "\n")
    lines = ["# Carrier benchmark", "",
             f"{sum(r['valid'] for r in rows)} of {len(rows)} samples passed. "
             f"Tables show medians. Changes are relative to {LABELS[modes[0]]}. "
             "A dash indicates missing data or an undefined ratio.", "",
             "Echo throughput counts both directions. Upload/download count only verified one-way data. CPU and RSS include "
             "both endpoints and the driver. Native MPTCP has no TLS or WebSocket framing. "
             "A subflow count measures established paths, including paths that may be idle. "
             "Out-of-order counters are kernel events, not wire packet counts. "
             "Read and write call rates use Linux process I/O counters when available. Total syscall rates are unavailable.", ""]
    if errors:
        lines += ["## Failures", ""] + ["- " + e for e in errors] + [""]
    for case, group in medians.items():
        r = next(r for r in rows if r["case"] == case)
        lines += [f"## {case}", "", f"{r['n']:,} connections, up to {r['width']} mux carrier(s), {r['duration']} send window. "
                  + ("Mixed payloads." if case == "mixed" else f"{r['size']:,} bytes per request.")
                  + (" One-way throughput includes drain. Latencies time Write calls." if case in TRANSFERS else "")
                  + " Successful samples in column order " + " / ".join(str(group[m]["samples"]) for m in modes) + ".",
                  "", f"| Metric | {LABELS[modes[0]]} |" +
                  "".join(f" {LABELS[m]} | Change |" for m in modes[1:]),
                  "|---|" + "---:|" * (2 * len(modes) - 1)]
        for key, name in METRICS.items():
            a, *others = [group[m].get(key) for m in modes]
            if a is not None or any(x is not None for x in others):
                lines.append(f"| {name} | {display(a)} |" +
                             "".join(f" {display(x)} | {delta(x, a)} |" for x in others))
        lines.append("")
    (out / "BENCHMARK_REPORT.md").write_text("\n".join(lines), encoding="utf-8")
    print(f"{len(rows)} samples, {len(errors)} issues. See {out}")
    return int(bool(errors))


if __name__ == "__main__":
    sys.exit(main(*map(pathlib.Path, sys.argv[1:])))
