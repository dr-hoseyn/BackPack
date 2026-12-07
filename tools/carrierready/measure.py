#!/usr/bin/env python3
"""Summarize clean pairs and separate Carrier trace and CPU passes."""

import json
from pathlib import Path
from statistics import median
import sys

root = Path(sys.argv[1])
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")
trace = json.loads((root / "summary.json").read_text())["trace"]
output = {}


def load(dir, name="run.json"):
    return json.loads((root / dir / name).read_text())


def clean(run, mixed):
    p = run["peers"]
    payload = run["bulk_round_trip_bytes"] + run["probe_round_trip_bytes"]
    assert run["bulk_round_trip_bytes"] == 2**30
    gib = payload / 2**30
    counters = {
        "CPU-s/GiB": sum(v["user_cpu_seconds"] + v["system_cpu_seconds"] for v in p) / gib,
        "Goodput Gbit/s": 8 * payload / run["seconds"] / 1e9,
        "Allocations/GiB": sum(v["allocs"] for v in p) / gib,
        "Allocated MiB/GiB": sum(v["allocated_bytes"] for v in p) / gib / 2**20,
        "Peak RSS MiB": sum(v["peak_rss_kib"] for v in p) / 1024,
        "Post-GC live heap MiB": sum(v["live_heap_bytes"] for v in p) / 2**20,
        "Goroutines at end": sum(v["goroutines_at_end"] for v in p),
        "FDs at end": sum(v["open_fds_at_end"] for v in p),
    }
    for label, key in (("Bulk", "bulk"), ("Open", "existing_probe"), ("Fresh", "fresh_probe")):
        if mixed or label == "Bulk":
            counters.update({f"{label} p{pct} ms": run[f"{key}_p{pct}_ms"] for pct in (50, 95, 99)})
    if mixed:
        assert run["probe_round_trip_bytes"] == 65536
        counters.update({"Open probes during Bulk": run["existing_probes_during_bulk"],
                         "Fresh probes during Bulk": run["fresh_probes_during_bulk"]})
    return counters


def syscall_and_cpu(workload, variant):
    writes = [r for r in trace[f"{workload}-{variant}"] if r["layer"] == "carrier" and r["direction"] == "write"]
    reads = [r for r in trace[f"{workload}-{variant}"] if r["layer"] == "carrier" and r["direction"] == "read"]
    directory = f"profile-{workload}-{variant}-1"
    run = load(directory)
    gib = (run["bulk_round_trip_bytes"] + run["probe_round_trip_bytes"]) / 2**30
    profiles = [load(directory, f"{peer}-cpu-split.json") for peer in ("server", "client")]
    sampled = lambda p, detail: p["totals"].get("carrier", {}).get("by_detail", {}).get(detail, {}).get("cpu", 0)
    bins = {size: sum(r["returned"]["histogram_positive"][size] for r in writes)
            for size in writes[0]["returned"]["histogram_positive"]}
    return {
        "Carrier writes/GiB": sum(r["positive_calls_per_gib"] for r in writes),
        "Carrier reads/GiB": sum(r["positive_calls_per_gib"] for r in reads),
        "Carrier write CPU-s/GiB (sampled)": sum(sampled(p, "write") for p in profiles) / gib / 1e9,
        "Carrier read CPU-s/GiB (sampled)": sum(sampled(p, "read") for p in profiles) / gib / 1e9,
        "Write calls ≤512 B (%)": 100 * (bins["1-128"] + bins["129-512"]) / sum(bins.values()),
        "Write calls >16406 B": sum(v for k, v in bins.items() if int(k.split("-")[0].removesuffix("+")) > 16406),
        "Writev calls (attempts)": sum(r["operations"].get("writev", 0) for r in writes),
        "Write EAGAIN/GiB": sum(r["eagain_per_gib"] for r in writes),
        "Short positive writes (trace)": sum(r["partial_positive"] for r in writes),
        "Traced writes": sum(bins.values()),
        "Full TLS record followed by ≤512 B ciphertext": sum(r["small_after_full_tls_record"] for r in writes),
        "Write hist": bins,
        "Carrier peer rows": writes,
        "Write CPU stack per peer": [sampled(p, "write") / gib / 1e9 for p in profiles],
    }


for workload in ("bulk", "mixed"):
    rows = {name: [clean(load(f"clean-{workload}-{name}-{i}"), workload == "mixed") for i in range(1, 11)]
            for name in ("base", "contiguous", "vector") if f"{workload}-{name}" in trace}
    print(f"## {workload.title()}")
    output[workload] = {"clean": {}, "trace": {}, "paired": {}}
    for name, entries in rows.items():
        metrics = output[workload]["clean"][name] = {
            key: median(r[key] for r in entries) for key in entries[0]
        }
        diffs = output[workload]["paired"][name] = {}
        for key in metrics:
            baseline = [r[key] for r in rows["base"]]
            changes = [100 * (b[key] / a - 1) for a, b in zip(baseline, entries) if a != 0]
            if changes:
                diffs[key] = (median(changes), min(changes), max(changes), sum(x > 0 for x in changes))
        aux = output[workload]["trace"][name] = syscall_and_cpu(workload, name)
        print(name)
        for key, value in metrics.items():
            print(f"  {key:31} {value:11,.3f} {diffs.get(key, '')}")
        for key, value in aux.items():
            if key != "Carrier peer rows":
                print(f"  {key:31} {value}")
(root / "comparison.json").write_text(json.dumps(output, indent=2), encoding="utf-8")
