#!/usr/bin/env python3
"""Summarize paired clean and sustained runs and traced Carrier counts."""

import json
from math import ceil
from pathlib import Path
from statistics import median
import sys

root = Path(sys.argv[1])
study = json.loads((root / "study.json").read_text())


def tail_heap(peer, run, field):
    duration = run["bulk_seconds"]
    values = sorted(sample[field] for sample in peer["heap_samples"]
                    if duration / 2 <= sample["elapsed_seconds"] < duration)
    if len(values) < 3:
        raise ValueError(f"{run['rev']} sample {run['sample']}: too few steady heap samples for {peer['role']}")
    return values[ceil(.95 * len(values)) - 1]


def measurements(mode, traffic, revision):
    runs = {}
    for path in root.glob(f"{mode}-{traffic}-{revision}-*/run.json"):
        run = json.loads(path.read_text())
        peers = run["peers"]
        total_bytes = run["bulk_round_trip_bytes"] + run["probe_round_trip_bytes"]
        gib = total_bytes / (1 << 30)
        row = {
            "Allocations/GiB": sum(p["allocs"] for p in peers) / gib,
            "Allocated MiB/GiB": sum(p["allocated_bytes"] for p in peers) / gib / (1 << 20),
            "CPU-s/GiB": sum(p["user_cpu_seconds"] + p["system_cpu_seconds"] for p in peers) / gib,
            "Goodput Gbit/s": total_bytes * 8 / run["seconds"] / 1e9,
            "Bulk p99 ms": run["bulk_p99_ms"],
            "Open-stream p99 ms": run["existing_probe_p99_ms"],
            "Fresh-connection p99 ms": run["fresh_probe_p99_ms"],
            "Peak RSS MiB": sum(p["peak_rss_kib"] for p in peers) / 1024,
            "Heap after GC 1 MiB": sum(p["heap_after_gc1_bytes"] for p in peers) / (1 << 20),
            "Heap after GC 2 MiB": sum(p["heap_after_gc2_bytes"] for p in peers) / (1 << 20),
        }
        if mode == "sustained":
            row["HeapAlloc p95 MiB"] = sum(tail_heap(p, run, "heap_alloc_bytes") for p in peers) / (1 << 20)
            row["HeapInuse p95 MiB"] = sum(tail_heap(p, run, "heap_inuse_bytes") for p in peers) / (1 << 20)
        runs[int(run["sample"])] = row
    return runs


print("# WSSMux writer paired measurements\n")
print("Baseline and candidate revisions are " + " and ".join(study["revisions"]) + ".\n")
print("Peak RSS sums each peer's high-water mark before post-run GC. Both post-run heap snapshots sum HeapAlloc. "
      "Sustained heap rows sum each peer's p95 over one-second samples from the second half of a 16 GiB Mixed run. "
      "Throughput uses verified payload in both directions. Socket counts come from a separate trace pass.\n")

for mode, traffic in (("clean", "bulk"), ("clean", "mixed"), ("sustained", "mixed")):
    base, head = (measurements(mode, traffic, role) for role in ("base", "head"))
    if mode == "sustained" and not base and not head:
        continue
    if base.keys() != head.keys() or not base or (mode == "clean" and len(base) < 5):
        raise RuntimeError(f"{mode} {traffic}: incomplete paired runs")
    keys = sorted(base)
    print(f"## {traffic.title()} ({len(keys)} {mode} pairs)\n")
    print("| Metric | Baseline median | Candidate median | Paired median change | Pair range |")
    print("| --- | ---: | ---: | ---: | ---: |")
    for metric in base[keys[0]]:
        if traffic == "bulk" and metric in ("Open-stream p99 ms", "Fresh-connection p99 ms"):
            continue
        x = [base[i][metric] for i in keys]
        y = [head[i][metric] for i in keys]
        changes = [(b / a - 1) * 100 for a, b in zip(x, y)]
        digits = 0 if metric == "Allocations/GiB" else 3
        print(f"| {metric} | {median(x):,.{digits}f} | {median(y):,.{digits}f} | {median(changes):+.2f}% | {min(changes):+.2f}% to {max(changes):+.2f}% |")
    if mode == "clean":
        for direction in ("read", "write"):
            counts = [
                round(sum(row["positive_calls_per_gib"] for row in study["cases"][f"{traffic}-{role}"]["carrier"]
                          if row["direction"] == direction))
                for role in ("base", "head")
            ]
            print(f"| Carrier {direction}/GiB | {counts[0]:,} | {counts[1]:,} | — | — |")
    print()
