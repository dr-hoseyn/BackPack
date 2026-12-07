#!/usr/bin/env python3
"""Summarize clean alternating pairs and separate traced Carrier counts."""

import json
from pathlib import Path
from statistics import median
import sys

root = Path(sys.argv[1])
study = json.loads((root / "study.json").read_text())


def clean_runs(traffic, revision):
    runs = {}
    for path in root.glob(f"clean-{traffic}-{revision}-*/run.json"):
        run = json.loads(path.read_text())
        peers = run["peers"]
        total_bytes = run["bulk_round_trip_bytes"] + run["probe_round_trip_bytes"]
        gib = total_bytes / (1 << 30)
        runs[int(run["sample"])] = {
            "Allocations/GiB": sum(p["allocs"] for p in peers) / gib,
            "Allocated MiB/GiB": sum(p["allocated_bytes"] for p in peers) / gib / (1 << 20),
            "CPU-s/GiB": sum(p["user_cpu_seconds"] + p["system_cpu_seconds"] for p in peers) / gib,
            "Goodput Gbit/s": total_bytes * 8 / run["seconds"] / 1e9,
            "Bulk p99 ms": run["bulk_p99_ms"],
            "Open-stream p99 ms": run["existing_probe_p99_ms"],
            "Fresh-connection p99 ms": run["fresh_probe_p99_ms"],
            "Peak RSS MiB": sum(p["peak_rss_kib"] for p in peers) / 1024,
            "Live heap MiB": sum(p["live_heap_bytes"] for p in peers) / (1 << 20),
        }
    return runs


print("# WSSMux writer paired measurements\n")
print("Baseline `{}` · candidate `{}`\n".format(*study["revisions"]))
print("Peak RSS sums each peer's high-water mark before post-run GC. Live heap sums HeapAlloc after post-run GC. Throughput and per-GiB metrics use verified payload in both directions. Each p99 is computed within a run. Socket counts come from a separate trace pass.\n")

for traffic in ("bulk", "mixed"):
    base, head = (clean_runs(traffic, role) for role in ("base", "head"))
    if base.keys() != head.keys() or len(base) < 5:
        raise RuntimeError(f"{traffic}: expected at least five complete pairs")
    keys = sorted(base)
    print(f"## {traffic.title()} ({len(keys)} clean pairs)\n")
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
    for direction in ("read", "write"):
        counts = [
            round(sum(row["positive_calls_per_gib"] for row in study["cases"][f"{traffic}-{role}"]["carrier"]
                      if row["direction"] == direction))
            for role in ("base", "head")
        ]
        print(f"| Carrier {direction}/GiB | {counts[0]:,} | {counts[1]:,} | — | — |")
    print()
