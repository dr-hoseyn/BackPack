"""Summarize the three balanced Hybrid carrier passes without pooling widths."""
import json
from pathlib import Path
import sys

sys.dont_write_bytecode = True
import report

WIDTHS = (1, 2, 4, 6, 8, 12, 16)


def main(out, *logs):
    rows, errors, env = [], [], {}
    for path in logs:
        runs, problems, env[path.name] = report.parse(path)
        rows.extend(runs)
        errors.extend(problems)
    if len({r['frame_limit'] for r in rows}) > 1:
        raise ValueError('Mixed mux frame limits')
    cases = {r["case"] for r in rows}
    # The first short-window fixture called bulk "sustained".
    bulk = "sustained" if "sustained" in cases else "bulk"
    if cases != {bulk, "c25k"} or any(
        r["mode"] != "hybrid" or r["width"] not in WIDTHS for r in rows
    ):
        raise ValueError("Expected only the two Hybrid sweep workloads")
    if len({r["metrics"]["procs"] for r in rows if r["valid"]}) != 1:
        raise ValueError("No valid data or mixed processor counts")
    for case, n, size in [(bulk, 16, 65536), ("c25k", 25000, 64)]:
        if len({r["duration"] for r in rows if r["case"] == case}) != 1 or any(
            (r["n"], r["size"]) != (n, size) for r in rows if r["case"] == case
        ):
            raise ValueError("Incompatible workload " + case)
    medians, best = {}, {}
    lines = ["# Hybrid carrier sweep", "",
             "Only widths with three valid runs in both workloads are eligible. "
             "The highest median throughput wins each workload. "
             "CPU cost and tail latency are shown separately.", ""]
    eligible = []
    for width in WIDTHS:
        group = [r for r in rows if r["width"] == width]
        if all(sorted(r["rep"] for r in group if r["case"] == c) == [1, 2, 3]
               for c in cases) and all(r["valid"] for r in group):
            eligible.append(width)
        else:
            errors.append(f"{width} carriers had missing, duplicate or invalid samples")
        medians[width] = {case: values["hybrid"] for case, values in
                          report.aggregate(group, ("hybrid",)).items()}
    for case in [bulk, "c25k"]:
        lines += ["## " + case, "",
                  "| Carriers | Valid | Mbps | Cores/Gbps | p99 ms | RSS MiB |",
                  "|---:|---:|---:|---:|---:|---:|"]
        for width, cases_data in medians.items():
            m = cases_data.get(case, {})
            lines.append(f"| {width} | {m.get('samples', 0)} | " + " | ".join(
                report.display(m.get(k)) for k in ("Mbps", "cpu_per_Gbps", "p99_ms", "rss_MiB")) + " |")
        if eligible:
            best[case] = max(eligible, key=lambda w: medians[w][case]["Mbps"])
            lines += ["", f"Highest eligible median with {best[case]} carriers.", ""]
    lines += ["- " + e for e in errors]
    build = out / "build.txt"
    data = dict(build=build.read_text() if build.exists() else None, environment=env,
                runs=rows, medians=medians, errors=errors, recommended=best)
    (out / "results.json").write_text(json.dumps(data, indent=2) + "\n")
    (out / "BENCHMARK_REPORT.md").write_text("\n".join(lines), encoding="utf-8")
    print(f"{len(rows)} samples, {len(errors)} issues. See {out}")
    return int(bool(errors))


if __name__ == "__main__":
    sys.exit(main(*map(Path, sys.argv[1:])))
