"""A focused diagnostic; the required resource workflow retains its own gates."""
import json
import os
import pathlib
import re
import statistics
import sys

root = pathlib.Path(sys.argv[1])
sampling_gate = os.environ.get("SAMPLING_GATE") == "true"
kinds = ("baseline", "candidate") if sampling_gate else ("baseline", "previous", "candidate")
reports = {}
for kind in kinds:
    samples = []
    for sample in range(1, 6):
        path = root / f"loss-{kind}-{sample}.txt"
        text = path.read_text()
        if "--- PASS: TestWSMuxResourceProfile" not in text:
            raise SystemExit(f"Incomplete sample: {path}")
        values = {}
        for tag in ("RESOURCE_IDLE", "RESOURCE_MIXED"):
            line = re.search(rf"{tag} (.+)", text)
            if line is None:
                raise SystemExit(f"Missing {tag}: {path}")
            values.update({k: float(v) for k, v in re.findall(r"(\w+)=(-?[\d.]+)", line[1])})
        samples.append(values)
    reports[kind] = {
        "sha": (root / f"loss-{kind}-sha.txt").read_text().strip(),
        "samples": samples,
        "median": {key: statistics.median(s[key] for s in samples) for key in samples[0]},
    }

base, candidate = (reports[k]["median"] for k in ("baseline", "candidate"))
checks = {
    # A stricter diagnostic target than the required suite's 15% tolerance.
    "goodput_at_least_98_percent_of_buffered_baseline": candidate["echo_mbps"] >= base["echo_mbps"] * .98,
    "cpu_per_gib_within_20_percent": candidate["cpu_seconds_per_gib"] <= base["cpu_seconds_per_gib"] * 1.20,
    "probe_p99_within_existing_runner_tolerance": candidate["probe_p99_ms"] <= base["probe_p99_ms"] * 1.5 + 2,
    # The final fix withdraws receive-frame reuse; its memory saving is no
    # longer an intended benefit. Guard against growth beyond the old path.
    "idle_heap_within_20_percent_of_buffered_baseline": candidate["heap_delta_bytes"] <= base["heap_delta_bytes"] * 1.20,
}
if sampling_gate:
    checks = {
        "goodput_at_least_95_percent_of_baseline": candidate["echo_mbps"] >= base["echo_mbps"] * .95,
        "probe_p99_within_10_percent_of_baseline": candidate["probe_p99_ms"] <= base["probe_p99_ms"] * 1.10,
    }
loss = os.environ.get("BP_RESOURCE_NETEM_LOSS_PERCENT", "0.1")
report = {
    "scope": f"{os.environ.get('MUX_MODE')}: same-runner 80ms RTT, {loss}% loss, 200 Mbit/s; five paired seeds 42-46; eight workers, eight 4 MiB round trips each; independent network namespaces",
    "reports": reports,
    "checks": checks,
    "goodput_change_vs_buffered_percent": 100 * (candidate["echo_mbps"] / base["echo_mbps"] - 1),
    "probe_p99_change_vs_baseline_percent": 100 * (candidate["probe_p99_ms"] / base["probe_p99_ms"] - 1),
}
if sampling_gate:
    report["paired_changes_percent"] = [
        {
            "seed": seed,
            "goodput": 100 * (after["echo_mbps"] / before["echo_mbps"] - 1),
            "probe_p99": 100 * (after["probe_p99_ms"] / before["probe_p99_ms"] - 1),
        }
        for seed, (before, after) in enumerate(
            zip(reports["baseline"]["samples"], reports["candidate"]["samples"], strict=True),
            start=42,
        )
    ]
else:
    previous = reports["previous"]["median"]
    report["goodput_change_vs_previous_percent"] = 100 * (candidate["echo_mbps"] / previous["echo_mbps"] - 1)
report_json = json.dumps(report, indent=2)
print(report_json)
if summary_path := os.environ.get("GITHUB_STEP_SUMMARY"):
    with pathlib.Path(summary_path).open("a", encoding="utf-8") as summary:
        if sampling_gate:
            summary.write(
                f"## WSSMux sampler comparison\n\n"
                f"Baseline `{reports['baseline']['sha']}` vs candidate `{reports['candidate']['sha']}`\n\n"
                f"{report['scope']}\n\n"
                f"Median change: goodput {report['goodput_change_vs_buffered_percent']:+.1f}%, "
                f"p99 {report['probe_p99_change_vs_baseline_percent']:+.1f}%. "
                f"Thresholds: {'PASS' if all(checks.values()) else 'FAIL'}.\n\n"
                "Positive values indicate higher goodput or higher latency.\n\n"
            )
            for pair in report["paired_changes_percent"]:
                summary.write(f"- Seed {pair['seed']}: goodput {pair['goodput']:+.1f}%, p99 {pair['probe_p99']:+.1f}%\n")
        else:
            summary.write(report_json + "\n")
if not all(checks.values()):
    raise SystemExit("Loss diagnostic target missed; inspect all samples before drawing conclusions")
