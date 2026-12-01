"""Check paired WSSMux experiments from the workflow's result artifacts."""

from pathlib import Path
from statistics import median
import argparse
import sys

SCENARIOS = ("baseline", "near", "jitter", "loss", "rtt80", "rtt100", "rtt200", "multiple", "queue")
STEER = {"rtt80", "rtt100", "rtt200", "multiple", "queue"}
METRICS = (
    "p50_us", "p95_us", "p99_us", "goodput_mbps", "cpu_s", "cpu_s_per_gib",
    "peak_rss_kib", "failed", "timeouts", "bulk_errors", "tcp_rtt_samples",
    "tcp_rtt_p50_us", "tcp_rtt_p95_us", "victim_probes", "active_carriers",
)


def read_trials(directory):
    trials = {}
    for path in directory.rglob("asymmetric-*.txt"):
        revision = path.stem.rsplit("-", 1)[-1]
        if revision not in {"baseline", "candidate"}:
            continue
        lines = [line.split("ASYMMETRIC ", 1)[1] for line in path.read_text().splitlines() if "ASYMMETRIC scenario=" in line]
        if len(lines) != 1:
            raise ValueError(f"{path}: expected exactly one result, found {len(lines)}")
        fields = dict(item.split("=", 1) for item in lines[0].split())
        key = fields.pop("scenario"), int(fields.pop("seed")), revision
        if key in trials:
            raise ValueError(f"duplicate result {key}")
        trials[key] = {field: float(value) for field, value in fields.items()}
    return trials


def check(trials):
    errors = []
    print("| Scenario | Metric | Baseline median | Candidate median |")
    print("| --- | --- | ---: | ---: |")
    for scenario in SCENARIOS:
        pairs = [(trials[scenario, seed, "baseline"], trials[scenario, seed, "candidate"]) for seed in (42, 43, 44)]
        old = {metric: median(b[metric] for b, _ in pairs) for metric in METRICS}
        new = {metric: median(c[metric] for _, c in pairs) for metric in METRICS}
        for metric in METRICS:
            print(f"| {scenario} | {metric} | {old[metric]:g} | {new[metric]:g} |")
        for pair in pairs:
            for run in pair:
                if any(run[m] for m in ("failed", "timeouts", "bulk_errors", "missing_trace")) or run["tcp_rtt_samples"] != run["probes"]:
                    errors.append(f"{scenario}: failed exchange or incomplete RTT capture")
        if median(c["goodput_mbps"] / b["goodput_mbps"] for b, c in pairs) < 0.90:
            errors.append(f"{scenario}: paired goodput below 90% of main")
        if median(c["cpu_s_per_gib"] / b["cpu_s_per_gib"] for b, c in pairs) > 1.20:
            errors.append(f"{scenario}: paired CPU per GiB above 120% of main")
        if median(c["peak_rss_kib"] - b["peak_rss_kib"] * 1.10 for b, c in pairs) > 3072:
            errors.append(f"{scenario}: peak RSS exceeded 110% of main plus 3 MiB")
        for metric in ("p50_us", "p95_us", "p99_us"):
            # Allow hosted-runner jitter with a larger absolute allowance only for the tail.
            scale, slack = (1.15, 5000) if metric != "p99_us" else (1.20, 10000)
            if median(c[metric] - scale * b[metric] for b, c in pairs) > slack:
                errors.append(f"{scenario}: {metric} exceeded the paired tolerance")
        if scenario in STEER:
            if old["victim_probes"] < 20:
                errors.append(f"{scenario}: baseline did not exercise the impaired carrier enough")
            if new["victim_probes"] > old["victim_probes"] * 0.70:
                errors.append(f"{scenario}: impaired carrier selection fell by less than 30%")
        elif scenario in {"baseline", "near", "jitter"} and new["active_carriers"] < 8:
            errors.append(f"{scenario}: normal selection did not reach all eight ready carriers")
    return errors


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("artifacts", type=Path)
    args = parser.parse_args()
    errors = check(read_trials(args.artifacts))
    for error in errors:
        print(f"- FAIL: {error}")
    if not errors:
        print("\nAll paired WSSMux regression checks passed.")
    return bool(errors)


if __name__ == "__main__":
    sys.exit(main())
