"""Check paired WSSMux experiments from the workflow's result artifacts."""

from pathlib import Path
from statistics import median
import argparse
import math
import sys

SCENARIOS = ("baseline", "near", "jitter", "loss", "loss-high", "rtt80", "rtt100", "rtt200", "multiple", "queue", "steady32", "steady64", "steady128", "soak64")
STEER = {"rtt80", "rtt100", "rtt200", "multiple", "queue", "steady32", "steady64", "steady128"}
METRICS = (
    "p50_us", "p95_us", "p99_us", "goodput_mbps", "cpu_s", "cpu_s_per_gib",
    "peak_rss_kib", "failed", "timeouts", "bulk_errors", "bulk_workers", "extra_trace", "tcp_rtt_samples",
    "tcp_rtt_p50_us", "tcp_rtt_p95_us", "probes", "victim_probes", "active_carriers",
)
MIN_PROBES, EXPECTED_FAILURES = 400, 0

# These are review budgets, not predictions. The initial paired run measured
# up to about 8% bulk-goodput loss on one runner, 16% more CPU per verified GiB,
# RSS movement under 4%, and much more variable first-reply tails under loss.
# Keep meaningful headroom above runner noise without accepting wider costs.
GOODPUT_FLOOR, CPU_CEILING = .90, 1.20
RSS_CEILING, RSS_SLACK_KIB = 1.10, 3072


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
        values = {field: float(value) for field, value in fields.items()}
        required = set(METRICS) | {"missing_trace"}
        if not required <= values.keys() or not all(math.isfinite(values[m]) for m in required):
            raise ValueError(f"{path}: missing or non-finite result fields")
        if any(values[m] <= 0 for m in ("goodput_mbps", "cpu_s", "cpu_s_per_gib", "peak_rss_kib")):
            raise ValueError(f"{path}: missing workload or resource measurement")
        trials[key] = values
    return trials


def check(trials):
    errors = []
    print("| Scenario | Metric | Baseline median | Candidate median |")
    print("| --- | --- | ---: | ---: |")
    for scenario in SCENARIOS:
        seeds = (43,) if scenario == "soak64" else (42, 43, 44)
        expected = {(scenario, seed, rev) for seed in seeds for rev in ("baseline", "candidate")}
        if missing := expected - trials.keys():
            errors.append(f"{scenario}: benchmark execution did not produce {sorted(missing)}")
            continue
        pairs = [(trials[scenario, seed, "baseline"], trials[scenario, seed, "candidate"]) for seed in seeds]
        old = {metric: median(b[metric] for b, _ in pairs) for metric in METRICS}
        new = {metric: median(c[metric] for _, c in pairs) for metric in METRICS}
        for metric in METRICS:
            print(f"| {scenario} | {metric} | {old[metric]:g} | {new[metric]:g} |")
        for pair in pairs:
            for run in pair:
                if (run["probes"] < MIN_PROBES or
                    any(run[m] != EXPECTED_FAILURES for m in ("failed", "timeouts", "bulk_errors", "missing_trace", "extra_trace")) or
                    run["bulk_workers"] != 8 or
                    run["tcp_rtt_samples"] != run["probes"]):
                    errors.append(f"{scenario}: failed exchange or incomplete RTT capture")
        # A single long pair checks sustained integrity and provides resource
        # diagnostics. Budget acceptance uses the three-seed cases below.
        if scenario == "soak64":
            continue
        if median(c["goodput_mbps"] / b["goodput_mbps"] for b, c in pairs) < GOODPUT_FLOOR:
            errors.append(f"{scenario}: paired goodput below 90% of main")
        if median(c["cpu_s_per_gib"] / b["cpu_s_per_gib"] for b, c in pairs) > CPU_CEILING:
            errors.append(f"{scenario}: paired CPU per GiB above 120% of main")
        if median(c["peak_rss_kib"] - b["peak_rss_kib"] * RSS_CEILING for b, c in pairs) > RSS_SLACK_KIB:
            errors.append(f"{scenario}: peak RSS exceeded 110% of main plus 3 MiB")
        for metric in ("p50_us", "p95_us", "p99_us"):
            # Allow hosted-runner jitter with a larger absolute allowance only for the tail.
            scale, slack = (1.15, 5000) if metric != "p99_us" else (1.20, 10000)
            if median(c[metric] - scale * b[metric] for b, c in pairs) > slack:
                errors.append(f"{scenario}: {metric} exceeded the paired tolerance")
        if scenario in STEER:
            if old["victim_probes"] < 20:
                errors.append(f"{scenario}: baseline did not exercise the impaired carrier enough")
            baseline_share = median(b["victim_probes"] / b["probes"] for b, _ in pairs)
            candidate_share = median(c["victim_probes"] / c["probes"] for _, c in pairs)
            if candidate_share > baseline_share * 0.70:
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
