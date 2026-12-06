"""Check matched main and candidate (RTT off/on) WAN samples."""

import math
import sys
from pathlib import Path
from statistics import median

ARMS = ("main", "disabled", "rtt")
SCENARIOS = ("wan-equal", "wan-asymmetric", "wan-asymmetric-steady")
SEEDS = range(42, 48)
METRICS = ("p99_us", "cpu_s_per_gib", "goodput_mbps")


def sample(path, scenario, seed):
    rows = [line.partition("ASYMMETRIC ")[2] for line in path.read_text().splitlines()
            if "ASYMMETRIC scenario=" in line]
    if len(rows) != 1:
        raise ValueError(f"{path}: expected one measurement")
    values = dict(item.split("=", 1) for item in rows[0].split())
    if values.pop("scenario") != scenario or int(values.pop("seed")) != seed:
        raise ValueError(f"{path}: unexpected scenario or seed")
    row = {key: float(value) for key, value in values.items()}
    if (not row["probes"].is_integer() or row["probes"] < 400 or row["bulk_workers"] != 8 or row["tcp_rtt_samples"] != row["probes"]
            or any(row[key] for key in ("failed", "timeouts", "bulk_errors", "missing_trace", "extra_trace"))):
        raise ValueError(f"{path}: traffic integrity failed")
    if not all(math.isfinite(row[key]) and row[key] > 0 for key in METRICS):
        raise ValueError(f"{path}: invalid performance metric")
    return row


def compare(samples, before, after):
    return {key: median(samples[seed, after][key] / samples[seed, before][key] - 1
                        for seed in SEEDS) for key in METRICS}


def main(directory):
    failures = []
    for scenario in SCENARIOS:
        samples = {}
        for seed in SEEDS:
            for arm in ARMS:
                try:
                    path = directory / f"wan-{seed}" / f"{scenario}-{arm}.txt"
                    samples[seed, arm] = sample(path, scenario, seed)
                except (OSError, KeyError, ValueError) as error:
                    failures.append(str(error))
        if len(samples) != len(SEEDS) * len(ARMS):
            continue
        for before, after in (("main", "disabled"), ("main", "rtt"), ("disabled", "rtt")):
            delta = compare(samples, before, after)
            label = f"{scenario} {before} → {after}"
            print(f"{label} | p99 {delta['p99_us']:+.1%} | CPU/GiB {delta['cpu_s_per_gib']:+.1%}"
                  f" | goodput {delta['goodput_mbps']:+.1%}")
            if delta["goodput_mbps"] < -0.02 or delta["cpu_s_per_gib"] > 0.05:
                failures.append(f"{label}: resource budget exceeded")
            if scenario == "wan-equal" and delta["p99_us"] > 0.05:
                failures.append(f"{label}: p99 worsened by more than 5%")
            if scenario != "wan-equal":
                # The default scheduler must pass independently of the RTT experiment.
                if after == "disabled" and round(delta["p99_us"], 12) > 0.10:
                    failures.append(f"{label}: default scheduler p99 worsened by more than 10%")
                if after == "rtt" and delta["p99_us"] > -0.20:
                    failures.append(f"{label}: p99 improved by less than 20%")
    for failure in failures:
        print(f"FAIL: {failure}")
    return bool(failures)


if __name__ == "__main__":
    sys.exit(main(Path(sys.argv[1])))
