import re
import sys
from pathlib import Path
from statistics import median

CASES = {
    "small": ("SMALL", ("cpu_s", "p99_ms")),
    "churn": ("CHURN", ("cpu_us_per_connection", "p99_ms")),
    "mixed": ("MIXED", ("echo_mbps", "cpu_seconds_per_gib", "p99_ms")),
}
PROCESS = ("writes", "user_s", "system_s", "allocs", "alloc_bytes")


def sample(path, marker):
    rows = re.findall(rf"\b{marker} ([^\r\n]+)", path.read_text(encoding="utf-8-sig"))
    if len(rows) != 1:
        raise ValueError(f"{path}: expected one {marker} sample")
    return dict(word.split("=", 1) for word in rows[0].split())


def report(case, metric, pairs):
    values = [(float(before[metric]), float(after[metric])) for before, after in pairs]
    if any(before == 0 for before, _ in values):
        print(f"{case} {metric} absolute pairs {values}")
        return
    deltas = [after / before - 1 for before, after in values]
    print(f"{case} {metric} median {median(deltas):+.1%} range [{min(deltas):+.1%}, {max(deltas):+.1%}]")
    if metric == "p99_ms":
        print(f"{case} p99_ms paired deltas {' '.join(f'{delta:+.1%}' for delta in deltas)}")


def main(folder):
    for case, (marker, metrics) in CASES.items():
        paths = [[folder / f"{case}-{i}-{mode}.log" for mode in (0, 1)] for i in range(6)]
        pairs = [[sample(path, marker) for path in pair] for pair in paths]
        process = [[sample(path, "PROTOTYPE") for path in pair] for pair in paths]
        if any(int(baseline["groups"]) for baseline, _ in process):
            raise ValueError(f"{case}: batching was active in the baseline")
        key = "overlap_groups" if case == "mixed" else "groups"
        source = pairs if case == "mixed" else process
        batches = [int(candidate[key]) for _, candidate in source]
        if case in ("small", "mixed") and min(batches) == 0:
            raise ValueError(f"{case}: the fixture did not exercise batching in every run")
        if case == "churn" and max(batches) != 0:
            raise ValueError("churn: grouped frames from fresh short streams")
        for metric in metrics:
            report(case, metric, pairs)
        for metric in PROCESS:
            report(case, metric, process)
        print(f"{case} grouped writes per run {batches}")


if __name__ == "__main__":
    main(Path(sys.argv[1]))
