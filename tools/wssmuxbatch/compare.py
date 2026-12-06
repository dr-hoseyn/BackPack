import re
import sys
from pathlib import Path
from statistics import median

CASES = {
    "small": ("SMALL", ("writes", "cpu_s", "p99_ms")),
    "churn": ("CHURN", ("cpu_us_per_connection", "p99_ms")),
    "mixed": ("RESOURCE_MIXED", ("echo_mbps", "cpu_seconds_per_gib", "probe_p99_ms")),
}


def sample(path, marker):
    rows = re.findall(rf"\b{marker} ([^\r\n]+)", path.read_text(encoding="utf-8-sig"))
    if len(rows) != 1:
        raise ValueError(f"{path}: expected one {marker} sample")
    return dict(word.split("=", 1) for word in rows[0].split())


def main(folder):
    for case, (marker, metrics) in CASES.items():
        pairs = [
            [sample(folder / f"{case}-{i}-{mode}.log", marker) for mode in (0, 1)]
            for i in range(6)
        ]
        batches = [int((candidate if case == "small" else sample(
            folder / f"{case}-{i}-1.log", "PROTOTYPE"))["groups"])
            for i, (_, candidate) in enumerate(pairs)]
        if case == "small" and min(batches) == 0:
            raise ValueError("the concurrent small-write fixture did not exercise batching in every run")
        for metric in metrics:
            deltas = [float(after[metric]) / float(before[metric]) - 1 for before, after in pairs]
            print(f"{case} {metric} median {median(deltas):+.1%} range [{min(deltas):+.1%}, {max(deltas):+.1%}]")
        print(f"{case} grouped writes per run {batches}")


if __name__ == "__main__":
    main(Path(sys.argv[1]))
