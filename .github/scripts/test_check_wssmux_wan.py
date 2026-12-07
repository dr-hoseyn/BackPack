import contextlib
import io
import runpy
import tempfile
import unittest
from pathlib import Path

gate = runpy.run_path(str(Path(__file__).with_name("check-wssmux-wan.py")))


class DefaultSchedulerLatencyTest(unittest.TestCase):
    def run_gate(self, changed_scenario, default_p99):
        output = io.StringIO()
        with tempfile.TemporaryDirectory() as workdir, contextlib.redirect_stdout(output):
            root = Path(workdir)
            for seed in gate["SEEDS"]:
                directory = root / f"wan-{seed}"
                directory.mkdir()
                for scenario in gate["SCENARIOS"]:
                    values = {
                        "main": 1000,
                        "disabled": default_p99 if scenario == changed_scenario else 1000,
                        "rtt": 1000 if scenario == "wan-equal" else 700,
                    }
                    for arm, p99 in values.items():
                        (directory / f"{scenario}-{arm}.txt").write_text(
                            f"ASYMMETRIC scenario={scenario} seed={seed} probes=500 "
                            "bulk_workers=8 tcp_rtt_samples=500 failed=0 timeouts=0 "
                            "bulk_errors=0 missing_trace=0 extra_trace=0 "
                            f"p99_us={p99} cpu_s_per_gib=1 goodput_mbps=200\n",
                            encoding="utf-8",
                        )
            failed = gate["main"](root)
        return failed, output.getvalue()

    def test_rtt_improvement_does_not_hide_default_scheduler_regression(self):
        for scenario in ("wan-asymmetric", "wan-asymmetric-steady"):
            with self.subTest(scenario=scenario):
                failed, output = self.run_gate(scenario, 1186)
                self.assertTrue(failed)
                self.assertIn(f"FAIL: {scenario} main → disabled: default scheduler p99", output)

    def test_default_scheduler_within_asymmetric_budget(self):
        failed, output = self.run_gate("wan-asymmetric-steady", 1100)
        self.assertFalse(failed, output)


if __name__ == "__main__":
    unittest.main()
