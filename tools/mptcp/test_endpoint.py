import datetime
import json
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from endpoint import Policy, endpoint, reconcile, demand


class EndpointTest(unittest.TestCase):
    def test_replayed_samples_never_promote_or_remove(self):
        p = Policy()
        stamp = datetime.datetime.now(datetime.timezone.utc)
        self.assertEqual(p.observe((stamp, "quiet"), None), "add")
        for state, threshold, backup, expected in [
            ("busy", 2, True, "nobackup"), ("quiet", 4, False, "backup"),
            ("empty", 4, True, "delete")
        ]:
            for i in range(threshold):
                stamp += datetime.timedelta(seconds=30)
                self.assertEqual(p.observe((stamp, state), backup),
                                 expected if i + 1 == threshold else None)
                self.assertIsNone(p.observe((stamp, state), backup))

    def test_reject_stale_snapshots_and_endpoint_conflicts(self):
        with self.assertRaises(ValueError):
            demand({"taken": "2000-01-01T00:00:00Z"}, time.time())
        with self.assertRaises(ValueError):
            endpoint([{"id": 7, "address": "192.0.2.1"}],
                     SimpleNamespace(id=7, source="192.0.2.2"))

    def test_only_apply_writes_to_a_validated_link(self):
        with tempfile.TemporaryDirectory() as d:
            cfg = SimpleNamespace(id=7, source="192.0.2.2", peer="192.0.2.3",
                                  dev="wan2", apply=False, snapshot=Path(d)/"state")
            path = dict(identified=True, health="healthy", weight=100, tx_bytes_s=1, rx_bytes_s=1)
            sock = dict(sample_age_ms=100, subflows=[path])
            cfg.snapshot.write_text(json.dumps(dict(
                taken=datetime.datetime.now(datetime.timezone.utc).isoformat(),
                transport="mptcpmux", mptcpmux=dict(unverified=0, active=1, sockets=[sock]))))
            writes = []

            def ip(*args, write=False):
                if write:
                    writes.append(args)
                elif args[0] == "address":
                    return [{"addr_info": [{"local": cfg.source}]}]
                elif args[0] == "route":
                    return [{"dev": "wan2"}]
                else:
                    return []
            reconcile(cfg, Policy(), ip)
            self.assertFalse(writes)
            cfg.apply = True
            reconcile(cfg, Policy(), ip)
            self.assertEqual(writes, [("mptcp", "endpoint", "add", cfg.source, "dev",
                                       "wan2", "id", "7", "subflow", "backup")])
            cfg.dev = "wan3"
            with self.assertRaises(ValueError):
                reconcile(cfg, Policy(), ip)
            self.assertEqual(len(writes), 1)


if __name__ == "__main__":
    unittest.main()
