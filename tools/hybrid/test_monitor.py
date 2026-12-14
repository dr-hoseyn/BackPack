import unittest

import monitor


class MonitorTest(unittest.TestCase):
    def collect(self, tx, token):
        sockets = monitor.parse(
            f"0 123 [::1]:8443 [::1]:9001 remote_key token:{token} bytes_sent:{tx} subflows_total:1"
        )
        tcp = monitor.parse("tcp ESTAB 0 42 [::1]:8443 [::1]:9001 bbr rtt:98.4/1.2")
        return {key: (meta, tcp[key]) for key, meta in sockets.items()}

    def test_numeric_addresses_and_missing_fields(self):
        rows = monitor.summarize(self.collect(0, "abcd"), self.collect(1000000, "abcd"), 2)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["rtt_ms"], 98.4)
        self.assertEqual(rows[0]["tx_Mbps"], 4)
        self.assertIsNone(rows[0]["rx_Mbps"])
        self.assertNotIn("abcd", str(rows))
        self.assertNotIn("::1", str(rows))

    def test_replacement_and_counter_reset(self):
        before = self.collect(12, "first")
        for after in [self.collect(1, "first"), self.collect(24, "second")]:
            self.assertIsNone(monitor.summarize(before, after, 1)[0]["tx_Mbps"])


if __name__ == "__main__":
    unittest.main()
