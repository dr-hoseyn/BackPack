import json
from pathlib import Path
import tempfile
import unittest

from trace import trace_summary


class RelayEndpointTest(unittest.TestCase):
    def trace(self, backend_owner):
        with tempfile.TemporaryDirectory() as work:
            directory = Path(work)
            run = {"entry_port": 30001, "backend_port": 30002, "tunnel_port": 30003,
                   "bulk_round_trip_bytes": 6, "probe_round_trip_bytes": 0}
            for role in ("server", "client"):
                proc_rows = ["header"]
                fds = {}
                lines = []
                sites = ["tunnel_port"]
                if role == "server":
                    sites.append("entry_port")
                if role == backend_owner:
                    sites.append("backend_port")
                for fd, site in enumerate(sites, start=4):
                    if site == "backend_port":
                        # A fresh outbound connection is absent from the FD
                        # snapshot and acquires its endpoint at connect.
                        lines.append(f"170.00000{fd} connect({fd}, {{sa_family=AF_INET, "
                                     f"sin_port=htons({run[site]})}}, 16) = -1 EINPROGRESS <0.000001>")
                    else:
                        inode = 104 + fd
                        fds[str(fd)] = f"socket:[{inode}]"
                        proc_rows.append(f"{fd}: 0100007F:{run[site]:04X} 0100007F:C122 "
                                         f"01 0 0 0 0 0 {inode}")
                    lines.append(f'170.10000{fd} read({fd}, "abc", 100) = 3 <0.000001>')
                    lines.append(f'170.20000{fd} write({fd}, "abc", 3) = 3 <0.000001>')
                (directory / f"{role}.strace.initial.json").write_text(json.dumps({
                    "tcp": "\n".join(proc_rows), "tcp6": "", "fds": fds,
                }))
                (directory / f"{role}.strace.123").write_text("\n".join(lines))
            return trace_summary(run, directory)

    def test_reverse_fixture_has_entry_and_backend_on_different_peers(self):
        rows = self.trace("client")
        self.assertEqual({("server", "entry"), ("client", "backend")},
                         {(row["role"], row["endpoint"]) for row in rows if row["layer"] == "relay"})

    def test_two_relay_endpoints_can_share_one_process(self):
        rows = self.trace("server")
        self.assertEqual({("server", "entry"), ("server", "backend")},
                         {(row["role"], row["endpoint"]) for row in rows if row["layer"] == "relay"})
