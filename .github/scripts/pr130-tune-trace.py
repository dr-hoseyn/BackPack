"""Count successful socket adjustments in a diagnostic benchmark build."""
from pathlib import Path
import sys

file = Path(sys.argv[1]) / "internal/utils/network/wssmux_backlog_linux.go"
source = file.read_text(encoding="utf-8")
old = "\t\t\ttuner.limited = next"
if source.count(old) != 1:
    raise SystemExit("changed tuner source")
source = source.replace('\t"net"', '\t"fmt"\n\t"net"')
source = source.replace(old, old + """
            if next {
                fmt.Printf("PR130_LOWAT_APPLIED fd=%d rtt_us=%d wnd=%d unsent=%d\\n",
                    fd, info.Rtt, info.Snd_wnd, info.Notsent_bytes)
            } else {
                fmt.Printf("PR130_LOWAT_RESTORED fd=%d\\n", fd)
            }""")
file.write_text(source, encoding="utf-8")
