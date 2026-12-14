"""Install the test-only audit adapter in a disposable git archive of f7c84a5f."""
from pathlib import Path
import shutil
import sys

src = Path("internal/utils/network")
dst = Path(sys.argv[1]) / src
if dst.resolve() == src.resolve() or (dst / "hybrid_sample_linux_test.go").exists():
    raise SystemExit("use a separate baseline archive")

for name in ("delivery_trace_linux_test.go", "transport_audit_linux_test.go", "ws_announcement_test.go"):
    shutil.copyfile(src / name, dst / name)
s = (src / "hybrid_sample_linux_test.go").read_text()
adapter = """package network

import (
 "context"
 "fmt"
 "net"
 "os"
 "runtime"
 "strconv"
 "strings"
 "sync/atomic"
 "testing"

 "github.com/xtaci/smux"
 "golang.org/x/sys/unix"
)

""" + s[s.index("type hybridPair"):s.index("func makeHybridPair")] + """
func makeHybridPair(t *testing.T, mode string) hybridPair {
 if mode!="original"{ t.Fatal(mode) }
 l,addr:=pathListener(t,false)
 var raw *net.TCPConn
 server,client,_:=announcementPairWithDial(t,true,true,labCCListener{l},addr,func(ctx context.Context,_,_ string)(net.Conn,error){
  var d net.Dialer
  d.SetMultipathTCP(false)
  c,e:=d.DialContext(ctx,"tcp4",addr)
  if e==nil {
   raw=c.(*net.TCPConn)
   if e=labCheckCC(c,"client");e!=nil{c.Close();return nil,e}
  }
  return c,e
 })
 cfg:=WSMuxSessionConfig(2,MuxSettings{MaxFrameSize:65535,MaxReceiveBuffer:32<<20,MaxStreamBuffer:1<<20},true)
 wire:=WSMuxAnnouncementStream(server)
 peerWire:=WSMuxStream(client)
 peerCfg:=*cfg
""" + s[s.index("a, err := NewWatchedWSMuxSession"):s.index(", auto: [2]")] + "}}\n"
adapter += s[s.index("func procValue"):s.index("type hybridWorker")]
adapter += s[s.index("func labCongestion"):s.index("// Run a separate cohort")]
(dst / "audit_fixture_linux_test.go").write_text(adapter)
