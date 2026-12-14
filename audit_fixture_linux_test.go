package network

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

type hybridPair struct {
	live         func() int
	auto         [2]*atomic.Bool
	open, accept func() (net.Conn, error)
	carrier      *net.TCPConn
	close        func()
}

// Inspect the accepted socket before handing it to TLS or smux. The
// underlying TCPConn must stay visible for strict MPTCP verification.
type labCCListener struct{ net.Listener }

func labExpectedCC(side string) string {
	// The auto-policy control keeps the listener fixed at BBR while
	// letting the real Hybrid dial policy choose the client algorithm.
	if side == "client" && os.Getenv("HY_AUDIT_MATRIX") == "1" && (os.Getenv("HY_AUTO_PAIR") == "default" || os.Getenv("HY_AUTO_PAIR") == "bulk-bbr") {
		return "cubic"
	}
	if os.Getenv("HY_AUDIT_MATRIX") == "1" && os.Getenv("HY_AUDIT_CC") == "bbr" {
		return "bbr"
	}
	return "cubic"
}

func labCheckCC(c net.Conn, side string) error {
	tcp, ok := c.(*net.TCPConn)
	if !ok {
		return fmt.Errorf("expected TCP socket on %s, got %T", side, c)
	}
	cc := labCongestion(tcp)
	fmt.Printf("LAB_CC %s %s\n", side, cc)
	if want := labExpectedCC(side); cc != want {
		return fmt.Errorf("expected %s on %s, got %s", want, side, cc)
	}
	return nil
}

func (l labCCListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err == nil {
		if err = labCheckCC(c, "server"); err != nil {
			c.Close()
			return nil, err
		}
	}
	return c, err
}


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
a, err := NewWatchedWSMuxSession(wire, server.NetConn(), cfg, smux.Client, nil)
	if err != nil {
		t.Fatal(err)
	}
	b, err := NewWatchedWSMuxSession(peerWire, client.NetConn(), &peerCfg, smux.Server, nil)
	if err != nil {
		a.Close()
		t.Fatal(err)
	}
	return hybridPair{open: func() (net.Conn, error) { return a.OpenStream() }, accept: func() (net.Conn, error) { return b.AcceptStream() }, carrier: raw, close: func() { a.Close(); b.Close(); l.Close() }, live: a.NumStreams}}
func procValue(file, key string) int64 {
	b, err := os.ReadFile(file)
	if err == nil {
		for l := range strings.SplitSeq(string(b), "\n") {
			if strings.HasPrefix(l, key+":") {
				n, err := strconv.ParseInt(strings.Fields(l)[1], 10, 64)
				if err == nil {
					return n
				}
			}
		}
	}
	return -1
}

// Both namespaces belong exclusively to this sample. Read the peer's
// counters on a disposable thread, just as pathListener creates its socket.
func hybridCounters() map[string]int64 {
	out := make(map[string]int64)
	for _, file := range []string{"snmp", "netstat"} {
		data, _ := os.ReadFile("/proc/thread-self/net/" + file)
		lines := strings.Split(string(data), "\n")
		for i := 0; i+1 < len(lines); i += 2 {
			keys, vals := strings.Fields(lines[i]), strings.Fields(lines[i+1])
			if len(keys) != len(vals) {
				continue
			}
			for j, k := range keys {
				switch k {
				case "RetransSegs", "TCPOFOQueue", "TCPRcvCoalesce", "OFOQueue", "TCPTimeouts", "TCPLossProbes", "TCPLossProbeRecovery", "TCPSpuriousRTOs", "TCPFastRetrans", "MPJoinAckRx", "MPJoinSynRx", "MPFallbackTokenInit", "MPCapableFallbackSYNACK", "MPCapableFallbackACK":
					if v, e := strconv.ParseInt(vals[j], 10, 64); e == nil {
						out[keys[0]+k] = v
					}
				}
			}
		}
	}
	return out
}
func hybridSnapshot() map[string]int64 {
	m := hybridCounters()
	ch := make(chan map[string]int64, 1)
	go func() {
		runtime.LockOSThread()
		f, e := os.Open("/run/netns/bpserver")
		if e != nil {
			ch <- nil
			return
		}
		defer f.Close()
		if unix.Setns(int(f.Fd()), unix.CLONE_NEWNET) != nil {
			ch <- nil
			return
		}
		ch <- hybridCounters()
	}()
	peer := <-ch
	for k := range m {
		if v, ok := peer[k]; ok {
			m[k] += v
		} else {
			delete(m, k)
		}
	}
	return m
}

func labCongestion(c *net.TCPConn) string {
	if c == nil {
		return ""
	}
	raw, err := c.SyscallConn()
	if err != nil {
		return "unknown"
	}
	var active string
	if err := raw.Control(func(fd uintptr) {
		active, _ = unix.GetsockoptString(int(fd), unix.IPPROTO_TCP, unix.TCP_CONGESTION)
	}); err != nil || active == "" {
		return "unknown"
	}
	return active
}

