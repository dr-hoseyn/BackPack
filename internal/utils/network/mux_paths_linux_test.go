package network

import (
	"context"
	"net"
	"os"
	"runtime"
	"strconv"
	"testing"

	"golang.org/x/sys/unix"
)

func init() { matrixNetwork = pathListener }

// The listening socket retains its network namespace across accept calls.
// The client and the test harness stay in bpclient. This lets both ends use
// exactly the same measured workload as the loopback comparison.
func pathListener(t *testing.T, multi bool) (net.Listener, string) {
	type result struct {
		l   net.Listener
		err error
	}
	done := make(chan result, 1)
	go func() {
		// Exit with the thread locked so the runtime retires this thread instead
		// of allowing unrelated goroutines to run in the server namespace.
		runtime.LockOSThread()
		f, err := os.Open("/run/netns/bpserver")
		if err != nil {
			done <- result{err: err}
			return
		}
		defer f.Close()
		if err := unix.Setns(int(f.Fd()), unix.CLONE_NEWNET); err != nil {
			done <- result{err: err}
			return
		}
		var lc net.ListenConfig
		lc.SetMultipathTCP(multi)
		l, err := lc.Listen(context.Background(), "tcp4", "0.0.0.0:0")
		done <- result{l, err}
	}()
	r := <-done
	if r.err != nil {
		t.Fatal(r.err)
	}
	return r.l, net.JoinHostPort("10.221.0.2", strconv.Itoa(r.l.Addr().(*net.TCPAddr).Port))
}

func TestMuxTwoPaths(t *testing.T) {
	if os.Getenv("BP_MUX_PATHS") != "1" {
		t.Skip("requires isolated mptcp-live.sh namespaces")
	}
	compareCarriers(t, pathListener)
}
