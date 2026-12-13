package network

import (
	"bytes"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/backpack/backpack/internal/mptcpmux"
)

// The external fixture owns the namespace and its endpoints. This process
// only asks for a transition after verifying both peers on the same stream.
func TestMPTCPMuxSubflowLifecycle(t *testing.T) {
	dir := os.Getenv("BP_PM_TEST_DIR")
	if dir == "" {
		t.Skip("requires tools/mptcp/lifecycle.sh")
	}
	a, b := comparisonPair(t, "mptcpmux", func(t *testing.T, multi bool) (net.Listener, string) {
		var lc net.ListenConfig
		lc.SetMultipathTCP(multi)
		l, err := lc.Listen(t.Context(), "tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		return l, l.Addr().String()
	})
	defer a.Close()
	defer b.Close()
	x, err := a.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	defer x.Close()
	y, err := b.AcceptStream()
	if err != nil {
		t.Fatal(err)
	}
	defer y.Close()
	done := make(chan error, 1)
	go func() { _, err := io.Copy(y, y); done <- err }()
	payload := make([]byte, 4096)
	reply := make([]byte, len(payload))
	for step, count := range []int{2, 1, 2} {
		if step > 0 {
			if err := os.WriteFile(filepath.Join(dir, []string{"", "withdraw", "restore"}[step]), nil, 0600); err != nil {
				t.Fatal(err)
			}
		}
		at := time.Now()
		for {
			payload[0] = byte(step)
			payload[1]++
			x.SetDeadline(time.Now().Add(2 * time.Second))
			if _, err := x.Write(payload); err != nil {
				t.Fatal(err)
			}
			if _, err := io.ReadFull(x, reply); err != nil || !bytes.Equal(payload, reply) {
				t.Fatal("corrupt echo", err)
			}
			stats := mptcpmux.Snapshot()
			if stats.Active == 2 && len(stats.Sockets[0].Subflows) == count && len(stats.Sockets[1].Subflows) == count {
				t.Logf("step=%d subflows=%d verified after %s", step, count, time.Since(at))
				break
			}
			if time.Since(at) > 3*time.Second {
				t.Fatalf("step %d: %+v", step, stats.Sockets)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	x.Close()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("echo worker leaked")
	}
}
