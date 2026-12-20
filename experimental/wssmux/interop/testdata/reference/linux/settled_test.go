package network

import (
	"bytes"
	"runtime"
	"testing"
)

// kcpsched.go replaces the dependency's worker pool during package init.
// Close signals retirement asynchronously. Let the original workers exit
// before recording an exact whole-process baseline. No WSSMux state exists yet.
func TestS21Settled(t *testing.T) {
	buf := make([]byte, 256<<10)
	want := runtime.GOMAXPROCS(0) + 1
	s2Until(t, "KCP scheduler startup", func() bool {
		n := runtime.Stack(buf, true)
		if n == len(buf) {
			t.Fatal("truncated worker census")
		}
		return bytes.Count(buf[:n], []byte("created by github.com/xtaci/kcp-go/v5.NewTimedSched")) == want
	})
	t.Logf("KCP workers settled=%d", want)
	TestS21Cleanup(t)
}
