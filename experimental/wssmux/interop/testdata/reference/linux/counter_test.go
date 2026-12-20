package network

import (
	"runtime"
	"testing"
	"time"
)

// Same first reading as the post-cleanup probe, without sockets or streams.
// No extra package init, stack capture, or logging before the first snapshot.
func TestS21Counter(t *testing.T) {
	before := auditSnap(t)
	buf := make([]byte, 131072)
	size := runtime.Stack(buf, true)
	time.Sleep(40 * time.Millisecond)
	after := auditSnap(t)
	t.Logf("COUNTERS before=%d/%d after=%d/%d", before.fd, before.threads, after.fd, after.threads)
	if before.threads != after.threads || before.fd != after.fd {
		t.Logf("immediate\n%s", buf[:size])
		size = runtime.Stack(buf, true)
		t.Logf("settled\n%s", buf[:size])
		time.Sleep(5100 * time.Millisecond)
		final := auditSnap(t)
		t.Logf("after 5s=%d/%d", final.fd, final.threads)
	}
}
