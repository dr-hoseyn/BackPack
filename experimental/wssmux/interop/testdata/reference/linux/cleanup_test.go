package network

import (
	"fmt"
	"os"
	"runtime"
	"strings"
	"testing"
	"time"
)

// Parent samples after the subtest has executed the httptest server's cleanup.
func TestS21Cleanup(t *testing.T) {
	sockets := func() int {
		fs, e := os.ReadDir("/proc/self/fd")
		auditCheck(t, e)
		count := 0
		for _, f := range fs {
			target, _ := os.Readlink("/proc/self/fd/" + f.Name())
			if strings.HasPrefix(target, "socket:[") {
				count++
			}
		}
		return count
	}
	sequence := []int{0, 1, 4, 4, 1, 0}
	if os.Getenv("S21_SHORT") == "1" {
		sequence = sequence[:1]
	}
	for round, n := range sequence {
		before := auditSnap(t)
		base := sockets()
		dump := func(where string) {
			buf := make([]byte, 1<<17)
			size := runtime.Stack(buf, true)
			t.Logf("%s\n%s", where, buf[:size])
		}
		t.Logf("initial=%d/%d/%d", before.fd, before.threads, base)
		if round == 0 && (len(sequence) > 1 || before.threads != 7 || before.fd != 6) {
			dump("before")
		}
		if !t.Run(fmt.Sprintf("round-%d-n%d", round, n), func(t *testing.T) {
			p := auditCarrier(t, 2)
			if n > 0 {
				s2Release(t, p, n, 32, 200)
			} else {
				x := p.open(t)
				auditCheck(t, x.echo(17))
				x.close()
			}
			s2End(t, p)
			s2Until(t, "single remaining test listener", func() bool { return sockets() == base+1 })
			// A registered cleanup runs after all wire and registry checks.
			time.Sleep(20 * time.Millisecond)
			at := auditSnap(t)
			if round == 0 && len(sequence) > 1 {
				dump("during")
			}
			t.Logf("before cleanup fd=%d goroutines=%d sockets=%d", at.fd, at.threads, sockets())
		}) {
			t.FailNow()
		}
		var after auditStats
		attempts := 0
		s2Until(t, "post-cleanup resources", func() bool {
			after = auditSnap(t)
			attempts++
			if attempts == 1 || attempts == 100 || attempts == 500 {
				t.Logf("poll=%d final=%d/%d/%d", attempts, after.fd, after.threads, sockets())
				if attempts > 1 || (round == 0 && len(sequence) > 1) {
					dump("after")
				}
			}
			return after.fd == before.fd && after.threads == before.threads && sockets() == base
		})
		t.Logf("CLEAN n=%d before=%d/%d/%d after=%d/%d/%d", n, before.fd, before.threads, base, after.fd, after.threads, sockets())
	}
}
