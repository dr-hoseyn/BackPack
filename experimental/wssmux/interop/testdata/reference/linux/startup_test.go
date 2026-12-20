package network

import (
	"bytes"
	"runtime"
	"testing"
	"time"
)

// Observe package worker turnover with no WSSMux connection or stream.
var s21AtInit int
var s21InitialStacks []byte

func init() {
	s21AtInit = runtime.NumGoroutine()
	buf := make([]byte, 131072)
	s21InitialStacks = buf[:runtime.Stack(buf, true)]
}
func TestS21Control(t *testing.T) {
	a := auditSnap(t)
	buf := make([]byte, 131072)
	first := append([]byte(nil), buf[:runtime.Stack(buf, true)]...)
	time.Sleep(40 * time.Millisecond)
	b := auditSnap(t)
	last := buf[:runtime.Stack(buf, true)]
	count := func(v []byte) int {
		return bytes.Count(v, []byte("created by github.com/xtaci/kcp-go/v5.NewTimedSched"))
	}
	t.Logf("CONTROL init=%d first=%d final=%d KCP=%d/%d/%d fd=%d/%d", s21AtInit, a.threads, b.threads, count(s21InitialStacks), count(first), count(last), a.fd, b.fd)
	if count(s21InitialStacks) != count(last) || a.threads != b.threads || a.fd != b.fd {
		t.Logf("init\n%s\nfirst\n%s\nfinal\n%s", s21InitialStacks, first, last)
	}
}
