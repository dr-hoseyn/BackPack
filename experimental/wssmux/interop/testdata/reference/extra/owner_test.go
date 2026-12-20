package transport

import (
	"github.com/xtaci/smux"
	"net"
	"testing"
	"time"
)

func TestS2ReverseSentinel(t *testing.T) {
	for _, cmd := range []byte{0, 255} {
		a, b := net.Pipe()
		defer b.Close()
		session, err := smux.Client(a, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer session.Close()
		queue := make(chan pooledMuxSession, 1)
		if !tryEnqueueMuxEntry(queue, pooledMuxSession{Session: session, owner: t.Context()}) {
			t.Fatal("enqueue")
		}
		b.SetDeadline(time.Now().Add(2 * time.Second))
		if _, err = b.Write([]byte{1, cmd, 0, 0, 2, 0, 0, 0}); err != nil {
			t.Fatal(err)
		}
		select {
		case <-session.WireClosed():
		case <-time.After(2 * time.Second):
			t.Fatal("unexpected reverse stream survived")
		}
		(<-queue).Close()
	}
}
