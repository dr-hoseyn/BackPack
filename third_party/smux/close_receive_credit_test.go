package smux

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type pauseFINWrite struct {
	net.Conn
	entered chan struct{}
	resume  chan struct{}
	once    sync.Once
}

func (c *pauseFINWrite) Write(p []byte) (int, error) {
	if len(p) >= headerSize && p[1] == cmdFIN {
		c.once.Do(func() {
			close(c.entered)
			<-c.resume
		})
	}
	return c.Conn.Write(p)
}

func TestClosedStreamReturnsReceiveCreditWhileFINIsBlocked(t *testing.T) {
	for _, version := range []int{1, 2} {
		t.Run(fmt.Sprint(version), func(t *testing.T) {
			left, right := net.Pipe()
			wire := &pauseFINWrite{Conn: right, entered: make(chan struct{}), resume: make(chan struct{})}
			cfg := DefaultConfig()
			cfg.Version = version
			cfg.KeepAliveDisabled = true
			cfg.ReadControlWhenFull = version == 2
			cfg.MaxReceiveBuffer = 1024
			cfg.MaxStreamBuffer = 1024
			sender, err := Client(left, cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer sender.Close()
			receiver, err := Server(wire, cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer receiver.Close()
			releaseFIN := sync.OnceFunc(func() { close(wire.resume) })
			defer releaseFIN()

			abandonedOut, err := sender.OpenStream()
			if err != nil {
				t.Fatal(err)
			}
			abandonedIn, err := receiver.AcceptStream()
			if err != nil {
				t.Fatal(err)
			}
			activeOut, err := sender.OpenStream()
			if err != nil {
				t.Fatal(err)
			}
			activeIn, err := receiver.AcceptStream()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := abandonedOut.Write(bytes.Repeat([]byte{0xa1}, cfg.MaxReceiveBuffer)); err != nil {
				t.Fatal(err)
			}
			deadline := time.Now().Add(time.Second)
			for atomic.LoadInt32(&receiver.bucket) > 0 {
				if time.Now().After(deadline) {
					t.Fatal("abandoned stream did not exhaust receive credit")
				}
				time.Sleep(time.Millisecond)
			}

			closed := make(chan error, 1)
			go func() { closed <- abandonedIn.Close() }()
			select {
			case <-wire.entered:
			case <-time.After(time.Second):
				t.Fatal("Close did not reach the carrier")
			}
			if got := atomic.LoadInt32(&receiver.bucket); got != int32(cfg.MaxReceiveBuffer) {
				t.Errorf("available receive credit while FIN is blocked = %d, want %d", got, cfg.MaxReceiveBuffer)
			}

			// A sibling can deliver data in the other carrier direction even
			// while the abandoned stream's FIN is stuck in the writer.
			want := []byte{1, 3, 5, 7}
			activeOut.SetWriteDeadline(time.Now().Add(time.Second))
			if n, err := activeOut.Write(want); n != len(want) || err != nil {
				t.Fatalf("sibling write with FIN blocked = %d, %v", n, err)
			}
			releaseFIN()
			if err := <-closed; err != nil {
				t.Fatal(err)
			}
			if _, err := abandonedIn.Read(make([]byte, 1)); !errors.Is(err, io.ErrClosedPipe) {
				t.Errorf("closed stream retained its abandoned payload: %v", err)
			}
			activeIn.SetReadDeadline(time.Now().Add(time.Second))
			got := make([]byte, len(want))
			if _, err := io.ReadFull(activeIn, got); err != nil || !bytes.Equal(got, want) {
				t.Fatalf("sibling read = %v, %v, want %v", got, err, want)
			}
		})
	}
}
