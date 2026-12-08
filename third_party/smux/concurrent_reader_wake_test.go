//go:build go1.25

package smux

import (
	"bytes"
	"errors"
	"io"
	"testing"
	"testing/synctest"
)

type blockedReadResult struct {
	value byte
	err   error
}

type stopAfterOneFrame func([]byte) (int, error)

func (w stopAfterOneFrame) Write(p []byte) (int, error) { return w(p) }

func TestBufferedDataWakesBothReaders(t *testing.T) {
	stop := errors.New("stop after one frame")
	for _, method := range []struct {
		name      string
		read      func(*stream) blockedReadResult
		twoFrames bool
	}{
		{name: "Read", read: func(in *stream) blockedReadResult {
			var got [1]byte
			_, err := io.ReadFull(in, got[:])
			return blockedReadResult{got[0], err}
		}},
		{name: "ReadCoalesced", read: func(in *stream) blockedReadResult {
			var got [1]byte
			n, err := in.ReadCoalesced(got[:])
			if n == 0 && err == nil {
				err = io.ErrNoProgress
			}
			return blockedReadResult{got[0], err}
		}},
		{name: "WriteTo", twoFrames: true, read: func(in *stream) blockedReadResult {
			var got byte
			_, err := in.WriteTo(stopAfterOneFrame(func(p []byte) (int, error) {
				got = p[0]
				return len(p), stop
			}))
			if errors.Is(err, stop) {
				err = nil
			}
			return blockedReadResult{got, err}
		}},
	} {
		t.Run(method.name, func(t *testing.T) {
			for _, tt := range []struct {
				name    string
				version int
			}{
				{name: "v1", version: 1},
				{name: "v2", version: 2},
			} {
				t.Run(tt.name, func(t *testing.T) {
					synctest.Test(t, func(t *testing.T) {
						want := []byte{0x76, 0x94}
						cfg := DefaultConfig()
						cfg.Version = tt.version
						sess := &Session{config: cfg, bucket: int32(cfg.MaxReceiveBuffer - len(want))}
						in := newStream(1, cfg.MaxFrameSize, sess)
						defer in.sessionClose()
						// Model an established v2 stream between window updates.
						in.numRead = 1

						results := make(chan blockedReadResult, 2)
						for range 2 {
							go func() { results <- method.read(in) }()
						}
						synctest.Wait()

						// Queue enough bytes for both readers and publish one wakeup.
						// WriteTo consumes whole frames, so it needs two pieces.
						pieces := [][]byte{want}
						if method.twoFrames {
							pieces = [][]byte{want[:1], want[1:]}
						}
						for _, piece := range pieces {
							payload := defaultAllocator.Get(len(piece))
							copy(*payload, piece)
							in.pushBytes(payload)
						}
						in.wakeupReader()
						synctest.Wait()
						if n := len(results); n != 2 {
							t.Fatalf("%d of 2 readers completed after all data arrived", n)
						}

						var got []byte
						for range 2 {
							result := <-results
							if result.err != nil {
								t.Fatal(result.err)
							}
							got = append(got, result.value)
						}
						if got[0] > got[1] {
							got[0], got[1] = got[1], got[0]
						}
						if !bytes.Equal(got, want) {
							t.Fatalf("readers got %x, want %x", got, want)
						}
					})
				})
			}
		})
	}
}
