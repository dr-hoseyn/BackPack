// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package websocket

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net"
	"sync"
	"testing"
	"time"
)

func writeBinaryWithNextWriter(c *Conn, prefix []byte, parts [][]byte) (int, error) {
	w, err := c.NextWriter(BinaryMessage)
	if err != nil {
		return 0, err
	}
	if _, err := w.Write(prefix); err != nil {
		return 0, err
	}
	n := 0
	for _, part := range parts {
		written, err := w.Write(part)
		n += written
		if err != nil {
			return n, err
		}
	}
	return n, w.Close()
}

func TestWriteUncompressedBinaryBuffersWire(t *testing.T) {
	originalMaskRand := maskRand
	defer func() { maskRand = originalMaskRand }()

	for _, tc := range []struct {
		name        string
		buffer      int
		prefix      []byte
		partLengths []int
	}{
		{"empty", 256, nil, nil},
		{"small", 256, nil, []int{1, 0, 4}},
		{"125", 256, []byte("preamble"), []int{56, 61}},
		{"126", 256, []byte("preamble"), []int{118}},
		{"65535", 65536, []byte("preamble"), []int{32768, 32759}},
		{"65536", 65536, []byte("preamble"), []int{32768, 0, 32760}},
		{"continuations", 256, []byte("preamble"), []int{80, 256, 256, 1}},
		{"large-vector", 256, []byte("preamble"), []int{80, 1024, 0, 1}},
	} {
		for _, server := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/server=%t", tc.name, server), func(t *testing.T) {
				var parts [][]byte
				var wantMessage bytes.Buffer
				wantMessage.Write(tc.prefix)
				for i, length := range tc.partLengths {
					part := bytes.Repeat([]byte{byte(i + 1)}, length)
					parts = append(parts, part)
					wantMessage.Write(part)
				}

				var baseline, candidate, baselineKeys, candidateKeys bytes.Buffer
				maskRand = io.TeeReader(rand.New(rand.NewSource(42)), &baselineKeys)
				old := newConn(fakeNetConn{Writer: &baseline}, server, 256, tc.buffer, &sync.Pool{}, nil, nil)
				wantN, err := writeBinaryWithNextWriter(old, tc.prefix, parts)
				if err != nil {
					t.Fatal(err)
				}
				maskRand = io.TeeReader(rand.New(rand.NewSource(42)), &candidateKeys)
				next := newConn(fakeNetConn{Writer: &candidate}, server, 256, tc.buffer, &sync.Pool{}, nil, nil)
				gotN, err := next.WriteUncompressedBinaryBuffers(tc.prefix, parts)
				if err != nil || gotN != wantN || gotN != wantMessage.Len()-len(tc.prefix) {
					t.Fatalf("wrote %d bytes, want %d, error %v", gotN, wantN, err)
				}
				if !bytes.Equal(baseline.Bytes(), candidate.Bytes()) {
					t.Fatalf("wire differs from NextWriter (baseline %d bytes, candidate %d)", baseline.Len(), candidate.Len())
				}
				if !bytes.Equal(baselineKeys.Bytes(), candidateKeys.Bytes()) {
					t.Fatal("mask key reads differ from NextWriter")
				}
				if !server && tc.name == "continuations" && candidateKeys.Len() != 12 {
					t.Fatalf("expected a fresh key for each of three frames, consumed %d key bytes", candidateKeys.Len())
				}
				peer := newTestConn(&candidate, io.Discard, !server)
				opcode, gotMessage, err := peer.ReadMessage()
				if err != nil || opcode != BinaryMessage || !bytes.Equal(gotMessage, wantMessage.Bytes()) {
					t.Fatalf("decoded opcode %d, %d bytes, err %v", opcode, len(gotMessage), err)
				}
				for i, part := range parts {
					if !bytes.Equal(part, bytes.Repeat([]byte{byte(i + 1)}, len(part))) {
						t.Fatalf("input part %d was modified", i)
					}
				}
			})
		}
	}
}

func TestClientDataFramesRefreshMaskInReusedBuffer(t *testing.T) {
	originalMaskRand := maskRand
	defer func() { maskRand = originalMaskRand }()
	// The second key is truncated, so the reused header must not contain
	// bytes left by the first mask.
	maskRand = bytes.NewReader([]byte{1, 2, 3, 4, 5, 6})
	var wire bytes.Buffer
	writer := newConn(fakeNetConn{Writer: &wire}, false, 256, 256, nil, nil, nil)
	for _, expected := range [][4]byte{{1, 2, 3, 4}, {5, 6, 0, 0}} {
		want := []byte{9}
		if _, err := writer.WriteUncompressedBinaryBuffers(nil, [][]byte{want}); err != nil {
			t.Fatal(err)
		}
		if got := wire.Bytes(); len(got) != 7 || [4]byte(got[2:6]) != expected {
			t.Fatalf("wire frame %x, expected mask %x", got, expected)
		}
		peer := newTestConn(&wire, io.Discard, true)
		kind, reply, err := peer.ReadMessage()
		if err != nil || kind != BinaryMessage || !bytes.Equal(reply, want) {
			t.Fatalf("decoded frame type=%d data=%x error=%v", kind, reply, err)
		}
	}
}

type binaryBuffersPool struct {
	buffer *writePoolData
	gets   int
	puts   int
}

func (p *binaryBuffersPool) Get() interface{} {
	p.gets++
	buffer := p.buffer
	p.buffer = nil
	return buffer
}

func (p *binaryBuffersPool) Put(buffer interface{}) {
	p.puts++
	p.buffer = buffer.(*writePoolData)
}

type partialBinaryWrite struct {
	err   error
	calls int
	skip  int
}

func TestCarrierShortWriteWithNoErrorIsFatal(t *testing.T) {
	tests := []struct {
		name   string
		server bool
		skip   int
		write  func(*Conn) error
	}{
		{"client data", false, 0, func(c *Conn) error {
			_, err := c.WriteUncompressedBinaryBuffers(nil, [][]byte{make([]byte, 12)})
			return err
		}},
		{"server vectored prefix", true, 0, func(c *Conn) error {
			return c.WriteMessage(BinaryMessage, make([]byte, 40))
		}},
		{"server vectored tail", true, 1, func(c *Conn) error {
			return c.WriteMessage(BinaryMessage, make([]byte, 40))
		}},
		{"control", true, 0, func(c *Conn) error {
			return c.WriteControl(PingMessage, []byte{1, 2, 3}, time.Now().Add(time.Second))
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sink := &partialBinaryWrite{skip: tt.skip}
			c := newConn(fakeNetConn{Writer: sink}, tt.server, 256, 16, &sync.Pool{}, nil, nil)
			if err := tt.write(c); !errors.Is(err, io.ErrShortWrite) {
				t.Fatalf("short write returned %v, want io.ErrShortWrite", err)
			}
			if err := c.WriteMessage(BinaryMessage, []byte{4}); !errors.Is(err, io.ErrShortWrite) {
				t.Fatalf("write after truncated frame returned %v, want io.ErrShortWrite", err)
			}
			if want := tt.skip + 1; sink.calls != want {
				t.Fatalf("carrier received %d total calls after truncation, want %d", sink.calls, want)
			}
		})
	}
}

func (w *partialBinaryWrite) Write(frame []byte) (int, error) {
	w.calls++
	if w.calls <= w.skip {
		return len(frame), nil
	}
	return len(frame) / 2, w.err
}

func TestWriteUncompressedBinaryBuffersPartialFailure(t *testing.T) {
	writeErr := errors.New("injected partial write")
	for _, tc := range []struct {
		name   string
		prefix []byte
		parts  [][]byte
		want   int
	}{
		{"prefix", make([]byte, 35), [][]byte{make([]byte, 3)}, 0},
		{"during-vector", []byte("pre"), [][]byte{make([]byte, 5), make([]byte, 32)}, 5},
		{"final-flush", []byte("pre"), [][]byte{make([]byte, 5), make([]byte, 4)}, 9},
	} {
		for _, server := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/server=%t", tc.name, server), func(t *testing.T) {
				entry := &writePoolData{buf: make([]byte, 16+maxFrameHeaderSize)}
				pool := &binaryBuffersPool{buffer: entry}
				sink := &partialBinaryWrite{err: writeErr}
				c := newConn(fakeNetConn{Writer: sink}, server, 256, 16, pool, nil, nil)
				n, err := c.WriteUncompressedBinaryBuffers(tc.prefix, tc.parts)
				if n != tc.want || !errors.Is(err, writeErr) {
					t.Fatalf("got (%d, %v), want (%d, %v)", n, err, tc.want, writeErr)
				}
				if c.writer != nil || c.writeBuf != nil || pool.gets != 1 || pool.puts != 1 || pool.buffer != entry {
					t.Fatal("write failure did not return the same pool buffer exactly once")
				}
				n, err = c.WriteUncompressedBinaryBuffers(nil, tc.parts)
				if n != 0 || !errors.Is(err, writeErr) || sink.calls != 1 || pool.gets != 1 {
					t.Fatalf("write after fatal error got (%d, %v) and %d network calls", n, err, sink.calls)
				}
			})
		}
	}
}

type activeBinaryWrite struct {
	net.Conn
	started chan struct{}
}

func (c activeBinaryWrite) Write(p []byte) (int, error) {
	close(c.started)
	return c.Conn.Write(p)
}

func TestWriteUncompressedBinaryBuffersInterruptActiveWrite(t *testing.T) {
	for _, action := range []string{"deadline", "local-cancel", "peer-disconnect"} {
		for _, server := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/server=%t", action, server), func(t *testing.T) {
				local, peer := net.Pipe()
				defer local.Close()
				defer peer.Close()
				started := make(chan struct{})
				c := newConn(activeBinaryWrite{local, started}, server, 256, 256, &sync.Pool{}, nil, nil)
				done := make(chan error, 1)
				go func() {
					_, err := c.WriteUncompressedBinaryBuffers([]byte{1}, [][]byte{{2, 3}, {4}})
					done <- err
				}()
				select {
				case <-started:
				case <-time.After(3 * time.Second):
					t.Fatal("write never reached the connection")
				}
				switch action {
				case "deadline":
					if err := local.SetWriteDeadline(time.Now()); err != nil {
						t.Fatal(err)
					}
				case "local-cancel":
					c.Close()
				case "peer-disconnect":
					peer.Close()
				}
				select {
				case err := <-done:
					if err == nil {
						t.Fatal("interrupted write succeeded")
					}
					if action == "deadline" {
						var timeout net.Error
						if !errors.As(err, &timeout) || !timeout.Timeout() {
							t.Fatalf("expected a timeout, got %v", err)
						}
					}
					if c.writeBuf != nil {
						t.Fatal("interruption left the write buffer checked out")
					}
				case <-time.After(3 * time.Second):
					t.Fatal("the active write did not unblock")
				}
			})
		}
	}
}

func BenchmarkWriteUncompressedBinaryBuffers(b *testing.B) {
	parts := [][]byte{make([]byte, 8), make([]byte, 32<<10)}
	for _, server := range []bool{false, true} {
		for _, variant := range []struct {
			name  string
			write func(*Conn, []byte, [][]byte) (int, error)
		}{
			{"next-writer", writeBinaryWithNextWriter},
			{"synchronous", (*Conn).WriteUncompressedBinaryBuffers},
		} {
			b.Run(fmt.Sprintf("%s/server=%t", variant.name, server), func(b *testing.B) {
				c := newConn(fakeNetConn{Writer: io.Discard}, server, 256, 64<<10, &sync.Pool{}, nil, nil)
				b.ReportAllocs()
				b.SetBytes(int64(len(parts[0]) + len(parts[1])))
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if _, err := variant.write(c, nil, parts); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
