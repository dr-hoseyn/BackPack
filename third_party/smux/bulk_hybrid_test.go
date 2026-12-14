package smux

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"testing"
	"time"
)

type bulkTestWire struct {
	max     int
	cut     int
	lengths []int
	data    []byte
}

func (w *bulkTestWire) WriteFrameBatch(parts [][]byte) (int, error) {
	if len(parts) != 2 || len(parts[0]) != headerSize || parts[0][0] != 2 || parts[0][1] != cmdPSH ||
		binary.LittleEndian.Uint32(parts[0][4:]) != 3 || int(binary.LittleEndian.Uint16(parts[0][2:])) != len(parts[1]) || len(parts[1]) > w.max {
		return 0, ErrInvalidProtocol
	}
	w.lengths = append(w.lengths, len(parts[1]))
	n := len(parts[1]) + headerSize
	if w.cut >= 0 {
		if w.cut < n {
			n = w.cut
		}
		w.cut -= n
	}
	w.data = append(w.data, parts[1][:max(0, n-headerSize)]...)
	return n, nil
}

func TestHybridBulkProgressAndRelease(t *testing.T) {
	for _, size := range []int{8192, 16368, 32752, 65535} {
		wireBytes := 65536 + ((65536+size-1)/size)*headerSize
		for _, cut := range []int{-1, 0, 3, size + headerSize + 4, size + 2*headerSize + 13, wireBytes - 1, wireBytes} {
			s := stripedTestSession()
			s.config.MaxFrameSize = size
			data := make([]byte, 65536)
			for i := range data {
				data[i] = byte(i * 7)
			}
			result, err := queueWriteFrame[struct{}](s, Frame{ver: 2, cmd: cmdPSH, sid: 3, data: data}, nil, CLSDATA, writeCancellation{})
			if err != nil {
				t.Fatal(err)
			}
			r := <-s.shaper
			w := &bulkTestWire{max: size, cut: cut}
			var v frameVectors
			err = s.writeVectors(w, &v, []writeRequest{r})
			got := <-result
			// A limit beyond the final byte cannot produce a short write.
			short := cut >= 0 && cut < wireBytes
			if err != got.err || (!short && (err != nil || got.n != len(data))) || (short && !errors.Is(err, io.ErrShortWrite)) {
				t.Fatal(size, cut, err, got)
			}
			if len(w.lengths) > 8 || got.n != len(w.data) || !bytes.Equal(data[:got.n], w.data) || len(s.stripe(3).slots) != 0 || v.parts[1] != nil {
				t.Fatal(size, cut, w.lengths, got)
			}
		}
	}
}

func TestHybridBulkDeadlineStillOwnsBytes(t *testing.T) {
	a, b := net.Pipe()
	defer b.Close()
	wire := &heldPayloadWire{Conn: a, queued: make(chan struct{}), release: make(chan struct{})}
	cfg := DefaultConfig()
	cfg.Version = 2
	cfg.KeepAliveDisabled = true
	cfg.MaxFrameSize = 16368
	cfg.BatchWrites = true
	client, err := Client(wire, cfg)
	if err != nil {
		t.Fatal(err)
	}
	server, err := Server(b, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	defer server.Close()
	defer func() {
		select {
		case <-wire.release:
		default:
			close(wire.release)
		}
	}()
	sender, err := client.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	receiver, err := server.AcceptStream()
	if err != nil {
		t.Fatal(err)
	}
	want := bytes.Repeat([]byte{1, 2, 3, 4}, 16384)
	input := bytes.Clone(want)
	done := make(chan writeResult, 1)
	go func() { n, err := sender.Write(input); done <- writeResult{n: n, err: err} }()
	select {
	case <-wire.queued:
	case <-time.After(3 * time.Second):
		t.Fatal("no wire write")
	}
	sender.SetWriteDeadline(time.Now().Add(-time.Second))
	select {
	case res := <-done:
		if res.n != len(input) || res.err != ErrTimeout {
			t.Fatal(res)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("deadline missed")
	}
	clear(input)
	close(wire.release)
	receiver.SetReadDeadline(time.Now().Add(3 * time.Second))
	if _, err := io.ReadFull(receiver, input); err != nil || !bytes.Equal(want, input) {
		t.Fatal("bad queued bytes", err)
	}
}

type ownedTestWire struct {
	io.ReadWriteCloser
	bulkTestWire
	calls int
}

func (w *ownedTestWire) WriteOwnedFrame(header, storage []byte) (int, error) {
	if cap(storage) != len(storage) || len(storage) < FrameHeadroom {
		return 0, ErrInvalidProtocol
	}
	w.calls++
	n, err := w.WriteFrameBatch([][]byte{header, storage[FrameHeadroom:]})
	clear(storage)
	return n, err
}

func TestHybridMediumOwnership(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		for _, size := range []int{4095, 4096, 4097, 8191, 8192} {
			s := stripedTestSession()
			s.config.Version = 2
			s.config.OwnMediumWrites = enabled
			s.conn = &ownedTestWire{}
			input := bytes.Repeat([]byte{123}, size)
			_, err := queueWriteFrame[struct{}](s, Frame{2, cmdPSH, 3, input}, nil, CLSDATA, writeCancellation{})
			if err != nil {
				t.Fatal(err)
			}
			clear(input)
			r := <-s.shaper
			want := size >= 8192 || (enabled && size >= 4096)
			if r.owned() != want || len(r.frame.data) != size || r.frame.data[0] != 123 {
				t.Fatal(enabled, size, r.owned())
			}
			s.releaseWritePayload(r.payload, 3)
			if len(s.stripe(3).slots) != 0 {
				t.Fatal("payload slot leaked")
			}
		}
	}
}

func TestHybridOwnedFrameIsolation(t *testing.T) {
	for _, limit := range []int{8192, 16368, 65520} {
		for _, length := range []int{4096, 4097, 8191, 8192, 16384, 65504, 65520, 65536} {
			for _, short := range []bool{false, true} {
				s := stripedTestSession()
				s.config.MaxFrameSize = limit
				s.config.Version = 2
				s.config.OwnMediumWrites = true
				w := &ownedTestWire{bulkTestWire: bulkTestWire{max: limit, cut: -1}}
				if short {
					w.cut = min(length, limit) + headerSize - 1
				}
				s.conn = w
				input := make([]byte, length)
				for i := range input {
					input[i] = byte(i*7 + 1)
				}
				want := bytes.Clone(input)
				result, err := queueWriteFrame[struct{}](s, Frame{ver: 2, cmd: cmdPSH, sid: 3, data: input}, nil, CLSDATA, writeCancellation{})
				if err != nil {
					t.Fatal(err)
				}
				r := <-s.shaper
				var v frameVectors
				err = s.writeVectors(w, &v, []writeRequest{r})
				got := <-result
				expected := length
				if short {
					expected = min(length, limit) - 1
				}
				if got.err != err || short != errors.Is(err, io.ErrShortWrite) || (!short && err != nil) || got.n != expected || w.calls != (expected+limit-1)/limit {
					t.Fatal(limit, length, short, got, w.calls, err)
				}
				if !bytes.Equal(input, want) || !bytes.Equal(w.data, want[:expected]) || len(s.stripe(3).slots) != 0 || v.parts[1] != nil {
					t.Fatal("storage alias or unreleased request", limit, length, short)
				}
			}
		}
	}
}

type pairedTestWire struct {
	ownedTestWire
	pairs int
}

func (w *pairedTestWire) WriteOwnedPair(first, tail, storage []byte) (int, error) {
	w.pairs++
	size := int(binary.LittleEndian.Uint16(first[2:]))
	body := storage[FrameHeadroom:]
	if cap(storage) != len(storage) || size != w.max || len(body) < size+headerSize || !bytes.Equal(body[size:size+headerSize], tail) {
		return 0, ErrInvalidProtocol
	}
	n, e := w.WriteFrameBatch([][]byte{first, body[:size]})
	if e != nil || n != size+headerSize {
		return n, e
	}
	m, e := w.WriteFrameBatch([][]byte{tail, body[size+headerSize:]})
	clear(storage)
	return n + m, e
}

func TestHybridJoinedPayload(t *testing.T) {
	for _, limit := range []int{65279, 65280, 65520, 65535} {
		for _, cut := range []int{-1, 0, 1, 7, 8, limit + 7, limit + 8, limit + 9, limit + 15, limit + 16, 65536 + 15, 65536 + 16} {
			s := stripedTestSession()
			s.config.MaxFrameSize = limit
			w := new(pairedTestWire)
			w.max, w.cut = limit, cut
			s.conn = w
			want := bytes.Repeat([]byte{9, 3, 7, 5}, 16384)
			input := bytes.Clone(want)
			result, err := queueWriteFrame[struct{}](s, Frame{ver: 2, cmd: cmdPSH, sid: 3, data: input}, nil, CLSDATA, writeCancellation{})
			if err != nil {
				t.Fatal(err)
			}
			r := <-s.shaper
			var v frameVectors
			err = s.writeVectors(w, &v, []writeRequest{r})
			got := <-result
			short := cut >= 0 && cut < len(input)+2*headerSize
			if got.err != err || short != errors.Is(err, io.ErrShortWrite) || (!short && err != nil) || got.n != len(w.data) || (!short && got.n != len(input)) {
				t.Fatal(limit, cut, got, err)
			}
			if (w.pairs == 1) != (limit >= 65280) || !bytes.Equal(input, want) || !bytes.Equal(w.data, want[:got.n]) || len(s.stripe(3).slots) != 0 {
				t.Fatal(limit, cut, w.pairs, got)
			}
		}
	}
}
