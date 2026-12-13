//go:build go1.25

package smux

import (
	"io"
	"sync"
	"testing"
	"testing/synctest"
)

type pacedShaperCarrier struct {
	closed  chan struct{}
	frames  chan byte
	written chan struct{}
	once    sync.Once
}

func (c *pacedShaperCarrier) Read([]byte) (int, error) {
	<-c.closed
	return 0, io.EOF
}

func (c *pacedShaperCarrier) Write(p []byte) (int, error) {
	select {
	case c.frames <- p[1]:
	case <-c.closed:
		return 0, io.ErrClosedPipe
	}
	select {
	case <-c.written:
		return len(p), nil
	case <-c.closed:
		return 0, io.ErrClosedPipe
	}
}

func (c *pacedShaperCarrier) Close() error {
	c.once.Do(func() { close(c.closed) })
	return nil
}

func TestFullShaperAdmitsControlBeforeDrainingData(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		wire := &pacedShaperCarrier{
			closed:  make(chan struct{}),
			frames:  make(chan byte, 1),
			written: make(chan struct{}),
		}
		cfg := DefaultConfig()
		cfg.Version = 2
		cfg.KeepAliveDisabled = true
		sess, err := Server(wire, cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer sess.Close()

		submit := func(frame Frame, class CLASSID) {
			sess.shaper <- writeRequest{class: class, frame: frame, seq: sess.requestID.Add(1), result: make(chan writeResult, 1)}
		}
		submit(newFrame(2, cmdNOP, 0), CLSCTRL)
		if cmd := <-wire.frames; cmd != cmdNOP {
			t.Fatalf("first frame was %d, want NOP", cmd)
		}

		data := newFrame(2, cmdPSH, 1)
		data.data = []byte{0x49}
		for range maxShaperSize {
			submit(data, CLSDATA)
		}
		synctest.Wait()
		if got := sess.sq.Len(); got != maxShaperSize {
			t.Fatalf("shaper has %d data frames, want %d", got, maxShaperSize)
		}
		update := newFrame(2, cmdUPD, 1)
		update.data = make([]byte, szCmdUPD)
		for cycle := range 12 {
			submit(update, CLSCTRL)
			wire.written <- struct{}{}
			if cmd := <-wire.frames; cmd != cmdPSH {
				t.Fatalf("cycle %d: first queued frame was %d, want PSH", cycle, cmd)
			}
			synctest.Wait()
			if got := sess.sq.Len(); got != maxShaperSize {
				t.Fatalf("cycle %d: queue depth %d after control admission, want %d", cycle, got, maxShaperSize)
			}

			// Replace the data frame that left the queue. Every cycle
			// refills the shaper without letting it run empty.
			submit(data, CLSDATA)
			wire.written <- struct{}{}
			if cmd := <-wire.frames; cmd != cmdUPD {
				t.Fatalf("cycle %d: next frame was %d, want the queued window update", cycle, cmd)
			}
			synctest.Wait()
			if got := sess.sq.Len(); got != maxShaperSize {
				t.Fatalf("cycle %d: queue depth %d after data admission, want %d", cycle, got, maxShaperSize)
			}
		}
	})
}

func TestShaperWakesForEveryNewBurstAfterDraining(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		wire := &pacedShaperCarrier{
			closed:  make(chan struct{}),
			frames:  make(chan byte, 1),
			written: make(chan struct{}),
		}
		cfg := DefaultConfig()
		cfg.KeepAliveDisabled = true
		sess, err := Client(wire, cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer sess.Close()

		for burst := range 16 {
			result := make(chan writeResult, 1)
			sess.shaper <- writeRequest{frame: newFrame(1, cmdNOP, 0), result: result}
			if got := <-wire.frames; got != cmdNOP {
				t.Fatalf("burst %d command=%d, want NOP", burst, got)
			}
			wire.written <- struct{}{}
			if got := <-result; got.err != nil {
				t.Fatalf("burst %d: %v", burst, got.err)
			}
			synctest.Wait()
			if got := sess.sq.Len(); got != 0 {
				t.Fatalf("burst %d: queue retained %d frames", burst, got)
			}
		}
	})
}
