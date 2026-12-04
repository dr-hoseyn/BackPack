package handlers

import (
	"bytes"
	"sync"
	"testing"
	"time"
)

type relayEOFSource struct{ *sizedReadConn }

func (*relayEOFSource) CloseWrite() error        { return nil }
func (*relayEOFSource) PreservesDirectionalEOF() {}

type relayStalledFIN struct {
	completedWriteConn
	budget  *MuxRelayBufferBudget
	peak    int64
	started chan struct{}
	proceed <-chan struct{}
}

func (c *relayStalledFIN) Write(p []byte) (int, error) {
	c.peak = max(c.peak, c.budget.grown.Load())
	return c.completedWriteConn.Write(p)
}

func (c *relayStalledFIN) CloseWrite() error {
	close(c.started)
	<-c.proceed
	return nil
}

func (*relayStalledFIN) PreservesDirectionalEOF() {}

func TestWSMuxRelayReleasesBufferBeforeSendingFIN(t *testing.T) {
	var budget MuxRelayBufferBudget
	payload := bytes.Repeat([]byte{0x5a}, 4*relayBufferSize)
	from := &relayEOFSource{&sizedReadConn{data: payload}}
	proceed := make(chan struct{})
	finish := sync.OnceFunc(func() { close(proceed) })
	defer finish()
	to := &relayStalledFIN{budget: &budget, started: make(chan struct{}), proceed: proceed}
	done := make(chan struct{})
	go func() {
		defer close(done)
		transferDataFramed(from, to, quietLogger(), nil, 0, false, 32752, &budget, nil)
	}()
	select {
	case <-to.started:
	case <-time.After(time.Second):
		t.Fatal("relay did not propagate directional EOF")
	}
	if to.peak == 0 || !bytes.Equal(to.received, payload) {
		t.Fatal("fixture did not complete a transfer with an enlarged copy buffer")
	}
	if retained := budget.grown.Load(); retained != 0 {
		t.Fatalf("completed direction retained %d bytes of buffer credit while FIN was blocked", retained)
	}
	finish()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("relay did not stop when FIN completed")
	}
}
