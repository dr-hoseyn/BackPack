package network

import (
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestWSSMuxRecoveryTransitions(t *testing.T) {
	const base = 512 << 10
	for _, tc := range []struct {
		name string
		mark func(*unix.TCPInfo)
	}{
		{"lost", func(i *unix.TCPInfo) { i.Lost = 2 }},
		{"retrans", func(i *unix.TCPInfo) { i.Retrans = 1 }},
		{"rtoFast", func(i *unix.TCPInfo) { i.Retransmits = 1; i.Delivery_rate = 100 << 20 }},
		{"recoveryOnly", func(i *unix.TCPInfo) { i.Ca_state = 3 }},
		{"lossOnly", func(i *unix.TCPInfo) { i.Ca_state = 4 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var tuner wssMuxBacklogTuner
			at := time.Unix(1, 0)
			current := base
			check := func(step string, i unix.TCPInfo, want int) {
				t.Helper()
				at = at.Add(wssMuxBacklogSampleInterval)
				current = tuner.threshold(&i, at, base, current)
				tuner.limited = current == wssMuxUnsentLimit
				if current != want {
					t.Errorf("%s got %d want %d", step, current, want)
				}
			}
			clean := unix.TCPInfo{Snd_wnd: 1 << 20, Notsent_bytes: 256 << 10, Delivery_rate: 1 << 20, Unacked: 10, Total_retrans: 22}
			loss := clean
			tc.mark(&loss)
			check("wide recovery", loss, base)
			check("clean slow", clean, wssMuxSlowLinkLimit)
			check("existing limit", loss, wssMuxSlowLinkLimit)
			loss.Notsent_bytes = 0
			check("drained", loss, base)
			// A single short window, recovery and another short window are
			// not consecutive evidence of a constrained receiver.
			clean.Snd_wnd = 64 << 10
			for k := 1; k <= 4; k++ {
				clean.Busy_time += 100000
				clean.Rwnd_limited += 90000
				clean.Bytes_acked += 1000
				i := clean
				if k == 2 {
					tc.mark(&i)
				}
				want := base
				if k == 4 {
					want = wssMuxUnsentLimit
				}
				check("pressure", i, want)
			}
			clean.Snd_wnd = 1 << 20
			clean.Delivery_rate = 100 << 20
			check("fast again", clean, base)
		})
	}
}

func TestWSSMuxRecoveryDelayAndWindowBoundary(t *testing.T) {
	i := unix.TCPInfo{Unacked: 1, Retransmits: 1, Delivery_rate: 100 << 20, Notsent_bytes: 128 << 10, Snd_wnd: 1 << 20}
	if tcpMuxQueueDelay(&i) != time.Second {
		t.Fatal("missing stall signal for admission")
	}
	i.Unacked = 0
	if tcpMuxQueueDelay(&i) >= wssMuxBacklogSampleInterval {
		t.Fatal("retry without inflight data counted as a stall")
	}
	i.Retransmits = 0
	// Open, Disorder and CWR alone are not loss recovery.
	for _, state := range []uint8{0, 1, 2} {
		var tuner wssMuxBacklogTuner
		i.Ca_state = state
		i.Delivery_rate = 1 << 20
		if got := tuner.threshold(&i, time.Unix(1, 0), 0, 0); got != wssMuxSlowLinkLimit {
			t.Errorf("state %d got %d", state, got)
		}
	}
}
