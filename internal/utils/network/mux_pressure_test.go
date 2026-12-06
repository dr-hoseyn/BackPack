package network

import (
	"crypto/tls"
	"net"
	"testing"
	"testing/synctest"
	"time"
)

func TestWSMuxRTTEstimateRejectsSmallJitterAndRecovers(t *testing.T) {
	var estimate muxRTTEstimate
	estimate.observe(40 * time.Millisecond)
	for range 32 {
		estimate.observe(43 * time.Millisecond)
		estimate.observe(37 * time.Millisecond)
	}
	if got := estimate.rtt(time.Now()); got != 40*time.Millisecond {
		t.Fatalf("minor jitter changed RTT ranking: %s", got)
	}
	estimate.observe(48 * time.Millisecond)
	if got := estimate.rtt(time.Now()); got != 40*time.Millisecond {
		t.Fatalf("one modest sample changed RTT ranking: %s", got)
	}
	estimate.observe(450 * time.Millisecond)
	estimate.observe(40 * time.Millisecond)
	if got := estimate.rtt(time.Now()); got != 40*time.Millisecond {
		t.Fatalf("short spike changed the published RTT: %s", got)
	}
	// Reinitialize the estimate to exercise the two directions separately.
	estimate.observe(0)
	estimate.observe(40 * time.Millisecond)
	for range 16 {
		estimate.observe(80 * time.Millisecond)
	}
	if got := estimate.rtt(time.Now()); got < 76*time.Millisecond {
		t.Fatalf("persistent RTT increase did not propagate: %s", got)
	}
	for range 16 {
		estimate.observe(40 * time.Millisecond)
	}
	if got := estimate.rtt(time.Now()); got > 44*time.Millisecond {
		t.Fatalf("RTT estimate did not recover: %s", got)
	}
	estimate.observe(0)
	if got := estimate.rtt(time.Now()); got != 0 {
		t.Fatalf("unavailable TCP_INFO retained old RTT: %s", got)
	}
}

func TestWSMuxPressureWithUnavailableTCPInfo(t *testing.T) {
	local, peer := net.Pipe()
	defer local.Close()
	defer peer.Close()
	pressure, rtt := WSMuxPressureWithRTT(local)
	if got := pressure(); got != 0 || rtt != nil {
		t.Fatalf("socket without TCP_INFO reported pressure %d or exposed an RTT reader", got)
	}
}

func TestWSMuxRTTEstimateExpiresAndRestartsWithoutStaleHistory(t *testing.T) {
	var estimate muxRTTEstimate
	now := time.Now()
	estimate.observeAt(40*time.Millisecond, now)
	if got := estimate.rtt(now.Add(wsMuxRTTMaxAge - time.Nanosecond)); got != 40*time.Millisecond {
		t.Fatalf("fresh estimate: %s", got)
	}
	now = now.Add(wsMuxRTTMaxAge)
	if got := estimate.rtt(now); got >= 0 {
		t.Fatalf("expired estimate was usable: %s", got)
	}
	estimate.observeAt(180*time.Millisecond, now)
	if got := estimate.rtt(now); got != 180*time.Millisecond {
		t.Fatalf("fresh sample inherited expired EWMA: %s", got)
	}
	for _, invalid := range []time.Duration{0, -time.Millisecond} {
		estimate.observeAt(invalid, now)
		if got := estimate.rtt(now); got != 0 {
			t.Fatalf("invalid sample %s retained RTT %s", invalid, got)
		}
		estimate.observeAt(20*time.Millisecond, now)
		if got := estimate.rtt(now); got != 20*time.Millisecond {
			t.Fatalf("fresh sample inherited invalid history: %s", got)
		}
	}
}

func TestWSMuxPressureFindsTheSocketUnderTLSAndDeadlineWrappers(t *testing.T) {
	local, peer := net.Pipe()
	defer local.Close()
	defer peer.Close()
	secure := tls.Client(local, &tls.Config{ServerName: "example.test"})
	wrapped := &streamDeadlineConn{Conn: secure}
	if got := tcpMuxPressureConn(wrapped); got != local {
		t.Fatal("TLS/deadline wrappers hid the carrier's socket from congestion sampling")
	}
	if wrapped.Conn != secure || secure.NetConn() != local {
		t.Fatal("sampling changed the encrypted I/O path")
	}
	cycle := &streamDeadlineConn{}
	cycle.Conn = cycle
	if tcpMuxPressureConn(cycle) != nil {
		t.Fatal("a cyclic wrapper chain did not stop at the observation bound")
	}
}

func TestTCPMuxPressureConfirmsBacklogAndCachesKernelSamples(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reads, next, queued := 0, 64, true
		pressure := tcpMuxPressureSampler(func() (int, bool) {
			reads++
			return next, queued
		})
		// An app-limited heartbeat followed by a single burst must not
		// push the next user onto a cold spare (whose cost starts at 16).
		if got := pressure(); got >= 16 {
			t.Fatalf("unconfirmed backlog displaced warm capacity: %d", got)
		}
		for range 100 {
			pressure()
		}
		if reads != 1 {
			t.Fatalf("one burst sampled the kernel %d times", reads)
		}
		time.Sleep(200 * time.Millisecond)
		if got := pressure(); got != 64 {
			t.Fatalf("persistent congestion remained hidden: %d", got)
		}
		next, queued = 0, false
		time.Sleep(200 * time.Millisecond)
		if got := pressure(); got != 0 {
			t.Fatalf("drained queue retained stale pressure: %d", got)
		}
		next, queued = 64, true
		time.Sleep(200 * time.Millisecond)
		if got := pressure(); got >= 16 {
			t.Fatalf("a later short burst reused old congestion: %d", got)
		}
	})
}

func TestWSMuxPressureDoesNotReuseAHealthySampleAcrossANewUserBurst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reads, delay := 0, 0
		pressure := muxPressureSampler(func() (int, bool) {
			reads++
			return delay, delay > 0
		}, 50*time.Millisecond)
		if pressure() != 0 {
			t.Fatal("idle socket reported congestion")
		}
		delay = 64
		time.Sleep(49 * time.Millisecond)
		pressure()
		if reads != 1 {
			t.Fatal("one burst repeatedly sampled the socket")
		}
		time.Sleep(time.Millisecond)
		if pressure() == 0 || reads != 2 {
			t.Fatal("new users inherited a stale healthy socket sample")
		}
		delay = 0
		time.Sleep(50 * time.Millisecond)
		if pressure() != 0 {
			t.Fatal("a recovered socket remained penalized")
		}
	})
}

func TestWSMuxPressureRefreshesEachExpiredSampleOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var reads int
		pressure := muxPressureSampler(func() (int, bool) {
			reads++
			return reads * 4, false
		}, wsMuxSampleInterval)
		const callers = 16
		for sample := 1; sample <= 2; sample++ {
			results := make(chan int, callers)
			for range callers {
				go func() { results <- pressure() }()
			}
			for range callers {
				if got := <-results; got != sample*4 {
					t.Errorf("pressure = %d, want %d", got, sample*4)
				}
			}
			if reads != sample {
				t.Fatalf("read the socket %d times after %d refreshes", reads, sample)
			}
			time.Sleep(wsMuxSampleInterval)
		}
	})
}
