package transport

import (
	"net"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestForwardedUDPBackendExpiresAtTheLastActivityDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		backend, peer := net.Pipe()
		defer backend.Close()
		defer peer.Close()
		started := time.Now()
		var activity atomic.Int64
		done := make(chan time.Duration, 1)
		go func() {
			// A quiet backend never writes a reply to the tunnel.
			backendToTunnel(nil, backend, silentLogger(), started, &activity)
			done <- time.Since(started)
		}()
		synctest.Wait()

		// The tunnel delivers one more packet after the read was armed.
		// The flow expires one full idle window after that packet.
		const lastPacket = 50 * time.Second
		time.Sleep(lastPacket)
		touchUDPActivity(started, &activity)
		time.Sleep(udpBackendIdle - time.Second)
		select {
		case <-done:
			t.Fatal("quiet UDP backend expired despite recent tunnel traffic")
		default:
		}

		time.Sleep(2 * time.Second)
		synctest.Wait()
		select {
		case elapsed := <-done:
			if want := lastPacket + udpBackendIdle; elapsed != want {
				t.Fatalf("idle UDP backend stopped after %v, want %v", elapsed, want)
			}
		default:
			t.Fatal("quiet UDP backend stayed open past its shared idle deadline")
		}
	})
}
