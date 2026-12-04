package transport

import (
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/backpack/backpack/config"
	"github.com/backpack/backpack/internal/metrics"
	"github.com/backpack/backpack/internal/utils/network"
)

func TestWSSMuxReportsDisconnectedWhileAnOldGenerationStops(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := NewWSMuxClient(t.Context(), &WsMuxConfig{Mode: config.WSSMUX,
			Endpoints: network.NewEndpoints("missing-port"), EdgeIP: "127.0.0.1",
			DialTimeOut: time.Second, RetryInterval: time.Second}, silentLogger())
		defer func() { client.state.Stop(); client.state.Wait() }()
		defer metrics.ClearPeer()
		release := make(chan struct{})
		resume := sync.OnceFunc(func() { close(release) })
		defer resume()
		workerDone := make(chan struct{})
		client.state.Go(func() {
			<-release
			// A handshake finishing concurrently can make one final
			// publication before its generation worker exits.
			client.status.set("Connected (wssmux)")
			metrics.ReportPeer("127.0.0.1:443")
			close(workerDone)
		})
		client.status.set("Connected (wssmux)")
		metrics.ReportPeer("127.0.0.1:443")

		old := client.state.Ctx()
		restarted := make(chan struct{})
		go func() { defer close(restarted); client.Restart() }()
		<-old.Done()
		synctest.Wait()
		assertDisconnected := func(phase string) {
			t.Helper()
			if client.Running() || metrics.SnapshotPeer() != "" || *metrics.SnapshotConnected() {
				t.Fatalf("the old control peer was still reported %s", phase)
			}
		}
		assertDisconnected("while old workers were still stopping")

		resume()
		<-workerDone
		synctest.Wait()
		select {
		case <-restarted:
			t.Fatal("restart did not go through the reconnect pause")
		default:
		}
		assertDisconnected("during the reconnect pause")
		<-restarted
	})
}
