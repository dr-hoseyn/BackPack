//go:build go1.25

package smux

import (
	"testing"
	"testing/synctest"
)

func TestWritePayloadReleaseWakesAllWritersWithAvailableSlots(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const writers = 3
		sess := &Session{writePayloadReady: make(chan struct{}, 1)}
		sess.writePayloads.Store(maxWritePayloads)
		stop := make(chan struct{})
		defer close(stop)
		results := make(chan error, writers)
		for range writers {
			go func() { results <- reserveWritePayload[struct{}](sess, 0, 1, nil, stop) }()
		}
		synctest.Wait()
		if len(results) != 0 {
			t.Fatal("a writer reserved space before a payload was released")
		}

		// Model several releases before the first waiter can run. Only
		// the release that takes the budget below the limit signals it.
		sess.writePayloads.Add(-writers)
		sess.notifyWritePayloadReady()
		synctest.Wait()
		if got := len(results); got != writers {
			t.Fatalf("%d of %d writers reserved a free payload slot", got, writers)
		}
		for range writers {
			if err := <-results; err != nil {
				t.Fatal(err)
			}
		}
	})
}
