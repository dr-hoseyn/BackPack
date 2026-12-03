package transport

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/backpack/backpack/config"
	"github.com/backpack/backpack/internal/utils/network"
)

type pausedWSMuxRestartCheck struct {
	context.Context
	paused  atomic.Bool
	checked chan struct{}
	proceed <-chan struct{}
}

func (c *pausedWSMuxRestartCheck) Err() error {
	err := c.Context.Err()
	if err == nil && c.paused.CompareAndSwap(false, true) {
		close(c.checked)
		<-c.proceed
	}
	return err
}

func TestWSSMuxOldControlCannotRestartAReplacementGeneration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := NewWSMuxClient(t.Context(), &WsMuxConfig{Mode: config.WSSMUX,
			Endpoints: network.NewEndpoints("missing-port"), EdgeIP: "127.0.0.1",
			DialTimeOut: time.Second, RetryInterval: time.Second}, silentLogger())
		client.state.Stop()
		defer func() { client.state.Stop(); client.state.Wait() }()

		first, cancel := context.WithCancel(t.Context())
		defer cancel()
		proceed := make(chan struct{})
		release := sync.OnceFunc(func() { close(proceed) })
		defer release()
		old := &pausedWSMuxRestartCheck{Context: first, checked: make(chan struct{}), proceed: proceed}
		client.publish(old, cancel)
		callback := client.control().restart
		done := make(chan struct{})
		go func() { defer close(done); callback() }()
		<-old.checked

		// The callback already saw the old generation as live, but has
		// not yet acquired the restart lock. Let another recovery finish.
		client.lifecycle.restart(nil, nil, func() {})
		replacement := client.state.Ctx()
		if replacement == old || replacement.Err() != nil {
			t.Fatal("the first restart did not install a live replacement")
		}
		release()
		<-done
		if client.state.Ctx() != replacement || replacement.Err() != nil {
			t.Fatal("the old control callback tore down the replacement generation")
		}
		client.control().restart()
		if client.state.Ctx() == replacement || replacement.Err() == nil {
			t.Fatal("a failure from the current control loop did not restart its generation")
		}
	})
}
