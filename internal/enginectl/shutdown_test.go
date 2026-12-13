package enginectl

import "testing"

// Unlinking the socket is insufficient. A persistent client has a reference to
// the old engine even after a replacement is listening on the same path.
func TestStoppedEngineRetiresPersistentClient(t *testing.T) {
	eng := &fakeEngine{}
	var old *Client
	if !t.Run("serve", func(t *testing.T) {
		name := serveTest(t, eng)
		c, err := Dial(name)
		if err != nil {
			t.Fatal(err)
		}
		old = c
		if err := c.Call(OpPing, nil); err != nil {
			c.Close()
			t.Fatal(err)
		}
		// serveTest cancels Serve and waits for it in subtest cleanup.
	}) {
		return
	}
	defer old.Close()
	if err := old.Call(OpRestartTransport, nil); err == nil || eng.restarts.Load() != 0 {
		t.Fatalf("retired engine accepted restart: err=%v restarts=%d", err, eng.restarts.Load())
	}
}
