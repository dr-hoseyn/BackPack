package manage

import (
	"context"
	"strings"
	"testing"

	"github.com/backpack/backpack/internal/tui"
)

func TestConnTestSetupMenuHonorsCancellationBeforeSubmitting(t *testing.T) {
	for _, scenario := range []struct {
		name                string
		cancelWhenPeerReady bool
		wantSubmissions     int
	}{
		{name: "ready", wantSubmissions: 1},
		{name: "cancelled as peer becomes ready", cancelWhenPeerReady: true},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			restore := tui.SetInput(strings.NewReader("1\n1\n443\nn\n"))
			defer restore()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			submissions := 0
			path := ctSetupMenuPath{
				host: "127.0.0.1",
				rows: []ConnTestResult{{Kind: "reverse", Transport: "kcp", Status: ctOK}},
				view: func() ConnTestSetupView {
					if submissions != 0 {
						return ConnTestSetupView{ID: "test-setup", State: "done"}
					}
					if scenario.cancelWhenPeerReady {
						cancel()
					}
					return ConnTestSetupView{Ready: true, State: "waiting"}
				},
				start: func(r ConnTestSetupRequest) error {
					submissions++
					if r.Ports != "443" || r.Transport != "kcp" {
						t.Errorf("unexpected setup request: %+v", r)
					}
					return nil
				},
			}
			ctSetupPathsMenu(ctx, []ctSetupMenuPath{path})
			if submissions != scenario.wantSubmissions {
				t.Fatalf("submitted %d setup requests, want %d", submissions, scenario.wantSubmissions)
			}
		})
	}
}
