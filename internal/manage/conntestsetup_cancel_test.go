package manage

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestConnTestSetupCancellationPreventsLocalServiceStart(t *testing.T) {
	for _, scenario := range []struct {
		name        string
		wantPrepare bool
	}{
		{name: "before deployment"},
		{name: "after preparation with an acknowledgement", wantPrepare: true},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			link, rows := ctSetupFixture()
			setup := newCTSetup(link, "198.51.100.2", rows)
			setup.answer("setup-poll", "")
			request := ConnTestSetupRequest{ID: "cancel", Kind: "reverse", Transport: "kcp", Ports: "443"}
			if err := setup.Start(request); err != nil {
				t.Fatal(err)
			}
			setup.answer("setup-ack", ctSetupEncode(ctSetupAck{ID: request.ID, Stage: "prepared"}))

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var prepared, removed string
			setup.ops = ctSetupOps{
				prepare: func(f PeerForm) (PeerForm, error) {
					prepared = f.Name
					return f, nil
				},
				validate: func(PeerForm) error {
					cancel()
					return nil
				},
				apply: func(PeerForm) (string, bool, error) {
					t.Error("Iran started a service after cancellation")
					return "new-service", true, nil
				},
				remove: func(f PeerForm) error {
					removed = f.Name
					return nil
				},
			}
			if !scenario.wantPrepare {
				cancel()
			}
			setup.Run(ctx)

			if (prepared != "") != scenario.wantPrepare || removed != prepared {
				t.Fatalf("prepared %q and removed %q, want preparation %t and matching cleanup", prepared, removed, scenario.wantPrepare)
			}
			if view := setup.View(); view.State != "failed" || view.Iran != "" || view.Kharej != "" {
				t.Fatalf("cancelled deployment published a setup: %+v", view)
			}
		})
	}
}

func TestConnTestSetupAcknowledgementDoesNotOverrideCancellation(t *testing.T) {
	setup := &ConnTestSetup{ack: ctSetupAck{Stage: "prepared"}}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	if err := setup.waitAck(ctx, "prepared"); !errors.Is(err, context.Canceled) {
		t.Fatalf("waiting for an acknowledgement after cancellation returned %v", err)
	}
}

func TestConnTestSetupPeerCancellationPreventsServiceStart(t *testing.T) {
	for _, stage := range []string{"preparing", "applying"} {
		t.Run(stage, func(t *testing.T) {
			link, rows := ctSetupFixture()
			setup := newCTSetup(link, "198.51.100.2", rows)
			setup.answer("setup-poll", "")
			request := ConnTestSetupRequest{ID: "cancel", Kind: "reverse", Transport: "kcp", Ports: "443"}
			if err := setup.Start(request); err != nil {
				t.Fatal(err)
			}
			setup.kharej = PeerForm{Name: "new-kharej"}

			port := ctPickPort(map[int]bool{}, true)
			c, err := startCTCoordinator(port, "secret")
			if err != nil {
				t.Fatal(err)
			}
			defer c.close()
			c.mu.Lock()
			c.setup = setup
			c.mu.Unlock()

			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			var prepared, removed string
			ops := ctSetupOps{
				prepare: func(f PeerForm) (PeerForm, error) {
					prepared = f.Name
					return f, nil
				},
				validate: func(PeerForm) error { return nil },
				apply: func(PeerForm) (string, bool, error) {
					t.Error("Kharej started a service after cancellation")
					return "new-service", true, nil
				},
				remove: func(f PeerForm) error {
					removed = f.Name
					return nil
				},
			}
			addr := connTestAddr{Host: "127.0.0.1", Coord: port, Tok: "secret"}
			err = ctRunSetupPeer(ctx, addr, ops, func(view ConnTestSetupView) {
				if view.State == stage {
					cancel()
				} else if view.State == "preparing" {
					setup.setState("applying", "")
				}
			})
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("cancelled peer returned %v", err)
			}
			if wantPrepare := stage == "applying"; (prepared != "") != wantPrepare || removed != prepared {
				t.Fatalf("prepared %q and removed %q, want preparation %t and matching cleanup", prepared, removed, wantPrepare)
			}
		})
	}
}
