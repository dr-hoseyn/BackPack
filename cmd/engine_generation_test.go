package cmd

import (
	"testing"

	"github.com/backpack/backpack/config"
	"github.com/backpack/backpack/internal/tunnel/naive"
)

func TestHelperReportBelongsToOneGeneration(t *testing.T) {
	e := &engineControl{name: "fixture"}
	cfg := &config.Config{Server: config.ServerConfig{BindAddr: "127.0.0.1:62001", Naive: config.NaiveServerConfig{Binary: "/helper"}}}
	e.setGeneration(func() {}, cfg)
	old := e.helperContext(t.Context())
	naive.ReportReadiness(old, true)
	if s := e.Status(); s.HelperReady == nil || !*s.HelperReady {
		t.Fatal("current helper report lost")
	}
	e.setGeneration(func() {}, cfg)
	current := e.helperContext(t.Context())
	naive.ReportReadiness(old, true)
	if s := e.Status(); s.Generation != 2 || s.HelperReady == nil || *s.HelperReady {
		t.Fatalf("late report marked the new helper ready: %+v", s)
	}
	naive.ReportReadiness(current, true)
	naive.ReportReadiness(old, false)
	if s := e.Status(); s.HelperReady == nil || !*s.HelperReady {
		t.Fatal("old shutdown cleared the current helper's readiness")
	}
}

func TestRestartDuringRetirementHasNoTarget(t *testing.T) {
	e := &engineControl{name: "fixture"}
	cfg := &config.Config{Server: config.ServerConfig{BindAddr: "127.0.0.1:62001", Naive: config.NaiveServerConfig{Binary: "/helper"}}}
	e.setGeneration(func() { t.Fatal("retired generation received a restart") }, cfg)
	ctx := e.helperContext(t.Context())
	naive.ReportReadiness(ctx, true)
	e.retireGeneration()
	naive.ReportReadiness(ctx, true)
	if s := e.Status(); s.HelperReady == nil || *s.HelperReady {
		t.Fatal("retired helper is still ready")
	}
	if err := e.RestartTransport(); err != errNoGeneration {
		t.Fatalf("restart during drain: %v", err)
	}
	restarted := false
	e.setGeneration(func() { restarted = true }, cfg)
	if err := e.RestartTransport(); err != nil || !restarted {
		t.Fatalf("restart of replacement failed: %v", err)
	}
}
