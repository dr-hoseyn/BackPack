package tunnelspec

import (
	"os"
	"strings"
	"testing"

	"github.com/backpack/backpack/internal/app"
)

func TestWSSMuxFallbackSettingsAreValidatedBeforeRestart(t *testing.T) {
	withTempConfigDir(t)
	for _, tt := range []struct {
		name, role, want string
		change           func(*Spec)
	}{
		{"client duplicate carrier", "client", "[client] fallback_transports: \"tcpmux\" is listed twice", func(s *Spec) {
			s.FallbackTransports = []string{"tcpmux", "tcpmux"}
		}},
		{"server unsupported carrier", "server", "[server] fallback_transports: \"unknown\" is not a reverse tunnel transport", func(s *Spec) {
			s.FallbackTransports = []string{"unknown"}
		}},
		{"client malformed backup", "client", "[client] fallback_addrs:", func(s *Spec) {
			s.FallbackAddrs = []string{"backup.example:invalid"}
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			spec := Spec{Name: "fallback-preflight", Role: tt.role, Transport: "wssmux", Token: "test-private-token",
				FallbackTransports: []string{"tcpmux"}}
			if spec.Role == "client" {
				spec.RemoteAddr = "primary.example:443"
				spec.FallbackAddrs = []string{"[2001:db8::1]:443"}
			} else {
				spec.BindAddr = "127.0.0.1:443"
			}
			good := spec.Render()
			tt.change(&spec)
			bad := spec.Render()
			path := app.ConfigPath(spec.Name)
			if err := os.WriteFile(path, []byte(good), 0600); err != nil {
				t.Fatal(err)
			}
			check := func(stage string, err error) {
				t.Helper()
				if err == nil || !strings.Contains(err.Error(), tt.want) {
					t.Errorf("%s returned %v, want %q", stage, err, tt.want)
				}
			}
			check("structured edit", spec.ValidateEdit())
			_, err := PreviewBody(spec.Name, bad)
			check("raw preview", err)
			check("edit preparation", prepareEditResources(spec.Name, []byte(bad)))

			if err := os.WriteFile(path, []byte(bad), 0600); err != nil {
				t.Fatal(err)
			}
			if preview, err := PreviewBody(spec.Name, good); err != nil || len(preview.Changes) == 0 {
				t.Fatalf("preview rejected the corrected fallback settings: %+v, %v", preview, err)
			}
		})
	}
}
