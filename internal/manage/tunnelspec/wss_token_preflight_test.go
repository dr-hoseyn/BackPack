package tunnelspec

import (
	"strings"
	"testing"
)

func TestWSSPrivateTokenIsCheckedBeforeSettingsApply(t *testing.T) {
	for _, tt := range []struct {
		name      string
		role      string
		primary   string
		fallbacks []string
		token     string
		inactive  bool
		wantError bool
	}{
		{name: "client with empty token", role: "client", primary: "tcp", fallbacks: []string{"wss"}, wantError: true},
		{name: "server with public token", role: "server", primary: "tcp", fallbacks: []string{"ws", "wssmux"}, token: "backpack", wantError: true},
		{name: "primary WSS with space-only token", role: "server", primary: "wss", token: "  ", wantError: true},
		{name: "WSS fallback with private token", role: "client", primary: "tcp", fallbacks: []string{"wssmux"}, token: "test-private-token"},
		{name: "plain fallback with public token", role: "server", primary: "tcp", fallbacks: []string{"ws", "wsmux"}, token: "backpack"},
		{name: "unused WSS endpoint", role: "client", primary: "wss", token: "backpack", inactive: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			spec := Spec{Role: tt.role, Transport: tt.primary, FallbackTransports: tt.fallbacks, Token: tt.token, SimpleAuth: true}
			if !tt.inactive {
				if tt.role == "server" {
					spec.BindAddr = "0.0.0.0:443"
				} else {
					spec.RemoteAddr = "example.test:443"
				}
			}
			check := func(stage string, err error) {
				t.Helper()
				if tt.wantError {
					if err == nil || !strings.Contains(err.Error(), tt.role+" WSS requires a private token") {
						t.Errorf("%s returned %v, want the private token error", stage, err)
					}
				} else if err != nil {
					t.Errorf("%s refused a valid configuration: %v", stage, err)
				}
			}
			check("settings preview", spec.ValidateEdit())
			check("edit preparation", prepareEditResources("wss-token-test", []byte(spec.Render())))
		})
	}
}

func TestRawPreviewChecksTheWSSPrivateToken(t *testing.T) {
	spec := Spec{Role: "client", Transport: "tcp", RemoteAddr: "example.test:443",
		FallbackTransports: []string{"wssmux"}, Token: "backpack"}
	_, err := PreviewBody("wss-token-preview-fixture", spec.Render())
	if err == nil || !strings.Contains(err.Error(), "client WSS requires a private token") {
		t.Fatalf("raw preview returned %v, want the private token error", err)
	}
}
