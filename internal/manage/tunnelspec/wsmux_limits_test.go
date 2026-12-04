package tunnelspec

import (
	"strings"
	"testing"
)

func TestWSMuxPoolLimitIsCheckedBeforeApplyingEdits(t *testing.T) {
	for _, tc := range []struct {
		name        string
		role        string
		transport   string
		fallback    string
		pool, limit int
		wantErr     string
	}{
		{name: "plain mux exceeds ceiling", role: "client", transport: "wsmux", pool: 9, limit: 8, wantErr: "must be at least connection_pool"},
		{name: "secure mux exceeds ceiling", role: "client", transport: "wssmux", pool: 9, limit: 8, wantErr: "must be at least connection_pool"},
		{name: "default pool exceeds ceiling", role: "client", transport: "wssmux", limit: 8, wantErr: "must be at least connection_pool"},
		{name: "negative ceiling", role: "client", transport: "wssmux", pool: 8, limit: -1, wantErr: "must be between 0 and 65536"},
		{name: "ceiling exceeds supported range", role: "client", transport: "wssmux", pool: 8, limit: 65537, wantErr: "must be between 0 and 65536"},
		{name: "pool reaches ceiling", role: "client", transport: "wssmux", pool: 8, limit: 8},
		{name: "default pool fits", role: "client", transport: "wssmux", limit: 64},
		{name: "automatic ceiling", role: "client", transport: "wssmux", pool: 64},
		{name: "client limit is not rendered on servers", role: "server", transport: "wssmux", pool: 64, limit: 8},
		{name: "client limit is not rendered on other transports", role: "client", transport: "tcp", pool: 64, limit: 8},
		{name: "negative fallback ceiling", role: "client", transport: "tcp", fallback: "wssmux", pool: 8, limit: -1, wantErr: "must be between 0 and 65536"},
		{name: "fallback pool exceeds ceiling", role: "client", transport: "tcp", fallback: "wsmux", pool: 9, limit: 8, wantErr: "must be at least connection_pool"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := Spec{Role: tc.role, Transport: tc.transport, ConnectionPool: tc.pool, WSMuxMaxSessions: tc.limit}
			if tc.fallback != "" {
				s.FallbackTransports = []string{tc.fallback}
			}
			check := func(stage string, err error) {
				t.Helper()
				if tc.wantErr == "" {
					if err != nil {
						t.Errorf("%s refused a valid edit: %v", stage, err)
					}
				} else if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Errorf("%s returned %v, want an error containing %q", stage, err, tc.wantErr)
				}
			}
			check("preview validation", s.ValidateEdit())
			check("preparation of a rendered edit", prepareEditResources("wsmux-limit-test", []byte(s.Render())))
		})
	}
}
