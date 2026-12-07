package tunnelspec

import (
	"strings"
	"testing"
)

func TestWSMuxSessionSettingsAreCheckedBeforeSettingsApply(t *testing.T) {
	for _, role := range []string{"client", "server"} {
		t.Run(role, func(t *testing.T) {
			spec := Spec{Role: role, Transport: "wssmux", Token: "test-private-token",
				MuxVersion: 2, MuxCon: 8, MuxFrameSize: 32768, MuxRecvBuffer: 1 << 20, MuxStreamBuffer: 2 << 20}
			if role == "server" {
				spec.BindAddr = "0.0.0.0:443"
			} else {
				spec.RemoteAddr = "example.test:443"
			}
			const want = "max stream buffer must not be larger than max receive buffer"
			check := func(stage string, err error) {
				t.Helper()
				if err == nil || !strings.Contains(err.Error(), want) {
					t.Errorf("%s returned %v, want %q", stage, err, want)
				}
			}
			check("settings preview", spec.ValidateEdit())
			check("edit preparation", prepareEditResources("mux-config-test", []byte(spec.Render())))

			spec.MuxStreamBuffer = 1 << 19
			if err := spec.ValidateEdit(); err != nil {
				t.Errorf("valid buffers rejected: %v", err)
			}
		})
	}
}

func TestWSMuxRawPreviewRejectsInvalidSessionSettings(t *testing.T) {
	const invalid = "\nmux_version = 2\nmux_recievebuffer = 1048576\nmux_streambuffer = 2097152\n"
	const repaired = "\nmux_version = 2\nmux_recievebuffer = 1048576\nmux_streambuffer = 524288\n"
	const want = "max stream buffer must not be larger than max receive buffer"
	for _, tt := range []struct {
		name, header string
	}{
		{"client primary", "[client]\nremote_addr = 'loopback.test:443'\ntransport = 'wssmux'"},
		{"server fallback", "[server]\nbind_addr = '127.0.0.1:443'\ntransport = 'tcpmux'\nfallback_transports = ['wssmux']"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			before := []byte(tt.header + repaired)
			after := []byte(tt.header + invalid)
			if _, err := PreviewChange(before, after); err == nil || !strings.Contains(err.Error(), want) {
				t.Errorf("raw preview returned %v, want %q", err, want)
			}
			tx := editTransaction{
				read:   func() ([]byte, error) { return before, nil },
				active: func() bool { t.Fatal("invalid mux settings reached the service"); return false },
			}
			if err := tx.apply(after, "edit", ConfigRevision(before)); err == nil || !strings.Contains(err.Error(), want) {
				t.Errorf("reviewed apply returned %v, want %q", err, want)
			}
			if preview, err := PreviewChange(after, before); err != nil || len(preview.Changes) != 1 {
				t.Errorf("raw preview did not accept the repair: %+v, %v", preview, err)
			}
		})
	}
}
