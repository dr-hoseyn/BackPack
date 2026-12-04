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
