package tunnelspec

import (
	"math"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/backpack/backpack/internal/app"
)

func TestWSSMuxSettingsPreviewRejectsAnOverflowingFallbackDwell(t *testing.T) {
	maxSeconds := int64(math.MaxInt64 / int64(time.Second))
	if maxSeconds >= int64(math.MaxInt) {
		t.Skip("int cannot represent a dwell that overflows time.Duration")
	}
	withTempConfigDir(t)
	spec := Spec{Name: "fallback-dwell", Role: "client", Transport: "wssmux", Token: "private-test-token",
		RemoteAddr: "127.0.0.1:443", FallbackTransports: []string{"tcp"}, FallbackDwell: int(maxSeconds)}
	if err := os.WriteFile(app.ConfigPath(spec.Name), []byte(spec.Render()), 0600); err != nil {
		t.Fatal(err)
	}
	spec.FallbackDwell++
	if err := spec.ValidateEdit(); err == nil || !strings.Contains(err.Error(), "fallback_dwell") {
		t.Fatalf("structured edit returned %v, want a fallback_dwell error", err)
	}
	if _, err := PreviewBody(spec.Name, spec.Render()); err == nil || !strings.Contains(err.Error(), "[client] fallback_dwell") {
		t.Fatalf("raw preview returned %v, want a client fallback_dwell error", err)
	}
}
