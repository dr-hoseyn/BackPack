package manage

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/backpack/backpack/internal/app"
	"github.com/backpack/backpack/internal/manage/tunnelspec"
	"github.com/backpack/backpack/internal/tui"
)

func TestSafeReviewNeverConfirmsOnBlankOrEOF(t *testing.T) {
	preview, err := tunnelspec.PreviewChange([]byte("[l3]\nmtu=1400\ntoken='before-secret'\n"), []byte("[l3]\nmtu=1300\ntoken='after-secret'\n"))
	if err != nil {
		t.Fatal(err)
	}
	for _, input := range []string{"", "\n", "n\n"} {
		restore := tui.SetInput(strings.NewReader(input))
		confirmed := false
		out := captureForwardPortScreen(t, func() { confirmed = confirmConfigChanges(preview) })
		restore()
		if confirmed || strings.Contains(out, "before-secret") || strings.Contains(out, "after-secret") {
			t.Fatalf("unsafe confirmation or secret disclosure: %s", out)
		}
		if !strings.Contains(out, "1400") || !strings.Contains(out, "1300") {
			t.Error("preview omitted the old/new values")
		}
	}
}

func TestSafePortClearingIsExplicitAndKeepsRelay(t *testing.T) {
	relay := "19000=127.0.0.1:1080"
	s := TunnelSpec{Role: "server", BindAddr: "0.0.0.0:9000", Ports: []string{"443", relay}}
	if changed, err := (TunnelEdit{}).editPorts(&s); changed || err != nil || len(s.Ports) != 2 {
		t.Fatal("blank form changed the ports")
	}
	if changed, err := (TunnelEdit{ClearPorts: true}).editPorts(&s); !changed || err != nil || len(s.Ports) != 1 || s.Ports[0] != relay {
		t.Fatalf("explicit clear: %+v err=%v", s.Ports, err)
	}
}

func TestSafeReviewRefusesSSHWithoutTheFallbackLogin(t *testing.T) {
	withTempConfigDir(t)
	s := TunnelSpec{
		Name: "missing-ssh-login", Role: "client", Transport: "tcp",
		RemoteAddr: "example.test:443", FallbackTransports: []string{"ssh"},
	}
	if err := reviewSpec(s); err == nil || !strings.Contains(err.Error(), "SSH requires ssh_user") {
		t.Fatalf("expected a missing SSH login error before review, got %v", err)
	}
}

func TestSafeTLSPlanningDoesNotGenerateCertificates(t *testing.T) {
	previous := EnsureSelfSignedCert
	EnsureSelfSignedCert = func(string, string) (string, string, error) {
		t.Fatal("planning generated a certificate")
		return "", "", nil
	}
	defer func() { EnsureSelfSignedCert = previous }()
	s := TunnelSpec{Name: "safe-preview-test", Role: "server", Transport: "tcp"}
	if err := switchTransport(&s, "wss"); err != nil {
		t.Fatal(err)
	}
	cert, key := selfSignedCertPaths(s.Name)
	if s.TLSCert != cert || s.TLSKey != key {
		t.Fatal("preview did not plan the certificate paths")
	}
	domain := "preview.example.com"
	s.TLSCert, s.TLSKey = "", ""
	if _, err := (TunnelEdit{ACMEDomain: &domain}).editCertificate(&s); err != nil {
		t.Fatal(err)
	}
}

func TestWSSPrivateTokenIsCheckedBySettingsReview(t *testing.T) {
	f, err := os.CreateTemp(app.ConfigDir, "wss-review-*.toml")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Remove(f.Name()) })
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	spec := TunnelSpec{
		Name: strings.TrimSuffix(filepath.Base(f.Name()), ".toml"), Role: "client", Transport: "tcp",
		RemoteAddr: "example.test:443", Token: "backpack",
	}
	if err := os.WriteFile(f.Name(), []byte(spec.Render()), app.TunnelConfigMode); err != nil {
		t.Fatal(err)
	}
	const want = "client WSS requires a private token"
	if _, err := SettingsPreview(spec.Name, TunnelEdit{Transport: "wss"}, nil); err == nil || !strings.Contains(err.Error(), want) {
		t.Errorf("panel settings preview returned %v, want the private token error", err)
	}

	restore := tui.SetInput(strings.NewReader(""))
	defer restore()
	captureForwardPortScreen(t, func() {
		if err := SetFallbackTransports(spec.Name, []string{"wssmux"}, 0, reviewSpec); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("terminal fallback review returned %v, want the private token error", err)
		}
	})
}
