package tunnelspec

import (
	"strings"
	"testing"

	"github.com/backpack/backpack/config"
)

func TestSSHCarrierPrerequisitesAreCheckedBeforeSettingsApply(t *testing.T) {
	client := Spec{Role: "client", Transport: "tcp", RemoteAddr: "example.test:443", FallbackTransports: []string{"ssh"}}
	server := Spec{Role: "server", Transport: "tcp", BindAddr: "0.0.0.0:443", FallbackTransports: []string{"ssh"}}
	validClient := client
	validClient.CarrierOptions = config.CarrierOptions{
		SSHUser: "test-user", SSHKeyFile: "/tmp/example-key", SSHHostKey: "SHA256:test-only",
	}
	missingPin := validClient
	missingPin.CarrierOptions.SSHHostKey = ""
	loopback := server
	loopback.BindAddr = "[::1]:443"
	withoutSSH := server
	withoutSSH.FallbackTransports = []string{"wssmux"}
	withoutSSH.Token = "test-private-token"

	for _, tt := range []struct {
		name string
		spec Spec
		want string
	}{
		{"missing login", client, "SSH requires ssh_user"},
		{"missing host key", missingPin, "ssh_host_key fingerprint"},
		{"valid client", validClient, ""},
		{"public server", server, "must bind to a loopback address"},
		{"loopback server", loopback, ""},
		{"public server without SSH", withoutSSH, ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			check := func(stage string, err error) {
				t.Helper()
				if tt.want == "" {
					if err != nil {
						t.Errorf("%s refused a valid configuration: %v", stage, err)
					}
				} else if err == nil || !strings.Contains(err.Error(), tt.want) {
					t.Errorf("%s returned %v, want an error containing %q", stage, err, tt.want)
				}
			}
			check("settings preview", tt.spec.ValidateEdit())
			body := tt.spec.Render()
			_, err := decodeEditConfig(body)
			check("raw settings preview", err)
			check("edit preparation", prepareEditResources("ssh-fallback-test", []byte(body)))
		})
	}
}

func TestInvalidSSHPortIsRejectedBeforeItCanBeOmitted(t *testing.T) {
	s := Spec{Role: "client", Transport: "tcp", CarrierOptions: config.CarrierOptions{SSHPort: -1}}
	if err := s.ValidateEdit(); err == nil || !strings.Contains(err.Error(), "ssh_port") {
		t.Fatalf("settings validation returned %v, want an invalid SSH port error", err)
	}
}
