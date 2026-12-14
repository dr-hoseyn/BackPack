package config

import "testing"

func TestWSSRefusesPublicCompatibilityToken(t *testing.T) {
	for _, side := range []string{"server", "client"} {
		for _, tr := range []TransportType{WSS, WSSMUX, WSSMUXMPTCP} {
			for _, token := range []string{"", DefaultReverseToken, "  ", " " + DefaultReverseToken + "\t"} {
				cfg := Config{}
				if side == "server" {
					cfg.Server = ServerConfig{BindAddr: "127.0.0.1:443", Transport: tr, Token: token}
				} else {
					cfg.Client = ClientConfig{RemoteAddr: "example.com:443", Transport: tr, Token: token}
				}
				if e := cfg.ValidateWSSPrivateToken(); e == nil {
					t.Fatalf("%s %s accepted public/empty token", side, tr)
				}
			}
		}
	}
	cfg := Config{Client: ClientConfig{RemoteAddr: "example.com:443", Transport: TCP, Token: DefaultReverseToken, FallbackTransports: []TransportType{WSSMUX}}}
	if e := cfg.ValidateWSSPrivateToken(); e == nil {
		t.Fatal("WSS fallback accepted public token")
	}
	cfg.Client.Token = "a-private-random-token-0123456789"
	if e := cfg.ValidateWSSPrivateToken(); e != nil {
		t.Fatal(e)
	}
	// An unused side and the existing plain-TCP compatibility path are not
	// active secure-WebSocket endpoints.
	cfg.Client.FallbackTransports = nil
	cfg.Client.Token = DefaultReverseToken
	if e := cfg.ValidateWSSPrivateToken(); e != nil {
		t.Fatal(e)
	}
	cfg = Config{Server: ServerConfig{Transport: WSSMUX, Token: DefaultReverseToken}}
	if e := cfg.ValidateWSSPrivateToken(); e != nil {
		t.Fatal("unused side rejected")
	}
}
