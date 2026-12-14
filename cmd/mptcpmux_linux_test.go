package cmd

import (
	"testing"

	"github.com/backpack/backpack/config"
)

func TestMPTCPMuxRequiresPrivateDirectV2(t *testing.T) {
	c := config.Config{Client: config.ClientConfig{RemoteAddr: "127.0.0.1:443", Transport: config.MPTCPMUX, Token: "secret-test-token-123456"}}
	applyDefaults(&c)
	if err := checkMPTCP(&c); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*config.ClientConfig){
		func(x *config.ClientConfig) { x.Token = config.DefaultReverseToken },
		func(x *config.ClientConfig) { x.Proxy = "socks5://127.0.0.1:1080" },
		func(x *config.ClientConfig) { x.MuxVersion = 1 },
		func(x *config.ClientConfig) { x.WSSCAFile = "missing.pem" },
		func(x *config.ClientConfig) { x.MPTCPCongestion = "reno\x00bad" },
		func(x *config.ClientConfig) { x.MPTCPReceiveBudget = 1 },
		func(x *config.ClientConfig) { x.MaxFrameSize = 70000 },
	} {
		bad := c
		change(&bad.Client)
		if checkMPTCP(&bad) == nil {
			t.Fatal("unsafe or invalid config accepted")
		}
	}
	if !config.IsReverseTransport(config.MPTCPMUX) || config.ValidateFallbackTransports(config.MPTCPMUX, []config.TransportType{config.TCP}) == nil || config.ValidateFallbackTransports(config.TCP, []config.TransportType{config.MPTCPMUX}) == nil {
		t.Fatal("strict mode must run alone")
	}
}
