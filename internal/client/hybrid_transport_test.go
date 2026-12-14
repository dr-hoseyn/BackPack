package client

import (
	"github.com/backpack/backpack/config"
	"testing"
)

func TestWSSMuxTransportSocketPolicy(t *testing.T) {
	for _, tr := range []config.TransportType{config.WSSMUX, config.WSSMUXMPTCP} {
		out, err := buildOutbound(&config.ClientConfig{Transport: tr})
		if err != nil {
			t.Fatal(err)
		}
		if tr == config.WSSMUX && out != nil {
			t.Fatal("ordinary WSSMux changed its dial policy")
		}
		if tr == config.WSSMUXMPTCP && (out == nil || !out.MPTCP || !out.MPTCPRequired) {
			t.Fatal("Hybrid did not require verified MPTCP")
		}
	}
}
