package e2e

import (
	"bytes"
	"fmt"
	"testing"
)

// The existing table omits auto on the server with an explicit v2 client.
func TestS2AutoTwo(t *testing.T) {
	backend := startEchoBackend(t)
	tunnelPort, entryPort := freePort(t), freePort(t)
	const token = "ephemeral-test-only-000000000001"
	srv := baseServerConfig("wssmux", tunnelPort, entryPort, backend.addr, token)
	cli := baseClientConfig("wssmux", fmt.Sprintf("127.0.0.1:%d", tunnelPort), token, nil)
	srv.MuxVersion, cli.MuxVersion = 0, 2
	tun := runPair(t, srv, cli, entryPort, tunnelPort)
	if err := tun.waitReady(tunnelReadyTimeout); err != nil {
		t.Fatal(err)
	}
	if err := tun.roundTrip(bytes.Repeat([]byte{0x2d}, 262145)); err != nil {
		t.Fatal(err)
	}
}
