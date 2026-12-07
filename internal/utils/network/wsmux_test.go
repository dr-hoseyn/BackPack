package network

import (
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestWSMuxNegotiationAndLegacyFallback(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		server, client, want int
	}{
		{"auto", 0, 0, 1}, {"old preference", 0, 1, 1},
		{"server v1", 1, 0, 1}, {"server v2", 2, 0, 2},
		{"both v1", 1, 1, 1}, {"both v2", 2, 2, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := WSMuxOptions{Version: tc.client, PoolSize: 8}
			h := make(http.Header)
			o.offer(h)
			v, floor, err := SelectWSMux(h, tc.server)
			if err != nil || v != tc.want || floor != 8 {
				t.Fatalf("selection = %d/%d, %v", v, floor, err)
			}
			response := http.Header{}
			response.Set(WSMuxVersionHeader, strconv.Itoa(v))
			response.Set(WSMuxPoolHeader, "8")
			if err := o.accept(response); err != nil || o.NegotiatedVersion != v || !o.Retirement {
				t.Fatalf("client negotiation: %+v, %v", o, err)
			}
		})
	}
	for _, configured := range []int{0, 1, 2} {
		v, floor, err := SelectWSMux(http.Header{}, configured)
		if err != nil || v != ResolveStaticMuxVersion(configured) || floor != 0 {
			t.Fatal("old client no longer gets its static protocol")
		}
		o := WSMuxOptions{Version: configured, PoolSize: 8}
		if err := o.accept(http.Header{}); err != nil || o.NegotiatedVersion != v || o.Retirement {
			t.Fatal("old server no longer gets its static protocol")
		}
	}
}

func TestWSMuxRejectsIncompatibleOrMalformedNegotiation(t *testing.T) {
	for _, offer := range []string{"0", "3", "2,garbage", "", "1"} {
		h := http.Header{}
		h.Set(WSMuxOfferHeader, offer)
		h.Set(WSMuxPoolHeader, "-1")
		if _, _, err := SelectWSMux(h, 2); offer != "" && err == nil {
			t.Fatalf("accepted %q", offer)
		}
	}
	for _, value := range []string{"-1", "65537", "many", "0"} {
		h := http.Header{}
		h.Set(WSMuxOfferHeader, "2,1")
		h.Set(WSMuxPoolHeader, value)
		if _, _, err := SelectWSMux(h, 0); err == nil {
			t.Fatalf("accepted invalid pool floor %q", value)
		}
	}
	for _, value := range []string{"0", "3", "1", "no"} {
		o := WSMuxOptions{Version: 2, PoolSize: 8}
		h := http.Header{}
		h.Set(WSMuxVersionHeader, value)
		if err := o.accept(h); err == nil {
			t.Fatalf("accepted unoffered version %q", value)
		}
	}
}

func TestWSMuxLocalIdleRequiresMutualSupport(t *testing.T) {
	for _, tc := range []struct {
		name  string
		offer bool
		ack   bool
		floor string
		want  bool
	}{
		{"both", true, true, "2", true},
		{"legacy server", true, false, "2", false},
		{"unsolicited response", false, true, "2", false},
		{"floor mismatch", true, true, "3", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			options := WSMuxOptions{PoolSize: 2, LocalIdle: tc.offer}
			offer := make(http.Header)
			options.offer(offer)
			if got := offer.Get(WSMuxIdleHeader) == "1"; got != tc.offer {
				t.Fatalf("advertised local idle = %v, want %v", got, tc.offer)
			}
			reply := make(http.Header)
			reply.Set(WSMuxVersionHeader, "1")
			reply.Set(WSMuxPoolHeader, tc.floor)
			if tc.ack {
				reply.Set(WSMuxIdleHeader, "1")
			}
			if err := options.accept(reply); err != nil || options.LocalIdle != tc.want {
				t.Fatalf("local idle = %v, want %v, error = %v", options.LocalIdle, tc.want, err)
			}
		})
	}
}

func TestWSMuxAdmissionMessage(t *testing.T) {
	for _, tt := range []struct {
		name    string
		kind    int
		payload []byte
		valid   bool
	}{
		{name: "one-byte confirmation", kind: websocket.BinaryMessage, payload: []byte{wsMuxAdmitted}, valid: true},
		{name: "empty", kind: websocket.BinaryMessage},
		{name: "wrong byte", kind: websocket.BinaryMessage, payload: []byte{0}},
		{name: "extra byte", kind: websocket.BinaryMessage, payload: []byte{wsMuxAdmitted, 0}},
		{name: "text", kind: websocket.TextMessage, payload: []byte{wsMuxAdmitted}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			done := make(chan struct{})
			upgrader := websocket.Upgrader{}
			peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				conn, err := upgrader.Upgrade(w, r, nil)
				if err != nil {
					t.Error(err)
					return
				}
				defer conn.Close()
				if err := conn.WriteMessage(tt.kind, tt.payload); err != nil {
					t.Error(err)
					return
				}
				// Keep TCP open while the client reads the end of the WebSocket message.
				<-done
			}))
			defer peer.Close()
			defer close(done)

			conn, _, err := websocket.DefaultDialer.DialContext(t.Context(), "ws://"+peer.Listener.Addr().String(), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			if err := conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
				t.Fatal(err)
			}
			err = readWSMuxAdmission(conn)
			if tt.valid {
				if err != nil {
					t.Fatalf("readWSMuxAdmission: %v", err)
				}
			} else if err == nil || err.Error() != "websocket mux: invalid admission confirmation" {
				t.Fatalf("readWSMuxAdmission = %v, want invalid admission confirmation", err)
			}
		})
	}
}
