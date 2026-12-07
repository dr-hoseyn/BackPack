package main

import "testing"

func TestComponentAttributionSeparatesSharedAndUnknownSamples(t *testing.T) {
	tests := []struct {
		name      string
		want      string
		functions []string
	}{
		{"runtime under smux", "runtime", []string{"runtime.selectgo", "github.com/xtaci/smux.(*stream).Read"}},
		{"unknown leaf", "unclassified", []string{"net.someUnrecognizedWork"}},
		{"syscall without socket ownership", "unclassified", []string{"internal/runtime/syscall/linux.Syscall6"}},
		{"carrier syscall under TLS", "carrier", []string{"internal/runtime/syscall/linux.Syscall6", "syscall.write", "crypto/tls.(*Conn).Write"}},
		{"TLS record copy", "tls", []string{"runtime.memmove", "crypto/tls.(*halfConn).encrypt"}},
		{"smux receive copy", "smux", []string{"runtime.memmove", "github.com/xtaci/smux.(*bufferRing).consumeFront"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var stack []location
			for _, function := range tc.functions {
				stack = append(stack, location{Function: function})
			}
			got, _, _ := classify(stack)
			if got != tc.want {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}
}
