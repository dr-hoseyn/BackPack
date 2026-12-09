package transport

import (
	"fmt"
	"net/netip"
	"testing"
)

func BenchmarkWSSMuxUDPReceiveBurst(b *testing.B) {
	for _, size := range []int{1, 8, 256} {
		for _, cold := range []bool{false, true} {
			b.Run(fmt.Sprintf("datagrams=%d/fresh-flow=%t", size, cold), func(b *testing.B) {
				fw := &udpForwarder{batchReads: true, queueBytes: wssMuxUDPQueueBytes}
				key := udpFlowKey{peer: netip.MustParseAddrPort("127.0.0.1:1234")}
				payload := make([]byte, 1500)
				buf := make([]byte, udpReadBatchBytes)
				flow := newUDPFlow(fw, key)
				b.ReportAllocs()
				for b.Loop() {
					if cold {
						flow = newUDPFlow(fw, key)
					}
					for range size {
						if !flow.deliver(payload) {
							b.Fatal("UDP flow closed while enqueuing a frame")
						}
					}
					for remaining := size * (2 + len(payload)); remaining > 0; {
						n, err := flow.Read(buf)
						if n == 0 || err != nil {
							b.Fatalf("UDP flow read %d bytes: %v", n, err)
						}
						remaining -= n
					}
					if cold {
						flow.Close()
					}
				}
				if !cold {
					flow.Close()
				}
			})
		}
	}
}
