package network

import (
	"bytes"
	"errors"
	"io"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xtaci/smux"
)

// Use a real framed WebSocket over TLS and configure both smux peers the way
// WSSMux does. Each worker warms its stream before measuring request latency.
func BenchmarkWSSMuxStreamWorkloads(b *testing.B) {
	for _, workload := range []struct {
		name  string
		size  int
		churn bool
	}{
		{name: "ShortLived", size: 64, churn: true},
		{name: "SmallDuplex", size: 64},
		{name: "BulkDuplex", size: 256 << 10},
	} {
		b.Run(workload.name, func(b *testing.B) {
			cfg := WSMuxSessionConfig(2, MuxSettings{
				MaxReceiveBuffer: 8 << 20, MaxStreamBuffer: 1 << 20,
			}, true)
			cfg.KeepAliveDisabled = true
			pair := auditCarrierWithConfig(b, "127.0.0.1:0", cfg)
			dialer, listener := pair.a, pair.b
			var echo sync.WaitGroup
			echo.Go(func() {
				for {
					stream, err := listener.AcceptStream()
					if err != nil {
						return
					}
					echo.Go(func() {
						defer stream.Close()
						if _, err := io.Copy(stream, stream); err != nil && !errors.Is(err, io.ErrClosedPipe) {
							b.Error(err)
						}
					})
				}
			})
			b.Cleanup(func() {
				_ = listener.Close()
				echo.Wait()
			})

			// Sample a fixed number of exchanges across the timed interval.
			const maxSamples = 4096
			stride := (b.N + maxSamples - 1) / maxSamples
			latency := make([]time.Duration, (b.N+stride-1)/stride)
			var operations atomic.Int64
			b.SetBytes(int64(2 * workload.size))
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				clock := newAuditClock()
				request := bytes.Repeat([]byte{0x5a}, workload.size)
				reply := make([]byte, len(request))
				var stream *smux.Stream
				defer func() {
					if stream != nil {
						_ = stream.Close()
					}
				}()
				for pb.Next() {
					index := int(operations.Add(1)) - 1
					sample := index%stride == 0
					var start time.Duration
					if sample {
						start = clock()
					}
					if stream == nil {
						var err error
						stream, err = dialer.OpenStream()
						if err != nil {
							b.Error(err)
							return
						}
					}
					if _, err := stream.Write(request); err != nil {
						b.Error(err)
						return
					}
					if _, err := io.ReadFull(stream, reply); err != nil || !bytes.Equal(request, reply) {
						b.Errorf("echo mismatch: %v", err)
						return
					}
					if workload.churn {
						_ = stream.Close()
						stream = nil
					}
					if sample {
						elapsed := clock() - start
						if elapsed < 0 {
							b.Error("sample clock moved backwards")
							return
						}
						latency[index/stride] = elapsed
					}
				}
			})
			b.StopTimer()
			slices.Sort(latency)
			b.ReportMetric(float64(latency[(50*len(latency)-1)/100].Nanoseconds()), "p50-ns")
			b.ReportMetric(float64(latency[(95*len(latency)-1)/100].Nanoseconds()), "p95-ns")
			b.ReportMetric(float64(latency[(99*len(latency)-1)/100].Nanoseconds()), "p99-ns")
		})
	}
}
