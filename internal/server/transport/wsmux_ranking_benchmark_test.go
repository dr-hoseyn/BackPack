package transport

import (
	"fmt"
	"testing"
	"time"
)

func BenchmarkWSMuxRankingPhases(b *testing.B) {
	for _, size := range []int{8, 32, 64, 128} {
		for _, mixed := range []bool{false, true} {
			b.Run(fmt.Sprintf("%d/mixed=%t", size, mixed), func(b *testing.B) {
				candidates := make([]*muxQueueWaiter, size)
				for i := range candidates {
					rtt := 40 * time.Millisecond
					if mixed && i%4 == 0 {
						rtt = 120 * time.Millisecond
					}
					candidates[i] = &muxQueueWaiter{
						pressureAt: func(time.Time) (int, bool) { return 0, false },
						rtt:        func(time.Time) time.Duration { return rtt },
					}
				}
				now := time.Now()
				normal := chooseReadyCarrier(candidates, nil, now)
				b.Run("chooseReadyCarrier", func(b *testing.B) {
					b.ReportAllocs()
					for b.Loop() {
						chooseReadyCarrier(candidates, nil, now)
					}
				})
				b.Run("preferLowerRTT", func(b *testing.B) {
					b.ReportAllocs()
					for b.Loop() {
						preferLowerRTT(candidates, normal, now)
					}
				})
			})
		}
	}
}
