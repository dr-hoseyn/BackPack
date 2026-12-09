package transport

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
)

func TestWSSMuxCapacityQueueRetainsLatestDeadlinesInOrder(t *testing.T) {
	random := rand.New(rand.NewPCG(1234, 5678))
	for _, size := range []int{1, 2, 17, 64} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			queue := newWSSMuxCapacityQueue(size)
			var offered []int64
			for i := 0; i < 10*size; i++ {
				deadline := int64(1<<50) + random.Int64N(20*int64(size))
				queue.offer(deadline)
				offered = append(offered, deadline)
			}
			slices.Sort(offered)
			for _, want := range offered[len(offered)-size:] {
				select {
				case <-queue.wakeups():
				default:
					t.Fatal("queue has a deadline without a wakeup")
				}
				if got, ok := queue.take(); !ok || got != want {
					t.Fatalf("take = %d, %t, want %d", got, ok, want)
				}
			}
			if _, ok := queue.take(); ok {
				t.Fatal("queue retained more deadlines than its capacity")
			}
		})
	}
}

func BenchmarkWSSMuxCapacityQueue(b *testing.B) {
	for _, size := range []int{1, 16, 128} {
		for _, overfilled := range []bool{false, true} {
			b.Run(fmt.Sprintf("capacity=%d/overfilled=%t", size, overfilled), func(b *testing.B) {
				queue := newWSSMuxCapacityQueue(size)
				count := size
				if overfilled {
					count *= 2
				}
				deadlines := make([]int64, count)
				for i := range deadlines {
					deadlines[i] = 1<<50 + int64((1193*i)%8191)
				}
				b.ReportAllocs()
				for b.Loop() {
					for _, deadline := range deadlines {
						queue.offer(deadline)
					}
					for range size {
						<-queue.wakeups()
						queue.take()
					}
				}
			})
		}
	}
}
