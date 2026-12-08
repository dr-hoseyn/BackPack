package transport

import "testing"

func TestUDPFrameQueueGrowsAfterWrapInOrder(t *testing.T) {
	var q udpFrameQueue
	for i := 0; i < 8; i++ {
		q.push([]byte{byte(i)})
	}
	for i := 0; i < 5; i++ {
		if got := q.pop(); len(got) != 1 || got[0] != byte(i) {
			t.Fatalf("pop %d: %v", i, got)
		}
	}
	for i := 8; i < udpFlowQueue; i++ {
		q.push([]byte{byte(i)})
	}
	for i := 5; i < udpFlowQueue; i++ {
		if got := q.pop(); len(got) != 1 || got[0] != byte(i) {
			t.Fatalf("pop %d after growth: %v", i, got)
		}
	}
	for _, frame := range q.frames {
		if frame != nil {
			t.Fatal("queue retained a consumed frame")
		}
	}
}
