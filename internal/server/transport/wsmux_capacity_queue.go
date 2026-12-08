package transport

import (
	"container/heap"
	"slices"
	"sync"
)

// wssMuxCapacityQueue sends the most urgent retained request first. Its
// one-slot channel coalesces wakeups while deadlines wait in the heap.
type wssMuxCapacityQueue struct {
	mu        sync.Mutex
	deadlines capacityDeadlines
	ready     chan struct{}
	limit     int // zero retains all live repair requests for a control seat
}

func newWSSMuxCapacityQueue(size int) *wssMuxCapacityQueue {
	limit := max(size, 1)
	return &wssMuxCapacityQueue{
		deadlines: make(capacityDeadlines, 0, limit),
		ready:     make(chan struct{}, 1),
		limit:     limit,
	}
}

func newWSSMuxCarrierRepairs() *wssMuxCapacityQueue {
	return &wssMuxCapacityQueue{ready: make(chan struct{}, 1)}
}

func (q *wssMuxCapacityQueue) wakeups() <-chan struct{} {
	if q == nil {
		return nil
	}
	return q.ready
}

func (q *wssMuxCapacityQueue) offer(deadline int64) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.push(deadline)
}

// Drain updates and physical slot releases can wake the same waiting user.
func (q *wssMuxCapacityQueue) offerOnce(deadline int64) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if !slices.Contains(q.deadlines, deadline) {
		q.push(deadline)
	}
}

func (q *wssMuxCapacityQueue) push(deadline int64) {
	if q.limit == 0 {
		now := nowMillis()
		if deadline <= now {
			return
		}
		// Even a blocked control loop only retains requests from the live
		// pairing window. Each carrier loss can need a separate dial.
		for len(q.deadlines) > 0 && q.deadlines[0] <= now {
			heap.Pop(&q.deadlines)
		}
		heap.Push(&q.deadlines, deadline)
	} else if len(q.deadlines) < q.limit {
		heap.Push(&q.deadlines, deadline)
	} else if deadline > q.deadlines[0] {
		q.deadlines[0] = deadline
		heap.Fix(&q.deadlines, 0)
	}
	q.notify()
}

func (q *wssMuxCapacityQueue) take() (int64, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.deadlines) == 0 {
		return 0, false
	}
	deadline := heap.Pop(&q.deadlines).(int64)
	if len(q.deadlines) != 0 {
		q.notify()
	}
	return deadline, true
}

func (q *wssMuxCapacityQueue) notify() {
	select {
	case q.ready <- struct{}{}:
	default:
	}
}

type capacityDeadlines []int64

func (d capacityDeadlines) Len() int           { return len(d) }
func (d capacityDeadlines) Less(i, j int) bool { return d[i] < d[j] }
func (d capacityDeadlines) Swap(i, j int)      { d[i], d[j] = d[j], d[i] }
func (d *capacityDeadlines) Push(x any)        { *d = append(*d, x.(int64)) }
func (d *capacityDeadlines) Pop() any {
	last := len(*d) - 1
	deadline := (*d)[last]
	*d = (*d)[:last]
	return deadline
}
