package transport

import (
	"container/heap"
	"slices"
	"sync"
)

// wssMuxCapacityQueue retains the latest user deadlines when full and
// sends the most urgent retained request first.
type wssMuxCapacityQueue struct {
	mu        sync.Mutex
	deadlines capacityDeadlines
	ready     chan struct{}
}

func newWSSMuxCapacityQueue(size int) *wssMuxCapacityQueue {
	return &wssMuxCapacityQueue{
		deadlines: make(capacityDeadlines, 0, max(size, 1)),
		ready:     make(chan struct{}, 1),
	}
}

func (q *wssMuxCapacityQueue) wakeups() <-chan struct{} {
	if q == nil {
		return nil
	}
	return q.ready
}

// offer reports whether the queue retained this deadline.
func (q *wssMuxCapacityQueue) offer(deadline int64) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.push(deadline)
}

// Drain updates and physical slot releases can wake the same waiting user.
func (q *wssMuxCapacityQueue) offerOnce(deadline int64) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if !slices.Contains(q.deadlines, deadline) {
		q.push(deadline)
	}
}

func (q *wssMuxCapacityQueue) push(deadline int64) bool {
	retained := true
	if len(q.deadlines) < cap(q.deadlines) {
		heap.Push(&q.deadlines, deadline)
	} else if deadline > q.deadlines[0] {
		q.deadlines[0] = deadline
		heap.Fix(&q.deadlines, 0)
	} else {
		retained = false
	}
	q.notify()
	return retained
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
