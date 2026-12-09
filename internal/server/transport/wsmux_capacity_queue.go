package transport

import (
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
			q.deadlines.removeFirst()
		}
		q.deadlines.add(deadline)
	} else if len(q.deadlines) < q.limit {
		q.deadlines.add(deadline)
	} else if deadline > q.deadlines[0] {
		q.deadlines.replaceFirst(deadline)
	}
	q.notify()
}

func (q *wssMuxCapacityQueue) take() (int64, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.deadlines) == 0 {
		return 0, false
	}
	deadline := q.deadlines.removeFirst()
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

// capacityDeadlines is a min-heap. It stores deadlines directly to avoid
// boxing them on every enqueue and dequeue.
type capacityDeadlines []int64

func (d *capacityDeadlines) add(deadline int64) {
	deadlines := append(*d, deadline)
	i := len(deadlines) - 1
	for i > 0 {
		parent := (i - 1) / 2
		if deadlines[parent] <= deadline {
			break
		}
		deadlines[i] = deadlines[parent]
		i = parent
	}
	deadlines[i] = deadline
	*d = deadlines
}

func (d *capacityDeadlines) removeFirst() int64 {
	first := (*d)[0]
	last := len(*d) - 1
	replacement := (*d)[last]
	*d = (*d)[:last]
	if last > 0 {
		d.replaceFirst(replacement)
	}
	return first
}

func (d capacityDeadlines) replaceFirst(deadline int64) {
	i := 0
	for i < len(d)/2 {
		child := 2*i + 1
		if right := child + 1; right < len(d) && d[right] < d[child] {
			child = right
		}
		if deadline <= d[child] {
			break
		}
		d[i] = d[child]
		i = child
	}
	d[i] = deadline
}
