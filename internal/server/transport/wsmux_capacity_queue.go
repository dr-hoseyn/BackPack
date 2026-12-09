package transport

import (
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
	if len(q.deadlines) < cap(q.deadlines) {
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
