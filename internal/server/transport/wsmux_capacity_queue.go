package transport

import (
	"container/heap"
	"slices"
	"sync"
	"sync/atomic"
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
	q.offerRequest(capacityRequest{deadline: deadline})
}

func (q *wssMuxCapacityQueue) offerRequest(request capacityRequest) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.push(request)
}

// offerTracked lets a stalled opener retry if its retained request is later
// displaced while it waits for the control loop to take it.
func (q *wssMuxCapacityQueue) offerTracked(deadline int64) *atomic.Bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	// A refused request can retry without allocating tracking state.
	if len(q.deadlines) == cap(q.deadlines) && deadline <= q.deadlines[0].deadline {
		return nil
	}
	displaced := new(atomic.Bool)
	q.push(capacityRequest{deadline: deadline, displaced: displaced})
	return displaced
}

// Drain updates and physical slot releases can wake the same waiting user.
func (q *wssMuxCapacityQueue) offerOnce(deadline int64) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if !slices.ContainsFunc(q.deadlines, func(request capacityRequest) bool { return request.deadline == deadline }) {
		q.push(capacityRequest{deadline: deadline})
	}
}

func (q *wssMuxCapacityQueue) push(request capacityRequest) {
	if len(q.deadlines) < cap(q.deadlines) {
		heap.Push(&q.deadlines, request)
	} else if request.deadline > q.deadlines[0].deadline {
		q.deadlines[0].markDisplaced()
		q.deadlines[0] = request
		heap.Fix(&q.deadlines, 0)
	} else {
		request.markDisplaced()
	}
	q.notify()
}

func (q *wssMuxCapacityQueue) take() (int64, bool) {
	request, ok := q.takeRequest()
	return request.deadline, ok
}

func (q *wssMuxCapacityQueue) takeRequest() (capacityRequest, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.deadlines) == 0 {
		return capacityRequest{}, false
	}
	request := heap.Pop(&q.deadlines).(capacityRequest)
	if len(q.deadlines) != 0 {
		q.notify()
	}
	return request, true
}

// wssMuxControlCapacity keeps the popped request with its control writer while
// a send is in flight. A failed send can restore the same request to the queue.
type wssMuxControlCapacity struct {
	queue   *wssMuxCapacityQueue
	current capacityRequest
}

func (c *wssMuxControlCapacity) wakeups() <-chan struct{} {
	if c == nil {
		return nil
	}
	return c.queue.wakeups()
}

func (c *wssMuxControlCapacity) take() (int64, bool) {
	request, ok := c.queue.takeRequest()
	c.current = request
	return request.deadline, ok
}

func (c *wssMuxControlCapacity) restore(deadline int64) {
	request := c.current
	c.current = capacityRequest{}
	if request.deadline != deadline {
		// A new control seat can replay waiting demand before taking from the queue.
		request = capacityRequest{deadline: deadline}
	}
	c.queue.offerRequest(request)
}

func (q *wssMuxCapacityQueue) notify() {
	select {
	case q.ready <- struct{}{}:
	default:
	}
}

type capacityRequest struct {
	deadline  int64
	displaced *atomic.Bool
}

func (r capacityRequest) markDisplaced() {
	if r.displaced != nil {
		r.displaced.Store(true)
	}
}

type capacityDeadlines []capacityRequest

func (d capacityDeadlines) Len() int           { return len(d) }
func (d capacityDeadlines) Less(i, j int) bool { return d[i].deadline < d[j].deadline }
func (d capacityDeadlines) Swap(i, j int)      { d[i], d[j] = d[j], d[i] }
func (d *capacityDeadlines) Push(x any)        { *d = append(*d, x.(capacityRequest)) }
func (d *capacityDeadlines) Pop() any {
	last := len(*d) - 1
	request := (*d)[last]
	(*d)[last] = capacityRequest{}
	*d = (*d)[:last]
	return request
}
