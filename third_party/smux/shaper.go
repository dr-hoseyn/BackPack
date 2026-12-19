// MIT License
//
// Copyright (c) 2016-2017 xtaci
//
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files (the "Software"), to deal
// in the Software without restriction, including without limitation the rights
// to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
// copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in all
// copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
// SOFTWARE.

package smux

import (
	"sync"
	"sync/atomic"
)

// shaperHeap is a min-heap of writeRequests ordered by class, then by sequence
// number within each class.
type shaperHeap []writeRequest

func (h shaperHeap) less(i, j int) bool {
	if h[i].class != h[j].class {
		return h[i].class < h[j].class
	}
	// Compare sequence numbers across uint32 wraparound.
	return int32(h[j].seq-h[i].seq) > 0
}

func (h *shaperHeap) push(req writeRequest) {
	items := append(*h, req)
	*h = items
	for i := len(items) - 1; i > 0; {
		parent := (i - 1) / 2
		if !items.less(i, parent) {
			break
		}
		items[i], items[parent] = items[parent], items[i]
		i = parent
	}
}

// pop removes the highest-priority request from a nonempty heap.
func (h *shaperHeap) pop() writeRequest {
	items := *h
	req := items[0]
	last := len(items) - 1
	items[0] = items[last]
	items[last] = writeRequest{} // release the payload and result channel
	items = items[:last]
	*h = items
	for i := 0; i < len(items)/2; {
		child := 2*i + 1
		if right := child + 1; right < len(items) && items.less(right, child) {
			child = right
		}
		if !items.less(child, i) {
			break
		}
		items[i], items[child] = items[child], items[i]
		i = child
	}
	return req
}

// shaperStream holds one active stream's requests and circular list link.
type shaperStream struct {
	requests shaperHeap
	next     *shaperStream
}

// shaperQueue schedules writeRequests from multiple streams in round-robin order.
type shaperQueue struct {
	joinAfterRound           bool         // place arrivals behind every pending turn
	preferShort, servedShort bool         // owned by the sender
	recentBulk               uint64       // regular sender only, protected by mu
	count                    atomic.Int64 // atomic counter for fast Len() and IsEmpty()
	streams                  map[uint32]*shaperStream
	tail                     *shaperStream // newly active streams are inserted after tail
	beforeNext               *shaperStream // predecessor of the next stream to schedule
	mu                       sync.Mutex
}

var shaperStreamPool = sync.Pool{
	New: func() any {
		// Most streams wait on a single write. Reserve a small burst per
		// active stream and grow on demand without changing admission.
		return &shaperStream{requests: make(shaperHeap, 0, 8)}
	},
}

// NewShaperQueue creates an empty queue for fairly scheduling stream writes.
func NewShaperQueue() *shaperQueue {
	return &shaperQueue{
		streams: make(map[uint32]*shaperStream),
	}
}

// Push adds a write request and reports if the sender could be asleep.
func (sq *shaperQueue) Push(req writeRequest) (wasEmpty bool) {
	sq.mu.Lock()
	defer sq.mu.Unlock()

	return sq.pushLocked(req)
}

func (sq *shaperQueue) pushLocked(req writeRequest) bool {
	sid := req.frame.sid
	stream := sq.streams[sid]
	if stream == nil {
		stream = shaperStreamPool.Get().(*shaperStream)
		sq.streams[sid] = stream
		if sq.tail == nil {
			stream.next = stream
			sq.beforeNext = stream
		} else {
			// A fixed insertion tail can keep moving ahead of a stream
			// waiting for its second turn under continuous arrivals.
			if sq.joinAfterRound {
				sq.tail = sq.beforeNext
			}
			stream.next = sq.tail.next
			sq.tail.next = stream
			if sq.beforeNext == sq.tail {
				// Keep the same next stream after appending before it.
				sq.beforeNext = stream
			}
		}
		sq.tail = stream
	}

	stream.requests.push(req)
	return sq.count.Add(1) == 1
}

// Pop returns the next request in round-robin stream order, or false if empty.
func (sq *shaperQueue) Pop() (writeRequest, bool) {
	req, ok, _ := sq.pop()
	return req, ok
}

// pop also reports when the dequeue makes room in a previously full shaper.
func (sq *shaperQueue) pop() (req writeRequest, ok, wasFull bool) {
	return sq.popForSend(false)
}

// Only the first dequeue of a regular send may promote a short data
// frame. Following frames still have to fit in front of the bulk head.
func (sq *shaperQueue) popForSend(preferShort bool) (writeRequest, bool, bool) {
	sq.mu.Lock()
	defer sq.mu.Unlock()
	if !preferShort || sq.beforeNext == nil {
		return sq.popLocked()
	}
	sq.promoteShort(true)
	r, ok, full := sq.popLocked()
	// A small PSH after a bulk frame is often the tail of the same
	// write. A shared bit can affect eligibility for promotion but
	// never drops a request or changes the order within a stream.
	if r.frame.cmd == cmdPSH {
		bit := streamBit(r.frame.sid)
		if r.wireSize() > batchBytes {
			sq.recentBulk |= bit
		} else {
			sq.recentBulk &^= bit
		}
	}
	return r, ok, full
}

func (sq *shaperQueue) popLocked() (req writeRequest, ok, wasFull bool) {
	prev := sq.beforeNext
	if prev == nil {
		return writeRequest{}, false, false
	}

	stream := prev.next
	req = stream.requests.pop()
	wasFull = sq.count.Add(-1) == maxShaperSize-1
	if len(stream.requests) > 0 {
		sq.beforeNext = stream
	} else {
		delete(sq.streams, req.frame.sid)
		if prev == stream {
			sq.tail, sq.beforeNext = nil, nil
		} else {
			prev.next = stream.next
			if sq.tail == stream {
				sq.tail = prev
			}
		}
		stream.next = nil
		shaperStreamPool.Put(stream)
	}
	return req, true, wasFull
}

func streamBit(id uint32) uint64 { return uint64(1) << ((id >> 1) & 63) }

// IsEmpty reports whether the queue contains any write requests.
func (sq *shaperQueue) IsEmpty() bool {
	return sq.count.Load() == 0
}

// Len returns the total number of queued write requests.
func (sq *shaperQueue) Len() int {
	return int(sq.count.Load())
}
