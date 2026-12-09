package transport

// udpFlowQueue allows datagrams to wait for a tunnel stream without letting
// a stalled flow retain an unbounded burst. Keep it a power of two for the ring.
const udpFlowQueue = 256

// udpFrameQueue grows its descriptor storage with actual demand. The flow
// owns synchronization and checks its byte and packet budgets before pushing.
type udpFrameQueue struct {
	frames [][]byte
	head   int
	size   int
}

func (q *udpFrameQueue) push(frame []byte) {
	if q.size == len(q.frames) {
		frames := make([][]byte, max(8, 2*q.size))
		n := copy(frames, q.frames[q.head:])
		copy(frames[n:], q.frames[:q.head])
		q.frames = frames
		q.head = 0
	}
	tail := (q.head + q.size) & (len(q.frames) - 1)
	q.frames[tail] = frame
	q.size++
}

func (q *udpFrameQueue) pop() []byte {
	if q.size == 0 {
		return nil
	}
	frame := q.frames[q.head]
	q.frames[q.head] = nil
	q.head = (q.head + 1) & (len(q.frames) - 1)
	q.size--
	return frame
}
