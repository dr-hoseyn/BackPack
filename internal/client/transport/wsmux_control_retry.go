package transport

import "slices"

// wsMuxControlRetry gives routes that exhausted a share of the dial budget
// a full window on alternating rounds. The reconnect loop owns this state.
type wsMuxControlRetry struct {
	timedOut map[string]bool
	last     string
}

func (r *wsMuxControlRetry) take(order []string) string {
	if len(r.timedOut) == 0 {
		return ""
	}
	defer clear(r.timedOut)
	start := slices.Index(order, r.last) + 1
	for offset := range order {
		addr := order[(start+offset)%len(order)]
		if r.timedOut[addr] {
			r.last = addr
			return addr
		}
	}
	return ""
}
