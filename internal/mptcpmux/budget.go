package mptcpmux

import (
	"errors"
	"math"
)

// Bound the sum of smux receive credits before admitting sessions. The
// peer controls frame size on input. Reserve a full uint16 payload even
// when our local sender is configured for much smaller frames.
func SessionLimit(limit, warm, receive int, budget int64) (int, error) {
	if limit < 0 || limit > 65536 || budget < 0 || warm < 0 {
		return 0, errors.New("invalid mptcpmux session or receive budget")
	}
	if budget > 0 {
		if receive <= 0 || receive > math.MaxInt32 {
			return 0, errors.New("invalid mptcpmux receive window")
		}
		slots := min(int64(65536), budget/(int64(receive)+math.MaxUint16))
		if slots == 0 {
			return 0, errors.New("mptcp_receive_budget cannot fit one receive window and frame")
		}
		if limit == 0 || limit > int(slots) {
			limit = int(slots)
		}
	}
	if limit > 0 && limit < warm {
		return 0, errors.New("mptcpmux session limit or receive budget below connection_pool")
	}
	return limit, nil
}
