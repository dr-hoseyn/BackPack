package mptcpmux

import "testing"

func TestMPTCPMuxReceiveBudgetIncludesIncomingFrame(t *testing.T) {
	const slot = 1<<20 + 65535
	for _, tc := range []struct {
		cap, warm int
		budget    int64
		want      int
	}{
		{0, 2, 0, 0}, {0, 2, 2 * slot, 2}, {1, 1, 2 * slot, 1}, {5, 1, 2 * slot, 2},
		{0, 2, 2*slot - 1, -1}, {0, 0, slot - 1, -1}, {0, 1, -1, -1}, {0, 2, 1 << 62, 65536},
	} {
		got, err := SessionLimit(tc.cap, tc.warm, 1<<20, tc.budget)
		if (err != nil) != (tc.want < 0) || err == nil && got != tc.want {
			t.Fatal(tc, got, err)
		}
	}
}
