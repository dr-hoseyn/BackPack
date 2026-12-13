package transport

import "testing"

func TestHybridAutoGrowth(t *testing.T) {
	for _, tc := range []struct {
		current, target, active, tracked, open int
		cpu                                    bool
		want                                   int
	}{
		{8, 14, 2, 8, 8, true, 14}, {2, 10, 2, 2, 2, true, 4}, {4, 10, 2, 4, 4, true, 8}, {8, 10, 2, 8, 8, true, 10},
		{4, 10, 2, 3, 3, true, 4}, {4, 10, 2, 4, 3, true, 4}, {4, 10, 2, 4, 4, false, 4},
		{4, 10, 0, 4, 4, true, 4}, {10, 2, 2, 10, 10, true, 10},
	} {
		if got := hybridGrowth(tc.current, tc.target, tc.active, tc.tracked, tc.open, tc.cpu); got != tc.want {
			t.Fatal(tc, got)
		}
	}
}
