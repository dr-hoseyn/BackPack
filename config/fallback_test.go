package config

import (
	"math"
	"testing"
	"time"
)

func TestFallbackDwellCannotWrapIntoAnImmediateTimeout(t *testing.T) {
	if got := Dwell(0); got != DefaultFallbackDwell {
		t.Fatalf("default dwell = %v, want %v", got, DefaultFallbackDwell)
	}
	if got := Dwell(45); got != 45*time.Second {
		t.Fatalf("configured dwell = %v, want 45s", got)
	}
	maxSeconds := int64(math.MaxInt64 / int64(time.Second))
	if maxSeconds >= int64(math.MaxInt) {
		return // int is too small to represent an overflowing number of seconds.
	}
	if got := Dwell(int(maxSeconds)); got != time.Duration(maxSeconds)*time.Second {
		t.Fatalf("largest supported dwell changed to %v", got)
	}
	if got := Dwell(int(maxSeconds + 1)); got != DefaultFallbackDwell {
		t.Fatalf("unrepresentable dwell wrapped to %v, want safe default", got)
	}
}
