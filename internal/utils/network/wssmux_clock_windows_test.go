package network

import (
	"time"

	"golang.org/x/sys/windows"
)

// Short reads are often below a Windows scheduler tick. Reuse a FILETIME
// per sampler and reject runs where wall time goes backwards.
func init() {
	newAuditClock = func() func() time.Duration {
		var ft windows.Filetime
		return func() time.Duration {
			windows.GetSystemTimePreciseAsFileTime(&ft)
			return time.Duration(ft.Nanoseconds())
		}
	}
}
