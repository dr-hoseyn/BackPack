package transport
import "sync/atomic"
type WANTimerSample struct {
 Created int64 `json:"created"`
 Rescheduled int64 `json:"rescheduled"`
 Peak int64 `json:"peak_simultaneous"`
}
var wanCreated,wanRescheduled,wanActive,wanPeak atomic.Int64
func WANTimerStats() WANTimerSample {return WANTimerSample{wanCreated.Load(),wanRescheduled.Load(),wanPeak.Load()}}
func wanTimerStart() {
 wanCreated.Add(1)
 n:=wanActive.Add(1)
 for old:=wanPeak.Load();n>old;old=wanPeak.Load(){if wanPeak.CompareAndSwap(old,n){break}}
}
