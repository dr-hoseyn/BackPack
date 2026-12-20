// Linux-only bounded, serial measurements. No production changes or profiling.
package network

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"runtime"
	"syscall"
	"testing"
	"time"
)

type s21Usage struct {
	Sec             float64
	RSS, Heap       uint64
	FDs, Goroutines int
	CPU             float64
	MaxRSS          int64
}
type s21Point struct {
	Arm          string
	Count, Bytes int64
	Ns           []int64
	Series       []s21Usage
}

func TestS21Baseline(t *testing.T) {
	arm := os.Getenv("ARM")
	sample := s21Point{Arm: arm}
	start := time.Now()
	snapshot := func() {
		s := auditSnap(t)
		var r syscall.Rusage
		auditCheck(t, syscall.Getrusage(syscall.RUSAGE_SELF, &r))
		sample.Series = append(sample.Series, s21Usage{time.Since(start).Seconds(), s.rss, s.heap, s.fd, s.threads, float64(r.Utime.Nano()+r.Stime.Nano()) / 1e9, r.Maxrss * 1024})
	}
	runtime.GC()
	snapshot()
	start = time.Now()
	next := start.Add(2 * time.Second)
	more := func() bool {
		if time.Now().After(next) {
			snapshot()
			next = next.Add(2 * time.Second)
		}
		return time.Since(start) < 20*time.Second
	}
	switch arm {
	case "A":
		p := auditCarrier(t, 2)
		x := p.open(t)
		tx, rx := make([]byte, 1<<20), make([]byte, 1<<20)
		auditFill(tx, 33)
		done := make(chan error, 1)
		for more() {
			binary.LittleEndian.PutUint64(tx, uint64(sample.Count))
			at := time.Now()
			go func() { done <- auditSend(x.a, tx) }()
			_, e := io.ReadFull(x.b, rx)
			auditCheck(t, e)
			auditCheck(t, <-done)
			sample.Ns = append(sample.Ns, time.Since(at).Nanoseconds())
			if !bytes.Equal(tx, rx) {
				t.Fatal("transfer mismatch")
			}
			sample.Bytes += int64(len(tx))
			sample.Count++
		}
		x.close()
		s2End(t, p)
	case "B":
		for more() {
			// Subtests bound the lifetime of the TLS server cleanup callbacks.
			if !t.Run("batch", func(t *testing.T) {
				for range 8 {
					at := time.Now()
					p := auditCarrier(t, 2)
					x := p.open(t)
					auditCheck(t, x.echo(int(sample.Count)))
					x.close()
					s2End(t, p)
					sample.Ns = append(sample.Ns, time.Since(at).Nanoseconds())
					sample.Count++
					sample.Bytes += 128
				}
			}) {
				t.FailNow()
			}
		}
	case "C", "D":
		p := auditCarrier(t, 2)
		n := 1
		if arm == "D" {
			n = 4
		}
		for more() {
			e := s2Release(t, p, n, 32, 200)
			msg, err := json.Marshal(e)
			auditCheck(t, err)
			fmt.Println("EPOCH", string(msg))
			sample.Ns = append(sample.Ns, e.ReleaseToDrainedNs)
			sample.Count++
			sample.Bytes += 32 << 20
		}
		s2End(t, p)
	default:
		t.Fatal("unknown arm")
	}
	elapsed := time.Since(start)
	snapshot()
	runtime.GC()
	snapshot()
	if elapsed < 20*time.Second || elapsed >= 48*time.Second || sample.Count <= 0 {
		t.Fatal("duration or count")
	}
	raw, e := json.Marshal(sample)
	auditCheck(t, e)
	fmt.Println("MEASURE", elapsed.Nanoseconds(), string(raw))
}
