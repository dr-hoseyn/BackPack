//go:build linux

package transport

import (
	"fmt"
	"net"
	"reflect"
	"slices"
	"syscall"
	"testing"
	"time"

	"github.com/backpack/backpack/internal/utils/network"
	"golang.org/x/sys/unix"
)

type benchmarkMuxSocket struct {
	*net.TCPConn
	reads int
}

func (s *benchmarkMuxSocket) SyscallConn() (syscall.RawConn, error) {
	raw, err := s.TCPConn.SyscallConn()
	return benchmarkMuxRawConn{RawConn: raw, reads: &s.reads}, err
}

type benchmarkMuxRawConn struct {
	syscall.RawConn
	reads *int
}

func (s benchmarkMuxRawConn) Control(f func(uintptr)) error {
	(*s.reads)++
	return s.RawConn.Control(f)
}

func BenchmarkWSMuxRTTLock(b *testing.B) {
	for _, size := range []int{8, 32, 64, 128} {
		for _, scenario := range []string{"equal", "mixed", "expired"} {
			b.Run(fmt.Sprintf("%d/%s", size, scenario), func(b *testing.B) {
				benchmarkWSMuxRTTLock(b, size, scenario)
			})
		}
	}
}

// Reflection is setup-only and accommodates the older sampler on main.
func benchmarkWSMuxRTTLock(b *testing.B, size int, scenario string) {
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		b.Fatal(err)
	}
	defer listener.Close()
	var q muxLocalQueue
	var comparisons, stale, invalid int
	waiters := make([]muxQueueWaiter, size)
	sockets := make([]benchmarkMuxSocket, size)
	newPressure := reflect.ValueOf(network.WSMuxPressure)
	for i := range waiters {
		conn, err := net.DialTCP("tcp4", nil, listener.Addr().(*net.TCPAddr))
		if err != nil {
			b.Fatal(err)
		}
		defer conn.Close()
		peer, err := listener.AcceptTCP()
		if err != nil {
			b.Fatal(err)
		}
		defer peer.Close()
		sockets[i].TCPConn = conn
		args := []reflect.Value{reflect.ValueOf(&sockets[i])}
		if newPressure.Type().NumIn() == 2 {
			args = append(args, reflect.ValueOf(true))
		}
		waiters[i].pressure = newPressure.Call(args)[0].Interface().(func() int)
		if i+1 < len(waiters) {
			waiters[i].next = &waiters[i+1]
		}
		// Model long paths and mixed RTTs while sampling real loopback sockets.
		rtt := 40 * time.Millisecond
		if i == 0 && scenario != "equal" {
			rtt = 200 * time.Millisecond
		} else if scenario == "expired" {
			switch i % 3 {
			case 1:
				rtt = -1
			case 2:
				rtt = 0
			}
		}
		setBenchmarkMuxRTT(&waiters[i], func(time.Time) time.Duration {
			comparisons++
			switch {
			case rtt < 0:
				stale++
			case rtt == 0:
				invalid++
			}
			return rtt
		})
	}
	q.head = &waiters[0]
	b.ReportAllocs()
	var before, after unix.Rusage
	if err := unix.Getrusage(unix.RUSAGE_SELF, &before); err != nil {
		b.Fatal(err)
	}
	start := time.Now()
	var hold time.Duration
	var decisionSample, lockSample [8192]int64
	var decisions, sampled int
	for b.Loop() {
		q.mu.Lock()
		lockedAt := time.Now()
		// Sample a bounded ring. The candidate and baseline use identical
		// clock instrumentation and pay for a second clock on sampled calls.
		sample := decisions&63 == 0
		decisionAt := lockedAt
		if sample {
			decisionAt = time.Now()
		}
		if q.chooseReadyCarrier() == nil {
			b.Fatal("no ready carrier")
		}
		endedAt := time.Now()
		hold += endedAt.Sub(lockedAt)
		q.mu.Unlock()
		if sample {
			i := sampled % len(lockSample)
			decisionSample[i] = endedAt.Sub(decisionAt).Nanoseconds()
			lockSample[i] = endedAt.Sub(lockedAt).Nanoseconds()
			sampled++
		}
		decisions++
	}
	elapsed := time.Since(start)
	if err := unix.Getrusage(unix.RUSAGE_SELF, &after); err != nil {
		b.Fatal(err)
	}
	var totalReads int
	for i := range sockets {
		if sockets[i].reads > int(elapsed/(50*time.Millisecond))+1 {
			b.Fatalf("carrier %d sampled %d times in %s", i, sockets[i].reads, elapsed)
		}
		totalReads += sockets[i].reads
	}
	cpu := after.Utime.Nano() - before.Utime.Nano() + after.Stime.Nano() - before.Stime.Nano()
	b.ReportMetric(float64(cpu)/float64(b.N), "CPU-ns/op")
	b.ReportMetric(float64(hold.Nanoseconds())/float64(b.N), "lock-ns/op")
	b.ReportMetric(float64(totalReads)/elapsed.Seconds(), "TCP_INFO/s")
	b.ReportMetric(1000*float64(totalReads)/float64(b.N), "TCP_INFO/kop")
	b.ReportMetric(float64(comparisons)/float64(b.N), "RTT-checks/op")
	b.ReportMetric(float64(stale)/float64(b.N), "stale-RTT/op")
	b.ReportMetric(float64(invalid)/float64(b.N), "invalid-RTT/op")
	n := min(sampled, len(lockSample))
	for label, values := range map[string][]int64{"choose": decisionSample[:n], "lock": lockSample[:n]} {
		slices.Sort(values)
		for _, p := range []int{50, 95, 99} {
			b.ReportMetric(float64(values[(n*p+99)/100-1]), fmt.Sprintf("%s-p%d-ns", label, p))
		}
	}
}

func setBenchmarkMuxRTT(waiter *muxQueueWaiter, rtt func(time.Time) time.Duration) {
	waiter.rtt = rtt
}
