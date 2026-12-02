package transport

import (
	"fmt"
	"net"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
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

const schedulerSampleCount = 8192

type schedulerSamples struct {
	values [schedulerSampleCount]int64
	count  int
}

func (s *schedulerSamples) record(d time.Duration) {
	s.values[s.count%len(s.values)] = d.Nanoseconds()
	s.count++
}

// The benchmark workflow substitutes this for the queue mutex in temporary
// checkouts of both revisions. Production binaries use the standard mutex.
type schedulerBenchMutex struct {
	mu         sync.Mutex
	sequence   atomic.Uint64
	start      time.Time
	wait, hold schedulerSamples
}

var schedulerBenchTiming atomic.Bool

var schedulerBenchLastLock atomic.Pointer[schedulerBenchMutex]
var schedulerBenchStress atomic.Bool

func WSMuxBenchStartLockTiming() {
	schedulerBenchLastLock.Store(nil)
	schedulerBenchStress.Store(true)
	schedulerBenchTiming.Store(true)
}

func WSMuxBenchLockP99() int64 {
	schedulerBenchTiming.Store(false)
	lock := schedulerBenchLastLock.Load()
	if lock == nil {
		return -1
	}
	lock.mu.Lock()
	defer lock.mu.Unlock()
	values := lock.hold.values[:min(lock.hold.count, schedulerSampleCount)]
	if len(values) == 0 {
		return -1
	}
	slices.Sort(values)
	return values[(len(values)*99+99)/100-1]
}

func (m *schedulerBenchMutex) Lock() {
	sample := schedulerBenchTiming.Load() && m.sequence.Add(1)%31 == 0
	var waiting time.Time
	if sample {
		waiting = time.Now()
	}
	m.mu.Lock()
	if sample {
		if schedulerBenchStress.Load() {
			schedulerBenchLastLock.Store(m)
		}
		m.start = time.Now()
		m.wait.record(m.start.Sub(waiting))
	}
}

func (m *schedulerBenchMutex) TryLock() bool { return m.mu.TryLock() }

func (m *schedulerBenchMutex) Unlock() {
	if !m.start.IsZero() {
		m.hold.record(time.Since(m.start))
		m.start = time.Time{}
	}
	m.mu.Unlock()
}

var schedulerReportWork = func(*testing.B, *muxLocalQueue) {}

func reportSchedulerP99(b *testing.B, values []int64, metric string) {
	if len(values) != 0 {
		slices.Sort(values)
		b.ReportMetric(float64(values[(len(values)*99+99)/100-1]), metric)
	}
}

func BenchmarkWSMuxAdmission(b *testing.B) {
	for _, size := range []int{8, 32, 64, 128} {
		for _, scenario := range []string{"equal", "mixed"} {
			b.Run(fmt.Sprintf("%d/%s", size, scenario), func(b *testing.B) {
				benchmarkWSMuxAdmission(b, size, scenario)
			})
		}
	}
}

func benchmarkWSMuxAdmission(b *testing.B, size int, scenario string) {
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		b.Fatal(err)
	}
	defer listener.Close()

	const producers = 8
	q := newBalancedMuxLocalQueue(producers)
	waiters := make([]muxQueueWaiter, size)
	sockets := make([]benchmarkMuxSocket, size)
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
		pressure, _ := network.WSMuxPressure(&sockets[i], true)
		rtt := 40 * time.Millisecond
		if i%4 == 0 && scenario == "mixed" {
			rtt = 200 * time.Millisecond
		}
		waiters[i] = muxQueueWaiter{
			ready:    make(chan struct{}, 1),
			pressure: pressure,
			rtt:      func(time.Time) time.Duration { return rtt },
		}
		q.wait(&waiters[i])
	}

	var responses [producers]chan time.Time
	for i := range responses {
		responses[i] = make(chan time.Time, 1)
	}

	stop := make(chan struct{})
	var carrierWorkers sync.WaitGroup
	for i := range waiters {
		w := &waiters[i]
		carrierWorkers.Go(func() {
			for {
				select {
				case <-stop:
					return
				case <-w.ready:
					if local, ok := q.popFor(w); ok {
						responses[local.timeCreated] <- time.Now()
					}
					q.wait(w)
				}
			}
		})
	}

	var admissions [producers]schedulerSamples
	var before, after unix.Rusage
	var memBefore, memAfter runtime.MemStats
	var producerWorkers sync.WaitGroup
	var rejected atomic.Int32
	runtime.ReadMemStats(&memBefore)
	if err := unix.Getrusage(unix.RUSAGE_SELF, &before); err != nil {
		b.Fatal(err)
	}
	schedulerBenchTiming.Store(true)
	b.ReportAllocs()
	b.ResetTimer()
	start := time.Now()
	for id := range producers {
		producerWorkers.Go(func() {
			for i := id; i < b.N; i += producers {
				enqueued := time.Now()
				if !q.push(LocalTCPConn{timeCreated: int64(id)}, nil) {
					rejected.Add(1)
					continue
				}
				popped := <-responses[id]
				if (i/producers+id)%17 == 0 {
					admissions[id].record(popped.Sub(enqueued))
				}
			}
		})
	}
	producerWorkers.Wait()
	b.StopTimer()
	elapsed := time.Since(start)
	schedulerBenchTiming.Store(false)
	close(stop)
	carrierWorkers.Wait()
	if rejected.Load() != 0 {
		b.Fatalf("queue rejected %d admissions", rejected.Load())
	}
	if err := unix.Getrusage(unix.RUSAGE_SELF, &after); err != nil {
		b.Fatal(err)
	}
	runtime.ReadMemStats(&memAfter)

	totalReads := 0
	for i := range sockets {
		totalReads += sockets[i].reads
	}
	cpu := after.Utime.Nano() - before.Utime.Nano() + after.Stime.Nano() - before.Stime.Nano()
	b.ReportMetric(float64(cpu)/float64(b.N), "CPU-ns/op")
	b.ReportMetric(float64(totalReads)/elapsed.Seconds(), "TCP_INFO/s")
	b.ReportMetric(1000*float64(totalReads)/float64(b.N), "TCP_INFO/kop")
	b.ReportMetric(float64(memAfter.NumGC-memBefore.NumGC)/elapsed.Seconds(), "GC-cycles/s")
	b.ReportMetric(float64(memAfter.PauseTotalNs-memBefore.PauseTotalNs)/float64(b.N), "GC-pause-ns/op")

	schedulerReportWork(b, q)
	var waits []int64
	for i := range admissions {
		s := &admissions[i]
		waits = append(waits, s.values[:min(s.count, len(s.values))]...)
	}
	reportSchedulerP99(b, waits, "admission-wait-p99-ns")
	if lock, ok := any(&q.mu).(*schedulerBenchMutex); ok {
		reportSchedulerP99(b, lock.wait.values[:min(lock.wait.count, schedulerSampleCount)], "mutex-wait-p99-ns")
		reportSchedulerP99(b, lock.hold.values[:min(lock.hold.count, schedulerSampleCount)], "lock-hold-p99-ns")
	}
}
