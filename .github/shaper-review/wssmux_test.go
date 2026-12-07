package network

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/shirou/gopsutil/v4/process"
	"github.com/xtaci/smux"
)

func BenchmarkWSMuxShaperReview(b *testing.B) {
	b.Run("SingleStream", func(b *testing.B) { benchmarkShaperEcho(b, 1) })
	b.Run("32Streams", func(b *testing.B) { benchmarkShaperEcho(b, 32) })
}

func benchmarkShaperEcho(b *testing.B, streamCount int) {
	server, client, _ := announcementPair(b, true, true)
	cfg := WSMuxSessionConfig(2, MuxSettings{
		MaxFrameSize: 32 << 10, MaxReceiveBuffer: 8 << 20, MaxStreamBuffer: 4 << 20,
	}, true)
	cfg.KeepAliveDisabled = true
	sender, err := smux.Client(WSMuxStream(server), cfg)
	if err != nil {
		b.Fatal(err)
	}
	receiver, err := smux.Server(WSMuxStream(client), cfg)
	if err != nil {
		sender.Close()
		b.Fatal(err)
	}
	var workers sync.WaitGroup
	work := make([]chan struct{}, 0, streamCount)
	defer func() {
		sender.Close()
		receiver.Close()
		for _, start := range work {
			close(start)
		}
		workers.Wait()
	}()

	type result struct {
		latency time.Duration
		err     error
	}
	const payloadSize = 128 << 10
	resultCh := make(chan result, streamCount)
	for id := range streamCount {
		out, err := sender.OpenStream()
		if err != nil {
			b.Fatal(err)
		}
		in, err := receiver.AcceptStream()
		if err != nil {
			b.Fatal(err)
		}
		deadline := time.Now().Add(60 * time.Second)
		if err := out.SetDeadline(deadline); err != nil {
			b.Fatal(err)
		}
		if err := in.SetDeadline(deadline); err != nil {
			b.Fatal(err)
		}
		start := make(chan struct{}, 1)
		work = append(work, start)
		reply := make([]byte, payloadSize)
		payload := bytes.Repeat([]byte{byte(id + 1)}, payloadSize)
		got := make([]byte, payloadSize)
		workers.Go(func() {
			defer in.Close()
			for {
				if _, err := io.ReadFull(in, reply); err != nil {
					return
				}
				if n, err := in.Write(reply); err != nil || n != len(reply) {
					return
				}
			}
		})
		workers.Go(func() {
			for range start {
				started := time.Now()
				if n, err := out.Write(payload); err != nil || n != len(payload) {
					resultCh <- result{err: fmt.Errorf("write %d of %d bytes: %v", n, len(payload), err)}
					return
				}
				if _, err := io.ReadFull(out, got); err != nil {
					resultCh <- result{err: err}
					return
				}
				if !bytes.Equal(got, payload) {
					resultCh <- result{err: fmt.Errorf("wrong echo on stream %d", id)}
					return
				}
				resultCh <- result{latency: time.Since(started)}
			}
		})
	}

	sample := func() result {
		for _, start := range work {
			start <- struct{}{}
		}
		return <-resultCh
	}
	first := sample()
	if first.err != nil {
		b.Fatal(first.err)
	}
	for range streamCount - 1 {
		if result := <-resultCh; result.err != nil {
			b.Fatal(result.err)
		}
	}
	self, err := process.NewProcess(int32(os.Getpid()))
	if err != nil {
		b.Fatal(err)
	}
	latencies := make([]time.Duration, 0, 1<<17)
	bytesPerRound := 2 * int64(streamCount) * payloadSize
	b.SetBytes(bytesPerRound)
	b.ReportAllocs()
	processStart, err := self.Times()
	if err != nil {
		b.Fatal(err)
	}
	wallStart := time.Now()
	for b.Loop() {
		for _, start := range work {
			start <- struct{}{}
		}
		for range streamCount {
			result := <-resultCh
			if result.err != nil {
				b.Fatal(result.err)
			}
			latencies = append(latencies, result.latency)
		}
	}
	wall := time.Since(wallStart).Seconds()
	processEnd, err := self.Times()
	if err != nil {
		b.Fatal(err)
	}
	cpu := processEnd.Total() - processStart.Total()
	gib := float64(bytesPerRound) * float64(b.N) / (1 << 30)
	b.ReportMetric(100*cpu/wall, "CPU-pct")
	b.ReportMetric(cpu, "CPU-s")
	b.ReportMetric(cpu/gib, "CPU-s/GiB")
	slices.Sort(latencies)
	for _, p := range []int{50, 95, 99} {
		index := (len(latencies)*p+99)/100 - 1
		b.ReportMetric(float64(latencies[index])/float64(time.Millisecond), fmt.Sprintf("p%d-ms", p))
	}
}
