package e2e

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"runtime/metrics"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

var stressSoakEcho = []byte("quiet WSSMux stream")

func stressSoakUsers(t *testing.T) int {
	t.Helper()
	raw := os.Getenv("BP_WSSMUX_STRESS_SOAK_USERS")
	if raw == "" {
		return 0
	}
	users, err := strconv.Atoi(raw)
	if err != nil || users < 128 || users > 50000 {
		t.Fatal("BP_WSSMUX_STRESS_SOAK_USERS must be between 128 and 50000")
	}
	return users
}

type stressSoakUser struct {
	conn    net.Conn
	carrier int
	opened  int64
}

type stressSoakPool []stressSoakUser

func openStressSoakUsers(t *testing.T, entry, trace string, n int) stressSoakPool {
	t.Helper()
	if n == 0 {
		return nil
	}
	pool := make(stressSoakPool, n)
	t.Cleanup(func() {
		for _, user := range pool {
			if user.conn != nil {
				user.conn.Close()
			}
		}
	})
	forStressSoakUsers(t, len(pool), func(i int) error { return pool[i].open(entry) })
	pool.mapCarriers(t, trace, 0, nil)
	t.Logf("STRESS_SOAK_READY users=%d", len(pool))
	return pool
}

func (u *stressSoakUser) open(entry string) error {
	u.opened = time.Now().UnixMicro()
	u.carrier = 0
	conn, err := net.DialTimeout("tcp", entry, 5*time.Second)
	if err != nil {
		return err
	}
	if err := wssmuxEchoWithin(conn, stressSoakEcho, 8*time.Second); err != nil {
		conn.Close()
		return err
	}
	u.conn = conn
	return nil
}

func (pool stressSoakPool) mapCarriers(t *testing.T, trace string, offset int64, ids map[uint64]bool) {
	t.Helper()
	// A live source port identifies one user on the traced
	// listener. The latest admission supersedes any earlier use of that port.
	waitWSSMuxRecoveryCondition(t, 8*time.Second, "quiet user carrier assignments", func() bool {
		assignments := make(map[int]asymmetricAdmission, len(pool))
		for _, record := range readAdmissionsAfter(t, trace, offset) {
			assignments[record.source] = record
		}
		for i := range pool {
			if pool[i].carrier != 0 {
				continue
			}
			port := pool[i].conn.LocalAddr().(*net.TCPAddr).Port
			r := assignments[port]
			if r.carrier == 0 || r.id == 0 || r.accepted < pool[i].opened-999 {
				return false
			}
			pool[i].carrier = r.carrier
			if ids != nil {
				ids[r.id] = true
			}
		}
		return true
	})
}

func (pool stressSoakPool) recover(t *testing.T, entry, trace string, carrier int, cutAt time.Time, offset int64, ids map[uint64]bool) {
	t.Helper()
	f, err := os.Open(trace)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.Seek(offset, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(f)
	waitWSSMuxRecoveryCondition(t, 10*time.Second, "replacement WSSMux carrier", func() bool {
		for {
			line, err := reader.ReadString('\n')
			if strings.HasPrefix(line, "WSSMUX_CARRIER peer=") {
				return true
			}
			if err != nil {
				if err != io.EOF {
					t.Fatal(err)
				}
				return false
			}
		}
	})
	replaced := time.Since(cutAt)
	var affected []int
	for i := range pool {
		if pool[i].carrier == carrier {
			affected = append(affected, i)
		}
	}
	probe := stressSoakPool{{}}
	if err := probe[0].open(entry); err != nil {
		t.Fatalf("fresh echo after carrier replacement: %v", err)
	}
	defer probe[0].conn.Close()
	probe.mapCarriers(t, trace, offset, ids)
	forStressSoakUsers(t, len(affected), func(j int) error {
		user := &pool[affected[j]]
		if err := user.conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
			return err
		}
		var scratch [1]byte
		_, err := user.conn.Read(scratch[:])
		if err == nil || errors.Is(err, os.ErrDeadlineExceeded) {
			return fmt.Errorf("user on the deliberately cut carrier stayed open: %v", err)
		}
		if errors.Is(err, syscall.ETIMEDOUT) {
			t.Errorf("quiet user %d on carrier %d reported a TCP timeout during recovery: %v", affected[j], carrier, err)
		}
		user.conn.Close()
		return user.open(entry)
	})
	pool.mapCarriers(t, trace, offset, ids)
	t.Logf("STRESS_SOAK_RECOVERY cut_carrier=%d replacement_ms=%.3f verified_ms=%.3f restored_users=%d",
		carrier, float64(replaced)/float64(time.Millisecond), float64(time.Since(cutAt))/float64(time.Millisecond), len(affected))
}

func (pool stressSoakPool) verify(t *testing.T) {
	t.Helper()
	if len(pool) == 0 {
		return
	}
	errs := make([]error, len(pool))
	forStressSoakUsers(t, len(pool), func(i int) error {
		errs[i] = wssmuxEchoWithin(pool[i].conn, stressSoakEcho, 8*time.Second)
		return nil
	})
	lost := make(map[int]int)
	details := make(map[int]error)
	failures := 0
	for i, err := range errs {
		if err != nil {
			carrier := pool[i].carrier
			lost[carrier]++
			details[carrier] = err
			failures++
		}
	}
	for carrier, count := range lost {
		t.Errorf("STRESS_SOAK_LOST carrier=%d users=%d last_error=%v", carrier, count, details[carrier])
	}
	t.Logf("STRESS_SOAK_COMPLETE quiet_users_verified=%d quiet_users_lost=%d", len(pool)-failures, failures)
}

func forStressSoakUsers(t *testing.T, count int, work func(int) error) {
	t.Helper()
	var next atomic.Int64
	var workers sync.WaitGroup
	errs := make(chan error, min(32, count))
	for range cap(errs) {
		workers.Go(func() {
			for {
				i := int(next.Add(1)) - 1
				if i >= count {
					return
				}
				if err := work(i); err != nil {
					errs <- fmt.Errorf("quiet user %d: %w", i, err)
					return
				}
			}
		})
	}
	workers.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}

func setStressSoakPath(t *testing.T, phase int, loss string) {
	t.Helper()
	delay := "60ms"
	if phase%2 != 0 {
		delay, loss = "40ms", "0%"
	}
	asymmetricCommand(t, "tc", "qdisc", "change", "dev", "bpnormal", "root",
		"netem", "limit", "8192", "delay", "20ms", "loss", loss, "rate", "500mbit", "seed", "42")
	asymmetricCommand(t, "tc", "qdisc", "change", "dev", "bpvictim0", "root",
		"netem", "limit", "8192", "delay", delay, "loss", loss, "rate", "500mbit", "seed", "42")
	t.Logf("STRESS_SOAK_PATH phase=%d slow_one_way=%s loss=%s", phase, delay, loss)
}

func stressSoakTCPRetransmissions(t *testing.T) uint64 {
	t.Helper()
	data, err := os.ReadFile("/proc/net/snmp")
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(string(data), "\n")
	for i := 0; i+1 < len(lines); i++ {
		if !strings.HasPrefix(lines[i], "Tcp: ") {
			continue
		}
		names, values := strings.Fields(lines[i]), strings.Fields(lines[i+1])
		if len(names) != len(values) || values[0] != "Tcp:" {
			break
		}
		for i, name := range names {
			if name == "RetransSegs" {
				total, err := strconv.ParseUint(values[i], 10, 64)
				if err != nil {
					t.Fatal(err)
				}
				return total
			}
		}
	}
	t.Fatal("TCP retransmission counter unavailable")
	return 0
}

func stressSoakRSS(t *testing.T) uint64 {
	t.Helper()
	data, err := os.ReadFile("/proc/self/statm")
	if err != nil {
		t.Fatal(err)
	}
	fields := strings.Fields(string(data))
	if len(fields) < 2 {
		t.Fatal("RSS counter unavailable")
	}
	pages, err := strconv.ParseUint(fields[1], 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	return pages * uint64(os.Getpagesize())
}

func stressSoakMetrics() []metrics.Sample {
	return []metrics.Sample{
		{Name: "/memory/classes/heap/objects:bytes"},
		{Name: "/gc/heap/allocs:bytes"},
		{Name: "/gc/heap/allocs:objects"},
		{Name: "/gc/cycles/total:gc-cycles"},
	}
}
