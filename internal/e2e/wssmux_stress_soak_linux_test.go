package e2e

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"runtime/metrics"
	"slices"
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
	t.Cleanup(pool.close)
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

// A registration is only a candidate. Require an actual admission on the
// new port and a sequenced round trip on that same live connection.
func (pool stressSoakPool) recover(t *testing.T, entry string, trace *os.File, targets []int, cutAt time.Time, offset int64, ids map[uint64]bool, known map[int]bool, slot int, handoff *stressHandoff, done <-chan struct{}) {
	t.Helper()
	f, err := os.Open(trace.Name())
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err = f.Seek(offset, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(f)
	var pending string
	replacements := map[int]int{}
	waitWSSMuxRecoveryCondition(t, 10*time.Second, "distinct replacement WSSMux carriers", func() bool {
		for {
			line, err := reader.ReadString('\n')
			if err == io.EOF {
				pending += line
				return false
			}
			if err != nil {
				t.Fatal(err)
			}
			line, pending = pending+line, ""
			if peer, ok := strings.CutPrefix(line, "WSSMUX_CARRIER peer="); ok {
				_, raw, err := net.SplitHostPort(strings.TrimSpace(peer))
				if err != nil {
					t.Fatal(err)
				}
				port, err := strconv.Atoi(raw)
				if err != nil || port <= 0 {
					t.Fatal("invalid carrier", peer)
				}
				if known[port] {
					continue
				}
				known[port] = true
				replacements[port] = slot + len(replacements)
				t.Logf("STRESS_REGISTERED carrier=%d observed_ms=%.3f", port, float64(time.Since(cutAt))/1e6)
				if len(replacements) == len(targets) {
					return true
				}
			}
		}
	})
	replaced := time.Since(cutAt)
	var affected []int
	for i := range pool {
		if slices.Contains(targets, pool[i].carrier) {
			affected = append(affected, i)
		}
	}
	forStressSoakUsers(t, len(affected), func(j int) error {
		user := &pool[affected[j]]
		if err := user.conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
			return err
		}
		var scratch [1]byte
		n, err := user.conn.Read(scratch[:])
		if n != 0 || !stressDisconnect(err) {
			return fmt.Errorf("unexpected cut result: n=%d err=%v", n, err)
		}
		user.conn.Close()
		return user.open(entry)
	})
	pool.mapCarriers(t, trace.Name(), offset, ids)
	verify := func(users stressSoakPool) {
		for _, u := range users {
			if flow, ok := replacements[u.carrier]; ok {
				if err := wssmuxEchoWithin(u.conn, stressSegment(flow, stressSegmentSize), 3*time.Second); err != nil {
					t.Fatalf("continuation on carrier %d: %v", u.carrier, err)
				}
				t.Logf("STRESS_CONTINUATION flow=%d previous=%d replacement=%d bytes=%d verified_ms=%.3f", flow, targets[flow-slot], u.carrier, 2*stressSegmentSize, float64(time.Since(cutAt))/1e6)
				delete(replacements, u.carrier)
			}
		}
	}
	verify(pool)
	if len(replacements) > 0 {
		// A separate stream of probes can repeatedly miss a carrier used
		// exclusively by normal churn. Inspect successful churn itself.
		tick := time.NewTicker(100 * time.Millisecond)
		defer tick.Stop()
		for len(replacements) > 0 && time.Since(cutAt) < 15*time.Second {
			probes, finished := handoff.next(done, tick.C)
			if len(probes) != 0 {
				func() {
					defer probes.close()
					// These remain ordinary measured churn admissions.
					probes.mapCarriers(t, trace.Name(), offset, nil)
					verify(probes)
				}()
			}
			if finished {
				break
			}
		}
	}
	if len(replacements) > 0 {
		t.Fatalf("unverified replacement carriers %v", replacements)
	}
	t.Logf("STRESS_SOAK_RECOVERY cut_carrier=%d replacement_ms=%.3f verified_ms=%.3f restored_users=%d cuts=%d", targets[0], float64(replaced)/1e6, float64(time.Since(cutAt))/1e6, len(affected), len(targets))
}

func stressDisconnect(err error) bool {
	return errors.Is(err, io.EOF) || errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.EPIPE)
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
	profile := os.Getenv("BP_WSSMUX_STRESS_PROFILE")
	for _, path := range [][2]string{{"bpnormal", "20ms"}, {"bpvictim0", delay}} {
		args, err := stressPathArgs(path[0], path[1], loss, profile)
		if err != nil {
			t.Fatal(err)
		}
		asymmetricCommand(t, "tc", args...)
	}
	t.Logf("STRESS_SOAK_PATH phase=%d slow_one_way=%s loss=%s profile=%s", phase, delay, loss, profile)
}

func stressPathArgs(device, delay, loss, profile string) ([]string, error) {
	args := []string{"qdisc", "change", "dev", device, "root", "netem", "limit", "8192", "delay", delay}
	switch profile {
	case "", "blackout", "return-rate":
	case "jitter":
		args = append(args, "250us", "25%")
	case "reorder":
		args = append(args, "reorder", "0.1%", "25%")
	case "burst":
		args = append(args, "loss", loss, "50%")
	default:
		return nil, fmt.Errorf("unknown BP_WSSMUX_STRESS_PROFILE %q", profile)
	}
	if profile != "burst" {
		args = append(args, "loss", loss)
	}
	return append(args, "rate", "500mbit", "seed", "42"), nil
}

// Override only the specified tuples. The blackout drops outbound
// traffic, while the rate profile slows replies on an established stream.
func stressCarrierImpairment(t *testing.T, tunnel int, targets []int, profile string) func() {
	t.Helper()
	src, dst := "sport", "dport"
	label := "STRESS_BLACKOUT"
	args := []string{"qdisc", "add", "dev", "bpdrop", "root", "netem"}
	switch profile {
	case "blackout":
		args = append(args, "loss", "100%")
	case "return-rate":
		src, dst = dst, src
		label = "STRESS_RETURN_RATE"
		args = append(args, "delay", "60ms", "rate", "384kbit", "limit", "60", "seed", "42")
	default:
		t.Fatalf("unknown carrier impairment %q", profile)
	}
	asymmetricCommand(t, "ip", "link", "add", "bpdrop", "type", "ifb")
	asymmetricCommand(t, "ip", "link", "set", "bpdrop", "up")
	asymmetricCommand(t, "tc", args...)
	for _, port := range targets {
		asymmetricCommand(t, "tc", "filter", "add", "dev", "lo", "protocol", "ip", "parent", "ffff:", "prio", "1", "u32",
			"match", "ip", "protocol", "6", "0xff", "match", "ip", src, strconv.Itoa(tunnel), "0xffff",
			"match", "ip", dst, strconv.Itoa(port), "0xffff", "action", "mirred", "egress", "redirect", "dev", "bpdrop")
	}
	t.Logf("%s begin_us=%d carriers=%v", label, time.Now().UnixMicro(), targets)
	return func() {
		asymmetricCommand(t, "tc", "filter", "del", "dev", "lo", "protocol", "ip", "parent", "ffff:", "prio", "1")
		t.Logf("%s end_us=%d %s", label, time.Now().UnixMicro(), asymmetricCommand(t, "tc", "-s", "qdisc", "show", "dev", "bpdrop"))
	}
}

func TestWSSMuxStressPathProfiles(t *testing.T) {
	for _, p := range []string{"", "jitter", "reorder", "burst", "blackout", "return-rate"} {
		args, err := stressPathArgs("bpnormal", "20ms", "0.01%", p)
		if err != nil || strings.Count(strings.Join(args, " "), "loss 0.01%") != 1 {
			t.Fatalf("%s: %v %v", p, args, err)
		}
	}
	if _, err := stressPathArgs("", "", "", "bad"); err == nil {
		t.Fatal("accepted invalid profile")
	}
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

// The worker hands over ownership only after a fully verified echo.
// Limit retained sockets even if the test thread is descheduled.
type stressHandoff struct {
	active atomic.Bool
	mu     sync.Mutex
	users  stressSoakPool
}

func (h *stressHandoff) retain(c net.Conn, opened time.Time) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.active.Load() || len(h.users) >= 256 {
		return false
	}
	h.users = append(h.users, stressSoakUser{conn: c, opened: opened.UnixMicro()})
	return true
}
func (h *stressHandoff) take() stressSoakPool {
	h.mu.Lock()
	defer h.mu.Unlock()
	users := h.users
	h.users = nil
	return users
}
func (h *stressHandoff) stop() {
	h.active.Store(false)
	h.take().close()
}
func (pool stressSoakPool) close() {
	for _, user := range pool {
		if user.conn != nil {
			user.conn.Close()
		}
	}
}
func TestWSSMuxStressHandoff(t *testing.T) {
	var h stressHandoff
	h.active.Store(true)
	var traffic [8]stressTraffic
	stop := make(chan struct{})
	backend := startStressBackend(t, stop, &traffic)
	for i := range 2 {
		if i == 1 {
			h.stop()
		}
		p := runWANProbeWithHandoff(t.Context(), backend, []byte{0xfd, 1, 'x'}, nil, h.retain)
		if p.err != nil {
			t.Fatal(p.err)
		}
		if p.dial <= 0 || p.dial > p.first || p.first > p.ended.Sub(p.at) {
			t.Fatalf("invalid dial, reply or end timing: %+v", p)
		}
		peers := h.take()
		defer peers.close()
		if len(peers) != 1-i {
			t.Fatal("incorrect socket ownership")
		}
		if i == 0 {
			if err := wssmuxEchoWithin(peers[0].conn, stressSegment(0, 0), time.Second); err != nil {
				t.Fatal(err)
			}
		}
	}
	a, b := net.Pipe()
	defer b.Close()
	h.active.Store(true)
	if !h.retain(a, time.Now()) {
		t.Fatal("handoff rejected")
	}
	h.stop()
	b.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := b.Read(make([]byte, 1)); err != io.EOF {
		t.Fatalf("socket survived cleanup: %v", err)
	}
}

// Churn completion means no further handoffs can arrive. It does not mean
// the last successful batch has already been checked.
func (h *stressHandoff) next(done <-chan struct{}, tick <-chan time.Time) (stressSoakPool, bool) {
	select {
	case <-done:
		return h.take(), true
	case <-tick:
		return h.take(), false
	}
}
func TestWSSMuxStressFinalHandoff(t *testing.T) {
	var h stressHandoff
	h.active.Store(true)
	defer h.stop()
	peer, remote := net.Pipe()
	defer remote.Close()
	if !h.retain(peer, time.Now()) {
		t.Fatal("failed to retain early probe")
	}
	done := make(chan struct{})
	close(done)
	last, finished := h.next(done, nil)
	defer last.close()
	if !finished || len(last) != 1 || last[0].conn != peer {
		t.Fatal("last probe lost when churn finished")
	}
	if remaining, _ := h.next(done, nil); len(remaining) != 0 {
		t.Fatal("double handoff")
	}
}
