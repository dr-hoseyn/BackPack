package main

import (
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"

	"github.com/google/pprof/profile"
)

type location struct {
	Function string `json:"function"`
	File     string `json:"file"`
	Line     int64  `json:"line"`
}

type amount struct {
	Component string           `json:"component"`
	Detail    string           `json:"detail"`
	Location  location         `json:"location"`
	Values    map[string]int64 `json:"values"`
}

type total struct {
	Component string                      `json:"component"`
	Values    map[string]int64            `json:"values"`
	ByDetail  map[string]map[string]int64 `json:"by_detail"`
}

var components = []string{"relay", "carrier", "tls", "websocket", "smux", "runtime", "unclassified", "instrumentation"}

func frames(s *profile.Sample) []location {
	var out []location
	for _, loc := range s.Location {
		for _, line := range loc.Line {
			if line.Function != nil {
				out = append(out, location{line.Function.Name, line.Function.Filename, line.Line})
			}
		}
	}
	return out
}
func has(stack []location, pieces ...string) bool {
	for _, f := range stack {
		for _, piece := range pieces {
			if strings.Contains(f.Function, piece) {
				return true
			}
		}
	}
	return false
}

func classify(stack []location) (component, detail string, owner location) {
	if len(stack) == 0 {
		return "unclassified", "unknown", location{}
	}
	leaf := stack[0]
	if has(stack, "runtime/pprof.", "net/http/pprof.", "TestWSSMuxIOPeer.func") {
		return "instrumentation", "profiler", leaf
	}
	if has(stack[:1], "Syscall6", "syscall.syscall", "syscall.RawSyscall", "syscall.Syscall") {
		direction := ""
		if has(stack, "syscall.read", "syscall.Read", "syscall.recvfrom", "syscall.Recvfrom") {
			direction = "read"
		}
		if has(stack, "syscall.write", "syscall.Write", "syscall.sendto", "syscall.Sendto") {
			direction = "write"
		}
		if direction != "" {
			for _, f := range stack {
				switch {
				case has([]location{f}, "crypto/tls.", "refraction-networking/utls.", "gorilla/websocket.", "network.(*muxUpgradeConn)"):
					return "carrier", direction, leaf
				case has([]location{f}, "handlers.copyBuffered", "handlers.writeAll", "handlers.splice"):
					return "relay", "socket_" + direction, leaf
				}
			}
		}
		return "unclassified", "unassigned_syscall", leaf
	}
	if has(stack[:1], "gcmAesEnc", "gcmAesDec", "gcmAesGCM", "gcmAesX", "gcmEnc", "gcmDec") {
		detail := "aes_gcm_other"
		if has(stack[:1], "Enc") {
			detail = "aes_gcm_encrypt"
		}
		if has(stack[:1], "Dec") {
			detail = "aes_gcm_decrypt"
		}
		return "tls", detail, leaf
	}
	if has(stack[:1], "websocket.maskBytes") {
		return "websocket", "masking", leaf
	}
	// Samples of runtime work do not become component CPU merely because a
	// component was higher in the same stack. Copies and allocations inherit
	// from the nearest recognizable caller.
	if strings.HasPrefix(leaf.Function, "runtime.") && !has(stack[:1], "runtime.memmove", "runtime.slicecopy", "runtime.memclrNoHeapPointers", "runtime.mallocgc", "runtime.newobject", "runtime.growslice", "runtime.makeslice", "runtime.convT") {
		return "runtime", "runtime", leaf
	}
	for _, f := range stack {
		name := f.Function
		switch {
		case has([]location{f}, "crypto/tls.", "refraction-networking/utls."):
			detail := "protocol_other"
			if has(stack, "writeRecordLocked", "halfConn).encrypt", "Conn).Write") {
				detail = "record_write"
			}
			if has(stack, "readRecordOrCCS", "readFromUntil", "halfConn).decrypt", "Conn).Read") {
				detail = "record_read"
			}
			if has(stack, "Handshake", "handshake") {
				detail = "handshake"
			}
			return "tls", detail, f
		case strings.Contains(name, "crypto/") && has(stack, "crypto/tls.", "refraction-networking/utls."):
			return "tls", "crypto_other", f
		case has([]location{f}, "gorilla/websocket.", "network.(*webSocketStream)"):
			detail := "stream"
			switch {
			case has(stack, ".NextReader"):
				detail = "next_reader"
			case has(stack, ".NextWriter"):
				detail = "next_writer"
			case has(stack, "messageWriter", "WriteMessage", "WriteBuffers"):
				detail = "frame_write"
			case has(stack, "messageReader", "advanceFrame"):
				detail = "frame_read"
			}
			return "websocket", detail, f
		case strings.Contains(name, "xtaci/smux."):
			return "smux", "stream_or_session", f
		case has([]location{f}, "handlers.copyBuffered", "handlers.writeAll", "handlers.transferDataFramed", "handlers.init.", "handlers.(*relayCopyBuffer)", "handlers.newMuxRelayCopyBuffer"):
			return "relay", "buffer_or_copy", f
		case has([]location{f}, "network.(*muxUpgradeConn)", "network.(*streamDeadlineConn)", "network.(*muxVectorSocket)", "network.(*muxSocket)"):
			return "carrier", "io_adapter", f
		}
	}
	return "unclassified", "unassigned", leaf
}
func parse(name string) *profile.Profile {
	f, err := os.Open(name)
	if err != nil {
		log.Fatal(err)
	}
	defer f.Close()
	p, err := profile.Parse(f)
	if err != nil {
		log.Fatal(err)
	}
	return p
}
func write(name string, p *profile.Profile) {
	f, err := os.Create(name)
	if err != nil {
		log.Fatal(err)
	}
	if err := p.Write(f); err != nil {
		log.Fatal(err)
	}
	if err := f.Close(); err != nil {
		log.Fatal(err)
	}
}
func add(values map[string]int64, st []*profile.ValueType, count []int64) {
	for i, t := range st {
		values[t.Type] += count[i]
	}
}
func partition(p *profile.Profile, dir, prefix string) {
	buckets := map[string][]*profile.Sample{}
	totals := map[string]*total{}
	hotspots := map[string]*amount{}
	copies := map[string]*amount{}
	all := map[string]int64{}
	for _, component := range components {
		totals[component] = &total{component, map[string]int64{}, map[string]map[string]int64{}}
	}
	for _, sample := range p.Sample {
		stack := frames(sample)
		component, detail, owner := classify(stack)
		buckets[component] = append(buckets[component], sample)
		add(all, p.SampleType, sample.Value)
		t := totals[component]
		add(t.Values, p.SampleType, sample.Value)
		if t.ByDetail[detail] == nil {
			t.ByDetail[detail] = map[string]int64{}
		}
		add(t.ByDetail[detail], p.SampleType, sample.Value)
		var leaf location
		if len(stack) > 0 {
			leaf = stack[0]
		}
		if leaf.Function != "" {
			key := fmt.Sprintf("%s:%s:%d", component, leaf.Function, leaf.Line)
			if hotspots[key] == nil {
				hotspots[key] = &amount{component, detail, leaf, map[string]int64{}}
			}
			add(hotspots[key].Values, p.SampleType, sample.Value)
		}
		if has(stack[:min(1, len(stack))], "runtime.memmove", "runtime.slicecopy") {
			if len(stack) > 1 {
				owner = stack[1]
			}
			key := fmt.Sprintf("%s:%s:%d", component, owner.Function, owner.Line)
			if copies[key] == nil {
				copies[key] = &amount{component, detail, owner, map[string]int64{}}
			}
			add(copies[key].Values, p.SampleType, sample.Value)
		}
	}
	conserved := map[string]int64{}
	for _, component := range components {
		for key, val := range totals[component].Values {
			conserved[key] += val
		}
		layer := *p
		layer.Sample = buckets[component]
		write(filepath.Join(dir, prefix+"-"+component+".pb.gz"), &layer)
	}
	for key, total := range all {
		if conserved[key] != total {
			log.Fatalf("%s: sample value %s lost in partition", prefix, key)
		}
	}
	out := map[string]any{"totals": totals, "all": all, "leaf_hotspots": hotspots, "copy_callers": copies}
	raw, err := json.MarshalIndent(out, "", "  ")
	if err != nil {
		log.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, prefix+"-split.json"), raw, 0644); err != nil {
		log.Fatal(err)
	}
}

func main() {
	if len(os.Args) != 4 {
		log.Fatal("usage: split <kind: cpu|alloc> <run-dir> <server|client>")
	}
	kind, dir, role := os.Args[1], os.Args[2], os.Args[3]
	switch kind {
	case "cpu":
		partition(parse(filepath.Join(dir, role+"-cpu.pb")), dir, role+"-cpu")
	case "alloc":
		before := parse(filepath.Join(dir, role+"-alloc-start.pb"))
		after := parse(filepath.Join(dir, role+"-alloc-end.pb"))
		before.Scale(-1)
		delta, err := profile.Merge([]*profile.Profile{after, before})
		if err != nil {
			log.Fatal(err)
		}
		partition(delta, dir, role+"-alloc")
	default:
		log.Fatalf("unknown profile kind %q", kind)
	}
}
