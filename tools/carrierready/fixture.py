#!/usr/bin/env python3
"""Extend the pinned PR #275 fixture without changing production files."""

import sys
from pathlib import Path

path = Path(sys.argv[1])
src = path.read_text()


def insert(before, after):
    global src
    if src.count(before) != 1:
        raise ValueError(f"fixture anchor changed: {before!r}")
    src = src.replace(before, after)


insert("type ioProfileResult struct {", """type ioProfileResult struct {
	Goroutines int `json:"goroutines_at_end"`
	OpenFDs int `json:"open_fds_at_end"`
	LiveHeap uint64 `json:"live_heap_bytes"`""")
insert("cpu := func(a, b unix.Timeval)", """goroutines := runtime.NumGoroutine()
	fds, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Fatal(err)
	}
	var liveHeap uint64
	if mode == "clean" {
		fmt.Println("IO_MEASURED")
		next(in, "collect")
		runtime.GC()
		var live runtime.MemStats
		runtime.ReadMemStats(&live)
		liveHeap = live.HeapAlloc
	}
	cpu := func(a, b unix.Timeval)""")
insert("Role: role, UserCPU:", """Goroutines: goroutines, OpenFDs: len(fds)-1, LiveHeap: liveHeap,
		Role: role, UserCPU:""")
insert('clientPeer.send(t, "end")\n\tpeerData', """clientPeer.send(t, "end")
	if mode == "clean" {
		for _, peer := range []ioProfilingPeer{serverPeer, clientPeer} {
			peer.next(t, "IO_MEASURED")
		}
		serverPeer.send(t, "collect")
		clientPeer.send(t, "collect")
	}
	peerData""")
insert('"bulk_p99_ms": ioPercentile(bulk, 99),', '''"bulk_p50_ms": ioPercentile(bulk, 50), "bulk_p95_ms": ioPercentile(bulk, 95), "bulk_p99_ms": ioPercentile(bulk, 99),
		"existing_probe_p50_ms": ioPercentile(existing.duringBulk, 50), "existing_probe_p95_ms": ioPercentile(existing.duringBulk, 95),
		"fresh_probe_p50_ms": ioPercentile(fresh.duringBulk, 50), "fresh_probe_p95_ms": ioPercentile(fresh.duringBulk, 95),''')
path.write_text(src)
splitter = path.parent / "split" / "main.go"
split = splitter.read_text()
anchor = '"syscall.write", "syscall.Write", "syscall.sendto", "syscall.Sendto"'
if split.count(anchor) != 1:
    raise ValueError("the Carrier stack classifier changed")
splitter.write_text(split.replace(anchor, anchor + ', "internal/poll.(*FD).Writev", "unix.Writev"'))
