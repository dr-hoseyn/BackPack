#!/usr/bin/env python3
"""Extend the pinned I/O fixture in scratch copies of the test package."""

import sys
from pathlib import Path

source, destination = map(Path, sys.argv[1:])
fixture = source.read_text()


def insert(before, after):
    global fixture
    if fixture.count(before) != 1:
        raise ValueError(f"expected a single fixture anchor: {before!r}")
    fixture = fixture.replace(before, after)


insert("type ioProfileResult struct {", """type ioHeapStats struct {
	HeapAlloc uint64
	HeapInuse uint64
	HeapIdle uint64
	HeapReleased uint64
	HeapObjects uint64
	TotalAlloc uint64
	NumGC uint32
	NumForcedGC uint32
	NextGC uint64
}

func ioHeap(m *runtime.MemStats) ioHeapStats {
	return ioHeapStats{
		HeapAlloc: m.HeapAlloc, HeapInuse: m.HeapInuse, HeapIdle: m.HeapIdle,
		HeapReleased: m.HeapReleased, HeapObjects: m.HeapObjects,
		TotalAlloc: m.TotalAlloc, NumGC: m.NumGC, NumForcedGC: m.NumForcedGC, NextGC: m.NextGC,
	}
}

type ioProfileResult struct {
	MemProfileRate int `json:"mem_profile_rate"`
	Before ioHeapStats `json:"before"`
	End ioHeapStats `json:"end"`
	GC1 ioHeapStats `json:"gc1"`
	Snapshot ioHeapStats `json:"snapshot"`""")

insert("cpu := func(a, b unix.Timeval)", """fmt.Println("IO_MEASURED")
	next(in, "collect")
	runtime.GC()
	var firstGC, snapshot runtime.MemStats
	runtime.ReadMemStats(&firstGC)
	fmt.Println("IO_GC1")
	next(in, "snapshot")
	snapshot = firstGC
	if os.Getenv("BP_HEAP_COHORT") == "aged" {
		runtime.GC()
		runtime.ReadMemStats(&snapshot)
	}
	fmt.Println("IO_SNAPSHOT")
	next(in, "profile")
	if os.Getenv("BP_HEAP_COHORT") != "control" {
		f, err := os.Create(filepath.Join(dir, role+"-heap.pb.gz"))
		if err != nil {
			t.Fatal(err)
		}
		writeErr := pprof.WriteHeapProfile(f)
		closeErr := f.Close()
		if writeErr != nil || closeErr != nil {
			t.Fatalf("write heap profile: %v / %v", writeErr, closeErr)
		}
	}
	cpu := func(a, b unix.Timeval)""")

insert("Role: role, UserCPU:", """MemProfileRate: runtime.MemProfileRate,
		Before: ioHeap(&before), End: ioHeap(&after), GC1: ioHeap(&firstGC), Snapshot: ioHeap(&snapshot),
		Role: role, UserCPU:""")

insert('input, err := cmd.StdinPipe()', """if rate := os.Getenv("BP_HEAP_PROFILE_RATE"); rate != "" {
		debug := os.Getenv("GODEBUG")
		if debug != "" {
			debug += ","
		}
		cmd.Env = append(cmd.Env, "GODEBUG="+debug+"memprofilerate="+rate)
	}
	input, err := cmd.StdinPipe()""")

insert('clientPeer.send(t, "end")\n\tpeerData', """clientPeer.send(t, "end")
	for _, peer := range []ioProfilingPeer{serverPeer, clientPeer} {
		peer.next(t, "IO_MEASURED")
	}
	serverPeer.send(t, "collect")
	clientPeer.send(t, "collect")
	for _, peer := range []ioProfilingPeer{serverPeer, clientPeer} {
		peer.next(t, "IO_GC1")
	}
	serverPeer.send(t, "snapshot")
	clientPeer.send(t, "snapshot")
	for _, peer := range []ioProfilingPeer{serverPeer, clientPeer} {
		peer.next(t, "IO_SNAPSHOT")
	}
	serverPeer.send(t, "profile")
	clientPeer.send(t, "profile")
	peerData""")

insert('"mode": mode, "traffic": traffic,', '"cohort": os.Getenv("BP_HEAP_COHORT"), "mode": mode, "traffic": traffic,')
destination.write_text(fixture)
