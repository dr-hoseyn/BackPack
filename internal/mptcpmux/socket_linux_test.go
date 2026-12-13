package mptcpmux

import (
	"encoding/binary"
	"testing"
)

func TestOnlyEstablishedAndCompleteSubflowsCount(t *testing.T) {
	b := make([]byte, headerSize+2*recordSize)
	o := binary.NativeEndian
	o.PutUint32(b, headerSize)
	o.PutUint32(b[4:], 2)
	o.PutUint32(b[12:], recordSize)
	b[headerSize] = 2
	if _, err := parsePaths(b); err == nil {
		t.Fatal("counted pending path")
	}
	b[headerSize+recordSize] = 1
	o.PutUint64(b[len(b)-8:], 123)
	p, err := parsePaths(b)
	if err != nil || len(p) != 1 || p[0].Received != 123 {
		t.Fatal(p, err)
	}
	if _, err = parsePaths(b[:len(b)-1]); err == nil {
		t.Fatal("truncated path accepted")
	}
}

func TestPathPressureRecordsAndScratch(t *testing.T) {
	var b [headerSize + 2*recordSize]byte
	o := binary.NativeEndian
	o.PutUint32(b[:], headerSize)
	o.PutUint32(b[4:], 2)
	o.PutUint32(b[12:], recordSize)
	entry := b[headerSize+recordSize:]
	entry[0], entry[2] = 1, 3
	o.PutUint32(entry[24:], 13)
	o.PutUint32(entry[32:], 2)
	o.PutUint32(entry[68:], 22500)
	o.PutUint32(entry[100:], 88)
	scratch := make([]Path, 2)
	scratch[0].Received = 44
	paths, err := parsePathsInto(b[:], scratch)
	if err != nil || len(paths) != 1 || &paths[0] != &scratch[0] ||
		paths[0] != (Path{RTTUS: 22500, Lost: 2, Unacked: 13, Retransmits: 3, Retrans: 88}) {
		t.Fatal(paths, err)
	}
	b[headerSize] = 1
	paths, err = parsePathsInto(b[:], scratch[:0:1])
	if err != nil || len(paths) != 2 || paths[0] != (Path{}) {
		t.Fatal(paths, err)
	}
}
