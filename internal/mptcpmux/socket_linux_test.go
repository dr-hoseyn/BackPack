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
