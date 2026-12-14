package mptcpmux

import (
	"encoding/binary"
	"net"
	"os"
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
		paths[0] != (Path{RTT: 22500, Lost: 2, InFlight: 13, Retransmits: 3, Retrans: 88}) {
		t.Fatal(paths, err)
	}
	b[headerSize] = 1
	paths, err = parsePathsInto(b[:], scratch[:0:1])
	if err != nil || len(paths) != 2 || paths[0] != (Path{}) {
		t.Fatal(paths, err)
	}
}

func TestMPTCPMuxFullInfoOnLoopback(t *testing.T) {
	if os.Getenv("BP_REQUIRE_MPTCP") != "1" {
		t.Skip("requires MPTCP and Linux >=6.5")
	}
	var lc net.ListenConfig
	lc.SetMultipathTCP(true)
	l, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if err = CheckListener(l); err != nil {
		t.Fatal(err)
	}
	var d net.Dialer
	d.SetMultipathTCP(true)
	a, err := d.DialContext(t.Context(), "tcp", l.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	b, err := l.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	for _, c := range []net.Conn{a, b} {
		tcp := c.(*net.TCPConn)
		paths, err := Inspect(tcp)
		if err != nil || len(paths) != 1 || !paths[0].Identified || paths[0].CWND == 0 {
			t.Fatal(paths, err)
		}
		cc, err := configureCC(tcp, "reno")
		if err != nil || cc != "reno" {
			t.Fatal(cc, err)
		}
		t.Logf("cc=%s subflows=%+v", cc, paths)
	}
}

func TestMPTCPMuxRejectsCorruptFullInfo(t *testing.T) {
	var h [56]byte
	var ids [maxPaths]uint32
	var records [maxPaths][fullRecord]byte
	o := binary.NativeEndian
	for i, v := range []uint32{fullRecord, fullRecord, 264, 4, 2, maxPaths} {
		o.PutUint32(h[i*4:], v)
	}
	o.PutUint32(h[48:], 2)
	records[0][0], records[1][0] = 1, 1
	if _, err := parseFull(h[:], &ids, &records); err == nil {
		t.Fatal("duplicate id")
	}
	ids[1] = 7
	for _, i := range []int{0, 4, 8, 12, 16, 48} {
		bad := h
		o.PutUint32(bad[i:], 0)
		if _, err := parseFull(bad[:], &ids, &records); err == nil {
			t.Fatal(i)
		}
	}
	if _, err := parseFull(h[:51], &ids, &records); err == nil {
		t.Fatal("short header")
	}
	o.PutUint32(h[16:], maxPaths+1)
	if _, err := parseFull(h[:], &ids, &records); err == nil {
		t.Fatal("oversized array")
	}
}
