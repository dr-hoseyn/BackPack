package network

import "testing"

func TestMuxBatchProgress(t *testing.T) {
	m := new(MuxWriteProgress)
	var a, b int
	defer m.Watch(1, func() { a++ })()
	defer m.Watch(3, func() { b++ })()
	batch := []byte{2, 4, 0, 0, 1, 0, 0, 0, 2, 2, 1, 0, 3, 0, 0, 0, 42, 2, 2, 1, 0, 1, 0, 0, 0, 43}
	m.wrote(batch, len(batch)-1)
	if a != 0 || b != 1 {
		t.Fatalf("partial %d %d", a, b)
	}
	m.wrote(batch, len(batch))
	m.wrote(batch[8:16], 9)
	if a != 1 || b != 3 {
		t.Fatalf("complete %d %d", a, b)
	}
}
