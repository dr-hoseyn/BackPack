//go:build wssmux_rust

package cmd

import (
	"bytes"
	"io"
	"testing"
)

func TestEmbeddedWSSMuxWorkerReload(t *testing.T) {
	original := bytes.Clone(rustWorker)
	for range 2 {
		f, err := openRustWorker()
		if err != nil {
			t.Fatal(err)
		}
		got, err := io.ReadAll(io.NewSectionReader(f, 0, int64(len(original))))
		f.Close()
		if err != nil || !bytes.Equal(got, original) {
			t.Fatalf("worker changed on reload: %v", err)
		}
	}
}
