//go:build wssmux_rust

package cmd

import (
	_ "embed"
	"os"

	"golang.org/x/sys/unix"
)

//go:embed wssmux-worker.bin
var rustWorker []byte

// The embedded executable has the same provenance as the signed Go binary.
// Execute a sealed anonymous file, never a path from PATH or a writable cache.
func openRustWorker() (*os.File, error) {
	fd, err := unix.MemfdCreate("backpack-wssmux", unix.MFD_CLOEXEC|unix.MFD_ALLOW_SEALING)
	if err != nil {
		return nil, err
	}
	f := os.NewFile(uintptr(fd), "wssmux")
	if _, err = f.Write(rustWorker); err == nil {
		_, err = unix.FcntlInt(f.Fd(), unix.F_ADD_SEALS, unix.F_SEAL_WRITE|unix.F_SEAL_GROW|unix.F_SEAL_SHRINK|unix.F_SEAL_SEAL)
	}
	if err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}
