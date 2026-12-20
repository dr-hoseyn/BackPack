//go:build wssmux_rust

package cmd

import (
	"bufio"
	_ "embed"
	"fmt"
	"os"
	"unsafe"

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
	releaseWorkerPages()
	return f, nil
}

// The kernel now holds a sealed copy. Drop only complete, unmodified
// executable-backed pages of the embedded worker from the supervisor's RSS.
// Reload can fault them back in. Never discard an anonymous mapping (for
// example from an executable packer), or pages shared with other Go data.
func releaseWorkerPages() {
	page := uintptr(os.Getpagesize())
	base := uintptr(unsafe.Pointer(unsafe.SliceData(rustWorker)))
	first := (base + page - 1) &^ (page - 1)
	last := (base + uintptr(len(rustWorker))) &^ (page - 1)
	if first >= last {
		return
	}

	var exe unix.Stat_t
	if unix.Stat("/proc/self/exe", &exe) != nil {
		return
	}
	maps, err := os.Open("/proc/self/maps")
	if err != nil {
		return
	}
	defer maps.Close()
	scanner := bufio.NewScanner(maps)
	for scanner.Scan() {
		var lo, hi uintptr
		var perms, offset, dev string
		var inode uint64
		if n, _ := fmt.Sscanf(scanner.Text(), "%x-%x %s %s %s %d", &lo, &hi, &perms, &offset, &dev, &inode); n == 6 && lo <= first && hi >= last && inode == exe.Ino {
			_ = unix.Madvise(rustWorker[first-base:last-base], unix.MADV_DONTNEED)
			return
		}
	}
}

// Probe the same default socket options used by the Rust listener.
// Binding port zero avoids reserving any configured service port.
func workerDualStack() bool {
	fd, err := unix.Socket(unix.AF_INET6, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		return false
	}
	defer unix.Close(fd)
	only, err := unix.GetsockoptInt(fd, unix.IPPROTO_IPV6, unix.IPV6_V6ONLY)
	return err == nil && only == 0 && unix.Bind(fd, &unix.SockaddrInet6{}) == nil
}
