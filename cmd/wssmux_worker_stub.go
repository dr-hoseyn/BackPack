//go:build !linux || !wssmux_rust

package cmd

import "os"

var rustWorker []byte

func openRustWorker() (*os.File, error) { return nil, os.ErrNotExist }

func workerDualStack() bool { return false }
