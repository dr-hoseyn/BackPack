// MIT License
//
// Copyright (c) 2016-2017 xtaci
//
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files (the "Software"), to deal
// in the Software without restriction, including without limitation the rights
// to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
// copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in all
// copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
// SOFTWARE.

package smux

import (
	"errors"
	"fmt"
	"io"
	"math"
	"sync/atomic"
	"time"
)

// Config contains the settings used to create a smux session.
type Config struct {
	// Version is the smux protocol version: 1 or 2.
	Version int

	// KeepAliveDisabled disables keep-alive messages and timeout checks.
	KeepAliveDisabled bool

	// KeepAliveInterval is the interval between NOP keep-alive messages.
	KeepAliveInterval time.Duration

	// KeepAliveTimeout is the maximum time without received data before the
	// session is closed.
	KeepAliveTimeout time.Duration

	// MaxFrameSize is the maximum frame payload size sent to the peer.
	MaxFrameSize int

	// MaxReceiveBuffer is the maximum amount of data buffered across all streams.
	MaxReceiveBuffer int

	// ReadControlWhenFull allows an ordered control frame to be read when the
	// shared receive budget is exhausted. An earlier data frame still waits
	// for capacity before its payload is read.
	ReadControlWhenFull bool

	// PackSmallReceiveFrames reduces per-frame heap overhead when short
	// payloads are already queued on a stream. Receive credit remains in
	// payload bytes and a newly available payload can be read immediately.
	PackSmallReceiveFrames bool

	// AsyncWindowUpdates allows v2 reads to deliver buffered data without
	// waiting for the carrier to send the corresponding window update.
	AsyncWindowUpdates bool

	// BatchWrites combines already queued frames for a byte-stream carrier.
	// A WriteFrameBatch carrier can consume the frames without staging payloads.
	BatchWrites bool

	// Opt-in features for framed v2 sessions. Neither changes the wire format.
	PreferShortWrites bool
	GrowReceiveWindow bool

	// CompactWrites starts the framed v2 queue at 1024 requests and restores
	// the full capacity when the carrier reaches 1024 registered streams.
	// Per-stripe payload budgets still bound copies held by blocked writers.
	CompactWrites bool

	// YieldForBatch gives concurrent writers one scheduling turn before
	// sending a partially filled batch on a lightly shared v2 carrier.
	YieldForBatch bool

	// DirectBatch lets the framed v2 sender combine ready writes from
	// distinct streams without building an intermediate round-robin queue.
	DirectBatch bool

	// OwnMediumWrites lets the framed v2 sender reserve header space in
	// private payloads starting at 4 KiB, avoiding a second copy on solo writes.
	OwnMediumWrites bool

	// DelayedWrites, when provided, switches framed v2 sends between
	// direct, owned medium writes and the normal queue. Only the latter
	// may yield. Changes affect subsequent work, never payload ownership.
	DelayedWrites *atomic.Bool

	// MaxStreamBuffer is the receive-window size advertised for each stream in
	// protocol version 2.
	MaxStreamBuffer int
}

// DefaultConfig returns the default session configuration.
func DefaultConfig() *Config {
	return &Config{
		Version:           1,
		KeepAliveInterval: 10 * time.Second,
		KeepAliveTimeout:  30 * time.Second,
		MaxFrameSize:      32768,
		MaxReceiveBuffer:  4194304,
		MaxStreamBuffer:   65536,
	}
}

// VerifyConfig reports whether config contains valid session settings.
func VerifyConfig(config *Config) error {
	if !(config.Version == 1 || config.Version == 2) {
		return errors.New("unsupported protocol version")
	}
	if !config.KeepAliveDisabled {
		if config.KeepAliveInterval == 0 {
			return errors.New("keep-alive interval must be positive")
		}
		if config.KeepAliveTimeout < config.KeepAliveInterval {
			return fmt.Errorf("keep-alive timeout must be larger than keep-alive interval")
		}
	}
	if config.MaxFrameSize <= 0 {
		return errors.New("max frame size must be positive")
	}
	if config.MaxFrameSize > 65535 {
		return errors.New("max frame size must not be larger than 65535")
	}
	if config.MaxReceiveBuffer <= 0 {
		return errors.New("max receive buffer must be positive")
	}
	if config.MaxReceiveBuffer > math.MaxInt32 {
		return errors.New("max receive buffer cannot be larger than 2147483647")
	}
	if config.MaxStreamBuffer <= 0 {
		return errors.New("max stream buffer must be positive")
	}
	if config.MaxStreamBuffer > config.MaxReceiveBuffer {
		return errors.New("max stream buffer must not be larger than max receive buffer")
	}
	if config.MaxStreamBuffer > math.MaxInt32 {
		return errors.New("max stream buffer cannot be larger than 2147483647")
	}
	return nil
}

// Server initializes a new server-side session over conn.
func Server(conn io.ReadWriteCloser, config *Config) (*Session, error) {
	if config == nil {
		config = DefaultConfig()
	}
	if err := VerifyConfig(config); err != nil {
		return nil, err
	}
	return newSession(config, conn, false), nil
}

// Client initializes a new client-side session over conn.
func Client(conn io.ReadWriteCloser, config *Config) (*Session, error) {
	if config == nil {
		config = DefaultConfig()
	}

	if err := VerifyConfig(config); err != nil {
		return nil, err
	}
	return newSession(config, conn, true), nil
}
