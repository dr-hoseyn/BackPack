// Copyright 2016 The Gorilla WebSocket Authors. All rights reserved.  Use of
// this source code is governed by a BSD-style license that can be found in the
// LICENSE file.

//go:build !appengine
// +build !appengine

package websocket

import "encoding/binary"

const maskWordSize = 8

func maskBytes(key [4]byte, pos int, b []byte) int {
	if len(b) >= maskWordSize {
		keyWord := binary.LittleEndian.Uint32(key[:])
		shift := uint(pos&3) * 8
		keyWord = keyWord>>shift | keyWord<<(32-shift)
		mask := uint64(keyWord) | uint64(keyWord)<<32

		// Each word uses two consecutive copies of the rotated mask.
		// Process four words per iteration on full data frames.
		for len(b) >= 4*maskWordSize {
			binary.LittleEndian.PutUint64(b[:8], binary.LittleEndian.Uint64(b[:8])^mask)
			binary.LittleEndian.PutUint64(b[8:16], binary.LittleEndian.Uint64(b[8:16])^mask)
			binary.LittleEndian.PutUint64(b[16:24], binary.LittleEndian.Uint64(b[16:24])^mask)
			binary.LittleEndian.PutUint64(b[24:32], binary.LittleEndian.Uint64(b[24:32])^mask)
			b = b[4*maskWordSize:]
		}
		for len(b) >= maskWordSize {
			binary.LittleEndian.PutUint64(b[:8], binary.LittleEndian.Uint64(b[:8])^mask)
			b = b[maskWordSize:]
		}
	}
	for i := range b {
		b[i] ^= key[pos&3]
		pos++
	}

	return pos & 3
}
