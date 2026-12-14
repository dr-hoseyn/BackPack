// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package websocket

import "io"

// WriteUncompressedBinaryBuffers sends one uncompressed binary message.
// It consumes prefix and the parts in order before returning. The count
// includes bytes accepted from parts and excludes prefix.
// Like NextWriter, this must only be called by the connection's single writer.
func (c *Conn) WriteUncompressedBinaryBuffers(prefix []byte, parts [][]byte) (int, error) {
	// Keep the writer local, as in WriteMessage's server fast path.
	var w messageWriter
	if err := c.beginMessage(&w, BinaryMessage); err != nil {
		return 0, err
	}
	if _, err := w.Write(prefix); err != nil {
		return 0, err
	}
	n := 0
	for _, part := range parts {
		written, err := w.Write(part)
		n += written
		if err != nil {
			// A failed flush has already ended the message and returned the buffer.
			return n, err
		}
	}
	return n, w.Close()
}

// BinaryFrameHeadroom is the space required before an owned payload.
const BinaryFrameHeadroom = maxFrameHeaderSize

// WriteOwnedBinary sends a single uncompressed binary message. The first
// BinaryFrameHeadroom bytes are scratch. Client masking alters the payload.
// Only the sole writer may call this method. No storage is retained or
// returned to the connection's write buffer pool.
func (c *Conn) WriteOwnedBinary(frame []byte) error {
	if len(frame) < BinaryFrameHeadroom {
		return io.ErrShortBuffer
	}
	if c.writer != nil {
		c.writer.Close()
		c.writer = nil
	}
	previous := c.writeBuf
	c.writeBuf = frame
	defer func() { c.writeBuf = previous }()
	w := messageWriter{c: c, frameType: BinaryMessage, pos: len(frame)}
	return w.flushFrame(true, nil)
}
