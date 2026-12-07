// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package websocket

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
