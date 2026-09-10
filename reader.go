package main

import "io"

// streamReader is a buffered in-order byte pipe: the reassembler feed()s
// payload chunks, the HTTP parser Read()s them. Closing signals EOF once the
// buffered bytes are drained.
type streamReader struct {
	ch   chan []byte
	quit chan struct{} // closed by the parser when it stops reading
	rem  []byte
	dead bool // set once closed or the parser has quit; further feeds are discarded
}

func newStreamReader() *streamReader {
	return &streamReader{ch: make(chan []byte, 64), quit: make(chan struct{})}
}

// feed hands a payload chunk to the parser. While the parser is alive this
// blocks when the buffer is full: libpcap delivers packets in bursts (up to a
// read timeout's worth), and dropping bytes would corrupt the stream, so
// backpressure is the right answer. Once the parser has quit the chunk is
// discarded, so the assembler is never stuck on a reader nobody drains.
//
// feed and close are only ever called from the assembler goroutine, so dead
// needs no lock.
func (s *streamReader) feed(b []byte) {
	if s.dead {
		return
	}
	// Copy: gopacket may reuse the backing array after the callback returns.
	cp := make([]byte, len(b))
	copy(cp, b)
	select {
	case s.ch <- cp:
	case <-s.quit:
		s.dead = true
	}
}

// close ends the stream: the parser sees EOF after draining what's buffered.
// Idempotent.
func (s *streamReader) close() {
	if !s.dead {
		s.dead = true
		close(s.ch)
	}
}

func (s *streamReader) Read(p []byte) (int, error) {
	if len(s.rem) == 0 {
		b, ok := <-s.ch
		if !ok {
			return 0, io.EOF
		}
		s.rem = b
	}
	n := copy(p, s.rem)
	s.rem = s.rem[n:]
	return n, nil
}
