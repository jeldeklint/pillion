package main

import "io"

// streamReader is an unbounded in-order byte pipe: the reassembler feed()s
// payload chunks, the HTTP parser Read()s them. Closing signals EOF once the
// buffered bytes are drained.
//
// A plain io.Pipe would block the assembler's ReassembledSG callback on the
// reader; we never want to stall reassembly, so we buffer and signal instead.
type streamReader struct {
	ch  chan []byte
	rem []byte
}

func newStreamReader() *streamReader {
	return &streamReader{ch: make(chan []byte, 64)}
}

func (s *streamReader) feed(b []byte) {
	// Copy: gopacket may reuse the backing array after the callback returns.
	cp := make([]byte, len(b))
	copy(cp, b)
	s.ch <- cp
}

func (s *streamReader) close() { close(s.ch) }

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
