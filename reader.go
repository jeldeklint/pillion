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
	// 16 chunks smooths libpcap's bursts; a parser keeps up in microseconds,
	// and every connection lingering in the assembler's pool pays for this.
	return &streamReader{ch: make(chan []byte, 16), quit: make(chan struct{})}
}

// feed hands a payload chunk to the parser. While the parser is alive this
// blocks when the buffer is full: libpcap delivers packets in bursts (up to a
// read timeout's worth), and dropping bytes would corrupt the stream, so
// backpressure is the right answer. Once the parser has quit, chunks are
// discarded and whatever it left unread is freed, so the assembler is never
// stuck on a reader nobody drains and a dead direction holds no bytes.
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
	}
	// The parser may have quit before or during that send; if so, nothing
	// will ever read the buffer.
	select {
	case <-s.quit:
		s.discard()
	default:
	}
}

// close ends the stream. A live parser drains what's buffered and then sees
// EOF; if the parser has already quit, whatever it left behind is freed now.
// Idempotent.
func (s *streamReader) close() {
	if s.dead {
		return
	}
	select {
	case <-s.quit:
		s.discard()
	default:
		s.dead = true
		close(s.ch)
	}
}

// discard marks the reader dead and frees the chunks a departed parser never
// read. Without this they would be held until the assembler forgets the
// connection, which after a one-sided RST is the whole idle-flush interval.
func (s *streamReader) discard() {
	s.dead = true
	s.drain()
}

// drain empties the buffer without ever blocking. Safe to run from both the
// assembler and the parser goroutine at once, on an open or closed channel.
func (s *streamReader) drain() {
	for {
		select {
		case _, ok := <-s.ch:
			if !ok {
				return
			}
		default:
			return
		}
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
