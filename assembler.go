package main

import (
	"bufio"
	"bytes"
	"io"
	"net/http"
	"sync/atomic"

	"github.com/google/gopacket"
	"github.com/google/gopacket/layers"
	"github.com/google/gopacket/reassembly"
)

// httpStreamFactory creates one stream per TCP connection. gopacket's
// reassembly delivers both directions of a connection to the same Stream, so
// each direction gets its own reader and parser goroutine, created when its
// first bytes arrive. Capture may start mid-connection, so we don't try to
// work out which direction is client->server: both are parsed as request
// streams, and the response side fails to parse on its first bytes and is
// discarded from then on.
type httpStreamFactory struct {
	sink RequestSink
	gaps atomic.Uint64 // connection directions abandoned after packet loss
}

// RequestSink receives fully-parsed requests with bodies already buffered.
// Forwarder implements it; tests use a fake.
type RequestSink interface {
	Submit(*http.Request)
}

func NewHTTPStreamFactory(sink RequestSink) *httpStreamFactory {
	return &httpStreamFactory{sink: sink}
}

// Gaps reports how many connection directions were abandoned because the
// kernel dropped packets out of them.
func (f *httpStreamFactory) Gaps() uint64 { return f.gaps.Load() }

func (f *httpStreamFactory) New(_, _ gopacket.Flow, _ *layers.TCP, _ reassembly.AssemblerContext) reassembly.Stream {
	return &httpStream{sink: f.sink, gaps: &f.gaps}
}

// parse runs the request parser over one direction of a connection and tells
// the reader when it stops, so later feeds are discarded instead of buffered.
// It also frees whatever it left unread: on the response side that is the
// rest of the first response, and if the connection was closed under it,
// nobody else will.
func parse(r *streamReader, sink RequestSink) {
	extractRequests(r, sink)
	close(r.quit)
	r.drain()
}

// httpStream bridges reassembled TCP payloads into one io.Reader per
// direction for the HTTP parser to consume. Readers and their parser
// goroutines are created on a direction's first bytes and dropped as soon as
// the direction is dead, so a connection lingering in the assembler's pool
// (gopacket keeps a closed one around until both sides have ended or the idle
// flush, and even makes a stream for the stray final ACK) costs two booleans,
// not buffers.
type httpStream struct {
	sink RequestSink
	gaps *atomic.Uint64
	dirs [2]*streamReader // indexed by dirIndex; nil before the first bytes and after death
	dead [2]bool          // parser gone: response side, gap, or connection ended
}

func dirIndex(dir reassembly.TCPFlowDirection) int {
	if dir == reassembly.TCPDirClientToServer {
		return 0
	}
	return 1
}

// Accept lets the assembler do its full job for a direction someone is still
// parsing. Once that direction is dead nobody wants the bytes, so only
// in-order segments are accepted: they are delivered and dropped, and the FIN
// among them still completes the connection. Anything out of order is refused
// outright, otherwise a single lost packet makes the assembler queue every
// later segment of that direction in pages until the idle flush — under load,
// most of the traffic on the wire.
func (s *httpStream) Accept(tcp *layers.TCP, _ gopacket.CaptureInfo, dir reassembly.TCPFlowDirection, nextSeq reassembly.Sequence, _ *bool, _ reassembly.AssemblerContext) bool {
	if !s.dead[dirIndex(dir)] {
		return true
	}
	return nextSeq < 0 || nextSeq.Difference(reassembly.Sequence(tcp.Seq)) <= 0
}

func (s *httpStream) ReassembledSG(sg reassembly.ScatterGather, _ reassembly.AssemblerContext) {
	dir, _, end, skip := sg.Info()
	i := dirIndex(dir)
	switch {
	case s.dead[i]:
		// Delivered only so the connection can complete; nobody reads it.
	case skip > 0:
		// Bytes were lost (packet drop under load). What follows starts
		// mid-message and the parser can't resync, so abandon this direction
		// rather than risk parsing body bytes as a request. skip == -1 means we
		// joined the connection mid-stream (no SYN seen); an idle keep-alive
		// connection resumes at a request boundary, so that is worth parsing.
		s.gaps.Add(1)
		s.kill(i)
	default:
		if length, _ := sg.Lengths(); length > 0 {
			if s.dirs[i] == nil {
				s.dirs[i] = newStreamReader()
				// Parsing runs in its own goroutine so a slow parse never
				// stalls the assembler. The reader blocks until bytes arrive.
				go parse(s.dirs[i], s.sink)
			}
			s.dirs[i].feed(sg.Fetch(length))
			if s.dirs[i].dead {
				s.kill(i) // the parser has quit: it was the response side
			}
		}
	}
	if end {
		// FIN or RST in either direction: no more requests are coming and the
		// response side is ignored anyway. Release both parsers now instead of
		// when (or if) the other side also ends — after a one-sided RST it never
		// does, and the connection sits in the pool until the idle flush.
		s.kill(0)
		s.kill(1)
	}
}

// kill ends a direction: a live parser drains what's buffered and exits, and
// the stream forgets the reader so none of its bytes stay reachable while the
// connection lingers.
func (s *httpStream) kill(i int) {
	if r := s.dirs[i]; r != nil {
		r.close()
		s.dirs[i] = nil
	}
	s.dead[i] = true
}

func (s *httpStream) ReassemblyComplete(_ reassembly.AssemblerContext) bool {
	s.kill(0)
	s.kill(1)
	return true // remove from pool
}

// extractRequests is the testable core: read sequential HTTP/1.1 requests from
// a stream, buffering each body, draining it so the next request parses
// correctly, and submitting to the sink. Returns when the reader is exhausted
// or the stream stops looking like requests (e.g. it's the response side).
//
// This function has NO dependency on gopacket or the network — tests drive it
// with bytes.Reader / io.Pipe.
func extractRequests(r io.Reader, sink RequestSink) {
	br := bufio.NewReader(r)
	for {
		req, err := http.ReadRequest(br)
		if err != nil {
			// io.EOF, ErrUnexpectedEOF (truncated capture), or a parse error
			// on a non-HTTP stream (e.g. the server->client direction).
			return
		}

		// Buffer the body fully. This both (a) gives us a replayable body and
		// (b) advances the reader past this request so the next ReadRequest in
		// a keep-alive connection starts at the right offset. http.ReadRequest
		// handles chunked transfer-encoding transparently here.
		var buf bytes.Buffer
		if req.Body != nil {
			_, _ = io.Copy(&buf, req.Body)
			_ = req.Body.Close()
		}
		req.Body = io.NopCloser(bytes.NewReader(buf.Bytes()))
		req.ContentLength = int64(buf.Len())

		sink.Submit(req)
	}
}
