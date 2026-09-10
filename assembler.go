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
// each direction gets its own reader and parser goroutine. Capture may start
// mid-connection, so we don't try to work out which direction is
// client->server: both are parsed as request streams, and the response side
// fails to parse on its first bytes and is discarded.
type httpStreamFactory struct {
	sink RequestSink
	gaps atomic.Uint64 // connections abandoned after packet loss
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
	s := &httpStream{gaps: &f.gaps}
	for i := range s.dirs {
		s.dirs[i] = newStreamReader()
		// Parsing runs in its own goroutine so a slow parse never stalls the
		// assembler. The reader blocks until packet payloads arrive.
		go parse(s.dirs[i], f.sink)
	}
	return s
}

// parse runs the request parser over one direction of a connection and tells
// the reader when it stops, so later feeds are discarded instead of buffered.
func parse(r *streamReader, sink RequestSink) {
	defer close(r.quit)
	extractRequests(r, sink)
}

// httpStream bridges reassembled TCP payloads into one io.Reader per
// direction for the HTTP parser to consume.
type httpStream struct {
	dirs [2]*streamReader
	gaps *atomic.Uint64
}

func (s *httpStream) reader(dir reassembly.TCPFlowDirection) *streamReader {
	if dir == reassembly.TCPDirClientToServer {
		return s.dirs[0]
	}
	return s.dirs[1]
}

func (s *httpStream) Accept(_ *layers.TCP, _ gopacket.CaptureInfo, _ reassembly.TCPFlowDirection, _ reassembly.Sequence, _ *bool, _ reassembly.AssemblerContext) bool {
	return true
}

func (s *httpStream) ReassembledSG(sg reassembly.ScatterGather, _ reassembly.AssemblerContext) {
	dir, _, _, skip := sg.Info()
	r := s.reader(dir)
	if skip > 0 {
		// Bytes were lost (packet drop under load). What follows starts
		// mid-message and the parser can't resync, so abandon this direction
		// rather than risk parsing body bytes as a request. skip == -1 means we
		// joined the connection mid-stream (no SYN seen); an idle keep-alive
		// connection resumes at a request boundary, so that is worth parsing.
		if !r.dead {
			s.gaps.Add(1)
			r.close()
		}
		return
	}
	length, _ := sg.Lengths()
	if length == 0 {
		return
	}
	r.feed(sg.Fetch(length))
}

func (s *httpStream) ReassemblyComplete(_ reassembly.AssemblerContext) bool {
	for _, r := range s.dirs {
		r.close()
	}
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
