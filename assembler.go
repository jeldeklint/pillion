package main

import (
	"bufio"
	"bytes"
	"io"
	"net/http"

	"github.com/google/gopacket"
	"github.com/google/gopacket/layers"
	"github.com/google/gopacket/reassembly"
)

// httpStreamFactory creates a stream consumer per TCP half-connection.
// Only the client->server direction carries requests; we parse every stream
// and discard ones that yield no requests (e.g. the server->client side).
type httpStreamFactory struct {
	sink RequestSink
}

// RequestSink receives fully-parsed requests with bodies already buffered.
// Forwarder implements it; tests use a fake.
type RequestSink interface {
	Submit(*http.Request)
}

func NewHTTPStreamFactory(sink RequestSink) reassembly.StreamFactory {
	return &httpStreamFactory{sink: sink}
}

func (f *httpStreamFactory) New(netFlow, tcpFlow gopacket.Flow, _ *layers.TCP, _ reassembly.AssemblerContext) reassembly.Stream {
	s := &httpStream{
		net:    netFlow,
		tcp:    tcpFlow,
		reader: newStreamReader(),
		sink:   f.sink,
	}
	// Parsing runs in its own goroutine so a slow parse never stalls the
	// assembler. The reader blocks until packet payloads arrive.
	go s.run()
	return s
}

// httpStream bridges reassembled TCP payloads into an io.Reader the HTTP
// parser consumes.
type httpStream struct {
	net, tcp gopacket.Flow
	reader   *streamReader
	sink     RequestSink
}

func (s *httpStream) Accept(tcp *layers.TCP, _ gopacket.CaptureInfo, dir reassembly.TCPFlowDirection, _ reassembly.Sequence, _ *bool, _ reassembly.AssemblerContext) bool {
	return true
}

func (s *httpStream) ReassembledSG(sg reassembly.ScatterGather, _ reassembly.AssemblerContext) {
	length, _ := sg.Lengths()
	if length == 0 {
		return
	}
	data := sg.Fetch(length)
	s.reader.feed(data)
}

func (s *httpStream) ReassemblyComplete(_ reassembly.AssemblerContext) bool {
	s.reader.close()
	return true // remove from pool
}

func (s *httpStream) run() {
	extractRequests(s.reader, s.sink)
}

// extractRequests is the testable core: read sequential HTTP/1.1 requests from
// a stream, buffering each body, draining it so the next request parses
// correctly, and submitting to the sink. Returns when the reader is exhausted.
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
