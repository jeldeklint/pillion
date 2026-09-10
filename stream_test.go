package main

import (
	"net/http"
	"testing"
	"time"

	"github.com/google/gopacket"
	"github.com/google/gopacket/reassembly"
)

// fakeSG is a minimal reassembly.ScatterGather carrying one chunk.
type fakeSG struct {
	data []byte
	dir  reassembly.TCPFlowDirection
	skip int
}

func (f fakeSG) Lengths() (int, int)                  { return len(f.data), 0 }
func (f fakeSG) Fetch(n int) []byte                   { return f.data[:n] }
func (f fakeSG) KeepFrom(int)                         {}
func (f fakeSG) CaptureInfo(int) gopacket.CaptureInfo { return gopacket.CaptureInfo{} }
func (f fakeSG) Info() (reassembly.TCPFlowDirection, bool, bool, int) {
	return f.dir, false, false, f.skip
}
func (f fakeSG) Stats() reassembly.TCPAssemblyStats { return reassembly.TCPAssemblyStats{} }

type chanSink struct{ ch chan *http.Request }

func (c chanSink) Submit(r *http.Request) { c.ch <- r }

func (c chanSink) next(t *testing.T) *http.Request {
	t.Helper()
	select {
	case r := <-c.ch:
		return r
	case <-time.After(2 * time.Second):
		t.Fatal("no request submitted")
		return nil
	}
}

func (c chanSink) none(t *testing.T) {
	t.Helper()
	select {
	case r := <-c.ch:
		t.Fatalf("unexpected request submitted: %s %s", r.Method, r.URL)
	case <-time.After(100 * time.Millisecond):
	}
}

const (
	reqA = "GET /a HTTP/1.1\r\nHost: app\r\n\r\n"
	reqB = "POST /b HTTP/1.1\r\nHost: app\r\nContent-Length: 2\r\n\r\nhi"
	resp = "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"
)

func newTestStream(sink RequestSink) reassembly.Stream {
	return NewHTTPStreamFactory(sink).New(gopacket.Flow{}, gopacket.Flow{}, nil, nil)
}

// gopacket hands both directions of a connection to one Stream. Responses must
// not poison the request parser: on a keep-alive connection every request must
// come through with responses interleaved.
func TestStream_KeepAliveWithResponsesInterleaved(t *testing.T) {
	sink := chanSink{ch: make(chan *http.Request, 16)}
	s := newTestStream(sink)
	c2s, s2c := reassembly.TCPDirClientToServer, reassembly.TCPDirServerToClient

	s.ReassembledSG(fakeSG{data: []byte(reqA), dir: c2s}, nil)
	s.ReassembledSG(fakeSG{data: []byte(resp), dir: s2c}, nil)
	s.ReassembledSG(fakeSG{data: []byte(reqB), dir: c2s}, nil)
	s.ReassembledSG(fakeSG{data: []byte(resp), dir: s2c}, nil)
	s.ReassemblyComplete(nil)

	if r := sink.next(t); r.URL.Path != "/a" {
		t.Errorf("first: got %s", r.URL.Path)
	}
	if r := sink.next(t); r.URL.Path != "/b" {
		t.Errorf("second: got %s", r.URL.Path)
	}
	sink.none(t)
}

// Once a direction's parser has quit (here: the response side), feeding it
// must never block the assembler — that stalls capture for every connection
// and, on shutdown, hangs the process. Far more chunks than the reader buffers
// must go through promptly.
func TestStream_FeedNeverBlocksAfterParserQuits(t *testing.T) {
	sink := chanSink{ch: make(chan *http.Request, 16)}
	s := newTestStream(sink)

	done := make(chan struct{})
	go func() {
		for i := 0; i < 1000; i++ {
			s.ReassembledSG(fakeSG{data: []byte(resp), dir: reassembly.TCPDirServerToClient}, nil)
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("ReassembledSG blocked: capture would stall")
	}
	s.ReassemblyComplete(nil)
	sink.none(t)
}

// libpcap hands packets over in bursts (up to a read timeout's worth), so far
// more chunks than the reader buffers can arrive at once. A live parser must
// see every one of them: backpressure, never abandonment.
func TestStream_BurstLargerThanBufferIsNotLost(t *testing.T) {
	sink := chanSink{ch: make(chan *http.Request, 1024)}
	s := newTestStream(sink)
	const n = 500
	for i := 0; i < n; i++ {
		s.ReassembledSG(fakeSG{data: []byte(reqA), dir: reassembly.TCPDirClientToServer}, nil)
	}
	s.ReassemblyComplete(nil)
	for i := 0; i < n; i++ {
		sink.next(t)
	}
	sink.none(t)
}

// A known gap (lost packets) leaves the parser mid-message; that direction is
// abandoned rather than risk parsing body bytes as a request.
func TestStream_GapAbandonsDirection(t *testing.T) {
	sink := chanSink{ch: make(chan *http.Request, 16)}
	f := NewHTTPStreamFactory(sink)
	s := f.New(gopacket.Flow{}, gopacket.Flow{}, nil, nil)
	c2s := reassembly.TCPDirClientToServer

	s.ReassembledSG(fakeSG{data: []byte(reqA), dir: c2s}, nil)
	s.ReassembledSG(fakeSG{data: []byte(reqB), dir: c2s, skip: 100}, nil) // well-formed, but after a hole
	s.ReassembledSG(fakeSG{data: []byte(reqB), dir: c2s}, nil)
	s.ReassemblyComplete(nil)

	if r := sink.next(t); r.URL.Path != "/a" {
		t.Errorf("got %s", r.URL.Path)
	}
	sink.none(t)
	if f.Gaps() != 1 {
		t.Errorf("Gaps: got %d, want 1", f.Gaps())
	}
}
