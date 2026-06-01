package main

import (
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
)

// captureSink records submitted requests (with bodies read out) for assertions.
type captureSink struct {
	mu   sync.Mutex
	reqs []capturedReq
}

type capturedReq struct {
	method string
	path   string
	body   string
}

func (c *captureSink) Submit(r *http.Request) {
	b, _ := io.ReadAll(r.Body)
	c.mu.Lock()
	c.reqs = append(c.reqs, capturedReq{r.Method, r.URL.Path, string(b)})
	c.mu.Unlock()
}

func (c *captureSink) get() []capturedReq {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]capturedReq, len(c.reqs))
	copy(out, c.reqs)
	return out
}

// Single GET with no body.
func TestExtract_SingleGET(t *testing.T) {
	raw := "GET /hello?x=1 HTTP/1.1\r\nHost: app\r\n\r\n"
	sink := &captureSink{}
	extractRequests(strings.NewReader(raw), sink)

	got := sink.get()
	if len(got) != 1 {
		t.Fatalf("want 1 request, got %d", len(got))
	}
	if got[0].method != "GET" || got[0].path != "/hello" {
		t.Errorf("unexpected: %+v", got[0])
	}
}

// The keep-alive case: multiple requests on one stream. This is the bug
// that bites if you ReadRequest once instead of looping, or forget to drain
// the body between requests.
func TestExtract_KeepAlivePipeline(t *testing.T) {
	raw := strings.Join([]string{
		"GET /a HTTP/1.1\r\nHost: app\r\n\r\n",
		"POST /b HTTP/1.1\r\nHost: app\r\nContent-Length: 5\r\n\r\nhello",
		"GET /c HTTP/1.1\r\nHost: app\r\n\r\n",
	}, "")
	sink := &captureSink{}
	extractRequests(strings.NewReader(raw), sink)

	got := sink.get()
	if len(got) != 3 {
		t.Fatalf("want 3 requests, got %d: %+v", len(got), got)
	}
	wantPaths := []string{"/a", "/b", "/c"}
	for i, w := range wantPaths {
		if got[i].path != w {
			t.Errorf("req %d: want path %s, got %s", i, w, got[i].path)
		}
	}
	if got[1].body != "hello" {
		t.Errorf("POST body: want %q, got %q", "hello", got[1].body)
	}
}

// Chunked transfer-encoding must be dechunked transparently and not corrupt
// the following request on the same connection.
func TestExtract_ChunkedBody(t *testing.T) {
	// "Wiki" + "pedia" => "Wikipedia"
	chunked := "POST /up HTTP/1.1\r\nHost: app\r\nTransfer-Encoding: chunked\r\n\r\n" +
		"4\r\nWiki\r\n5\r\npedia\r\n0\r\n\r\n"
	next := "GET /after HTTP/1.1\r\nHost: app\r\n\r\n"
	sink := &captureSink{}
	extractRequests(strings.NewReader(chunked+next), sink)

	got := sink.get()
	if len(got) != 2 {
		t.Fatalf("want 2 requests, got %d: %+v", len(got), got)
	}
	if got[0].body != "Wikipedia" {
		t.Errorf("dechunked body: want %q, got %q", "Wikipedia", got[0].body)
	}
	if got[1].path != "/after" {
		t.Errorf("request after chunked corrupted: got path %q", got[1].path)
	}
}

// A truncated stream (snaplen too small / connection cut mid-body) must not
// panic and must stop cleanly.
func TestExtract_TruncatedStream(t *testing.T) {
	raw := "POST /x HTTP/1.1\r\nHost: app\r\nContent-Length: 100\r\n\r\nonly-partial"
	sink := &captureSink{}
	extractRequests(strings.NewReader(raw), sink) // must return, not hang/panic
	// Either 0 requests (parse failed) or 1 with a short body; both acceptable,
	// the contract is "no panic, returns".
	_ = sink.get()
}

// Non-HTTP data (e.g. the server->client direction) must be ignored without error.
func TestExtract_NonHTTP(t *testing.T) {
	sink := &captureSink{}
	extractRequests(strings.NewReader("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nhi"), sink)
	if n := len(sink.get()); n != 0 {
		t.Errorf("response stream should yield 0 requests, got %d", n)
	}
}

// Many requests across an io.Pipe to mimic streamed arrival rather than one
// buffered blob — exercises the bufio boundary handling.
func TestExtract_StreamedArrival(t *testing.T) {
	pr, pw := io.Pipe()
	sink := &captureSink{}
	done := make(chan struct{})
	go func() { extractRequests(pr, sink); close(done) }()

	for i := 0; i < 50; i++ {
		fmt.Fprintf(pw, "GET /n%d HTTP/1.1\r\nHost: app\r\n\r\n", i)
	}
	pw.Close()
	<-done

	if n := len(sink.get()); n != 50 {
		t.Errorf("want 50 requests, got %d", n)
	}
}
