package main

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type fakeTokenSource struct {
	tok string
	err error
}

func (f fakeTokenSource) Token(context.Context) (string, error) { return f.tok, f.err }

func mustReq(t *testing.T, method, rawurl, body string) *http.Request {
	t.Helper()
	r, err := http.NewRequest(method, rawurl, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// rewrite must point at the lab host, keep path+query+method+body, and drop
// hop-by-hop headers while keeping the rest.
func TestRewrite_PreservesAndRetargets(t *testing.T) {
	base, _ := url.Parse("https://lab.example.com")
	in := mustReq(t, "POST", "http://prod.internal/api/v1/things?q=42", "payload")
	in.Header.Set("X-Custom", "keep-me")
	in.Header.Set("Connection", "keep-alive") // hop-by-hop, must be dropped

	out := rewrite(context.Background(), in, base)

	if out.URL.Host != "lab.example.com" {
		t.Errorf("host: got %s", out.URL.Host)
	}
	if out.URL.Path != "/api/v1/things" {
		t.Errorf("path: got %s", out.URL.Path)
	}
	if out.URL.RawQuery != "q=42" {
		t.Errorf("query: got %s", out.URL.RawQuery)
	}
	if out.Method != "POST" {
		t.Errorf("method: got %s", out.Method)
	}
	if out.Header.Get("X-Custom") != "keep-me" {
		t.Error("custom header dropped")
	}
	if out.Header.Get("Connection") != "" {
		t.Error("hop-by-hop Connection header not stripped")
	}
	b, _ := io.ReadAll(out.Body)
	if string(b) != "payload" {
		t.Errorf("body: got %q", string(b))
	}
}

// Percent-encoded path segments must survive retargeting byte-for-byte —
// re-encoding a decoded path would turn %2F into a literal "/" and change the
// request's meaning.
func TestRewrite_PreservesPercentEncoding(t *testing.T) {
	base, _ := url.Parse("https://lab.example.com")
	// %2F (encoded slash), %20 (space), and a non-ASCII byte.
	in := mustReq(t, "GET", "http://prod/files/a%2Fb/x%20y/caf%C3%A9?q=a%20b&n=%2F", "")

	out := rewrite(context.Background(), in, base)

	if got, want := out.URL.EscapedPath(), "/files/a%2Fb/x%20y/caf%C3%A9"; got != want {
		t.Errorf("escaped path: got %q, want %q", got, want)
	}
	if got, want := out.URL.RawQuery, "q=a%20b&n=%2F"; got != want {
		t.Errorf("raw query: got %q, want %q", got, want)
	}
	// The request-target on the wire must carry the encoded form.
	if got, want := out.URL.RequestURI(), "/files/a%2Fb/x%20y/caf%C3%A9?q=a%20b&n=%2F"; got != want {
		t.Errorf("request-target: got %q, want %q", got, want)
	}
}

// End-to-end through the worker pool to a test server.
func TestForwarder_DeliversToLab(t *testing.T) {
	var hits int64
	var gotPath atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath.Store(r.URL.Path)
		atomic.AddInt64(&hits, 1)
	}))
	defer srv.Close()

	f := NewForwarder(16, 4, newHTTPReplayer(srv.URL, ""))
	ctx, cancel := context.WithCancel(context.Background())
	f.Start(ctx)

	f.Submit(mustReq(t, "GET", "http://prod/echo", ""))

	// Drain.
	ctx2, c2 := context.WithTimeout(context.Background(), time.Second)
	defer c2()
	f.Shutdown(ctx2)
	cancel()

	if atomic.LoadInt64(&hits) != 1 {
		t.Fatalf("want 1 hit, got %d", hits)
	}
	if gotPath.Load() != "/echo" {
		t.Errorf("path: got %v", gotPath.Load())
	}
	if f.Sent() != 1 {
		t.Errorf("Sent metric: got %d", f.Sent())
	}
}

// The core backpressure guarantee: Submit must never block, and overflow
// must be counted as dropped rather than stalling the caller (= the parser
// = the capture loop).
func TestForwarder_DropsOnOverflow(t *testing.T) {
	// Server blocks forever so workers stay busy and the queue fills.
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-release
	}))
	defer srv.Close()
	defer close(release)

	// Tiny queue + single worker so overflow is easy to force.
	f := NewForwarder(2, 1, newHTTPReplayer(srv.URL, ""))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	f.Start(ctx)

	// Submit far more than queue+inflight can hold. Must return promptly.
	done := make(chan struct{})
	go func() {
		for i := 0; i < 1000; i++ {
			f.Submit(mustReq(t, "GET", "http://prod/x", ""))
		}
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Submit blocked: backpressure not honored (capture would stall)")
	}

	if f.Dropped() == 0 {
		t.Error("expected drops under overflow, got 0")
	}
}

// Submit is called concurrently from multiple parser goroutines; ensure no
// race and that sent+dropped accounts for everything (run with -race).
func TestForwarder_ConcurrentSubmit(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	defer srv.Close()

	f := NewForwarder(256, 8, newHTTPReplayer(srv.URL, ""))
	ctx, cancel := context.WithCancel(context.Background())
	f.Start(ctx)

	const goroutines, per = 8, 200
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < per; i++ {
				f.Submit(mustReq(t, "GET", "http://prod/y", ""))
			}
		}()
	}
	wg.Wait()

	ctx2, c2 := context.WithTimeout(context.Background(), 3*time.Second)
	defer c2()
	f.Shutdown(ctx2)
	cancel()

	total := f.Sent() + f.Dropped() + f.Failed()
	if total != goroutines*per {
		t.Errorf("accounting: sent(%d)+dropped(%d)+failed(%d)=%d, want %d",
			f.Sent(), f.Dropped(), f.Failed(), total, goroutines*per)
	}
}

// With a token source set, replays must carry the minted bearer token, and any
// Authorization captured from prod must be replaced (wrong audience + leak).
func TestForwarder_AttachesIDToken(t *testing.T) {
	var gotAuth atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth.Store(r.Header.Get("Authorization"))
	}))
	defer srv.Close()

	lab := newHTTPReplayer(srv.URL, "")
	lab.tokens = fakeTokenSource{tok: "tok-123"}
	f := NewForwarder(16, 1, lab)
	ctx, cancel := context.WithCancel(context.Background())
	f.Start(ctx)

	req := mustReq(t, "GET", "http://prod/secure", "")
	req.Header.Set("Authorization", "Bearer prod-leak") // must NOT reach the lab
	f.Submit(req)

	ctx2, c2 := context.WithTimeout(context.Background(), time.Second)
	defer c2()
	f.Shutdown(ctx2)
	cancel()

	if got := gotAuth.Load(); got != "Bearer tok-123" {
		t.Errorf("Authorization: got %v, want minted token (prod token must be replaced)", got)
	}
}

// If the token can't be minted, the request is dropped — never sent
// unauthenticated or with the captured prod credential.
func TestForwarder_TokenErrorDropsRequest(t *testing.T) {
	var hits int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt64(&hits, 1)
	}))
	defer srv.Close()

	lab := newHTTPReplayer(srv.URL, "")
	lab.tokens = fakeTokenSource{err: errors.New("metadata unavailable")}
	f := NewForwarder(16, 1, lab)
	ctx, cancel := context.WithCancel(context.Background())
	f.Start(ctx)

	f.Submit(mustReq(t, "GET", "http://prod/x", ""))

	ctx2, c2 := context.WithTimeout(context.Background(), time.Second)
	defer c2()
	f.Shutdown(ctx2)
	cancel()

	if atomic.LoadInt64(&hits) != 0 {
		t.Error("request reached the lab despite token failure")
	}
	if f.Failed() != 1 {
		t.Errorf("Failed metric: got %d, want 1", f.Failed())
	}
}

func TestSingleJoin(t *testing.T) {
	cases := []struct{ a, b, want string }{
		{"", "/x", "/x"},
		{"/base", "/x", "/base/x"},
		{"/base/", "/x", "/base/x"},
		{"/base", "x", "/base/x"},
		{"/base/", "x", "/base/x"},
	}
	for _, c := range cases {
		if got := singleJoin(c.a, c.b); got != c.want {
			t.Errorf("singleJoin(%q,%q)=%q want %q", c.a, c.b, got, c.want)
		}
	}
}

// LAB_HEADERS are set on every replay and override a captured header of the
// same name, e.g. a token the lab's edge requires.
func TestHTTPReplayer_SetsExtraHeaders(t *testing.T) {
	var got atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got.Store(r.Header.Get("bn-token") + "|" + r.Header.Get("X-Shadow"))
	}))
	defer srv.Close()

	lab := newHTTPReplayer(srv.URL, "")
	var err error
	if lab.extra, err = parseHeaders("bn-token: lab-secret\nX-Shadow: 1"); err != nil {
		t.Fatal(err)
	}
	req := mustReq(t, "GET", "http://prod/x", "")
	req.Header.Set("bn-token", "prod-value") // must be replaced, not appended to
	if err := lab.Send(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if got.Load() != "lab-secret|1" {
		t.Errorf("headers at lab: got %v, want lab-secret|1", got.Load())
	}
}

func TestParseHeaders(t *testing.T) {
	if h, err := parseHeaders("  \n"); err != nil || h != nil {
		t.Errorf("blank: got %v, %v", h, err)
	}
	h, err := parseHeaders("A: 1\nbn-token: two words \n")
	if err != nil || h.Get("a") != "1" || h.Get("BN-TOKEN") != "two words" {
		t.Errorf("got %v, %v", h, err)
	}
	if _, err := parseHeaders("no colon here"); err == nil {
		t.Error("malformed line must be an error")
	}
}
