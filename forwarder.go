package main

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// hop-by-hop headers must not be forwarded verbatim; the HTTP client sets its
// own. See RFC 7230 §6.1.
var hopByHop = map[string]bool{
	"Connection":          true,
	"Keep-Alive":          true,
	"Proxy-Authenticate":  true,
	"Proxy-Authorization": true,
	"Te":                  true,
	"Trailer":             true,
	"Transfer-Encoding":   true,
	"Upgrade":             true,
}

// Forwarder replays captured requests to the lab target, fire-and-forget,
// with bounded concurrency and drop-on-overflow so capture never blocks.
type Forwarder struct {
	base    *url.URL
	client  *http.Client
	queue   chan *http.Request
	workers int

	wg sync.WaitGroup

	// metrics (atomic): observable via logs/Cloud Monitoring later.
	dropped  atomic.Uint64
	sent     atomic.Uint64
	failed   atomic.Uint64
}

func NewForwarder(labURL string, queueSize, workers int) *Forwarder {
	base, err := url.Parse(labURL)
	if err != nil {
		panic("invalid LAB_URL: " + err.Error())
	}
	return &Forwarder{
		base:    base,
		client:  &http.Client{Timeout: 10 * time.Second},
		queue:   make(chan *http.Request, queueSize),
		workers: workers,
	}
}

// Submit implements RequestSink. Non-blocking: if the queue is full we drop
// and count, rather than stall the parser (and thus the assembler/capture).
func (f *Forwarder) Submit(req *http.Request) {
	select {
	case f.queue <- req:
	default:
		f.dropped.Add(1)
	}
}

func (f *Forwarder) Start(ctx context.Context) {
	for i := 0; i < f.workers; i++ {
		f.wg.Add(1)
		go func() {
			defer f.wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case req, ok := <-f.queue:
					if !ok {
						return
					}
					f.forward(ctx, req)
				}
			}
		}()
	}
}

// Shutdown closes the queue and waits for workers to drain (bounded by the
// passed ctx via the worker select on ctx.Done()).
func (f *Forwarder) Shutdown(ctx context.Context) {
	close(f.queue)
	done := make(chan struct{})
	go func() { f.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-ctx.Done():
	}
}

func (f *Forwarder) forward(ctx context.Context, captured *http.Request) {
	out := rewrite(ctx, captured, f.base)
	resp, err := f.client.Do(out)
	if err != nil {
		f.failed.Add(1)
		return
	}
	// Discard and close so connections are reused; we don't care about the body.
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	f.sent.Add(1)
}

func (f *Forwarder) Dropped() uint64 { return f.dropped.Load() }
func (f *Forwarder) Sent() uint64    { return f.sent.Load() }
func (f *Forwarder) Failed() uint64  { return f.failed.Load() }

// rewrite builds an outbound request to the lab target from a captured one,
// preserving method, path, query, headers, and body, while fixing host/scheme
// and stripping hop-by-hop headers. Pure function => directly unit-testable.
//
// TODO(you): decide auth handling. If lab rejects prod credentials, strip
// Authorization / Cookie here. If lab needs them, leave as-is.
func rewrite(ctx context.Context, in *http.Request, base *url.URL) *http.Request {
	u := *base
	u.Path = singleJoin(base.Path, in.URL.Path)
	u.RawQuery = in.URL.RawQuery

	var body io.Reader
	if in.Body != nil {
		// in.Body was already buffered by extractRequests; read it out so the
		// captured request stays reusable if a caller retries.
		b, _ := io.ReadAll(in.Body)
		body = bytes.NewReader(b)
	}

	out, _ := http.NewRequestWithContext(ctx, in.Method, u.String(), body)
	for k, vv := range in.Header {
		if hopByHop[http.CanonicalHeaderKey(k)] {
			continue
		}
		for _, v := range vv {
			out.Header.Add(k, v)
		}
	}
	// Host header: let the client set it from the lab URL.
	out.Host = base.Host
	return out
}

func singleJoin(a, b string) string {
	switch {
	case a == "":
		return b
	case strings.HasSuffix(a, "/") && strings.HasPrefix(b, "/"):
		return a + b[1:]
	case !strings.HasSuffix(a, "/") && !strings.HasPrefix(b, "/"):
		return a + "/" + b
	default:
		return a + b
	}
}
