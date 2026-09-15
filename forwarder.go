package main

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"log"
	"net/http"
	"net/textproto"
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

// sender delivers one captured request to a target. httpReplayer replays it to
// the lab; pubsubPublisher publishes it to a topic. Senders must leave the
// captured request (including its body) readable for the next sender.
type sender interface {
	Send(ctx context.Context, captured *http.Request) error
}

// Forwarder fans captured requests out to every configured sender,
// fire-and-forget, with bounded concurrency and drop-on-overflow so capture
// never blocks.
type Forwarder struct {
	sinks   []sender
	queue   chan *http.Request
	workers int

	wg sync.WaitGroup

	// metrics (atomic): observable via logs/Cloud Monitoring later.
	dropped atomic.Uint64
	sent    atomic.Uint64
	failed  atomic.Uint64
}

func NewForwarder(queueSize, workers int, sinks ...sender) *Forwarder {
	return &Forwarder{
		sinks:   sinks,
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

// forward hands the request to each sender in turn; it counts as sent only if
// all of them accept it.
func (f *Forwarder) forward(ctx context.Context, captured *http.Request) {
	for _, s := range f.sinks {
		if err := s.Send(ctx, captured); err != nil {
			// Log only the first failure: enough to surface a misconfigured target
			// (bad topic, missing IAM) in Cloud Run logs without spamming at volume.
			if f.failed.Add(1) == 1 {
				log.Printf("pillion: delivery failed (later failures are only counted): %v", err)
			}
			return
		}
	}
	f.sent.Add(1)
}

func (f *Forwarder) Dropped() uint64 { return f.dropped.Load() }
func (f *Forwarder) Sent() uint64    { return f.sent.Load() }
func (f *Forwarder) Failed() uint64  { return f.failed.Load() }

// httpReplayer sends captured requests to the lab target over HTTP and
// discards the responses.
type httpReplayer struct {
	base   *url.URL
	client *http.Client
	tokens tokenSource // optional: when set, replays carry a minted bearer token
	extra  http.Header // optional (LAB_HEADERS): set on every replay, overriding captured ones
}

// newHTTPReplayer targets labURL. If audience is set, every replay carries a
// Google identity token minted for it (the lab's URL) from the metadata server,
// and any Authorization captured from prod is replaced — it's wrong-audience
// for the lab and must not leak there. The lab's IAM must grant this
// instance's service account roles/run.invoker.
func newHTTPReplayer(labURL, audience string) *httpReplayer {
	base, err := url.Parse(labURL)
	if err != nil {
		panic("invalid LAB_URL: " + err.Error())
	}
	h := &httpReplayer{base: base, client: newHTTPClient(10 * time.Second)}
	if audience != "" {
		h.tokens = newMetadataTokenSource(audience)
	}
	return h
}

func (h *httpReplayer) Send(ctx context.Context, captured *http.Request) error {
	out := rewrite(ctx, captured, h.base)
	for k, vv := range h.extra {
		out.Header[k] = append([]string(nil), vv...)
	}
	if h.tokens != nil {
		// Replace any captured auth: a prod token is wrong-audience for the lab
		// and shouldn't leak there. If we can't mint one, drop rather than send
		// the request unauthenticated (or worse, with the prod credential).
		out.Header.Del("Authorization")
		tok, err := h.tokens.Token(ctx)
		if err != nil {
			return err
		}
		out.Header.Set("Authorization", "Bearer "+tok)
	}
	resp, err := h.client.Do(out)
	if err != nil {
		return err
	}
	// Discard and close so connections are reused; we don't care about the body.
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	return nil
}

// parseHeaders reads LAB_HEADERS: header lines exactly as they would appear on
// the wire ("Name: value"), one per line. Blank input means no extra headers.
func parseHeaders(s string) (http.Header, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return nil, nil
	}
	h, err := textproto.NewReader(bufio.NewReader(strings.NewReader(s + "\r\n\r\n"))).ReadMIMEHeader()
	if err != nil {
		return nil, err
	}
	return http.Header(h), nil
}

// newHTTPClient returns a client that keeps up to 64 connections per host warm.
// Go's default is 2, which with 8+ concurrent workers means most requests pay
// for a fresh TLS handshake. Raise it along with FORWARD_WORKERS past 64.
func newHTTPClient(timeout time.Duration) *http.Client {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.MaxIdleConnsPerHost = 64
	return &http.Client{Timeout: timeout, Transport: t}
}

// rewrite builds an outbound request to the lab target from a captured one,
// preserving method, path, query, headers, and body, while fixing host/scheme
// and stripping hop-by-hop headers. Pure function => directly unit-testable.
//
// Auth: when LAB_AUDIENCE is set, httpReplayer.Send replaces Authorization
// with a minted ID token for the lab. Cookies and any other captured
// credentials are still forwarded as-is — strip them here if they shouldn't
// reach the lab.
func rewrite(ctx context.Context, in *http.Request, base *url.URL) *http.Request {
	u := *base
	// Preserve the captured path's exact %xx encoding. Joining only the decoded
	// Path lets url.String() re-encode from scratch, which collapses things like
	// %2F into a literal "/" and changes the path's meaning. Carrying RawPath
	// (the escaped form) alongside Path makes String() emit the original bytes.
	u.Path = singleJoin(base.Path, in.URL.Path)
	u.RawPath = singleJoin(base.EscapedPath(), in.URL.EscapedPath())
	u.RawQuery = in.URL.RawQuery

	var body io.Reader
	if in.Body != nil {
		// in.Body was already buffered by extractRequests; read it out and put a
		// fresh reader back so the captured request stays usable by the next
		// sender.
		b, _ := io.ReadAll(in.Body)
		in.Body = io.NopCloser(bytes.NewReader(b))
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
