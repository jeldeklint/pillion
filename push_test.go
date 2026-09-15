package main

import (
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func pushTestServer(sink RequestSink) (*httptest.Server, *atomic.Uint64, *atomic.Uint64) {
	var received, malformed atomic.Uint64
	return httptest.NewServer(pushHandler(sink, &received, &malformed)), &received, &malformed
}

func postJSON(t *testing.T, url string, body any) *http.Response {
	t.Helper()
	b, _ := json.Marshal(body)
	resp, err := http.Post(url, "application/json", strings.NewReader(string(b)))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	return resp
}

// A push envelope carrying the wire bytes a capturing pillion published must
// come out as the same request on the forwarder, body included, and be acked.
func TestPush_ReplaysEnvelope(t *testing.T) {
	sink := chanSink{ch: make(chan *http.Request, 4)}
	srv, received, _ := pushTestServer(sink)
	defer srv.Close()

	wire := "POST /api/things?q=42 HTTP/1.1\r\nHost: prod:8080\r\nContent-Length: 7\r\nX-Custom: keep-me\r\n\r\npayload"
	env := map[string]any{"message": map[string]any{
		"data":      base64.StdEncoding.EncodeToString([]byte(wire)),
		"messageId": "1",
	}, "subscription": "projects/p/subscriptions/s"}
	if resp := postJSON(t, srv.URL, env); resp.StatusCode != http.StatusNoContent {
		t.Fatalf("status: got %d", resp.StatusCode)
	}
	req := sink.next(t)
	if req.Method != "POST" || req.URL.RequestURI() != "/api/things?q=42" || req.Host != "prod:8080" || req.Header.Get("X-Custom") != "keep-me" {
		t.Errorf("request: %s %s host=%s hdr=%v", req.Method, req.URL, req.Host, req.Header)
	}
	if b, _ := io.ReadAll(req.Body); string(b) != "payload" {
		t.Errorf("body: got %q", b)
	}
	if received.Load() != 1 {
		t.Errorf("received: got %d", received.Load())
	}
	sink.none(t)
}

// Things that aren't envelopes with a request inside (health pings, junk
// messages) are acknowledged and counted, never retried and never replayed.
func TestPush_NonEnvelopesAreAckedNotReplayed(t *testing.T) {
	sink := chanSink{ch: make(chan *http.Request, 4)}
	srv, received, malformed := pushTestServer(sink)
	defer srv.Close()

	if resp, _ := http.Get(srv.URL + "/"); resp.StatusCode != http.StatusNoContent {
		t.Errorf("GET /: got %d, want 204", resp.StatusCode)
	}
	if resp := postJSON(t, srv.URL, map[string]any{"not": "an envelope"}); resp.StatusCode != http.StatusNoContent {
		t.Errorf("junk JSON: got %d, want 204", resp.StatusCode)
	}
	junk := map[string]any{"message": map[string]any{"data": base64.StdEncoding.EncodeToString([]byte("HTTP/1.1 200 OK\r\n\r\n"))}}
	if resp := postJSON(t, srv.URL, junk); resp.StatusCode != http.StatusNoContent {
		t.Errorf("non-request payload: got %d, want 204", resp.StatusCode)
	}
	sink.none(t)
	if malformed.Load() != 2 || received.Load() != 1 {
		t.Errorf("counts: malformed=%d received=%d, want 2 and 1", malformed.Load(), received.Load())
	}
}
