package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

type lastSink struct{ req *http.Request }

func (s *lastSink) Submit(r *http.Request) { s.req = r }

// A captured request must land on the topic as its exact HTTP/1.1 wire bytes,
// so a consumer gets it back with http.ReadRequest — method, target, host,
// headers and body intact — for both framing styles capture produces. The
// publish must carry the access token, and must not consume the captured body
// (the HTTP replayer may run after it).
func TestPubsubPublisher_RoundTripsRawRequest(t *testing.T) {
	cases := map[string]string{
		"content-length": "POST /api/things?q=42 HTTP/1.1\r\nHost: prod:8080\r\nContent-Length: 7\r\nX-Custom: keep-me\r\n\r\npayload",
		"chunked":        "POST /api/things?q=42 HTTP/1.1\r\nHost: prod:8080\r\nTransfer-Encoding: chunked\r\nX-Custom: keep-me\r\n\r\n3\r\npay\r\n4\r\nload\r\n0\r\n\r\n",
	}
	for name, raw := range cases {
		t.Run(name, func(t *testing.T) {
			var gotPath, gotAuth string
			var got struct{ Messages []struct{ Data string } }
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				gotPath, gotAuth = r.URL.Path, r.Header.Get("Authorization")
				_ = json.NewDecoder(r.Body).Decode(&got)
				_, _ = io.WriteString(w, `{"messageIds":["1"]}`)
			}))
			defer srv.Close()

			p := newPubsubPublisher("projects/p/topics/t", "")
			p.url = srv.URL + "/v1/projects/p/topics/t:publish"
			p.tokens = fakeTokenSource{tok: "tok-123"}

			// Shape the request exactly as capture does: parsed off the wire, body buffered.
			sink := &lastSink{}
			extractRequests(strings.NewReader(raw), sink)
			captured := sink.req

			if err := p.Send(context.Background(), captured); err != nil {
				t.Fatal(err)
			}
			if gotPath != "/v1/projects/p/topics/t:publish" {
				t.Errorf("publish path: got %q", gotPath)
			}
			if gotAuth != "Bearer tok-123" {
				t.Errorf("Authorization: got %q", gotAuth)
			}
			if len(got.Messages) != 1 {
				t.Fatalf("want 1 message, got %d", len(got.Messages))
			}
			wire, err := base64.StdEncoding.DecodeString(got.Messages[0].Data)
			if err != nil {
				t.Fatal(err)
			}
			back, err := http.ReadRequest(bufio.NewReader(bytes.NewReader(wire)))
			if err != nil {
				t.Fatalf("consumer can't parse message: %v\n%s", err, wire)
			}
			if back.Method != "POST" || back.RequestURI != "/api/things?q=42" || back.Host != "prod:8080" {
				t.Errorf("request line/host: got %s %s host=%s", back.Method, back.RequestURI, back.Host)
			}
			if back.Header.Get("X-Custom") != "keep-me" {
				t.Error("header dropped")
			}
			if b, _ := io.ReadAll(back.Body); string(b) != "payload" {
				t.Errorf("body: got %q", b)
			}
			if b, _ := io.ReadAll(captured.Body); string(b) != "payload" {
				t.Error("publish consumed the captured body")
			}
		})
	}
}

// A rejected publish (bad topic, missing IAM) must surface as an error carrying
// the status and Pub/Sub's message, so the forwarder can log it.
func TestPubsubPublisher_ErrorsOnRejectedPublish(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, `{"error":{"message":"User not authorized"}}`, http.StatusForbidden)
	}))
	defer srv.Close()

	// Emulator mode: plaintext to host:port, no token.
	p := newPubsubPublisher("projects/p/topics/t", strings.TrimPrefix(srv.URL, "http://"))

	err := p.Send(context.Background(), mustReq(t, "GET", "http://prod/x", ""))
	if err == nil || !strings.Contains(err.Error(), "403") || !strings.Contains(err.Error(), "not authorized") {
		t.Errorf("want 403 error with server message, got %v", err)
	}
}
