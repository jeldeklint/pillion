package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httputil"
	"strings"
	"time"
)

// pubsubPublisher publishes each captured request, as its raw HTTP/1.1 wire
// bytes, to a Pub/Sub topic. A consumer gets the request back with
// http.ReadRequest — method, target, Host, headers and body — with no schema
// to agree on.
//
// ponytail: REST + stdlib instead of cloud.google.com/go/pubsub, which drags in
// gRPC and ~40 modules for what is one authenticated POST. One publish call per
// request, no batching; batch when the drop rate at volume matters.
type pubsubPublisher struct {
	url    string // the topic's :publish endpoint
	client *http.Client
	tokens tokenSource
}

// newPubsubPublisher targets topic ("projects/<p>/topics/<t>"), authenticating
// with OAuth2 access tokens from the metadata server. The instance's service
// account needs roles/pubsub.publisher on the topic. A non-empty emulatorHost
// ("host:port", the PUBSUB_EMULATOR_HOST convention) targets a local emulator
// instead — plaintext and unauthenticated, as the official clients do.
func newPubsubPublisher(topic, emulatorHost string) *pubsubPublisher {
	p := &pubsubPublisher{
		url:    "https://pubsub.googleapis.com/v1/" + topic + ":publish",
		client: newHTTPClient(10 * time.Second),
		tokens: newMetadataAccessTokenSource(),
	}
	if emulatorHost != "" {
		p.url = "http://" + emulatorHost + "/v1/" + topic + ":publish"
		p.tokens = nil
	}
	return p
}

func (p *pubsubPublisher) Send(ctx context.Context, captured *http.Request) error {
	// DumpRequest drains and restores captured.Body, so the request stays
	// intact for any sender that runs after this one.
	wire, err := httputil.DumpRequest(captured, true)
	if err != nil {
		return err
	}
	body, _ := json.Marshal(map[string]any{
		"messages": []map[string]string{{"data": base64.StdEncoding.EncodeToString(wire)}},
	})

	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, p.url, bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	if p.tokens != nil {
		tok, err := p.tokens.Token(ctx)
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Bearer "+tok)
	}

	resp, err := p.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	msg, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("pubsub publish %s: status %d: %s",
			p.url, resp.StatusCode, strings.TrimSpace(string(msg)))
	}
	return nil
}
