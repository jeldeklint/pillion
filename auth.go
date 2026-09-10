package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

// tokenSource yields a bearer token used to authenticate outbound calls (lab
// replays, Pub/Sub publishes). metadataTokenSource implements it in
// production; tests fake it.
type tokenSource interface {
	Token(ctx context.Context) (string, error)
}

// The GCE/Cloud Run metadata endpoints that mint credentials for the instance's
// service account: a Google-signed OIDC identity token (audience-scoped, for
// calling authenticated Cloud Run services) and an OAuth2 access token (for
// Google APIs such as Pub/Sub).
const (
	metadataIdentityURL    = "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/identity"
	metadataAccessTokenURL = "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token"
)

// metadataTokenSource fetches a token from the metadata server and caches it
// until shortly before it expires. parse turns the response body into the
// token and its expiry. Safe for concurrent use by the forwarder's workers.
type metadataTokenSource struct {
	url    string
	parse  func(body []byte) (token string, expiry time.Time, err error)
	client *http.Client

	mu     sync.Mutex
	token  string
	expiry time.Time
}

// newMetadataTokenSource mints identity tokens for a fixed audience (the lab's
// URL).
func newMetadataTokenSource(audience string) *metadataTokenSource {
	return &metadataTokenSource{
		url: metadataIdentityURL + "?audience=" + url.QueryEscape(audience),
		parse: func(body []byte) (string, time.Time, error) {
			tok := strings.TrimSpace(string(body))
			return tok, jwtExpiry(tok), nil
		},
		client: &http.Client{Timeout: 5 * time.Second},
	}
}

// newMetadataAccessTokenSource mints OAuth2 access tokens for Google APIs.
func newMetadataAccessTokenSource() *metadataTokenSource {
	return &metadataTokenSource{
		url:    metadataAccessTokenURL,
		parse:  parseAccessToken,
		client: &http.Client{Timeout: 5 * time.Second},
	}
}

func parseAccessToken(body []byte) (string, time.Time, error) {
	var t struct {
		AccessToken string `json:"access_token"`
		ExpiresIn   int    `json:"expires_in"`
	}
	if err := json.Unmarshal(body, &t); err != nil || t.AccessToken == "" {
		return "", time.Time{}, fmt.Errorf("metadata access token: unexpected response %q", body)
	}
	return t.AccessToken, time.Now().Add(time.Duration(t.ExpiresIn) * time.Second), nil
}

func (m *metadataTokenSource) Token(ctx context.Context) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	// Reuse while still comfortably valid.
	if m.token != "" && time.Until(m.expiry) > time.Minute {
		return m.token, nil
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, m.url, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("Metadata-Flavor", "Google")

	resp, err := m.client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("metadata token: status %d: %s",
			resp.StatusCode, strings.TrimSpace(string(body)))
	}

	tok, exp, err := m.parse(body)
	if err != nil {
		return "", err
	}
	m.token, m.expiry = tok, exp
	return tok, nil
}

// jwtExpiry extracts the exp claim from a JWT. On any parse failure it falls
// back to 45m from now (Google ID tokens last ~1h), so a malformed-but-usable
// token still gets refreshed well before it would actually expire.
func jwtExpiry(jwt string) time.Time {
	fallback := time.Now().Add(45 * time.Minute)
	parts := strings.Split(jwt, ".")
	if len(parts) != 3 {
		return fallback
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return fallback
	}
	var claims struct {
		Exp int64 `json:"exp"`
	}
	if err := json.Unmarshal(payload, &claims); err != nil || claims.Exp == 0 {
		return fallback
	}
	return time.Unix(claims.Exp, 0)
}
