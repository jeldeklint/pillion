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

// tokenSource yields a bearer token used to authenticate replayed requests to
// the lab. metadataTokenSource implements it in production; tests fake it.
type tokenSource interface {
	Token(ctx context.Context) (string, error)
}

// metadataIdentityURL is the GCE/Cloud Run metadata endpoint that mints a
// Google-signed OIDC identity token for the instance's service account.
const metadataIdentityURL = "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/identity"

// metadataTokenSource fetches an identity token scoped to a fixed audience (the
// lab's URL) from the metadata server and caches it until shortly before it
// expires. Safe for concurrent use by the forwarder's workers.
type metadataTokenSource struct {
	audience string
	client   *http.Client

	mu     sync.Mutex
	token  string
	expiry time.Time
}

func newMetadataTokenSource(audience string) *metadataTokenSource {
	return &metadataTokenSource{
		audience: audience,
		client:   &http.Client{Timeout: 5 * time.Second},
	}
}

func (m *metadataTokenSource) Token(ctx context.Context) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	// Reuse while still comfortably valid.
	if m.token != "" && time.Until(m.expiry) > time.Minute {
		return m.token, nil
	}

	u := metadataIdentityURL + "?audience=" + url.QueryEscape(m.audience)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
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
		return "", fmt.Errorf("metadata identity token: status %d: %s",
			resp.StatusCode, strings.TrimSpace(string(body)))
	}

	token := strings.TrimSpace(string(body))
	m.token = token
	m.expiry = jwtExpiry(token)
	return token, nil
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
