package main

import (
	"encoding/base64"
	"fmt"
	"testing"
	"time"
)

func TestParseAccessToken(t *testing.T) {
	tok, exp, err := parseAccessToken([]byte(`{"access_token":"ya29.abc","expires_in":3599,"token_type":"Bearer"}`))
	if err != nil || tok != "ya29.abc" {
		t.Fatalf("got tok=%q err=%v", tok, err)
	}
	if until := time.Until(exp); until < 3590*time.Second || until > 3600*time.Second {
		t.Errorf("expiry: want ~3599s out, got %v", until)
	}
	if _, _, err := parseAccessToken([]byte(`{"error":"nope"}`)); err == nil {
		t.Error("response without access_token must be an error")
	}
}

func TestJWTExpiry(t *testing.T) {
	exp := time.Now().Add(time.Hour).Truncate(time.Second)
	payload := base64.RawURLEncoding.EncodeToString([]byte(fmt.Sprintf(`{"exp":%d}`, exp.Unix())))
	jwt := "header." + payload + ".sig"

	if got := jwtExpiry(jwt); !got.Equal(exp) {
		t.Errorf("exp: got %v, want %v", got, exp)
	}

	// Malformed tokens must yield a future fallback so we still refresh sanely.
	for _, bad := range []string{"", "not-a-jwt", "a.b", "a.!!!.c"} {
		if !jwtExpiry(bad).After(time.Now()) {
			t.Errorf("jwtExpiry(%q): fallback should be in the future", bad)
		}
	}
}
