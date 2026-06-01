package main

import (
	"encoding/base64"
	"fmt"
	"testing"
	"time"
)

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
