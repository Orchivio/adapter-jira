package adapter

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

var jwtNow = time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)

// makeJWT signs header and claims with HMAC-SHA256 under secret, whatever alg says.
func makeJWT(t *testing.T, alg, secret string, claims map[string]any) string {
	t.Helper()
	enc := func(v any) string {
		data, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		return base64.RawURLEncoding.EncodeToString(data)
	}
	signed := enc(map[string]string{"alg": alg, "typ": "JWT"}) + "." + enc(claims)
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(signed))
	return signed + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

func TestVerifyJWT(t *testing.T) {
	future, past := jwtNow.Add(time.Minute).Unix(), jwtNow.Add(-time.Minute).Unix()
	valid := makeJWT(t, "HS256", clientSecret, map[string]any{"iss": "jira", "exp": future})
	unsignedNone := strings.Join(strings.Split(makeJWT(t, "none", clientSecret, map[string]any{"exp": future}), ".")[:2], ".") + "."

	if err := verifyJWT(valid, clientSecret, jwtNow); err != nil {
		t.Fatalf("valid HS256 = %v", err)
	}
	if err := verifyJWT(makeJWT(t, "HS256", clientSecret, map[string]any{"iss": "jira"}), clientSecret, jwtNow); err != nil {
		t.Fatalf("valid without exp = %v", err)
	}
	for name, token := range map[string]string{
		"alg none, unsigned":   unsignedNone,
		"alg none, signed":     makeJWT(t, "none", clientSecret, map[string]any{"exp": future}),
		"alg HS512":            makeJWT(t, "HS512", clientSecret, map[string]any{"exp": future}),
		"wrong secret":         makeJWT(t, "HS256", "other-secret", map[string]any{"exp": future}),
		"exp past":             makeJWT(t, "HS256", clientSecret, map[string]any{"exp": past}),
		"exp now":              makeJWT(t, "HS256", clientSecret, map[string]any{"exp": jwtNow.Unix()}),
		"exp not a number":     makeJWT(t, "HS256", clientSecret, map[string]any{"exp": "soon"}),
		"malformed, two parts": strings.Join(strings.Split(valid, ".")[:2], "."),
		"malformed, base64":    "!!." + strings.SplitN(valid, ".", 2)[1],
		"empty":                "",
	} {
		if err := verifyJWT(token, clientSecret, jwtNow); err == nil {
			t.Errorf("%s: accepted", name)
		} else if strings.Contains(err.Error(), clientSecret) {
			t.Errorf("%s: error echoes the secret", name)
		}
	}
	if err := verifyJWT(valid, "", jwtNow); err == nil {
		t.Error("empty secret accepted")
	}
}
