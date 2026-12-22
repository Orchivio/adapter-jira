package adapter

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"time"
)

var errInvalidJWT = errors.New("invalid JWT")

// verifyJWT checks the Bearer JWT Jira Cloud sends with an OAuth app's
// dynamic webhook: HS256 under the app's client secret and an exp after
// now (required). Any other alg (none, RS256, HS512) is refused. Errors never
// carry the token or the secret.
func verifyJWT(token, secret string, now time.Time) error {
	parts := strings.Split(token, ".")
	if secret == "" || len(parts) != 3 {
		return errInvalidJWT
	}
	var header struct{ Alg string }
	var claims struct {
		Exp *float64 `json:"exp"`
	}
	sig, sigErr := base64.RawURLEncoding.DecodeString(parts[2])
	if sigErr != nil || decodeSegment(parts[0], &header) != nil || header.Alg != "HS256" {
		return errInvalidJWT
	}
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(parts[0] + "." + parts[1]))
	if !hmac.Equal(sig, mac.Sum(nil)) || decodeSegment(parts[1], &claims) != nil {
		return errInvalidJWT
	}
	if claims.Exp == nil || float64(now.Unix()) >= *claims.Exp { // no exp: replayable forever
		return errors.New("JWT expired or without exp")
	}
	return nil
}

func decodeSegment(segment string, out any) error {
	data, err := base64.RawURLEncoding.DecodeString(segment)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, out)
}
