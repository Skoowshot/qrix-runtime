package env

import (
	"crypto/rand"
	"encoding/base64"
)

// Token authenticates an Environment.
type Token string

// GenerateToken returns a cryptographically secure random Token.
func GenerateToken() Token {
	var b [32]byte
	_, _ = rand.Read(b[:])
	return Token(base64.RawURLEncoding.EncodeToString(b[:]))
}
