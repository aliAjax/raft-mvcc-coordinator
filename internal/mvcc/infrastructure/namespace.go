package infrastructure

import (
	"errors"
	"strings"
)

var ErrInvalidKey = errors.New("invalid coordination key")

func ValidateKey(key string) error {
	if key == "" || key[0] != '/' || strings.Contains(key, "//") || strings.ContainsRune(key, '\x00') {
		return ErrInvalidKey
	}
	if len(key) > 1024 {
		return ErrInvalidKey
	}
	return nil
}
func Namespace(key string) string {
	trimmed := strings.TrimPrefix(key, "/")
	if i := strings.IndexByte(trimmed, '/'); i >= 0 {
		return trimmed[:i]
	}
	return trimmed
}
