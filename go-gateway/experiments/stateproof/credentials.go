package stateproof

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"regexp"
	"strings"
	"unicode/utf8"
)

const passwordIterations = 200_000
const passwordSaltBytes = 16

var undecryptable = rejection{500, "key_decrypt_failed"}
var encryptionUnavailable = rejection{500, "key_encryption_unavailable"}
var canonicalPassword = regexp.MustCompile(`^pbkdf2_sha256\$200000\$([a-f0-9]{32})\$([a-f0-9]{64})$`)

type keyCipher struct{ aead cipher.AEAD }

func newKeyCipher(key []byte) (keyCipher, error) {
	if key == nil {
		return keyCipher{}, nil
	}
	if len(key) != 32 {
		return keyCipher{}, encryptionUnavailable
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return keyCipher{}, encryptionUnavailable
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return keyCipher{}, encryptionUnavailable
	}
	return keyCipher{aead}, nil
}

func (c keyCipher) seal(plain string) (string, error) {
	if c.aead == nil {
		return "", encryptionUnavailable
	}
	nonce := make([]byte, c.aead.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return "", encryptionUnavailable
	}
	return c.sealFixture(plain, nonce), nil
}

// Explicit nonce is only for fixed interoperability vectors and the CSPRNG
// output passed by seal. Never let an administrator or client supply it.
func (c keyCipher) sealFixture(plain string, nonce []byte) string {
	p := []byte(plain)
	defer clear(p)
	prefix := append(make([]byte, 0, len(nonce)+len(p)+c.aead.Overhead()), nonce...)
	blob := c.aead.Seal(prefix, nonce, p, nil)
	return base64.StdEncoding.EncodeToString(blob)
}

func (c keyCipher) open(stored string) (string, error) {
	if c.aead == nil {
		return "", encryptionUnavailable
	}
	// Go's base64 decoder otherwise silently skips CR/LF. Python validate=True
	// rejects them. Require canonical pad bits; see strictness notes.
	if strings.ContainsAny(stored, "\r\n") {
		return "", undecryptable
	}
	raw, err := base64.StdEncoding.Strict().DecodeString(stored)
	n := c.aead.NonceSize()
	if err != nil || len(raw) <= n+c.aead.Overhead() {
		return "", undecryptable
	}
	plain, err := c.aead.Open(nil, raw[:n], raw[n:], nil)
	if err != nil || !utf8.Valid(plain) {
		clear(plain)
		return "", undecryptable
	}
	defer clear(plain)
	return string(plain), nil
}

func writePassword(password string) (string, error) {
	var salt [passwordSaltBytes]byte
	if _, err := rand.Read(salt[:]); err != nil {
		return "", err
	}
	return passwordHashWithSalt(password, salt[:])
}

func passwordHashWithSalt(password string, salt []byte) (string, error) {
	dk, err := pbkdf2.Key(sha256.New, password, salt, passwordIterations, sha256.Size)
	if err != nil {
		return "", err
	}
	defer clear(dk)
	return fmt.Sprintf("pbkdf2_sha256$%d$%x$%x", passwordIterations, salt, dk), nil
}

func passwordMatches(password, stored string) bool {
	m := canonicalPassword.FindStringSubmatch(stored)
	if m == nil {
		return false
	}
	salt, _ := hex.DecodeString(m[1])
	want, _ := hex.DecodeString(m[2])
	dk, err := pbkdf2.Key(sha256.New, password, salt, passwordIterations, sha256.Size)
	defer clear(dk)
	return err == nil && subtle.ConstantTimeCompare(dk, want) == 1
}
