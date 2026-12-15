package auth

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
)

// RecoverLoginVerificationCode finds the six-digit sign-in code whose keyed
// digest equals expectedHash for email. Codes are stored hash-only, so the
// operator OTP command cannot read them from the database; the search space is
// only 10^6, so the server (which holds the key) can recompute the code
// without ever persisting plaintext. Only login codes are recoverable: the
// account-deletion purpose uses a different key and never matches.
func RecoverLoginVerificationCode(email, expectedHash string) (string, bool) {
	expected, err := hex.DecodeString(strings.TrimSpace(expectedHash))
	if err != nil || len(expected) != sha256.Size {
		return "", false
	}
	key := verificationCodeHMACKey()
	normalizedEmail := []byte(strings.ToLower(strings.TrimSpace(email)))

	mac := hmac.New(sha256.New, key)
	sum := make([]byte, 0, sha256.Size)
	for n := 0; n < 1000000; n++ {
		code := fmt.Sprintf("%06d", n)
		mac.Reset()
		mac.Write(normalizedEmail)
		mac.Write([]byte{0})
		mac.Write([]byte(code))
		sum = mac.Sum(sum[:0])
		if hmac.Equal(sum, expected) {
			return code, true
		}
	}
	return "", false
}
