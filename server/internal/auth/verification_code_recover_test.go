package auth

import "testing"

func TestRecoverLoginVerificationCode(t *testing.T) {
	t.Setenv(VerificationCodeSecretEnv, "test-only-verification-secret")
	email := "Owner@Example.com"

	for _, code := range []string{"000000", "000042", "123456", "999999"} {
		hash := HashVerificationCode(email, code)
		got, ok := RecoverLoginVerificationCode(email, hash)
		if !ok || got != code {
			t.Fatalf("RecoverLoginVerificationCode(%q) = %q, %v; want %q, true", code, got, ok, code)
		}
	}

	if got, ok := RecoverLoginVerificationCode(email, HashVerificationCode("other@example.com", "123456")); ok {
		t.Fatalf("hash bound to another email must not recover, got %q", got)
	}
	if _, ok := RecoverLoginVerificationCode(email, ""); ok {
		t.Fatal("empty hash must not recover")
	}
	if _, ok := RecoverLoginVerificationCode(email, "not-hex"); ok {
		t.Fatal("malformed hash must not recover")
	}
	// An account-deletion digest uses a different key and must never be
	// disclosed through the login-code path.
	deletion := HashVerificationCodeFor(VerificationPurposeAccountDeletion, email, "123456")
	if _, ok := RecoverLoginVerificationCode(email, deletion); ok {
		t.Fatal("account-deletion digest must not recover")
	}
}
