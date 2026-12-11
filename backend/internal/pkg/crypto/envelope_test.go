//go:build unit

package crypto

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func mustRandomKey(t *testing.T) []byte {
	t.Helper()
	k := make([]byte, KEKSize)
	if _, err := rand.Read(k); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	return k
}

func isAllZero(b []byte) bool {
	for _, v := range b {
		if v != 0 {
			return false
		}
	}
	return true
}

type countingProvider struct {
	KEKProvider
	wrapCalls   atomic.Int64
	unwrapCalls atomic.Int64
	wrapErr     error
	unwrapErr   error
}

func (c *countingProvider) WrapDEK(ctx context.Context, kekID string, dek []byte) ([]byte, error) {
	c.wrapCalls.Add(1)
	if c.wrapErr != nil {
		return nil, c.wrapErr
	}
	return c.KEKProvider.WrapDEK(ctx, kekID, dek)
}

func (c *countingProvider) UnwrapDEK(ctx context.Context, kekID string, wrappedDEK []byte) ([]byte, error) {
	c.unwrapCalls.Add(1)
	if c.unwrapErr != nil {
		return nil, c.unwrapErr
	}
	return c.KEKProvider.UnwrapDEK(ctx, kekID, wrappedDEK)
}

func TestDecodeKEKFormats(t *testing.T) {
	raw := mustRandomKey(t)

	cases := []struct {
		name  string
		input string
		want  []byte
		err   bool
	}{
		{"hex64", hex.EncodeToString(raw), raw, false},
		{"hex64_whitespace", "  " + hex.EncodeToString(raw) + "\n", raw, false},
		{"base64_std", base64.StdEncoding.EncodeToString(raw), raw, false},
		{"base64_raw_std", base64.RawStdEncoding.EncodeToString(raw), raw, false},
		{"base64_url", base64.URLEncoding.EncodeToString(raw), raw, false},
		{"base64_raw_url", base64.RawURLEncoding.EncodeToString(raw), raw, false},
		{"empty", "", nil, true},
		{"too_short_hex", hex.EncodeToString(raw[:16]), nil, true},
		{"too_short_b64", base64.StdEncoding.EncodeToString(raw[:16]), nil, true},
		{"garbage", "not-a-valid-key!!!", nil, true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := DecodeKEK(tc.input)
			if tc.err {
				if !errors.Is(err, ErrInvalidKEK) {
					t.Fatalf("expected ErrInvalidKEK, got %v", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !bytes.Equal(got, tc.want) {
				t.Fatalf("decoded key mismatch")
			}
		})
	}
}

func TestEnvelopeEncryptDecryptRoundTripAndWireFormat(t *testing.T) {
	ctx := context.Background()
	k1 := mustRandomKey(t)
	provider, err := NewLocalKEKProvider("k1", map[string][]byte{"k1": k1})
	if err != nil {
		t.Fatalf("NewLocalKEKProvider: %v", err)
	}
	enc, err := NewEnvelopeEncryptor(provider, EnvelopeOptions{})
	if err != nil {
		t.Fatalf("NewEnvelopeEncryptor: %v", err)
	}
	defer func() { _ = enc.Close() }()

	aad := AccountCredentialAAD(42, "access_token")
	if aad != "account:42:access_token" {
		t.Fatalf("unexpected AccountCredentialAAD: %q", aad)
	}
	if got := ProxyPasswordAAD(7); got != "proxy:7:password" {
		t.Fatalf("unexpected ProxyPasswordAAD: %q", got)
	}

	pt := "sk-ant-secret-token-1234567890"
	ct1, err := enc.Encrypt(ctx, pt, aad)
	if err != nil {
		t.Fatalf("Encrypt #1: %v", err)
	}
	ct2, err := enc.Encrypt(ctx, pt, aad)
	if err != nil {
		t.Fatalf("Encrypt #2: %v", err)
	}

	if !IsEnvelopeCiphertext(ct1) || !strings.HasPrefix(ct1, "enc:v1:k1:") {
		t.Fatalf("unexpected wire format: %q", ct1)
	}
	if ct1 == ct2 {
		t.Fatalf("expected unique CSPRNG nonces per Encrypt call, got identical ciphertexts")
	}

	// Verify wire format segments: enc:v1:{kek_id}:{base64(wrapped_dek)}.{base64(nonce||ct||tag)}
	kekID, _, wrapped1, payload1, err := parseEnvelope(ct1)
	if err != nil {
		t.Fatalf("parseEnvelope(ct1): %v", err)
	}
	_, _, _, payload2, err := parseEnvelope(ct2)
	if err != nil {
		t.Fatalf("parseEnvelope(ct2): %v", err)
	}
	if kekID != "k1" || len(wrapped1) < 12+16+DEKSize {
		t.Fatalf("unexpected parsed envelope: kekID=%q wrappedLen=%d", kekID, len(wrapped1))
	}
	if bytes.Equal(payload1[:12], payload2[:12]) {
		t.Fatalf("expected distinct 96-bit nonces, got identical nonces")
	}

	got1, err := enc.Decrypt(ctx, ct1, aad)
	if err != nil {
		t.Fatalf("Decrypt #1: %v", err)
	}
	if got1 != pt {
		t.Fatalf("Decrypt #1 mismatch: got %q want %q", got1, pt)
	}

	got2, err := enc.Decrypt(ctx, ct2, aad)
	if err != nil {
		t.Fatalf("Decrypt #2: %v", err)
	}
	if got2 != pt {
		t.Fatalf("Decrypt #2 mismatch: got %q want %q", got2, pt)
	}

	// Empty plaintext round-trip.
	emptyCT, err := enc.Encrypt(ctx, "", ProxyPasswordAAD(99))
	if err != nil {
		t.Fatalf("Encrypt empty: %v", err)
	}
	emptyPT, err := enc.Decrypt(ctx, emptyCT, ProxyPasswordAAD(99))
	if err != nil {
		t.Fatalf("Decrypt empty: %v", err)
	}
	if emptyPT != "" {
		t.Fatalf("expected empty string, got %q", emptyPT)
	}
}

func TestEnvelopeMandatoryAADAndTamperDetection(t *testing.T) {
	ctx := context.Background()
	provider, err := NewLocalKEKProvider("k1", map[string][]byte{"k1": mustRandomKey(t)})
	if err != nil {
		t.Fatalf("NewLocalKEKProvider: %v", err)
	}
	enc, err := NewEnvelopeEncryptor(provider, EnvelopeOptions{})
	if err != nil {
		t.Fatalf("NewEnvelopeEncryptor: %v", err)
	}
	defer func() { _ = enc.Close() }()

	if _, err := enc.Encrypt(ctx, "secret", ""); !errors.Is(err, ErrEmptyAAD) {
		t.Fatalf("Encrypt with empty AAD: expected ErrEmptyAAD, got %v", err)
	}

	ct, err := enc.Encrypt(ctx, "secret", AccountCredentialAAD(101, "api_key"))
	if err != nil {
		t.Fatalf("Encrypt: %v", err)
	}

	if _, err := enc.Decrypt(ctx, ct, ""); !errors.Is(err, ErrEmptyAAD) {
		t.Fatalf("Decrypt with empty AAD: expected ErrEmptyAAD, got %v", err)
	}

	// Swapped accountID must fail GCM authentication.
	if _, err := enc.Decrypt(ctx, ct, AccountCredentialAAD(102, "api_key")); !errors.Is(err, ErrDecryptFailed) {
		t.Fatalf("Decrypt with swapped accountID: expected ErrDecryptFailed, got %v", err)
	}

	// Swapped field name must fail GCM authentication.
	if _, err := enc.Decrypt(ctx, ct, AccountCredentialAAD(101, "refresh_token")); !errors.Is(err, ErrDecryptFailed) {
		t.Fatalf("Decrypt with swapped field: expected ErrDecryptFailed, got %v", err)
	}

	// Tampered ciphertext must fail.
	tampered := ct[:len(ct)-2] + "AA"
	if tampered == ct {
		tampered = ct[:len(ct)-2] + "BB"
	}
	if _, err := enc.Decrypt(ctx, tampered, AccountCredentialAAD(101, "api_key")); err == nil {
		t.Fatalf("expected tampered ciphertext decryption to fail")
	}

	// Malformed envelopes must fail with ErrInvalidEnvelope.
	for _, bad := range []string{
		"enc:v1:",
		"enc:v1:k1:",
		"enc:v1::abc.def",
		"enc:v1:k1:nodot",
		"enc:v1:k1:a.b.c",
		"enc:v1:k1:!!!.!!!",
	} {
		if _, err := enc.Decrypt(ctx, bad, "account:1:api_key"); !errors.Is(err, ErrInvalidEnvelope) {
			t.Fatalf("Decrypt(%q): expected ErrInvalidEnvelope, got %v", bad, err)
		}
	}
}

func TestEnvelopeMultiKEKKeyRotation(t *testing.T) {
	ctx := context.Background()
	k1 := mustRandomKey(t)
	k2 := mustRandomKey(t)

	provider, err := NewLocalKEKProvider("k1", map[string][]byte{"k1": k1})
	if err != nil {
		t.Fatalf("NewLocalKEKProvider: %v", err)
	}
	enc, err := NewEnvelopeEncryptor(provider, EnvelopeOptions{})
	if err != nil {
		t.Fatalf("NewEnvelopeEncryptor: %v", err)
	}
	defer func() { _ = enc.Close() }()

	aad := AccountCredentialAAD(55, "refresh_token")
	ctK1, err := enc.Encrypt(ctx, "tok-v1", aad)
	if err != nil {
		t.Fatalf("Encrypt with k1: %v", err)
	}
	if !strings.HasPrefix(ctK1, "enc:v1:k1:") {
		t.Fatalf("expected k1 prefix, got %q", ctK1)
	}

	// Rotate active KEK from k1 -> k2 (keeping k1 for reads).
	if err := provider.RotateActiveKey("k2", k2); err != nil {
		t.Fatalf("RotateActiveKey: %v", err)
	}

	ctK2, err := enc.Encrypt(ctx, "tok-v2", aad)
	if err != nil {
		t.Fatalf("Encrypt with k2: %v", err)
	}
	if !strings.HasPrefix(ctK2, "enc:v1:k2:") {
		t.Fatalf("expected k2 prefix after rotation, got %q", ctK2)
	}

	// Both k1 and k2 ciphertexts decrypt cleanly using a fresh encryptor with both KEKs.
	readerProvider, err := NewLocalKEKProvider("k2", map[string][]byte{"k1": k1, "k2": k2})
	if err != nil {
		t.Fatalf("NewLocalKEKProvider reader: %v", err)
	}
	reader, err := NewEnvelopeEncryptor(readerProvider, EnvelopeOptions{})
	if err != nil {
		t.Fatalf("NewEnvelopeEncryptor reader: %v", err)
	}
	defer func() { _ = reader.Close() }()

	got1, err := reader.Decrypt(ctx, ctK1, aad)
	if err != nil || got1 != "tok-v1" {
		t.Fatalf("Decrypt k1 ciphertext: got (%q, %v)", got1, err)
	}
	got2, err := reader.Decrypt(ctx, ctK2, aad)
	if err != nil || got2 != "tok-v2" {
		t.Fatalf("Decrypt k2 ciphertext: got (%q, %v)", got2, err)
	}

	// Decrypting a k1 ciphertext when k1 is removed from keyring must fail with ErrKEKNotFound.
	onlyK2Provider, err := NewLocalKEKProvider("k2", map[string][]byte{"k2": k2})
	if err != nil {
		t.Fatalf("NewLocalKEKProvider onlyK2: %v", err)
	}
	onlyK2, err := NewEnvelopeEncryptor(onlyK2Provider, EnvelopeOptions{})
	if err != nil {
		t.Fatalf("NewEnvelopeEncryptor onlyK2: %v", err)
	}
	defer func() { _ = onlyK2.Close() }()

	if _, err := onlyK2.Decrypt(ctx, ctK1, aad); !errors.Is(err, ErrKEKNotFound) {
		t.Fatalf("expected ErrKEKNotFound for retired k1, got %v", err)
	}
}

func TestEnvelopeRejectPlaintextOnReadPhases(t *testing.T) {
	ctx := context.Background()
	k1 := mustRandomKey(t)

	// Phase 1/2: RejectPlaintextOnRead = false -> plaintext passthrough.
	p1, err := NewLocalKEKProvider("k1", map[string][]byte{"k1": k1})
	if err != nil {
		t.Fatalf("NewLocalKEKProvider: %v", err)
	}
	encDual, err := NewEnvelopeEncryptor(p1, EnvelopeOptions{RejectPlaintextOnRead: false})
	if err != nil {
		t.Fatalf("NewEnvelopeEncryptor dual: %v", err)
	}
	defer func() { _ = encDual.Close() }()

	got, err := encDual.Decrypt(ctx, "legacy-plaintext-password", ProxyPasswordAAD(12))
	if err != nil {
		t.Fatalf("Phase 1/2 Decrypt plaintext: %v", err)
	}
	if got != "legacy-plaintext-password" {
		t.Fatalf("expected passthrough plaintext, got %q", got)
	}

	// Phase 3: RejectPlaintextOnRead = true -> ErrPlaintextRejected + error hook.
	p2, err := NewLocalKEKProvider("k1", map[string][]byte{"k1": k1})
	if err != nil {
		t.Fatalf("NewLocalKEKProvider: %v", err)
	}
	encStrict, err := NewEnvelopeEncryptor(p2, EnvelopeOptions{RejectPlaintextOnRead: true})
	if err != nil {
		t.Fatalf("NewEnvelopeEncryptor strict: %v", err)
	}
	defer func() { _ = encStrict.Close() }()

	var hookedOp, hookedVer string
	SetCredentialCryptoErrorHook(func(op, keyVersion string) {
		hookedOp = op
		hookedVer = keyVersion
	})
	defer SetCredentialCryptoErrorHook(nil)

	if _, err := encStrict.Decrypt(ctx, "legacy-plaintext-password", ProxyPasswordAAD(12)); !errors.Is(err, ErrPlaintextRejected) {
		t.Fatalf("Phase 3 Decrypt plaintext: expected ErrPlaintextRejected, got %v", err)
	}
	if hookedOp != "plaintext_rejected" || hookedVer != "plaintext" {
		t.Fatalf("expected hook (plaintext_rejected, plaintext), got (%q, %q)", hookedOp, hookedVer)
	}

	// Phase 3 still decrypts valid enc:v1: ciphertexts.
	ct, err := encStrict.Encrypt(ctx, "new-secret", ProxyPasswordAAD(12))
	if err != nil {
		t.Fatalf("Encrypt: %v", err)
	}
	plain, err := encStrict.Decrypt(ctx, ct, ProxyPasswordAAD(12))
	if err != nil || plain != "new-secret" {
		t.Fatalf("Phase 3 Decrypt ciphertext: got (%q, %v)", plain, err)
	}
}

func TestDEKCacheHitTTLExpirationEvictionAndZeroization(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	nowMu := sync.Mutex{}
	clock := func() time.Time {
		nowMu.Lock()
		defer nowMu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		nowMu.Lock()
		defer nowMu.Unlock()
		now = now.Add(d)
	}

	k1 := mustRandomKey(t)
	writerProvider, err := NewLocalKEKProvider("k1", map[string][]byte{"k1": k1})
	if err != nil {
		t.Fatalf("NewLocalKEKProvider writer: %v", err)
	}
	// Create 3 distinct wrapped DEKs by using separate short-lived encryptors.
	makeCiphertext := func(pt string) string {
		e, err := NewEnvelopeEncryptor(writerProvider, EnvelopeOptions{DEKCacheTTL: 60 * time.Second})
		if err != nil {
			t.Fatalf("NewEnvelopeEncryptor: %v", err)
		}
		ct, err := e.Encrypt(ctx, pt, AccountCredentialAAD(1, "api_key"))
		if err != nil {
			t.Fatalf("Encrypt: %v", err)
		}
		return ct
	}
	ctA := makeCiphertext("alpha")
	ctB := makeCiphertext("beta")
	ctC := makeCiphertext("gamma")

	baseReader, err := NewLocalKEKProvider("k1", map[string][]byte{"k1": k1})
	if err != nil {
		t.Fatalf("NewLocalKEKProvider reader: %v", err)
	}
	counted := &countingProvider{KEKProvider: baseReader}
	reader, err := NewEnvelopeEncryptor(counted, EnvelopeOptions{
		DEKCacheTTL:        60 * time.Second,
		DEKCacheMaxEntries: 2,
		NowFunc:            clock,
	})
	if err != nil {
		t.Fatalf("NewEnvelopeEncryptor reader: %v", err)
	}

	// First decrypt of ctA -> cache miss (unwrapCalls == 1).
	if got, err := reader.Decrypt(ctx, ctA, AccountCredentialAAD(1, "api_key")); err != nil || got != "alpha" {
		t.Fatalf("Decrypt ctA #1: (%q, %v)", got, err)
	}
	if counted.unwrapCalls.Load() != 1 {
		t.Fatalf("expected 1 unwrap call, got %d", counted.unwrapCalls.Load())
	}

	// Grab internal backing slice of ctA's cached DEK to assert zeroization on eviction.
	kekA, wA, _, _, _ := parseEnvelope(ctA)
	reader.cache.mu.Lock()
	dekSliceA := reader.cache.items[dekCacheKey(kekA, wA)].Value.(*dekCacheEntry).dek
	reader.cache.mu.Unlock()
	if isAllZero(dekSliceA) {
		t.Fatalf("expected non-zero cached DEK for ctA")
	}

	// Second decrypt of ctA -> cache HIT (unwrapCalls stays 1).
	if got, err := reader.Decrypt(ctx, ctA, AccountCredentialAAD(1, "api_key")); err != nil || got != "alpha" {
		t.Fatalf("Decrypt ctA #2: (%q, %v)", got, err)
	}
	if counted.unwrapCalls.Load() != 1 {
		t.Fatalf("expected cache hit (unwrapCalls=1), got %d", counted.unwrapCalls.Load())
	}

	// Decrypt ctB -> fills capacity (2 entries: [B, A]).
	if got, err := reader.Decrypt(ctx, ctB, AccountCredentialAAD(1, "api_key")); err != nil || got != "beta" {
		t.Fatalf("Decrypt ctB: (%q, %v)", got, err)
	}
	if counted.unwrapCalls.Load() != 2 || reader.cache.len() != 2 {
		t.Fatalf("expected 2 unwrap calls and cache len 2, got %d / %d", counted.unwrapCalls.Load(), reader.cache.len())
	}

	// Grab ctB's cached DEK backing slice for TTL expiration zeroization test.
	kekB, wB, _, _, _ := parseEnvelope(ctB)
	reader.cache.mu.Lock()
	dekSliceB := reader.cache.items[dekCacheKey(kekB, wB)].Value.(*dekCacheEntry).dek
	reader.cache.mu.Unlock()

	// Decrypt ctC -> evicts LRU entry ctA! Verify dekSliceA was zeroized via clear().
	if got, err := reader.Decrypt(ctx, ctC, AccountCredentialAAD(1, "api_key")); err != nil || got != "gamma" {
		t.Fatalf("Decrypt ctC: (%q, %v)", got, err)
	}
	if !isAllZero(dekSliceA) {
		t.Fatalf("expected evicted LRU DEK slice to be zeroized via clear()")
	}
	if reader.cache.len() != 2 {
		t.Fatalf("expected bounded LRU size 2, got %d", reader.cache.len())
	}

	// Advance clock past TTL (61s): ctB expires on next read -> zeroized via clear(), and triggers unwrap!
	advance(61 * time.Second)
	if got, err := reader.Decrypt(ctx, ctB, AccountCredentialAAD(1, "api_key")); err != nil || got != "beta" {
		t.Fatalf("Decrypt ctB after TTL: (%q, %v)", got, err)
	}
	if !isAllZero(dekSliceB) {
		t.Fatalf("expected TTL-expired DEK slice to be zeroized via clear()")
	}
	if counted.unwrapCalls.Load() != 4 {
		t.Fatalf("expected 4 unwrap calls after TTL expiry, got %d", counted.unwrapCalls.Load())
	}

	// Capture live cached DEK slice and LocalKEKProvider key slice before Close().
	reader.cache.mu.Lock()
	var liveCachedDEK []byte
	for _, elem := range reader.cache.items {
		liveCachedDEK = elem.Value.(*dekCacheEntry).dek
		break
	}
	reader.cache.mu.Unlock()

	baseReader.mu.RLock()
	liveLocalKEK := baseReader.keys["k1"]
	baseReader.mu.RUnlock()

	// Also warm activeDEK on reader and capture its slice.
	if _, err := reader.Encrypt(ctx, "warm-active", ProxyPasswordAAD(1)); err != nil {
		t.Fatalf("Encrypt warm-active: %v", err)
	}
	reader.mu.Lock()
	liveActiveDEK := reader.activeDEK.dek
	reader.mu.Unlock()

	if err := reader.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if !isAllZero(liveCachedDEK) {
		t.Fatalf("expected cached DEK to be zeroized on Close()")
	}
	if !isAllZero(liveActiveDEK) {
		t.Fatalf("expected active encrypt DEK to be zeroized on Close()")
	}
	if !isAllZero(liveLocalKEK) {
		t.Fatalf("expected LocalKEKProvider KEK to be zeroized on Close()")
	}
	if _, err := reader.Encrypt(ctx, "after-close", ProxyPasswordAAD(1)); !errors.Is(err, ErrEncryptorClosed) {
		t.Fatalf("expected ErrEncryptorClosed after Close(), got %v", err)
	}
	if _, err := reader.Decrypt(ctx, ctB, AccountCredentialAAD(1, "api_key")); !errors.Is(err, ErrEncryptorClosed) {
		t.Fatalf("expected ErrEncryptorClosed on Decrypt after Close(), got %v", err)
	}
}

func TestEncryptAndDecryptCredentialMap(t *testing.T) {
	ctx := context.Background()
	provider, err := NewLocalKEKProvider("k1", map[string][]byte{"k1": mustRandomKey(t)})
	if err != nil {
		t.Fatalf("NewLocalKEKProvider: %v", err)
	}
	enc, err := NewEnvelopeEncryptor(provider, EnvelopeOptions{RejectPlaintextOnRead: true})
	if err != nil {
		t.Fatalf("NewEnvelopeEncryptor: %v", err)
	}
	defer func() { _ = enc.Close() }()

	original := map[string]any{
		"access_token":         "at-secret",
		"refresh_token":        "rt-secret",
		"api_key":              "sk-secret",
		"session_key":          "sess-secret",
		"client_secret":        "cs-secret",
		"service_account_json": `{"type":"service_account","private_key":"secret"}`,
		// Non-sensitive metadata must remain plaintext.
		"email":        "ops@example.com",
		"project_id":   "proj-123",
		"expires_at":   "2026-12-31T00:00:00Z",
		"base_url":     "https://api.anthropic.com",
		"account_mode": "oauth",
		"empty_secret": "",
	}

	encrypted, changed, err := enc.EncryptCredentialMap(ctx, 777, original)
	if err != nil {
		t.Fatalf("EncryptCredentialMap: %v", err)
	}
	if !changed {
		t.Fatalf("expected changed=true on initial encryption")
	}

	// Caller's input map MUST NOT be mutated.
	if original["access_token"] != "at-secret" || original["api_key"] != "sk-secret" {
		t.Fatalf("EncryptCredentialMap mutated caller map")
	}

	// All 6 sensitive keys must be encrypted.
	for k := range SensitiveCredentialKeys {
		val, ok := encrypted[k].(string)
		if !ok || !IsEnvelopeCiphertext(val) {
			t.Fatalf("expected sensitive key %q to be encrypted, got %#v", k, encrypted[k])
		}
	}

	// Non-sensitive metadata must remain untouched plaintext.
	for _, metaKey := range []string{"email", "project_id", "expires_at", "base_url", "account_mode"} {
		if encrypted[metaKey] != original[metaKey] {
			t.Fatalf("non-sensitive key %q changed: got %#v want %#v", metaKey, encrypted[metaKey], original[metaKey])
		}
	}

	// Re-encrypting already encrypted map is idempotent (changed == false).
	encryptedAgain, changedAgain, err := enc.EncryptCredentialMap(ctx, 777, encrypted)
	if err != nil {
		t.Fatalf("EncryptCredentialMap idempotency: %v", err)
	}
	if changedAgain {
		t.Fatalf("expected changed=false when already encrypted")
	}
	for k := range SensitiveCredentialKeys {
		if encryptedAgain[k] != encrypted[k] {
			t.Fatalf("expected idempotent ciphertext for %q", k)
		}
	}

	// Decrypt with matching accountID restores exact plaintext without mutating encrypted map.
	decrypted, err := enc.DecryptCredentialMap(ctx, 777, encrypted)
	if err != nil {
		t.Fatalf("DecryptCredentialMap: %v", err)
	}
	for k, want := range original {
		if decrypted[k] != want {
			t.Fatalf("decrypted[%q] = %#v, want %#v", k, decrypted[k], want)
		}
	}
	if !IsEnvelopeCiphertext(encrypted["access_token"].(string)) {
		t.Fatalf("DecryptCredentialMap mutated caller map")
	}

	// Decrypt with wrong accountID MUST fail (AAD mismatch).
	if _, err := enc.DecryptCredentialMap(ctx, 888, encrypted); !errors.Is(err, ErrDecryptFailed) {
		t.Fatalf("expected ErrDecryptFailed on wrong accountID, got %v", err)
	}
}

func TestErrorMetricHookWrapUnwrapEncryptDecrypt(t *testing.T) {
	ctx := context.Background()
	var events []string
	var mu sync.Mutex
	SetCredentialCryptoErrorHook(func(op, keyVersion string) {
		mu.Lock()
		defer mu.Unlock()
		events = append(events, op+":"+keyVersion)
	})
	defer SetCredentialCryptoErrorHook(nil)

	k1 := mustRandomKey(t)
	base, err := NewLocalKEKProvider("k1", map[string][]byte{"k1": k1})
	if err != nil {
		t.Fatalf("NewLocalKEKProvider: %v", err)
	}
	counted := &countingProvider{KEKProvider: base}
	enc, err := NewEnvelopeEncryptor(counted, EnvelopeOptions{})
	if err != nil {
		t.Fatalf("NewEnvelopeEncryptor: %v", err)
	}
	defer func() { _ = enc.Close() }()

	// 1. Encrypt empty AAD -> encrypt:k1
	_, _ = enc.Encrypt(ctx, "x", "")

	// 2. Wrap error -> wrap:k1
	counted.wrapErr = errors.New("kms wrap boom")
	_, _ = enc.Encrypt(ctx, "x", "account:1:api_key")
	counted.wrapErr = nil

	// 3. Valid encrypt then unwrap error on fresh encryptor -> unwrap:k1
	ct, err := enc.Encrypt(ctx, "secret", "account:1:api_key")
	if err != nil {
		t.Fatalf("Encrypt: %v", err)
	}
	counted2 := &countingProvider{KEKProvider: base, unwrapErr: errors.New("kms unwrap boom")}
	enc2, err := NewEnvelopeEncryptor(counted2, EnvelopeOptions{})
	if err != nil {
		t.Fatalf("NewEnvelopeEncryptor #2: %v", err)
	}
	_, _ = enc2.Decrypt(ctx, ct, "account:1:api_key")

	// 4. Decrypt AAD mismatch -> decrypt:k1
	_, _ = enc.Decrypt(ctx, ct, "account:2:api_key")

	mu.Lock()
	got := append([]string(nil), events...)
	mu.Unlock()

	want := []string{"encrypt:k1", "wrap:k1", "unwrap:k1", "decrypt:k1"}
	if len(got) != len(want) {
		t.Fatalf("error hook events = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("event[%d] = %q, want %q (all=%v)", i, got[i], want[i], got)
		}
	}
}

func TestExternalKEKProviderRegistryAndColonKeyID(t *testing.T) {
	ctx := context.Background()
	UnregisterKEKProviderFactory(ProviderAWSKMS)
	t.Cleanup(func() { UnregisterKEKProviderFactory(ProviderAWSKMS) })

	// Unregistered provider fails cleanly.
	if _, err := NewExternalKEKProvider(ctx, ExternalKEKConfig{
		Provider:    ProviderAWSKMS,
		ActiveKeyID: "arn:aws:kms:us-east-1:123456789012:key/test-id",
	}); !errors.Is(err, ErrUnsupportedProvider) {
		t.Fatalf("expected ErrUnsupportedProvider, got %v", err)
	}

	backingKey := mustRandomKey(t)
	arnKeyID := "arn:aws:kms:us-east-1:123456789012:key/test-id"
	err := RegisterKEKProviderFactory(ProviderAWSKMS, func(_ context.Context, cfg ExternalKEKConfig) (KEKProvider, error) {
		local, err := NewLocalKEKProvider(cfg.ActiveKeyID, map[string][]byte{cfg.ActiveKeyID: backingKey})
		if err != nil {
			return nil, err
		}
		return NewExternalKEKProviderAdapter(ProviderAWSKMS, cfg.ActiveKeyID, local.WrapDEK, local.UnwrapDEK, local.Close)
	})
	if err != nil {
		t.Fatalf("RegisterKEKProviderFactory: %v", err)
	}

	extProvider, err := NewExternalKEKProvider(ctx, ExternalKEKConfig{
		Provider:    ProviderAWSKMS,
		ActiveKeyID: arnKeyID,
	})
	if err != nil {
		t.Fatalf("NewExternalKEKProvider: %v", err)
	}
	enc, err := NewEnvelopeEncryptor(extProvider, EnvelopeOptions{})
	if err != nil {
		t.Fatalf("NewEnvelopeEncryptor: %v", err)
	}
	defer func() { _ = enc.Close() }()

	ct, err := enc.Encrypt(ctx, "kms-secret", AccountCredentialAAD(9, "client_secret"))
	if err != nil {
		t.Fatalf("Encrypt with ARN kek_id: %v", err)
	}
	if !strings.HasPrefix(ct, "enc:v1:"+arnKeyID+":") {
		t.Fatalf("expected ARN kek_id in envelope, got %q", ct)
	}
	pt, err := enc.Decrypt(ctx, ct, AccountCredentialAAD(9, "client_secret"))
	if err != nil || pt != "kms-secret" {
		t.Fatalf("Decrypt with ARN kek_id: got (%q, %v)", pt, err)
	}
}

func TestEnvelopeConcurrentAccessRace(t *testing.T) {
	ctx := context.Background()
	k1 := mustRandomKey(t)
	k2 := mustRandomKey(t)
	provider, err := NewLocalKEKProvider("k1", map[string][]byte{"k1": k1})
	if err != nil {
		t.Fatalf("NewLocalKEKProvider: %v", err)
	}
	enc, err := NewEnvelopeEncryptor(provider, EnvelopeOptions{
		DEKCacheTTL:        60 * time.Second,
		DEKCacheMaxEntries: 16,
	})
	if err != nil {
		t.Fatalf("NewEnvelopeEncryptor: %v", err)
	}
	defer func() { _ = enc.Close() }()

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		id := int64(g + 1)
		wg.Add(1)
		go func() {
			defer wg.Done()
			aad := AccountCredentialAAD(id, "access_token")
			for i := 0; i < 40; i++ {
				if i == 20 && id == 1 {
					_ = provider.RotateActiveKey("k2", k2)
				}
				ct, err := enc.Encrypt(ctx, "concurrent-secret", aad)
				if err != nil {
					t.Errorf("Encrypt: %v", err)
					return
				}
				pt, err := enc.Decrypt(ctx, ct, aad)
				if err != nil {
					t.Errorf("Decrypt: %v", err)
					return
				}
				if pt != "concurrent-secret" {
					t.Errorf("Decrypt mismatch: %q", pt)
					return
				}
			}
		}()
	}
	wg.Wait()
}
