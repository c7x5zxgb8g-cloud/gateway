// Package crypto provides AES-256-GCM envelope encryption (DEK/KEK) for
// persisted account credentials and proxy passwords.
//
// It intentionally depends only on the Go standard library so it can be shared
// across config, repository, service, and CLI packages with zero circular imports.
package crypto

import (
	"container/list"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// EnvelopePrefix is the wire-format version prefix for all envelope ciphertexts:
	// enc:v1:{kek_id}:{base64(wrapped_dek)}.{base64(nonce||ct||tag)}
	EnvelopePrefix = "enc:v1:"

	// KEKSize is the required key-encryption-key size in bytes (AES-256).
	KEKSize = 32
	// DEKSize is the required data-encryption-key size in bytes (AES-256).
	DEKSize = 32

	// DefaultDEKCacheTTL is the default TTL for cached unwrapped DEKs (5 minutes).
	DefaultDEKCacheTTL = 300 * time.Second
	// MinDEKCacheTTL is the minimum permitted DEK cache TTL.
	MinDEKCacheTTL = 60 * time.Second
	// MaxDEKCacheTTL is the maximum permitted DEK cache TTL (10 minutes).
	MaxDEKCacheTTL = 600 * time.Second
	// DefaultDEKCacheMaxEntries is the default LRU capacity for cached unwrapped DEKs.
	DefaultDEKCacheMaxEntries = 4096

	// maxActiveDEKEncryptUses rotates the encrypt-side cached DEK well below the
	// NIST SP 800-38D random-nonce invocation bound.
	maxActiveDEKEncryptUses = 1 << 20

	// Supported KEK provider identifiers.
	ProviderEnv    = "env"
	ProviderFile   = "file"
	ProviderAWSKMS = "aws_kms"
	ProviderGCPKMS = "gcp_kms"
	ProviderVault  = "vault"
)

var (
	// SensitiveCredentialKeys enumerates the account credential map keys that
	// MUST be encrypted at rest. Non-sensitive metadata (email, project_id,
	// expires_at, base_url, account_mode, etc.) remains plaintext for indexing
	// and operational visibility.
	SensitiveCredentialKeys = map[string]struct{}{
		"access_token":         {},
		"refresh_token":        {},
		"api_key":              {},
		"session_key":          {},
		"client_secret":        {},
		"service_account_json": {},
	}

	// ErrEmptyAAD is returned when Encrypt or Decrypt is called with an empty AAD.
	ErrEmptyAAD = errors.New("crypto: AAD must not be empty")
	// ErrPlaintextRejected is returned by Decrypt when RejectPlaintextOnRead is enabled
	// and the stored value is not an enc:v1: envelope ciphertext.
	ErrPlaintextRejected = errors.New("crypto: plaintext credential rejected")
	// ErrInvalidEnvelope is returned when an enc:v1: value is malformed.
	ErrInvalidEnvelope = errors.New("crypto: invalid envelope ciphertext format")
	// ErrInvalidKEK is returned when KEK material is missing or not 32 bytes.
	ErrInvalidKEK = errors.New("crypto: invalid KEK material (must be 32 bytes)")
	// ErrInvalidKeyID is returned when a KEK ID is empty or contains whitespace.
	ErrInvalidKeyID = errors.New("crypto: invalid KEK ID")
	// ErrKEKNotFound is returned when a requested kek_id is not available in the provider.
	ErrKEKNotFound = errors.New("crypto: KEK not found")
	// ErrInvalidDEK is returned when a DEK is not 32 bytes.
	ErrInvalidDEK = errors.New("crypto: invalid DEK material (must be 32 bytes)")
	// ErrProviderClosed is returned when using a closed KEKProvider.
	ErrProviderClosed = errors.New("crypto: KEK provider is closed")
	// ErrEncryptorClosed is returned when using a closed EnvelopeEncryptor.
	ErrEncryptorClosed = errors.New("crypto: envelope encryptor is closed")
	// ErrUnsupportedProvider is returned when an external KMS provider has no registered factory.
	ErrUnsupportedProvider = errors.New("crypto: unsupported external KEK provider")
	// ErrDecryptFailed is returned when AES-256-GCM authentication or decryption fails.
	ErrDecryptFailed = errors.New("crypto: decryption failed")
)

var sensitiveCredentialKeySet = map[string]struct{}{
	"access_token":         {},
	"refresh_token":        {},
	"api_key":              {},
	"session_key":          {},
	"client_secret":        {},
	"service_account_json": {},
}

// IsSensitiveCredentialKey reports whether key is one of the 6 sensitive
// credential fields subject to envelope encryption.
func IsSensitiveCredentialKey(key string) bool {
	_, ok := sensitiveCredentialKeySet[key]
	return ok
}

// AccountCredentialAAD constructs the mandatory AAD binding an account's
// sensitive credential field to its owning account ID and field name.
func AccountCredentialAAD(accountID int64, field string) string {
	return "account:" + strconv.FormatInt(accountID, 10) + ":" + field
}

// ProxyPasswordAAD constructs the mandatory AAD binding a proxy password to its
// owning proxy ID.
func ProxyPasswordAAD(proxyID int64) string {
	return "proxy:" + strconv.FormatInt(proxyID, 10) + ":password"
}

// IsEnvelopeCiphertext reports whether v carries the enc:v1: envelope prefix.
func IsEnvelopeCiphertext(v string) bool {
	return strings.HasPrefix(v, EnvelopePrefix)
}

var credentialCryptoErrorHook atomic.Pointer[func(op, keyVersion string)]

// SetCredentialCryptoErrorHook registers a process-wide callback invoked on
// wrap, unwrap, encrypt, decrypt, and plaintext_rejected errors (typically
// wired to Prometheus counters). Passing nil clears the hook.
func SetCredentialCryptoErrorHook(fn func(op, keyVersion string)) {
	if fn == nil {
		credentialCryptoErrorHook.Store(nil)
		return
	}
	f := fn
	credentialCryptoErrorHook.Store(&f)
}

func emitCredentialCryptoError(op, keyVersion string) {
	if fnPtr := credentialCryptoErrorHook.Load(); fnPtr != nil && *fnPtr != nil {
		(*fnPtr)(op, keyVersion)
	}
}

// DecodeKEK decodes a 32-byte KEK encoded as either 64-character hexadecimal or
// base64 (standard/URL, padded/unpadded).
func DecodeKEK(raw string) ([]byte, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return nil, ErrInvalidKEK
	}
	if len(s) == KEKSize*2 {
		if decoded, err := hex.DecodeString(s); err == nil && len(decoded) == KEKSize {
			return decoded, nil
		}
	}
	encodings := []*base64.Encoding{
		base64.StdEncoding,
		base64.RawStdEncoding,
		base64.URLEncoding,
		base64.RawURLEncoding,
	}
	for _, enc := range encodings {
		if decoded, err := enc.DecodeString(s); err == nil && len(decoded) == KEKSize {
			return decoded, nil
		}
	}
	return nil, ErrInvalidKEK
}

func validateKeyID(id string) (string, error) {
	trimmed := strings.TrimSpace(id)
	if trimmed == "" || trimmed != id || strings.ContainsAny(trimmed, " \t\r\n") {
		return "", fmt.Errorf("%w: %q", ErrInvalidKeyID, id)
	}
	return trimmed, nil
}

// KEKProvider wraps and unwraps 256-bit data encryption keys (DEKs) using
// versioned key encryption keys (KEKs).
type KEKProvider interface {
	ActiveKEKID() string
	WrapDEK(ctx context.Context, kekID string, dek []byte) ([]byte, error)
	UnwrapDEK(ctx context.Context, kekID string, wrappedDEK []byte) ([]byte, error)
	Close() error
}

// LocalKEKProvider manages one or more in-memory 32-byte KEKs (typically loaded
// from environment variables or a mounted secret file) and wraps/unwraps DEKs
// using AES-256-GCM with fresh CSPRNG nonces.
type LocalKEKProvider struct {
	mu          sync.RWMutex
	activeKeyID string
	keys        map[string][]byte
	closed      bool
}

// NewLocalKEKProvider constructs a LocalKEKProvider from raw 32-byte KEKs.
// All input slices are defensively copied; callers may zero their own slices
// immediately after construction.
func NewLocalKEKProvider(activeKeyID string, keys map[string][]byte) (*LocalKEKProvider, error) {
	active, err := validateKeyID(activeKeyID)
	if err != nil {
		return nil, err
	}
	if len(keys) == 0 {
		return nil, ErrInvalidKEK
	}
	copied := make(map[string][]byte, len(keys))
	for id, k := range keys {
		validID, idErr := validateKeyID(id)
		if idErr != nil {
			zeroKeyMap(copied)
			return nil, idErr
		}
		if len(k) != KEKSize {
			zeroKeyMap(copied)
			return nil, fmt.Errorf("%w: key %q has %d bytes", ErrInvalidKEK, validID, len(k))
		}
		buf := make([]byte, KEKSize)
		copy(buf, k)
		copied[validID] = buf
	}
	if _, ok := copied[active]; !ok {
		zeroKeyMap(copied)
		return nil, fmt.Errorf("%w: active key %q not in keyring", ErrKEKNotFound, active)
	}
	return &LocalKEKProvider{
		activeKeyID: active,
		keys:        copied,
	}, nil
}

// NewLocalKEKProviderFromEncoded decodes hex/base64-encoded 32-byte KEKs and
// constructs a LocalKEKProvider.
func NewLocalKEKProviderFromEncoded(activeKeyID string, encodedKeys map[string]string) (*LocalKEKProvider, error) {
	if len(encodedKeys) == 0 {
		return nil, ErrInvalidKEK
	}
	raw := make(map[string][]byte, len(encodedKeys))
	defer zeroKeyMap(raw)
	for id, encoded := range encodedKeys {
		decoded, err := DecodeKEK(encoded)
		if err != nil {
			return nil, fmt.Errorf("key %q: %w", id, err)
		}
		raw[id] = decoded
	}
	return NewLocalKEKProvider(activeKeyID, raw)
}

func zeroKeyMap(m map[string][]byte) {
	for id, k := range m {
		clear(k)
		delete(m, id)
	}
}

// ActiveKEKID returns the currently active KEK version identifier.
func (p *LocalKEKProvider) ActiveKEKID() string {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.activeKeyID
}

// RotateActiveKey installs (or selects) a new active 32-byte KEK while keeping
// prior KEKs available for decrypting previously wrapped DEKs.
func (p *LocalKEKProvider) RotateActiveKey(newKeyID string, newKey []byte) error {
	validID, err := validateKeyID(newKeyID)
	if err != nil {
		return err
	}
	if len(newKey) != KEKSize {
		return fmt.Errorf("%w: key %q has %d bytes", ErrInvalidKEK, validID, len(newKey))
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return ErrProviderClosed
	}
	buf := make([]byte, KEKSize)
	copy(buf, newKey)
	if old, exists := p.keys[validID]; exists {
		clear(old)
	}
	p.keys[validID] = buf
	p.activeKeyID = validID
	return nil
}

// WrapDEK encrypts a 32-byte DEK under the specified KEK using AES-256-GCM
// with a fresh 96-bit CSPRNG nonce and kekID bound as AAD.
func (p *LocalKEKProvider) WrapDEK(ctx context.Context, kekID string, dek []byte) ([]byte, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	if len(dek) != DEKSize {
		return nil, ErrInvalidDEK
	}
	p.mu.RLock()
	if p.closed {
		p.mu.RUnlock()
		return nil, ErrProviderClosed
	}
	kek, ok := p.keys[kekID]
	if !ok {
		p.mu.RUnlock()
		return nil, fmt.Errorf("%w: %q", ErrKEKNotFound, kekID)
	}
	block, err := aes.NewCipher(kek)
	p.mu.RUnlock()
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, fmt.Errorf("crypto: generate wrap nonce: %w", err)
	}
	return gcm.Seal(nonce, nonce, dek, []byte("kek:"+kekID)), nil
}

// UnwrapDEK decrypts a wrapped DEK under the specified KEK and verifies its
// GCM authentication tag and KEK ID binding.
func (p *LocalKEKProvider) UnwrapDEK(ctx context.Context, kekID string, wrappedDEK []byte) ([]byte, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	p.mu.RLock()
	if p.closed {
		p.mu.RUnlock()
		return nil, ErrProviderClosed
	}
	kek, ok := p.keys[kekID]
	if !ok {
		p.mu.RUnlock()
		return nil, fmt.Errorf("%w: %q", ErrKEKNotFound, kekID)
	}
	block, err := aes.NewCipher(kek)
	p.mu.RUnlock()
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	nonceSize := gcm.NonceSize()
	if len(wrappedDEK) < nonceSize+gcm.Overhead()+DEKSize {
		return nil, ErrInvalidEnvelope
	}
	nonce := wrappedDEK[:nonceSize]
	ciphertext := wrappedDEK[nonceSize:]
	dek, err := gcm.Open(nil, nonce, ciphertext, []byte("kek:"+kekID))
	if err != nil {
		return nil, fmt.Errorf("%w: unwrap failed: %v", ErrDecryptFailed, err)
	}
	if len(dek) != DEKSize {
		clear(dek)
		return nil, ErrInvalidDEK
	}
	return dek, nil
}

// Close zeroizes all in-memory KEK material via clear(...) and marks the
// provider closed. Close is idempotent.
func (p *LocalKEKProvider) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil
	}
	p.closed = true
	zeroKeyMap(p.keys)
	return nil
}

// ExternalKEKConfig describes connection parameters for a remote KMS/Vault KEK
// provider ("aws_kms", "gcp_kms", or "vault").
type ExternalKEKConfig struct {
	Provider    string
	ActiveKeyID string
	Options     map[string]string
}

// KEKProviderFactory constructs a KEKProvider for an external KMS backend.
type KEKProviderFactory func(ctx context.Context, cfg ExternalKEKConfig) (KEKProvider, error)

// ExternalKEKProvider adapts remote KMS wrap/unwrap callbacks into a KEKProvider
// with lifecycle safety.
type ExternalKEKProvider struct {
	providerName string
	activeKeyID  string
	wrapFn       func(ctx context.Context, kekID string, dek []byte) ([]byte, error)
	unwrapFn     func(ctx context.Context, kekID string, wrappedDEK []byte) ([]byte, error)
	closeFn      func() error
	closed       atomic.Bool
}

// NewExternalKEKProviderAdapter creates an ExternalKEKProvider backed by the
// provided wrap/unwrap/close functions.
func NewExternalKEKProviderAdapter(
	providerName string,
	activeKeyID string,
	wrapFn func(ctx context.Context, kekID string, dek []byte) ([]byte, error),
	unwrapFn func(ctx context.Context, kekID string, wrappedDEK []byte) ([]byte, error),
	closeFn func() error,
) (*ExternalKEKProvider, error) {
	name := strings.ToLower(strings.TrimSpace(providerName))
	switch name {
	case ProviderAWSKMS, ProviderGCPKMS, ProviderVault:
	default:
		return nil, fmt.Errorf("%w: %q", ErrUnsupportedProvider, providerName)
	}
	validID, err := validateKeyID(activeKeyID)
	if err != nil {
		return nil, err
	}
	if wrapFn == nil || unwrapFn == nil {
		return nil, errors.New("crypto: external KEK provider requires non-nil wrap and unwrap functions")
	}
	return &ExternalKEKProvider{
		providerName: name,
		activeKeyID:  validID,
		wrapFn:       wrapFn,
		unwrapFn:     unwrapFn,
		closeFn:      closeFn,
	}, nil
}

// ProviderName returns the external provider type ("aws_kms", "gcp_kms", "vault").
func (p *ExternalKEKProvider) ProviderName() string {
	return p.providerName
}

// ActiveKEKID returns the active external KMS key identifier.
func (p *ExternalKEKProvider) ActiveKEKID() string {
	return p.activeKeyID
}

// WrapDEK delegates DEK wrapping to the configured external KMS backend.
func (p *ExternalKEKProvider) WrapDEK(ctx context.Context, kekID string, dek []byte) ([]byte, error) {
	if p.closed.Load() {
		return nil, ErrProviderClosed
	}
	if len(dek) != DEKSize {
		return nil, ErrInvalidDEK
	}
	return p.wrapFn(ctx, kekID, dek)
}

// UnwrapDEK delegates DEK unwrapping to the configured external KMS backend.
func (p *ExternalKEKProvider) UnwrapDEK(ctx context.Context, kekID string, wrappedDEK []byte) ([]byte, error) {
	if p.closed.Load() {
		return nil, ErrProviderClosed
	}
	dek, err := p.unwrapFn(ctx, kekID, wrappedDEK)
	if err != nil {
		return nil, err
	}
	if len(dek) != DEKSize {
		clear(dek)
		return nil, ErrInvalidDEK
	}
	return dek, nil
}

// Close closes the external provider adapter. Close is idempotent.
func (p *ExternalKEKProvider) Close() error {
	if !p.closed.CompareAndSwap(false, true) {
		return nil
	}
	if p.closeFn != nil {
		return p.closeFn()
	}
	return nil
}

var (
	kekFactoryMu sync.RWMutex
	kekFactories = map[string]KEKProviderFactory{}
)

// RegisterKEKProviderFactory registers a factory for an external KMS provider
// ("aws_kms", "gcp_kms", or "vault").
func RegisterKEKProviderFactory(provider string, factory KEKProviderFactory) error {
	name := strings.ToLower(strings.TrimSpace(provider))
	switch name {
	case ProviderAWSKMS, ProviderGCPKMS, ProviderVault:
	default:
		return fmt.Errorf("%w: %q", ErrUnsupportedProvider, provider)
	}
	if factory == nil {
		return errors.New("crypto: KEK provider factory must not be nil")
	}
	kekFactoryMu.Lock()
	defer kekFactoryMu.Unlock()
	kekFactories[name] = factory
	return nil
}

// UnregisterKEKProviderFactory removes a previously registered external KMS
// provider factory.
func UnregisterKEKProviderFactory(provider string) {
	name := strings.ToLower(strings.TrimSpace(provider))
	kekFactoryMu.Lock()
	defer kekFactoryMu.Unlock()
	delete(kekFactories, name)
}

// RegisteredKEKProviders returns the sorted list of registered external KEK
// provider names.
func RegisteredKEKProviders() []string {
	kekFactoryMu.RLock()
	defer kekFactoryMu.RUnlock()
	out := make([]string, 0, len(kekFactories))
	for name := range kekFactories {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

// NewExternalKEKProvider instantiates a registered external KEK provider
// ("aws_kms", "gcp_kms", or "vault").
func NewExternalKEKProvider(ctx context.Context, cfg ExternalKEKConfig) (KEKProvider, error) {
	name := strings.ToLower(strings.TrimSpace(cfg.Provider))
	switch name {
	case ProviderAWSKMS, ProviderGCPKMS, ProviderVault:
	default:
		return nil, fmt.Errorf("%w: %q", ErrUnsupportedProvider, cfg.Provider)
	}
	kekFactoryMu.RLock()
	factory, ok := kekFactories[name]
	kekFactoryMu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("%w: no factory registered for %q", ErrUnsupportedProvider, name)
	}
	cfg.Provider = name
	return factory(ctx, cfg)
}

// dekCacheEntry holds a single cached unwrapped DEK.
type dekCacheEntry struct {
	key       string
	dek       []byte
	expiresAt time.Time
}

// dekCache is a bounded LRU cache of unwrapped DEKs with strict TTL expiration
// and explicit clear(entry.dek) zeroization on eviction, expiration, and Close.
type dekCache struct {
	mu         sync.Mutex
	maxEntries int
	ttl        time.Duration
	nowFn      func() time.Time
	list       *list.List
	items      map[string]*list.Element
	closed     bool
}

func newDEKCache(maxEntries int, ttl time.Duration, nowFn func() time.Time) *dekCache {
	if nowFn == nil {
		nowFn = time.Now
	}
	return &dekCache{
		maxEntries: maxEntries,
		ttl:        ttl,
		nowFn:      nowFn,
		list:       list.New(),
		items:      make(map[string]*list.Element, min(maxEntries, 256)),
	}
}

func (c *dekCache) get(key string) ([]byte, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.maxEntries <= 0 {
		return nil, false
	}
	elem, ok := c.items[key]
	if !ok {
		return nil, false
	}
	entry := elem.Value.(*dekCacheEntry)
	if !c.nowFn().Before(entry.expiresAt) {
		delete(c.items, key)
		c.list.Remove(elem)
		clear(entry.dek)
		return nil, false
	}
	c.list.MoveToFront(elem)
	out := make([]byte, len(entry.dek))
	copy(out, entry.dek)
	return out, true
}

func (c *dekCache) put(key string, dek []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.maxEntries <= 0 {
		return
	}
	now := c.nowFn()
	if elem, ok := c.items[key]; ok {
		entry := elem.Value.(*dekCacheEntry)
		clear(entry.dek)
		buf := make([]byte, len(dek))
		copy(buf, dek)
		entry.dek = buf
		entry.expiresAt = now.Add(c.ttl)
		c.list.MoveToFront(elem)
		return
	}
	for len(c.items) >= c.maxEntries {
		back := c.list.Back()
		if back == nil {
			break
		}
		evicted := back.Value.(*dekCacheEntry)
		delete(c.items, evicted.key)
		c.list.Remove(back)
		clear(evicted.dek)
	}
	buf := make([]byte, len(dek))
	copy(buf, dek)
	entry := &dekCacheEntry{
		key:       key,
		dek:       buf,
		expiresAt: now.Add(c.ttl),
	}
	elem := c.list.PushFront(entry)
	c.items[key] = elem
}

func (c *dekCache) len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.items)
}

func (c *dekCache) close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	c.closed = true
	for elem := c.list.Front(); elem != nil; elem = elem.Next() {
		entry := elem.Value.(*dekCacheEntry)
		clear(entry.dek)
	}
	clear(c.items)
	c.list.Init()
}

// EnvelopeOptions configures an EnvelopeEncryptor.
type EnvelopeOptions struct {
	// DEKCacheTTL controls how long unwrapped DEKs (and the active encrypt DEK)
	// remain cached. Defaults to 300s (5m); valid range is 60s..600s.
	DEKCacheTTL time.Duration
	// DEKCacheMaxEntries bounds the LRU DEK cache size. Defaults to 4096.
	DEKCacheMaxEntries int
	// RejectPlaintextOnRead controls the 3-phase rollout behavior on Decrypt:
	// false (Phase 1/2) allows dual-read passthrough of plaintext values;
	// true (Phase 3) rejects non-envelope values with ErrPlaintextRejected.
	RejectPlaintextOnRead bool
	// NowFunc overrides time.Now for deterministic TTL tests.
	NowFunc func() time.Time
}

type activeDEKState struct {
	kekID      string
	dek        []byte
	wrappedB64 string
	expiresAt  time.Time
	uses       int
}

// EnvelopeEncryptor performs AES-256-GCM envelope encryption and decryption
// backed by a KEKProvider and a bounded LRU DEK cache.
type EnvelopeEncryptor struct {
	provider              KEKProvider
	cache                 *dekCache
	ttl                   time.Duration
	nowFn                 func() time.Time
	rejectPlaintextOnRead bool

	mu        sync.Mutex
	activeDEK *activeDEKState
	closed    bool
}

// NewEnvelopeEncryptor constructs an EnvelopeEncryptor with validated cache
// bounds and mandatory AAD enforcement.
func NewEnvelopeEncryptor(provider KEKProvider, opts EnvelopeOptions) (*EnvelopeEncryptor, error) {
	if provider == nil {
		return nil, errors.New("crypto: KEKProvider must not be nil")
	}
	ttl := opts.DEKCacheTTL
	if ttl == 0 {
		ttl = DefaultDEKCacheTTL
	}
	if ttl < MinDEKCacheTTL || ttl > MaxDEKCacheTTL {
		return nil, fmt.Errorf("crypto: DEK cache TTL %s out of valid range [%s, %s]", ttl, MinDEKCacheTTL, MaxDEKCacheTTL)
	}
	maxEntries := opts.DEKCacheMaxEntries
	if maxEntries == 0 {
		maxEntries = DefaultDEKCacheMaxEntries
	}
	if maxEntries < 0 {
		return nil, fmt.Errorf("crypto: DEK cache max entries must be positive, got %d", maxEntries)
	}
	nowFn := opts.NowFunc
	if nowFn == nil {
		nowFn = time.Now
	}
	return &EnvelopeEncryptor{
		provider:              provider,
		cache:                 newDEKCache(maxEntries, ttl, nowFn),
		ttl:                   ttl,
		nowFn:                 nowFn,
		rejectPlaintextOnRead: opts.RejectPlaintextOnRead,
	}, nil
}

// RejectPlaintextOnRead reports whether plaintext values are rejected on Decrypt.
func (e *EnvelopeEncryptor) RejectPlaintextOnRead() bool {
	return e.rejectPlaintextOnRead
}

// Close zeroizes all cached DEKs (both encrypt-side and LRU decrypt cache) and
// closes the underlying KEKProvider. Close is idempotent.
func (e *EnvelopeEncryptor) Close() error {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return nil
	}
	e.closed = true
	if e.activeDEK != nil {
		clear(e.activeDEK.dek)
		e.activeDEK = nil
	}
	e.mu.Unlock()

	e.cache.close()
	return e.provider.Close()
}

// acquireEncryptDEK returns a defensive copy of the active 256-bit DEK along
// with its active kek_id and base64-encoded wrapped DEK.
func (e *EnvelopeEncryptor) acquireEncryptDEK(ctx context.Context) (kekID string, dekCopy []byte, wrappedB64 string, err error) {
	activeKEKID := e.provider.ActiveKEKID()
	now := e.nowFn()

	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		emitCredentialCryptoError("encrypt", activeKEKID)
		return "", nil, "", ErrEncryptorClosed
	}
	if e.activeDEK != nil &&
		e.activeDEK.kekID == activeKEKID &&
		now.Before(e.activeDEK.expiresAt) &&
		e.activeDEK.uses < maxActiveDEKEncryptUses {
		e.activeDEK.uses++
		out := make([]byte, len(e.activeDEK.dek))
		copy(out, e.activeDEK.dek)
		w := e.activeDEK.wrappedB64
		e.mu.Unlock()
		return activeKEKID, out, w, nil
	}
	if e.activeDEK != nil {
		clear(e.activeDEK.dek)
		e.activeDEK = nil
	}
	e.mu.Unlock()

	if _, idErr := validateKeyID(activeKEKID); idErr != nil {
		emitCredentialCryptoError("wrap", activeKEKID)
		return "", nil, "", idErr
	}

	newDEK := make([]byte, DEKSize)
	if _, rErr := io.ReadFull(rand.Reader, newDEK); rErr != nil {
		clear(newDEK)
		emitCredentialCryptoError("encrypt", activeKEKID)
		return "", nil, "", fmt.Errorf("crypto: generate DEK: %w", rErr)
	}

	wrapped, wErr := e.provider.WrapDEK(ctx, activeKEKID, newDEK)
	if wErr != nil {
		clear(newDEK)
		emitCredentialCryptoError("wrap", activeKEKID)
		return "", nil, "", wErr
	}
	wrappedEncoded := base64.StdEncoding.EncodeToString(wrapped)

	out := make([]byte, DEKSize)
	copy(out, newDEK)

	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		clear(newDEK)
		clear(out)
		emitCredentialCryptoError("encrypt", activeKEKID)
		return "", nil, "", ErrEncryptorClosed
	}
	if e.activeDEK != nil {
		clear(e.activeDEK.dek)
	}
	e.activeDEK = &activeDEKState{
		kekID:      activeKEKID,
		dek:        newDEK,
		wrappedB64: wrappedEncoded,
		expiresAt:  e.nowFn().Add(e.ttl),
		uses:       1,
	}
	e.mu.Unlock()

	// Warm the decrypt LRU cache so immediate reads avoid a redundant unwrap.
	e.cache.put(dekCacheKey(activeKEKID, wrappedEncoded), out)

	return activeKEKID, out, wrappedEncoded, nil
}

func dekCacheKey(kekID, wrappedB64 string) string {
	return kekID + ":" + wrappedB64
}

// Encrypt encrypts plaintext using AES-256-GCM with a fresh CSPRNG 96-bit nonce
// and mandatory non-empty AAD, returning:
//
//	enc:v1:{kek_id}:{base64(wrapped_dek)}.{base64(nonce||ct||tag)}
func (e *EnvelopeEncryptor) Encrypt(ctx context.Context, plaintext string, aad string) (string, error) {
	if aad == "" {
		emitCredentialCryptoError("encrypt", e.provider.ActiveKEKID())
		return "", ErrEmptyAAD
	}
	kekID, dek, wrappedB64, err := e.acquireEncryptDEK(ctx)
	if err != nil {
		return "", err
	}
	defer clear(dek)

	block, err := aes.NewCipher(dek)
	if err != nil {
		emitCredentialCryptoError("encrypt", kekID)
		return "", err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		emitCredentialCryptoError("encrypt", kekID)
		return "", err
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		emitCredentialCryptoError("encrypt", kekID)
		return "", fmt.Errorf("crypto: generate nonce: %w", err)
	}
	sealed := gcm.Seal(nonce, nonce, []byte(plaintext), []byte(aad))
	payloadB64 := base64.StdEncoding.EncodeToString(sealed)
	return EnvelopePrefix + kekID + ":" + wrappedB64 + "." + payloadB64, nil
}

// Decrypt decrypts an enc:v1: envelope ciphertext verifying the mandatory AAD.
// If value does not carry the enc:v1: prefix:
//   - when RejectPlaintextOnRead is false (Phase 1/2), returns value unchanged;
//   - when RejectPlaintextOnRead is true (Phase 3), returns ErrPlaintextRejected.
func (e *EnvelopeEncryptor) Decrypt(ctx context.Context, value string, aad string) (string, error) {
	if aad == "" {
		emitCredentialCryptoError("decrypt", "")
		return "", ErrEmptyAAD
	}

	e.mu.Lock()
	closed := e.closed
	e.mu.Unlock()
	if closed {
		emitCredentialCryptoError("decrypt", "")
		return "", ErrEncryptorClosed
	}

	if !IsEnvelopeCiphertext(value) {
		if e.rejectPlaintextOnRead {
			emitCredentialCryptoError("plaintext_rejected", "plaintext")
			return "", ErrPlaintextRejected
		}
		return value, nil
	}

	kekID, wrappedB64, wrappedDEK, payload, err := parseEnvelope(value)
	if err != nil {
		emitCredentialCryptoError("decrypt", kekID)
		return "", err
	}

	cacheKey := dekCacheKey(kekID, wrappedB64)
	dek, hit := e.cache.get(cacheKey)
	if !hit {
		dek, err = e.provider.UnwrapDEK(ctx, kekID, wrappedDEK)
		if err != nil {
			emitCredentialCryptoError("unwrap", kekID)
			return "", err
		}
		if len(dek) != DEKSize {
			clear(dek)
			emitCredentialCryptoError("unwrap", kekID)
			return "", ErrInvalidDEK
		}
		e.cache.put(cacheKey, dek)
	}
	defer clear(dek)

	block, err := aes.NewCipher(dek)
	if err != nil {
		emitCredentialCryptoError("decrypt", kekID)
		return "", err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		emitCredentialCryptoError("decrypt", kekID)
		return "", err
	}
	nonceSize := gcm.NonceSize()
	if len(payload) < nonceSize+gcm.Overhead() {
		emitCredentialCryptoError("decrypt", kekID)
		return "", ErrInvalidEnvelope
	}
	nonce := payload[:nonceSize]
	ciphertext := payload[nonceSize:]
	plaintext, err := gcm.Open(nil, nonce, ciphertext, []byte(aad))
	if err != nil {
		emitCredentialCryptoError("decrypt", kekID)
		return "", fmt.Errorf("%w: %v", ErrDecryptFailed, err)
	}
	result := string(plaintext)
	clear(plaintext)
	return result, nil
}

func parseEnvelope(value string) (kekID string, wrappedB64 string, wrappedDEK []byte, payload []byte, err error) {
	rest := strings.TrimPrefix(value, EnvelopePrefix)
	colonIdx := strings.LastIndexByte(rest, ':')
	if colonIdx <= 0 || colonIdx == len(rest)-1 {
		return "unknown", "", nil, nil, ErrInvalidEnvelope
	}
	kekID = rest[:colonIdx]
	body := rest[colonIdx+1:]
	dotIdx := strings.IndexByte(body, '.')
	if dotIdx <= 0 || dotIdx == len(body)-1 || strings.IndexByte(body[dotIdx+1:], '.') >= 0 {
		return kekID, "", nil, nil, ErrInvalidEnvelope
	}
	wrappedB64 = body[:dotIdx]
	payloadB64 := body[dotIdx+1:]

	wrappedDEK, err = base64.StdEncoding.DecodeString(wrappedB64)
	if err != nil || len(wrappedDEK) == 0 {
		return kekID, "", nil, nil, ErrInvalidEnvelope
	}
	payload, err = base64.StdEncoding.DecodeString(payloadB64)
	if err != nil || len(payload) == 0 {
		return kekID, "", nil, nil, ErrInvalidEnvelope
	}
	return kekID, wrappedB64, wrappedDEK, payload, nil
}

// EncryptCredentialMap clones creds without mutating the caller's map and
// encrypts only SensitiveCredentialKeys whose values are non-empty plaintext
// strings (skipping already-encrypted enc:v1: values for idempotency).
// Returns the cloned map, whether any field was encrypted, and any error.
func (e *EnvelopeEncryptor) EncryptCredentialMap(ctx context.Context, accountID int64, creds map[string]any) (map[string]any, bool, error) {
	if creds == nil {
		return nil, false, nil
	}
	out := make(map[string]any, len(creds))
	changed := false
	for k, v := range creds {
		out[k] = v
		if !IsSensitiveCredentialKey(k) {
			continue
		}
		s, ok := v.(string)
		if !ok || s == "" || IsEnvelopeCiphertext(s) {
			continue
		}
		enc, err := e.Encrypt(ctx, s, AccountCredentialAAD(accountID, k))
		if err != nil {
			return nil, false, err
		}
		out[k] = enc
		changed = true
	}
	return out, changed, nil
}

// DecryptCredentialMap clones creds without mutating the caller's map and
// decrypts only SensitiveCredentialKeys whose values are non-empty strings,
// leaving non-sensitive metadata keys untouched.
func (e *EnvelopeEncryptor) DecryptCredentialMap(ctx context.Context, accountID int64, creds map[string]any) (map[string]any, error) {
	if creds == nil {
		return nil, nil
	}
	out := make(map[string]any, len(creds))
	for k, v := range creds {
		out[k] = v
		if !IsSensitiveCredentialKey(k) {
			continue
		}
		s, ok := v.(string)
		if !ok || s == "" {
			continue
		}
		dec, err := e.Decrypt(ctx, s, AccountCredentialAAD(accountID, k))
		if err != nil {
			return nil, err
		}
		out[k] = dec
	}
	return out, nil
}
