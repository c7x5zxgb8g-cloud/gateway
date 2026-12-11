//go:build unit

package repository

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/crypto"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

func testRandomHexKEK(t *testing.T) string {
	t.Helper()
	b := make([]byte, crypto.KEKSize)
	_, err := rand.Read(b)
	require.NoError(t, err)
	return hex.EncodeToString(b)
}

func TestProvideCredentialEnvelopeEncryptor(t *testing.T) {
	t.Run("disabled returns nil encryptor and nil error", func(t *testing.T) {
		enc, err := ProvideCredentialEnvelopeEncryptor(nil)
		require.NoError(t, err)
		require.Nil(t, enc)

		enc, err = ProvideCredentialEnvelopeEncryptor(&config.Config{})
		require.NoError(t, err)
		require.Nil(t, enc)
	})

	t.Run("enabled with valid local env KEK encrypts and decrypts cleanly", func(t *testing.T) {
		kekHex := testRandomHexKEK(t)
		cfg := &config.Config{
			Security: config.SecurityConfig{
				CredentialEncryption: config.CredentialEncryptionConfig{
					Enabled:               true,
					Provider:              crypto.ProviderEnv,
					ActiveKeyID:           "kek-2026-01",
					Keys:                  map[string]string{"kek-2026-01": kekHex},
					DEKCacheTTLSeconds:    120,
					DEKCacheMaxEntries:    128,
					RejectPlaintextOnRead: true,
				},
			},
		}

		enc, err := ProvideCredentialEnvelopeEncryptor(cfg)
		require.NoError(t, err)
		require.NotNil(t, enc)
		require.True(t, enc.RejectPlaintextOnRead())

		aad := crypto.AccountCredentialAAD(99, "access_token")
		ct, err := enc.Encrypt(context.Background(), "sk-secret-token", aad)
		require.NoError(t, err)
		require.True(t, crypto.IsEnvelopeCiphertext(ct))

		pt, err := enc.Decrypt(context.Background(), ct, aad)
		require.NoError(t, err)
		require.Equal(t, "sk-secret-token", pt)

		require.NoError(t, enc.Close())
	})

	t.Run("enabled with invalid KEK fails closed", func(t *testing.T) {
		cfg := &config.Config{
			Security: config.SecurityConfig{
				CredentialEncryption: config.CredentialEncryptionConfig{
					Enabled:            true,
					Provider:           crypto.ProviderEnv,
					ActiveKeyID:        "kek-bad",
					Keys:               map[string]string{"kek-bad": "not-a-valid-32-byte-key"},
					DEKCacheTTLSeconds: 120,
					DEKCacheMaxEntries: 128,
				},
			},
		}

		enc, err := ProvideCredentialEnvelopeEncryptor(cfg)
		require.Error(t, err)
		require.Nil(t, enc)
	})

	t.Run("enabled with missing active_key_id fails closed", func(t *testing.T) {
		kekHex := testRandomHexKEK(t)
		cfg := &config.Config{
			Security: config.SecurityConfig{
				CredentialEncryption: config.CredentialEncryptionConfig{
					Enabled:            true,
					Provider:           crypto.ProviderEnv,
					ActiveKeyID:        "kek-missing",
					Keys:               map[string]string{"kek-other": kekHex},
					DEKCacheTTLSeconds: 120,
					DEKCacheMaxEntries: 128,
				},
			},
		}

		enc, err := ProvideCredentialEnvelopeEncryptor(cfg)
		require.Error(t, err)
		require.Nil(t, enc)
	})

	t.Run("enabled with external provider fails when unregistered and works when registered", func(t *testing.T) {
		cfg := &config.Config{
			Security: config.SecurityConfig{
				CredentialEncryption: config.CredentialEncryptionConfig{
					Enabled:            true,
					Provider:           crypto.ProviderAWSKMS,
					ActiveKeyID:        "arn:aws:kms:us-east-1:123456789012:key/test",
					DEKCacheTTLSeconds: 120,
					DEKCacheMaxEntries: 128,
				},
			},
		}

		// Unregistered -> fails closed
		enc, err := ProvideCredentialEnvelopeEncryptor(cfg)
		require.Error(t, err)
		require.Nil(t, enc)

		// Register mock factory backed by a local provider
		kekBytes := make([]byte, crypto.KEKSize)
		_, err = rand.Read(kekBytes)
		require.NoError(t, err)
		require.NoError(t, crypto.RegisterKEKProviderFactory(crypto.ProviderAWSKMS, func(_ context.Context, extCfg crypto.ExternalKEKConfig) (crypto.KEKProvider, error) {
			return crypto.NewLocalKEKProvider(extCfg.ActiveKeyID, map[string][]byte{extCfg.ActiveKeyID: kekBytes})
		}))
		t.Cleanup(func() { crypto.UnregisterKEKProviderFactory(crypto.ProviderAWSKMS) })

		enc, err = ProvideCredentialEnvelopeEncryptor(cfg)
		require.NoError(t, err)
		require.NotNil(t, enc)
		require.NoError(t, enc.Close())
	})
}

func TestHTTPUpstreamPoolMetricsHooks_SizeAndEvictionReasons(t *testing.T) {
	var (
		mu             sync.Mutex
		lastPoolSize   = map[string]int{}
		evictionCounts = map[string]int{}
	)

	service.SetUpstreamClientPoolSizeHook(func(isolationMode string, size int) {
		mu.Lock()
		defer mu.Unlock()
		lastPoolSize[isolationMode] = size
	})
	service.SetUpstreamClientEvictionReasonHook(func(reason string, delta int) {
		mu.Lock()
		defer mu.Unlock()
		evictionCounts[reason] += delta
	})
	service.SetUpstreamClientEvictedHook(func(_ int64, evicted int) {
		mu.Lock()
		defer mu.Unlock()
		evictionCounts[service.UpstreamClientEvictionReasonAccountEvicted] += evicted
	})
	t.Cleanup(func() {
		service.SetUpstreamClientPoolSizeHook(nil)
		service.SetUpstreamClientEvictionReasonHook(nil)
		service.SetUpstreamClientEvictedHook(nil)
	})

	cfg := &config.Config{
		Gateway: config.GatewayConfig{
			ConnectionPoolIsolation: config.ConnectionPoolIsolationAccountProxy,
			MaxUpstreamClients:      2,
			ClientIdleTTLSeconds:    1,
		},
	}
	u := NewHTTPUpstream(cfg).(*httpUpstreamService)

	// Acquire 2 clients (both in-flight) -> pool size reaches 2
	e1, err := u.acquireClientWithProfileAndIsolation("", 101, 2, service.HTTPUpstreamProfileDefault, false)
	require.NoError(t, err)
	e2, err := u.acquireClientWithProfileAndIsolation("", 102, 2, service.HTTPUpstreamProfileDefault, false)
	require.NoError(t, err)

	mu.Lock()
	require.Equal(t, 2, lastPoolSize[config.ConnectionPoolIsolationAccountProxy])
	mu.Unlock()

	// 3rd client while both are in-flight -> errUpstreamClientLimitReached + reason="limit_reached"
	_, err = u.acquireClientWithProfileAndIsolation("", 103, 2, service.HTTPUpstreamProfileDefault, false)
	require.ErrorIs(t, err, errUpstreamClientLimitReached)

	mu.Lock()
	require.GreaterOrEqual(t, evictionCounts[service.UpstreamClientEvictionReasonLimitReached], 1)
	mu.Unlock()

	// Release e1 and mark it idle past TTL -> next acquire triggers idle_evicted
	atomic.StoreInt64(&e1.inFlight, 0)
	atomic.StoreInt64(&e1.lastUsed, time.Now().Add(-5*time.Second).UnixNano())

	e3, err := u.acquireClientWithProfileAndIsolation("", 103, 2, service.HTTPUpstreamProfileDefault, false)
	require.NoError(t, err)
	require.NotNil(t, e3)

	mu.Lock()
	require.GreaterOrEqual(t, evictionCounts[service.UpstreamClientEvictionReasonIdleEvicted], 1)
	require.Equal(t, 2, lastPoolSize[config.ConnectionPoolIsolationAccountProxy])
	mu.Unlock()

	// Release e2/e3 and evict account 102 -> triggers account_evicted & drops pool size to 1
	atomic.StoreInt64(&e2.inFlight, 0)
	atomic.StoreInt64(&e3.inFlight, 0)
	u.EvictAccountClient(102)

	mu.Lock()
	require.Equal(t, 1, evictionCounts[service.UpstreamClientEvictionReasonAccountEvicted])
	require.Equal(t, 1, lastPoolSize[config.ConnectionPoolIsolationAccountProxy])
	mu.Unlock()

	// Ensure HTTPUpstream interface compatibility remains intact
	var _ service.HTTPUpstream = u
	var _ *http.Client = e3.client
}
