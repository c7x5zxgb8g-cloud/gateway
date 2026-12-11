//go:build unit

package repository

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/tlsfingerprint"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
	"golang.org/x/net/http2"
)

func TestHTTPUpstreamStrictProxyBlocksDirectEgressOnDoAndDoWithTLS(t *testing.T) {
	var upstreamHits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		upstreamHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)

	var (
		mu             sync.Mutex
		blockedEvents  []string
	)
	service.SetDirectEgressBlockedHook(func(platform, caller string) {
		mu.Lock()
		blockedEvents = append(blockedEvents, platform+":"+caller)
		mu.Unlock()
	})
	t.Cleanup(func() { service.SetDirectEgressBlockedHook(nil) })

	upstream := NewHTTPUpstream(&config.Config{})
	svc := upstream.(*httpUpstreamService)

	ctx := service.WithStrictProxyRequired(context.Background())
	ctx = service.WithEgressCaller(ctx, "antigravity", "gateway_forward")

	// 1. Do with empty proxyURL -> ErrDirectEgressBlocked
	req1, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
	require.NoError(t, err)
	resp, err := upstream.Do(req1, "", 101, 2)
	require.Nil(t, resp)
	require.ErrorIs(t, err, service.ErrDirectEgressBlocked)

	// 2. Do with whitespace-only proxyURL -> ErrDirectEgressBlocked
	req2, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
	require.NoError(t, err)
	resp, err = upstream.Do(req2, "   \t  ", 101, 2)
	require.Nil(t, resp)
	require.ErrorIs(t, err, service.ErrDirectEgressBlocked)

	// 3. DoWithTLS with non-nil profile & HTTPS URL & empty proxyURL -> ErrDirectEgressBlocked
	tlsProfile := &tlsfingerprint.Profile{
		Name:          "antigravity-h2",
		ALPNProtocols: []string{"h2", "http/1.1"},
	}
	req3, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://daily-cloudcode-pa.googleapis.com/v1internal", nil)
	require.NoError(t, err)
	resp, err = upstream.DoWithTLS(req3, "", 101, 2, tlsProfile)
	require.Nil(t, resp)
	require.ErrorIs(t, err, service.ErrDirectEgressBlocked)

	// 4. DoWithTLS with nil profile & empty proxyURL -> ErrDirectEgressBlocked
	req4, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
	require.NoError(t, err)
	resp, err = upstream.DoWithTLS(req4, "", 101, 2, nil)
	require.Nil(t, resp)
	require.ErrorIs(t, err, service.ErrDirectEgressBlocked)

	require.Zero(t, upstreamHits.Load(), "strict proxy failure must never fall through to direct egress")
	svc.mu.RLock()
	require.Empty(t, svc.clients, "blocked direct egress must not cache any direct client")
	svc.mu.RUnlock()

	mu.Lock()
	require.Len(t, blockedEvents, 4)
	for _, ev := range blockedEvents {
		require.Equal(t, "antigravity:gateway_forward", ev)
	}
	mu.Unlock()
}

func TestHTTPUpstreamStrictProxyForcesAccountProxyIsolation(t *testing.T) {
	var proxyHits atomic.Int64
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		proxyHits.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(proxySrv.Close)

	// Global config explicitly uses proxy-only isolation, which would normally share
	// one client across all accounts using the same proxy URL.
	cfg := &config.Config{
		Gateway: config.GatewayConfig{
			ConnectionPoolIsolation: config.ConnectionPoolIsolationProxy,
			MaxIdleConns:            256,
			MaxIdleConnsPerHost:     120,
			MaxConnsPerHost:         256,
			IdleConnTimeoutSeconds:  90,
			MaxUpstreamClients:      1024,
			ClientIdleTTLSeconds:    900,
			StrictProxyPlatforms:    []string{"antigravity", "gemini"},
		},
	}
	require.True(t, cfg.IsStrictProxyPlatform("antigravity"))
	require.True(t, cfg.IsStrictProxyPlatform("GEMINI"))
	require.False(t, cfg.IsStrictProxyPlatform("anthropic"))

	upstream := NewHTTPUpstream(cfg)
	svc := upstream.(*httpUpstreamService)

	strictCtx := service.WithStrictProxyRequired(context.Background())

	for _, accountID := range []int64{101, 102} {
		req, err := http.NewRequestWithContext(strictCtx, http.MethodGet, "http://upstream.example/test", nil)
		require.NoError(t, err)
		resp, err := upstream.Do(req, proxySrv.URL, accountID, 0)
		require.NoError(t, err)
		require.Equal(t, http.StatusNoContent, resp.StatusCode)
		require.NoError(t, resp.Body.Close())
	}

	require.Equal(t, int64(2), proxyHits.Load())

	svc.mu.RLock()
	defer svc.mu.RUnlock()
	require.Len(t, svc.clients, 2, "strict proxy must force account_proxy isolation even when global mode is proxy")
	for key, entry := range svc.clients {
		require.True(t, strings.HasPrefix(key, "account:101|proxy:") || strings.HasPrefix(key, "account:102|proxy:"),
			"unexpected cache key: %s", key)
		transport, ok := entry.client.Transport.(*http.Transport)
		require.True(t, ok)
		require.LessOrEqual(t, transport.MaxIdleConnsPerHost, defaultStrictProxyMaxIdleConnsPerHost,
			"strict proxy client with concurrency=0 should bound idle conns per host for 500+ scale")
	}
}

func TestHTTPUpstreamTLSFingerprintDigestInCacheKeyAndPoolKey(t *testing.T) {
	cfg := &config.Config{
		Gateway: config.GatewayConfig{
			ConnectionPoolIsolation: config.ConnectionPoolIsolationAccountProxy,
			MaxUpstreamClients:      1024,
		},
	}
	upstream := NewHTTPUpstream(cfg)
	svc := upstream.(*httpUpstreamService)

	profileA := &tlsfingerprint.Profile{
		Name:          "profile-h1",
		EnableGREASE:  false,
		CipherSuites:  []uint16{0x1301, 0x1302},
		ALPNProtocols: []string{"http/1.1"},
	}
	profileB := &tlsfingerprint.Profile{
		Name:          "profile-h2",
		EnableGREASE:  true,
		CipherSuites:  []uint16{0x1301, 0x1302, 0x1303},
		ALPNProtocols: []string{"h2", "http/1.1"},
	}
	require.NotEqual(t, profileA.FingerprintDigest(), profileB.FingerprintDigest())

	entryA, err := svc.getClientEntryWithTLSAndIsolation("http://127.0.0.1:8080", 77, 2, profileA, service.HTTPUpstreamProfileDefault, false, true, true)
	require.NoError(t, err)
	entryB, err := svc.getClientEntryWithTLSAndIsolation("http://127.0.0.1:8080", 77, 2, profileB, service.HTTPUpstreamProfileDefault, false, true, true)
	require.NoError(t, err)

	require.NotSame(t, entryA, entryB, "distinct TLS fingerprints must never share the same client pool")
	require.Contains(t, entryA.poolKey, profileA.FingerprintDigest())
	require.Contains(t, entryB.poolKey, profileB.FingerprintDigest())

	svc.mu.RLock()
	require.Len(t, svc.clients, 2)
	var keys []string
	for k := range svc.clients {
		keys = append(keys, k)
	}
	svc.mu.RUnlock()

	joined := strings.Join(keys, "\n")
	require.Contains(t, joined, "|fp:"+profileA.FingerprintDigest())
	require.Contains(t, joined, "|fp:"+profileB.FingerprintDigest())
}

type closeIdleTrackingTransport struct {
	closedIdle atomic.Int64
}

func (t *closeIdleTrackingTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, nil
}

func (t *closeIdleTrackingTransport) CloseIdleConnections() {
	t.closedIdle.Add(1)
}

func TestHTTPUpstreamEvictAccountClient(t *testing.T) {
	var (
		mu            sync.Mutex
		evictedCalls  []int64
		evictedCounts []int
	)
	service.SetUpstreamClientEvictedHook(func(accountID int64, evicted int) {
		mu.Lock()
		evictedCalls = append(evictedCalls, accountID)
		evictedCounts = append(evictedCounts, evicted)
		mu.Unlock()
	})
	t.Cleanup(func() { service.SetUpstreamClientEvictedHook(nil) })

	upstream := NewHTTPUpstream(&config.Config{})
	evictor, ok := upstream.(service.UpstreamClientEvictor)
	require.True(t, ok, "httpUpstreamService must implement service.UpstreamClientEvictor")
	svc := upstream.(*httpUpstreamService)

	tr10Std := &closeIdleTrackingTransport{}
	tr10TLS := &closeIdleTrackingTransport{}
	tr20Std := &closeIdleTrackingTransport{}

	svc.mu.Lock()
	svc.clients["account:10|proxy:http://p1:8080"] = &upstreamClientEntry{
		client:    &http.Client{Transport: tr10Std},
		accountID: 10,
		proxyKey:  "http://p1:8080",
	}
	svc.clients["tls:account:10|proxy:http://p1:8080|fp:deadbeef"] = &upstreamClientEntry{
		client:    &http.Client{Transport: tr10TLS},
		accountID: 10,
		proxyKey:  "http://p1:8080",
	}
	svc.clients["account:20|proxy:http://p2:8080"] = &upstreamClientEntry{
		client:    &http.Client{Transport: tr20Std},
		accountID: 20,
		proxyKey:  "http://p2:8080",
	}
	svc.mu.Unlock()

	evictor.EvictAccountClient(10)

	require.Equal(t, int64(1), tr10Std.closedIdle.Load())
	require.Equal(t, int64(1), tr10TLS.closedIdle.Load())
	require.Zero(t, tr20Std.closedIdle.Load(), "other account's client must not be closed")

	svc.mu.RLock()
	require.Len(t, svc.clients, 1)
	_, ok20 := svc.clients["account:20|proxy:http://p2:8080"]
	svc.mu.RUnlock()
	require.True(t, ok20)

	mu.Lock()
	require.Equal(t, []int64{10}, evictedCalls)
	require.Equal(t, []int{2}, evictedCounts)
	mu.Unlock()

	// Concurrent eviction + creation must be race-free.
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			_, _ = svc.getClientEntryWithTLSAndIsolation("http://127.0.0.1:8080", 30, 1, &tlsfingerprint.Profile{ALPNProtocols: []string{"h2"}}, service.HTTPUpstreamProfileDefault, false, false, true)
		}()
		go func() {
			defer wg.Done()
			evictor.EvictAccountClient(30)
		}()
	}
	wg.Wait()
}

func TestBuildUpstreamTransportWithTLSFingerprint_HTTP2AndHTTPSProxy(t *testing.T) {
	settings := poolSettings{
		maxIdleConns:          8,
		maxIdleConnsPerHost:   4,
		maxConnsPerHost:       8,
		idleConnTimeout:       90 * time.Second,
		responseHeaderTimeout: 30 * time.Second,
	}
	h2Profile := &tlsfingerprint.Profile{
		Name:          "antigravity-h2",
		EnableGREASE:  true,
		ALPNProtocols: []string{"h2", "http/1.1"},
	}

	t.Run("direct H2 profile constructs http2.Transport with keepalive", func(t *testing.T) {
		rt, err := buildUpstreamTransportWithTLSFingerprint(settings, nil, h2Profile)
		require.NoError(t, err)
		h2t, ok := rt.(*http2.Transport)
		require.True(t, ok, "ALPN containing h2 must construct *http2.Transport")
		require.NotNil(t, h2t.DialTLSContext)
		require.Equal(t, 10*time.Second, h2t.ReadIdleTimeout)
		require.Equal(t, 5*time.Second, h2t.PingTimeout)
		require.Equal(t, 90*time.Second, h2t.IdleConnTimeout)
	})

	t.Run("https proxy with H2 profile constructs http2.Transport with HTTPSProxyDialer", func(t *testing.T) {
		proxyURL, err := url.Parse("https://user:pass@proxy.example:8443")
		require.NoError(t, err)
		rt, err := buildUpstreamTransportWithTLSFingerprint(settings, proxyURL, h2Profile)
		require.NoError(t, err)
		h2t, ok := rt.(*http2.Transport)
		require.True(t, ok, "https:// proxy + h2 ALPN must construct *http2.Transport")
		require.NotNil(t, h2t.DialTLSContext)
		require.Equal(t, 10*time.Second, h2t.ReadIdleTimeout)
		require.Equal(t, 5*time.Second, h2t.PingTimeout)
	})

	t.Run("forced HTTP/1.1 protocol mode honors H1 even when profile lists h2", func(t *testing.T) {
		proxyURL, err := url.Parse("https://proxy.example:8443")
		require.NoError(t, err)
		rt, err := buildUpstreamTransportWithTLSFingerprint(settings, proxyURL, h2Profile, upstreamProtocolModeOpenAIH1Fallback)
		require.NoError(t, err)
		h1t, ok := rt.(*http.Transport)
		require.True(t, ok, "forced H1 fallback must construct *http.Transport")
		require.False(t, h1t.ForceAttemptHTTP2)
		require.NotNil(t, h1t.DialTLSContext)
	})
}
