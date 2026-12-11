//go:build unit

package service

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/model"
	"github.com/Wei-Shaw/sub2api/internal/pkg/antigravity"
	"github.com/Wei-Shaw/sub2api/internal/pkg/tlsfingerprint"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

type pr2RecordedCall struct {
	viaTLS      bool
	url         string
	proxyURL    string
	accountID   int64
	concurrency int
	profile     *tlsfingerprint.Profile
	strictProxy bool
	platform    string
	caller      string
}

type pr2CapturingUpstream struct {
	mu      sync.Mutex
	calls   []pr2RecordedCall
	handler func(req *http.Request) (*http.Response, error)
}

func (u *pr2CapturingUpstream) record(viaTLS bool, req *http.Request, proxyURL string, accountID int64, concurrency int, profile *tlsfingerprint.Profile) (*http.Response, error) {
	platform, caller := EgressCallerFromContext(req.Context())
	u.mu.Lock()
	u.calls = append(u.calls, pr2RecordedCall{
		viaTLS:      viaTLS,
		url:         req.URL.String(),
		proxyURL:    proxyURL,
		accountID:   accountID,
		concurrency: concurrency,
		profile:     profile,
		strictProxy: IsStrictProxyRequired(req.Context()),
		platform:    platform,
		caller:      caller,
	})
	u.mu.Unlock()
	if u.handler != nil {
		return u.handler(req)
	}
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body:       io.NopCloser(strings.NewReader(`{}`)),
	}, nil
}

func (u *pr2CapturingUpstream) Do(req *http.Request, proxyURL string, accountID int64, accountConcurrency int) (*http.Response, error) {
	return u.record(false, req, proxyURL, accountID, accountConcurrency, nil)
}

func (u *pr2CapturingUpstream) DoWithTLS(req *http.Request, proxyURL string, accountID int64, accountConcurrency int, profile *tlsfingerprint.Profile) (*http.Response, error) {
	return u.record(true, req, proxyURL, accountID, accountConcurrency, profile)
}

type pr2ProxyRepoStub struct {
	ProxyRepository
	proxiesByID      map[int64]*Proxy
	getErr           error
	ensureCapErr     error
	ensureCapCalls   [][2]int64 // [proxyID, excludeAccountID]
	claimStandbyFunc func(ctx context.Context, regionHint string, accountID int64) (*Proxy, error)
}

func (r *pr2ProxyRepoStub) GetByID(_ context.Context, id int64) (*Proxy, error) {
	if r.getErr != nil {
		return nil, r.getErr
	}
	p, ok := r.proxiesByID[id]
	if !ok {
		return nil, nil
	}
	return p, nil
}

func (r *pr2ProxyRepoStub) EnsureProxyCapacity(_ context.Context, proxyID int64, excludeAccountID int64) error {
	r.ensureCapCalls = append(r.ensureCapCalls, [2]int64{proxyID, excludeAccountID})
	return r.ensureCapErr
}

func (r *pr2ProxyRepoStub) ClaimStandbyCleanProxy(ctx context.Context, regionHint string, accountID int64) (*Proxy, error) {
	if r.claimStandbyFunc != nil {
		return r.claimStandbyFunc(ctx, regionHint, accountID)
	}
	return nil, ErrProxyRequiredOrUnavailable
}

type pr2EvictorStub struct {
	evicted []int64
}

func (e *pr2EvictorStub) EvictAccountClient(accountID int64) {
	e.evicted = append(e.evicted, accountID)
}

func TestAntigravityOAuthService_FailClosedProxyResolution(t *testing.T) {
	now := time.Now()
	past := now.Add(-time.Hour)
	future := now.Add(time.Hour)
	proxyID := int64(42)

	cases := []struct {
		name string
		repo *pr2ProxyRepoStub
	}{
		{
			name: "repo error",
			repo: &pr2ProxyRepoStub{getErr: errors.New("db unavailable")},
		},
		{
			name: "nil proxy",
			repo: &pr2ProxyRepoStub{proxiesByID: map[int64]*Proxy{}},
		},
		{
			name: "inactive proxy",
			repo: &pr2ProxyRepoStub{proxiesByID: map[int64]*Proxy{
				proxyID: {ID: proxyID, Protocol: "http", Host: "10.0.0.1", Port: 8080, Status: StatusDisabled},
			}},
		},
		{
			name: "expired proxy",
			repo: &pr2ProxyRepoStub{proxiesByID: map[int64]*Proxy{
				proxyID: {ID: proxyID, Protocol: "http", Host: "10.0.0.1", Port: 8080, Status: StatusActive, ExpiresAt: &past},
			}},
		},
		{
			name: "quarantined by pool_role",
			repo: &pr2ProxyRepoStub{proxiesByID: map[int64]*Proxy{
				proxyID: {ID: proxyID, Protocol: "http", Host: "10.0.0.1", Port: 8080, Status: StatusActive, PoolRole: ProxyPoolRoleQuarantined},
			}},
		},
		{
			name: "quarantined by window",
			repo: &pr2ProxyRepoStub{proxiesByID: map[int64]*Proxy{
				proxyID: {ID: proxyID, Protocol: "http", Host: "10.0.0.1", Port: 8080, Status: StatusActive, QuarantinedUntil: &future},
			}},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			upstream := &pr2CapturingUpstream{}
			privacySvc := NewAntigravityPrivacyService(upstream, nil, nil)
			svc := NewAntigravityOAuthService(tc.repo, upstream, nil, privacySvc, nil)
			defer svc.Stop()

			// 1. GenerateAuthURL must fail closed.
			_, err := svc.GenerateAuthURL(context.Background(), &proxyID)
			require.ErrorIs(t, err, ErrProxyRequiredOrUnavailable)

			// 2. ExchangeCode with an explicit unavailable proxyID must fail closed.
			sessionID := "sess-" + tc.name
			svc.sessionStore.Set(sessionID, &antigravity.OAuthSession{
				State:        "state-1",
				CodeVerifier: "verifier-1",
				CreatedAt:    time.Now(),
			})
			_, err = svc.ExchangeCode(context.Background(), &AntigravityExchangeCodeInput{
				SessionID: sessionID,
				State:     "state-1",
				Code:      "code-1",
				ProxyID:   &proxyID,
			})
			require.ErrorIs(t, err, ErrProxyRequiredOrUnavailable)

			// 3. ValidateRefreshToken must fail closed.
			_, err = svc.ValidateRefreshToken(context.Background(), "rt-1", &proxyID)
			require.ErrorIs(t, err, ErrProxyRequiredOrUnavailable)

			// 4. RefreshAccountToken must fail closed.
			acc := &Account{
				ID:          101,
				Platform:    PlatformAntigravity,
				Type:        AccountTypeOAuth,
				ProxyID:     &proxyID,
				Credentials: map[string]any{"refresh_token": "rt-1"},
			}
			_, err = svc.RefreshAccountToken(context.Background(), acc)
			require.ErrorIs(t, err, ErrProxyRequiredOrUnavailable)

			// 5. FillProjectID must fail closed.
			_, err = svc.FillProjectID(context.Background(), acc, "at-1")
			require.ErrorIs(t, err, ErrProxyRequiredOrUnavailable)

			// Zero outbound calls must have been attempted.
			require.Empty(t, upstream.calls)
		})
	}
}

func TestAntigravityOAuthService_RoutesViaDoWithTLSAndStrictProxy(t *testing.T) {
	proxyID := int64(55)
	repo := &pr2ProxyRepoStub{
		proxiesByID: map[int64]*Proxy{
			proxyID: {ID: proxyID, Protocol: "http", Host: "10.10.0.55", Port: 8080, Status: StatusActive},
		},
	}
	upstream := &pr2CapturingUpstream{
		handler: func(req *http.Request) (*http.Response, error) {
			switch {
			case strings.Contains(req.URL.String(), "oauth2.googleapis.com/token"):
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{"application/json"}},
					Body:       io.NopCloser(strings.NewReader(`{"access_token":"at-new","refresh_token":"rt-new","expires_in":3600,"token_type":"Bearer"}`)),
				}, nil
			case strings.Contains(req.URL.String(), "userinfo"):
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{"application/json"}},
					Body:       io.NopCloser(strings.NewReader(`{"email":"user@example.com"}`)),
				}, nil
			case strings.Contains(req.URL.String(), "loadCodeAssist"):
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{"application/json"}},
					Body:       io.NopCloser(strings.NewReader(`{"cloudaicompanionProject":"proj-123","paidTier":{"id":"g1-pro-tier"}}`)),
				}, nil
			case strings.Contains(req.URL.String(), "setUserSettings"):
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{"application/json"}},
					Body:       io.NopCloser(strings.NewReader(`{"userSettings":{}}`)),
				}, nil
			case strings.Contains(req.URL.String(), "fetchUserInfo"):
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{"application/json"}},
					Body:       io.NopCloser(strings.NewReader(`{"userSettings":{}}`)),
				}, nil
			default:
				return &http.Response{
					StatusCode: http.StatusNotFound,
					Header:     http.Header{},
					Body:       io.NopCloser(strings.NewReader(`not found`)),
				}, nil
			}
		},
	}

	tlsSvc := &TLSFingerprintProfileService{}
	tlsSvc.setLocalCache([]*model.TLSFingerprintProfile{
		{ID: 7, Name: "custom-ag-chrome", ALPNProtocols: []string{"h2", "http/1.1"}, CipherSuites: []uint16{0x1301}},
	})
	cfg := &config.Config{}
	cfg.Gateway.StrictProxyPlatforms = []string{PlatformAntigravity, PlatformGemini}

	privacySvc := NewAntigravityPrivacyService(upstream, tlsSvc, cfg)
	oauthSvc := NewAntigravityOAuthService(repo, upstream, tlsSvc, privacySvc, cfg)
	defer oauthSvc.Stop()

	// Initial OAuth exchange (accountID = 0, DefaultAntigravityTLSProfile)
	authRes, err := oauthSvc.GenerateAuthURL(context.Background(), &proxyID)
	require.NoError(t, err)
	tokenInfo, err := oauthSvc.ExchangeCode(context.Background(), &AntigravityExchangeCodeInput{
		SessionID: authRes.SessionID,
		State:     authRes.State,
		Code:      "auth-code",
	})
	require.NoError(t, err)
	require.Equal(t, "at-new", tokenInfo.AccessToken)
	require.Equal(t, "proj-123", tokenInfo.ProjectID)
	require.Equal(t, AntigravityPrivacySet, tokenInfo.PrivacyMode)
	require.GreaterOrEqual(t, len(upstream.calls), 5)

	for _, call := range upstream.calls {
		require.True(t, call.viaTLS, "expected DoWithTLS for %s", call.url)
		require.Equal(t, "http://10.10.0.55:8080", call.proxyURL)
		require.Equal(t, int64(0), call.accountID)
		require.True(t, call.strictProxy, "expected WithStrictProxyRequired for %s", call.url)
		require.Equal(t, PlatformAntigravity, call.platform)
		require.NotNil(t, call.profile)
		require.Contains(t, call.profile.Name, "Antigravity")
	}

	// Account-scoped refresh must pass account.ID and account's pinned TLS profile.
	upstream.calls = nil
	acc := &Account{
		ID:          888,
		Platform:    PlatformAntigravity,
		Type:        AccountTypeOAuth,
		ProxyID:     &proxyID,
		Concurrency: 5,
		Credentials: map[string]any{"refresh_token": "rt-existing"},
		Extra:       map[string]any{AccountExtraTLSFPProfileIDKey: int64(7)},
	}
	refreshed, err := oauthSvc.RefreshAccountToken(context.Background(), acc)
	require.NoError(t, err)
	require.Equal(t, "at-new", refreshed.AccessToken)
	require.GreaterOrEqual(t, len(upstream.calls), 2)
	for _, call := range upstream.calls {
		require.True(t, call.viaTLS)
		require.Equal(t, int64(888), call.accountID)
		require.Equal(t, 5, call.concurrency)
		require.True(t, call.strictProxy)
		require.Equal(t, "oauth", call.caller)
		require.NotNil(t, call.profile)
		require.Equal(t, "custom-ag-chrome", call.profile.Name)
	}
}

func TestAntigravityQuotaFetcherAndPrivacyService_RouteViaDoWithTLS(t *testing.T) {
	t.Setenv(antigravityForwardBaseURLEnv, "")
	upstream := &pr2CapturingUpstream{
		handler: func(req *http.Request) (*http.Response, error) {
			switch {
			case strings.Contains(req.URL.Path, "fetchAvailableModels"):
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{"application/json"}},
					Body:       io.NopCloser(strings.NewReader(`{"models":{"gemini-3-flash":{"quotaInfo":{"remainingFraction":0.5}}}}`)),
				}, nil
			case strings.Contains(req.URL.Path, "loadCodeAssist"):
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{"application/json"}},
					Body:       io.NopCloser(strings.NewReader(`{"paidTier":{"id":"g1-pro-tier"}}`)),
				}, nil
			case strings.Contains(req.URL.Path, "retrieveUserQuotaSummary"):
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{"application/json"}},
					Body:       io.NopCloser(strings.NewReader(`{"groups":[]}`)),
				}, nil
			case strings.Contains(req.URL.Path, "setUserSettings"), strings.Contains(req.URL.Path, "fetchUserInfo"):
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{"application/json"}},
					Body:       io.NopCloser(strings.NewReader(`{"userSettings":{}}`)),
				}, nil
			default:
				return &http.Response{
					StatusCode: http.StatusNotFound,
					Header:     http.Header{},
					Body:       io.NopCloser(strings.NewReader(`{}`)),
				}, nil
			}
		},
	}

	account := &Account{
		ID:          303,
		Platform:    PlatformAntigravity,
		Type:        AccountTypeOAuth,
		Concurrency: 4,
		Credentials: map[string]any{
			"access_token": "at-quota",
			"project_id":   "proj-quota",
		},
	}

	// QuotaFetcher
	fetcher := NewAntigravityQuotaFetcher(nil, &config.Config{}, upstream, nil)
	res, err := fetcher.FetchQuota(context.Background(), account, "http://10.0.0.3:8080")
	require.NoError(t, err)
	require.NotNil(t, res)
	require.Len(t, upstream.calls, 3)
	for _, call := range upstream.calls {
		require.True(t, call.viaTLS)
		require.Equal(t, "http://10.0.0.3:8080", call.proxyURL)
		require.Equal(t, int64(303), call.accountID)
		require.Equal(t, 4, call.concurrency)
		require.True(t, call.strictProxy)
		require.Equal(t, PlatformAntigravity, call.platform)
		require.Equal(t, "quota_fetcher", call.caller)
		require.NotNil(t, call.profile)
	}

	// QuotaFetcher with nil httpUpstream must fail closed (never standalone http.Client).
	nilFetcher := NewAntigravityQuotaFetcher(nil, &config.Config{}, nil, nil)
	_, err = nilFetcher.FetchQuota(context.Background(), account, "http://10.0.0.3:8080")
	require.ErrorIs(t, err, antigravity.ErrClientNotConfigured)

	// PrivacyService
	upstream.calls = nil
	privacySvc := NewAntigravityPrivacyService(upstream, nil, &config.Config{})
	mode := privacySvc.SetPrivacy(context.Background(), account, "at-quota", "proj-quota", "http://10.0.0.3:8080")
	require.Equal(t, AntigravityPrivacySet, mode)
	require.Len(t, upstream.calls, 2)
	for _, call := range upstream.calls {
		require.True(t, call.viaTLS)
		require.Equal(t, "http://10.0.0.3:8080", call.proxyURL)
		require.Equal(t, int64(303), call.accountID)
		require.True(t, call.strictProxy)
		require.Equal(t, PlatformAntigravity, call.platform)
		require.Equal(t, "privacy", call.caller)
		require.NotNil(t, call.profile)
	}

	// PrivacyService with nil httpUpstream must fail closed.
	nilPrivacy := NewAntigravityPrivacyService(nil, nil, &config.Config{})
	require.Equal(t, AntigravityPrivacyFailed, nilPrivacy.SetPrivacy(context.Background(), account, "at-quota", "proj-quota", "http://10.0.0.3:8080"))
}

func TestAntigravityGatewayAndCredits_DoWithTLSNonNilProfile(t *testing.T) {
	gin.SetMode(gin.TestMode)
	t.Setenv(antigravityForwardBaseURLEnv, "")

	upstream := &pr2CapturingUpstream{
		handler: func(req *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
				Body: io.NopCloser(strings.NewReader(
					`data: {"response":{"candidates":[{"content":{"parts":[{"text":"ok"}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":1,"candidatesTokenCount":1}}}` + "\n\n",
				)),
			}, nil
		},
	}

	svc := NewAntigravityGatewayService(nil, nil, nil, &AntigravityTokenProvider{}, nil, upstream, &SettingService{cfg: &config.Config{}}, nil)
	proxyID := int64(11)
	account := &Account{
		ID:          404,
		Name:        "ag-404",
		Platform:    PlatformAntigravity,
		Type:        AccountTypeOAuth,
		ProxyID:     &proxyID,
		Proxy:       &Proxy{ID: proxyID, Protocol: "http", Host: "10.0.0.11", Port: 8080, Status: StatusActive},
		Concurrency: 3,
		Credentials: map[string]any{
			"access_token": "at-404",
			"project_id":   "proj-404",
			"expires_at":   time.Now().Add(time.Hour).Format(time.RFC3339),
		},
	}

	// 1. ForwardGemini (via antigravityRetryLoop)
	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	reqBody := []byte(`{"contents":[{"role":"user","parts":[{"text":"hi"}]}]}`)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1beta/models/gemini-2.5-flash:generateContent", bytes.NewReader(reqBody))

	_, err := svc.ForwardGemini(context.Background(), c, account, "gemini-2.5-flash", "generateContent", false, reqBody, false)
	require.NoError(t, err)
	require.Len(t, upstream.calls, 1)
	require.True(t, upstream.calls[0].viaTLS)
	require.True(t, upstream.calls[0].strictProxy)
	require.Equal(t, PlatformAntigravity, upstream.calls[0].platform)
	require.Equal(t, "gateway_forward", upstream.calls[0].caller)
	require.NotNil(t, upstream.calls[0].profile)

	// 2. attemptCreditsOveragesRetry
	upstream.calls = nil
	res := svc.attemptCreditsOveragesRetry(antigravityRetryLoopParams{
		ctx:            context.Background(),
		prefix:         "[test]",
		account:        account,
		proxyURL:       "http://10.0.0.11:8080",
		accessToken:    "at-404",
		action:         "streamGenerateContent",
		body:           []byte(`{"project":"proj-404","model":"gemini-2.5-flash","request":{}}`),
		httpUpstream:   upstream,
		requestedModel: "gemini-2.5-flash",
	}, "https://cloudcode-pa.googleapis.com", "gemini-2.5-flash", 0, http.StatusTooManyRequests, nil)
	require.True(t, res.handled)
	require.NotNil(t, res.resp)
	_ = res.resp.Body.Close()
	require.Len(t, upstream.calls, 1)
	require.True(t, upstream.calls[0].viaTLS)
	require.True(t, upstream.calls[0].strictProxy)
	require.Equal(t, "gateway_credits_overages", upstream.calls[0].caller)
	require.NotNil(t, upstream.calls[0].profile)

	// 3. ForwardUpstream
	upstream.calls = nil
	upAcc := &Account{
		ID:          405,
		Name:        "ag-upstream",
		Platform:    PlatformAntigravity,
		Type:        AccountTypeUpstream,
		ProxyID:     &proxyID,
		Proxy:       account.Proxy,
		Concurrency: 2,
		Credentials: map[string]any{
			"base_url": "https://upstream.example.com",
			"api_key":  "sk-upstream",
		},
	}
	upstream.handler = func(_ *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": []string{"application/json"}},
			Body:       io.NopCloser(strings.NewReader(`{"id":"msg_1","usage":{"input_tokens":1,"output_tokens":1}}`)),
		}, nil
	}
	rec2 := httptest.NewRecorder()
	c2, _ := gin.CreateTestContext(rec2)
	claudeBody := []byte(`{"model":"claude-sonnet-4-5","messages":[{"role":"user","content":"hi"}],"max_tokens":16}`)
	c2.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", bytes.NewReader(claudeBody))
	_, err = svc.ForwardUpstream(context.Background(), c2, upAcc, claudeBody)
	require.NoError(t, err)
	require.Len(t, upstream.calls, 1)
	require.True(t, upstream.calls[0].viaTLS)
	require.True(t, upstream.calls[0].strictProxy)
	require.Equal(t, "gateway_upstream", upstream.calls[0].caller)
	require.NotNil(t, upstream.calls[0].profile)
}

func TestGeminiMessagesCompatService_DoWithTLSAndStrictProxy(t *testing.T) {
	gin.SetMode(gin.TestMode)

	upstream := &pr2CapturingUpstream{
		handler: func(_ *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"application/json"}},
				Body:       io.NopCloser(strings.NewReader(`{"response":{"candidates":[{"content":{"parts":[{"text":"hi"}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":2,"candidatesTokenCount":3}}}`)),
			}, nil
		},
	}

	cfg := &config.Config{}
	cfg.Gateway.StrictProxyPlatforms = []string{PlatformAntigravity, PlatformGemini}
	svc := NewGeminiMessagesCompatService(nil, nil, nil, nil, &GeminiTokenProvider{}, nil, upstream, nil, cfg)

	proxyID := int64(21)
	oauthAcc := &Account{
		ID:          501,
		Platform:    PlatformGemini,
		Type:        AccountTypeOAuth,
		ProxyID:     &proxyID,
		Proxy:       &Proxy{ID: proxyID, Protocol: "http", Host: "10.0.0.21", Port: 8080, Status: StatusActive},
		Concurrency: 2,
		Credentials: map[string]any{
			"access_token": "ya29.token",
			"project_id":   "gem-proj",
		},
	}

	// Gemini OAuth -> Forward must use DoWithTLS with non-nil Profile + WithStrictProxyRequired.
	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	msgBody := []byte(`{"model":"gemini-2.5-flash","max_tokens":16,"messages":[{"role":"user","content":"hello"}]}`)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", bytes.NewReader(msgBody))
	_, err := svc.Forward(context.Background(), c, oauthAcc, msgBody)
	require.NoError(t, err)
	require.Len(t, upstream.calls, 1)
	require.True(t, upstream.calls[0].viaTLS)
	require.True(t, upstream.calls[0].strictProxy)
	require.Equal(t, PlatformGemini, upstream.calls[0].platform)
	require.Equal(t, "gemini_messages", upstream.calls[0].caller)
	require.NotNil(t, upstream.calls[0].profile)

	// Gemini OAuth -> ForwardNative must use DoWithTLS with non-nil Profile + WithStrictProxyRequired.
	upstream.calls = nil
	recNative := httptest.NewRecorder()
	cNative, _ := gin.CreateTestContext(recNative)
	nativeBody := []byte(`{"contents":[{"role":"user","parts":[{"text":"hello"}]}]}`)
	cNative.Request = httptest.NewRequest(http.MethodPost, "/v1beta/models/gemini-2.5-flash:generateContent", bytes.NewReader(nativeBody))
	_, err = svc.ForwardNative(context.Background(), cNative, oauthAcc, "gemini-2.5-flash", "generateContent", false, nativeBody)
	require.NoError(t, err)
	require.Len(t, upstream.calls, 1)
	require.True(t, upstream.calls[0].viaTLS)
	require.True(t, upstream.calls[0].strictProxy)
	require.Equal(t, "gemini_native", upstream.calls[0].caller)
	require.NotNil(t, upstream.calls[0].profile)

	// Gemini APIKey -> ForwardNative calls DoWithTLS with strictProxy == false (non-strict account type).
	upstream.calls = nil
	upstream.handler = func(_ *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": []string{"application/json"}},
			Body:       io.NopCloser(strings.NewReader(`{"candidates":[{"content":{"parts":[{"text":"hi"}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":2,"candidatesTokenCount":3}}`)),
		}, nil
	}
	apiKeyAcc := &Account{
		ID:          502,
		Platform:    PlatformGemini,
		Type:        AccountTypeAPIKey,
		Concurrency: 2,
		Credentials: map[string]any{"api_key": "AIza-test"},
	}
	recKey := httptest.NewRecorder()
	cKey, _ := gin.CreateTestContext(recKey)
	cKey.Request = httptest.NewRequest(http.MethodPost, "/v1beta/models/gemini-2.5-flash:generateContent", bytes.NewReader(nativeBody))
	_, err = svc.ForwardNative(context.Background(), cKey, apiKeyAcc, "gemini-2.5-flash", "generateContent", false, nativeBody)
	require.NoError(t, err)
	require.Len(t, upstream.calls, 1)
	require.True(t, upstream.calls[0].viaTLS)
	require.False(t, upstream.calls[0].strictProxy)
}

func TestAdminAndAccountService_StrictProxyCapacityAndEviction(t *testing.T) {
	ctx := context.Background()
	proxyID := int64(77)
	newProxyID := int64(88)

	repo := newSparkShadowRepoStub()
	proxyRepo := &pr2ProxyRepoStub{
		proxiesByID: map[int64]*Proxy{
			proxyID:    {ID: proxyID, Protocol: "http", Host: "10.0.0.77", Port: 8080, Status: StatusActive, MaxAccounts: 1},
			newProxyID: {ID: newProxyID, Protocol: "http", Host: "10.0.0.88", Port: 8080, Status: StatusActive, MaxAccounts: 1},
		},
		ensureCapErr: ErrProxyAccountCapacityExceeded,
	}
	evictor := &pr2EvictorStub{}
	adminSvc := &adminServiceImpl{
		accountRepo:           repo,
		proxyRepo:             proxyRepo,
		upstreamClientEvictor: evictor,
	}

	// 1. CreateAccount on Antigravity fails when EnsureProxyCapacity returns ErrProxyAccountCapacityExceeded.
	_, err := adminSvc.CreateAccount(ctx, &CreateAccountInput{
		Name:                 "ag-cap-fail",
		Platform:             PlatformAntigravity,
		Type:                 AccountTypeOAuth,
		ProxyID:              &proxyID,
		SkipDefaultGroupBind: true,
	})
	require.ErrorIs(t, err, ErrProxyAccountCapacityExceeded)
	require.Equal(t, [][2]int64{{proxyID, 0}}, proxyRepo.ensureCapCalls)

	// 2. Non-strict OpenAI account skips EnsureProxyCapacity.
	proxyRepo.ensureCapCalls = nil
	openaiAcc, err := adminSvc.CreateAccount(ctx, &CreateAccountInput{
		Name:                 "openai-ok",
		Platform:             PlatformOpenAI,
		Type:                 AccountTypeOAuth,
		ProxyID:              &proxyID,
		SkipDefaultGroupBind: true,
	})
	require.NoError(t, err)
	require.NotNil(t, openaiAcc)
	require.Empty(t, proxyRepo.ensureCapCalls)

	// 3. CreateAccount on Antigravity succeeds when capacity available, then UpdateAccount enforces capacity + evicts client.
	proxyRepo.ensureCapErr = nil
	agAcc, err := adminSvc.CreateAccount(ctx, &CreateAccountInput{
		Name:                 "ag-ok",
		Platform:             PlatformAntigravity,
		Type:                 AccountTypeOAuth,
		ProxyID:              &proxyID,
		SkipDefaultGroupBind: true,
	})
	require.NoError(t, err)
	require.Equal(t, [][2]int64{{proxyID, 0}}, proxyRepo.ensureCapCalls)

	// UpdateAccount to newProxyID checks capacity with excludeAccountID == agAcc.ID and evicts upstream client.
	proxyRepo.ensureCapCalls = nil
	_, err = adminSvc.UpdateAccount(ctx, agAcc.ID, &UpdateAccountInput{ProxyID: &newProxyID})
	require.NoError(t, err)
	require.Equal(t, [][2]int64{{newProxyID, agAcc.ID}}, proxyRepo.ensureCapCalls)
	require.Equal(t, []int64{agAcc.ID}, evictor.evicted)

	// 4. BulkUpdateAccounts rejects binding 2 strict accounts to a 1:1 proxy.
	agAcc2, err := adminSvc.CreateAccount(ctx, &CreateAccountInput{
		Name:                 "ag-ok-2",
		Platform:             PlatformAntigravity,
		Type:                 AccountTypeOAuth,
		SkipDefaultGroupBind: true,
	})
	require.NoError(t, err)
	_, err = adminSvc.BulkUpdateAccounts(ctx, &BulkUpdateAccountsInput{
		AccountIDs: []int64{agAcc.ID, agAcc2.ID},
		ProxyID:    &proxyID,
	})
	require.ErrorIs(t, err, ErrProxyAccountCapacityExceeded)

	// 5. AccountService Create / Update enforces capacity & evicts client on proxy change.
	proxyRepo.ensureCapCalls = nil
	proxyRepo.ensureCapErr = ErrProxyAccountCapacityExceeded
	accSvc := NewAccountService(repo, nil, nil)
	accSvc.SetProxyIsolationRepository(proxyRepo)
	accSvc.SetUpstreamClientEvictor(evictor)

	_, err = accSvc.Create(ctx, CreateAccountRequest{
		Name:     "gem-oauth-fail",
		Platform: PlatformGemini,
		Type:     AccountTypeOAuth,
		ProxyID:  &proxyID,
	})
	require.ErrorIs(t, err, ErrProxyAccountCapacityExceeded)
	require.Equal(t, [][2]int64{{proxyID, 0}}, proxyRepo.ensureCapCalls)

	proxyRepo.ensureCapErr = nil
	proxyRepo.ensureCapCalls = nil
	evictor.evicted = nil
	_, err = accSvc.Update(ctx, agAcc.ID, UpdateAccountRequest{ProxyID: &proxyID})
	require.NoError(t, err)
	require.Equal(t, [][2]int64{{proxyID, agAcc.ID}}, proxyRepo.ensureCapCalls)
	require.Equal(t, []int64{agAcc.ID}, evictor.evicted)
}
