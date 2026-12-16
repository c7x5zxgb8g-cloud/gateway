//go:build unit

package service

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/antigravity"
	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/Wei-Shaw/sub2api/internal/pkg/tlsfingerprint"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

// ---------------------------------------------------------------------------
// In-memory test doubles for ModelCooldownCache & ThoughtSignatureCache
// ---------------------------------------------------------------------------

type mockPR4ModelCooldownCache struct {
	mu               sync.RWMutex
	cooldowns        map[string]*ModelCooldownEntry
	capExhausted     map[string]time.Time
	setCalls         []ModelCooldownEntry
	batchCalls       int
	capSetCalls      []string
	capSetTTLs       []time.Duration
	nowFunc          func() time.Time
}

func newMockPR4ModelCooldownCache() *mockPR4ModelCooldownCache {
	return &mockPR4ModelCooldownCache{
		cooldowns:    make(map[string]*ModelCooldownEntry),
		capExhausted: make(map[string]time.Time),
		nowFunc:      time.Now,
	}
}

func (m *mockPR4ModelCooldownCache) now() time.Time {
	if m.nowFunc != nil {
		return m.nowFunc()
	}
	return time.Now()
}

func (m *mockPR4ModelCooldownCache) key(accountID int64, bucketKey string) string {
	return fmt.Sprintf("%d:%s", accountID, bucketKey)
}

func (m *mockPR4ModelCooldownCache) SetCooldown(_ context.Context, accountID int64, bucketKey string, until time.Time, reason string, hard bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	entry := &ModelCooldownEntry{
		AccountID: accountID,
		BucketKey: bucketKey,
		Until:     until,
		Reason:    reason,
		Hard:      hard,
	}
	m.cooldowns[m.key(accountID, bucketKey)] = entry
	m.setCalls = append(m.setCalls, *entry)
	return nil
}

func (m *mockPR4ModelCooldownCache) GetCooldown(_ context.Context, accountID int64, bucketKey string) (*ModelCooldownEntry, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	entry := m.cooldowns[m.key(accountID, bucketKey)]
	if entry == nil || !m.now().Before(entry.Until) {
		return nil, nil
	}
	cp := *entry
	return &cp, nil
}

func (m *mockPR4ModelCooldownCache) GetCooldownsBatch(_ context.Context, accountIDs []int64, bucketKeys []string) (map[int64]*ModelCooldownEntry, error) {
	m.mu.Lock()
	m.batchCalls++
	m.mu.Unlock()

	m.mu.RLock()
	defer m.mu.RUnlock()
	now := m.now()
	out := make(map[int64]*ModelCooldownEntry)
	for _, id := range accountIDs {
		for _, bucket := range bucketKeys {
			entry := m.cooldowns[m.key(id, bucket)]
			if entry == nil || !now.Before(entry.Until) {
				continue
			}
			if existing := out[id]; existing == nil || entry.Until.After(existing.Until) {
				cp := *entry
				out[id] = &cp
			}
		}
	}
	return out, nil
}

func (m *mockPR4ModelCooldownCache) ClearCooldown(_ context.Context, accountID int64, bucketKey string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.cooldowns, m.key(accountID, bucketKey))
	return nil
}

func (m *mockPR4ModelCooldownCache) SetModelCapacityExhausted(_ context.Context, model string, ttl time.Duration) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if ttl <= 0 {
		ttl = DefaultModelCapacityExhaustedTTL
	}
	m.capExhausted[model] = m.now().Add(ttl)
	m.capSetCalls = append(m.capSetCalls, model)
	m.capSetTTLs = append(m.capSetTTLs, ttl)
	return nil
}

func (m *mockPR4ModelCooldownCache) GetModelCapacityExhaustedUntil(_ context.Context, model string) (time.Time, bool, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	until, ok := m.capExhausted[model]
	if !ok || !m.now().Before(until) {
		return time.Time{}, false, nil
	}
	return until, true, nil
}

type mockPR4ThoughtSignatureCache struct {
	mu                sync.RWMutex
	tools             map[string]string
	sessions          map[string]string
	batchCalls        int
	lastWriteCtxAlive bool
	writeNotify       chan struct{}
}

func newMockPR4ThoughtSignatureCache() *mockPR4ThoughtSignatureCache {
	return &mockPR4ThoughtSignatureCache{
		tools:       make(map[string]string),
		sessions:    make(map[string]string),
		writeNotify: make(chan struct{}, 32),
	}
}

func (m *mockPR4ThoughtSignatureCache) signalWrite() {
	select {
	case m.writeNotify <- struct{}{}:
	default:
	}
}

func (m *mockPR4ThoughtSignatureCache) SetToolSignature(ctx context.Context, groupID, accountID int64, toolCallID, sig string) error {
	if !IsValidRealThoughtSignature(sig) || strings.TrimSpace(toolCallID) == "" {
		return nil
	}
	m.mu.Lock()
	m.lastWriteCtxAlive = ctx.Err() == nil
	m.tools[BuildToolThoughtSignatureKey(groupID, accountID, toolCallID)] = strings.TrimSpace(sig)
	m.mu.Unlock()
	m.signalWrite()
	return nil
}

func (m *mockPR4ThoughtSignatureCache) GetToolSignaturesBatch(_ context.Context, groupID, accountID int64, toolCallIDs []string) (map[string]string, error) {
	m.mu.Lock()
	m.batchCalls++
	m.mu.Unlock()

	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make(map[string]string)
	for _, id := range toolCallIDs {
		id = strings.TrimSpace(id)
		if id == "" {
			continue
		}
		if sig, ok := m.tools[BuildToolThoughtSignatureKey(groupID, accountID, id)]; ok {
			out[id] = sig
		}
	}
	return out, nil
}

func (m *mockPR4ThoughtSignatureCache) SetSessionSignature(ctx context.Context, groupID, accountID int64, sessionHash, sig string) error {
	if !IsValidRealThoughtSignature(sig) || strings.TrimSpace(sessionHash) == "" {
		return nil
	}
	m.mu.Lock()
	m.lastWriteCtxAlive = ctx.Err() == nil
	m.sessions[BuildSessionThoughtSignatureKey(groupID, accountID, sessionHash)] = strings.TrimSpace(sig)
	m.mu.Unlock()
	m.signalWrite()
	return nil
}

func (m *mockPR4ThoughtSignatureCache) GetSessionSignature(_ context.Context, groupID, accountID int64, sessionHash string) (string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.sessions[BuildSessionThoughtSignatureKey(groupID, accountID, sessionHash)], nil
}

// ---------------------------------------------------------------------------
// 1. Merged max(header, body) reset delay parsing
// ---------------------------------------------------------------------------

func TestAntigravityPR4_MergedResetDelayParsing(t *testing.T) {
	now := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)

	t.Run("takes max of Retry-After header and RetryInfo.retryDelay", func(t *testing.T) {
		body := []byte(`{"error":{"status":"RESOURCE_EXHAUSTED","details":[{"@type":"type.googleapis.com/google.rpc.RetryInfo","retryDelay":"45s"}]}}`)

		// Header > body
		hdrLong := http.Header{"Retry-After": []string{"120"}}
		require.Equal(t, 120*time.Second, parseAntigravityMergedResetDelay(hdrLong, body, now))

		// Body > header
		hdrShort := http.Header{"Retry-After": []string{"10"}}
		require.Equal(t, 45*time.Second, parseAntigravityMergedResetDelay(hdrShort, body, now))
	})

	t.Run("parses ErrorInfo.metadata.quotaResetDelay and takes max over RetryInfo and Retry-After", func(t *testing.T) {
		body := []byte(`{
			"error": {
				"status": "RESOURCE_EXHAUSTED",
				"details": [
					{"@type": "type.googleapis.com/google.rpc.ErrorInfo", "reason": "RATE_LIMIT_EXCEEDED", "metadata": {"model": "gemini-3-pro", "quotaResetDelay": "3m20s"}},
					{"@type": "type.googleapis.com/google.rpc.RetryInfo", "retryDelay": "25s"}
				]
			}
		}`)
		hdr := http.Header{"Retry-After": []string{"60"}}
		require.Equal(t, 3*time.Minute+20*time.Second, parseAntigravityMergedResetDelay(hdr, body, now))

		info := parseAntigravitySmartRetryInfo(body)
		require.NotNil(t, info)
		require.Equal(t, 3*time.Minute+20*time.Second, info.RetryDelay)
		require.Equal(t, "gemini-3-pro", info.ModelName)
	})

	t.Run("parses natural-language reset durations", func(t *testing.T) {
		cases := []struct {
			name string
			msg  string
			want time.Duration
		}{
			{
				name: "compact hms after reset after",
				msg:  "You have exhausted your capacity on this model. Your quota will reset after 2h15m30s.",
				want: 2*time.Hour + 15*time.Minute + 30*time.Second,
			},
			{
				name: "fractional seconds after Please retry in",
				msg:  "Rate limit exceeded. Please retry in 12.5s.",
				want: 12500 * time.Millisecond,
			},
			{
				name: "wordy minutes and seconds after resets in",
				msg:  "Quota resets in 4 minutes 30 seconds",
				want: 4*time.Minute + 30*time.Second,
			},
			{
				name: "try again in seconds",
				msg:  "Too many requests, try again in 90s",
				want: 90 * time.Second,
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				body := []byte(fmt.Sprintf(`{"error":{"status":"RESOURCE_EXHAUSTED","message":%q}}`, tc.msg))
				got := parseAntigravityMergedResetDelay(http.Header{"Retry-After": []string{"5"}}, body, now)
				require.Equal(t, tc.want, got)
			})
		}
	})

	t.Run("handleUpstreamError 429 writes max(header, body) to ModelCooldownCache", func(t *testing.T) {
		currentNow := time.Now().UTC().Truncate(time.Second)
		cdCache := newMockPR4ModelCooldownCache()
		cdCache.nowFunc = func() time.Time { return currentNow }
		repo := &stubAntigravityAccountRepo{}
		svc := &AntigravityGatewayService{
			accountRepo: repo,
			nowFunc:     func() time.Time { return currentNow },
		}
		svc.SetModelCooldownCache(cdCache)
		account := &Account{ID: 101, Name: "ag-101", Platform: PlatformAntigravity}

		body := []byte(`{"error":{"message":"Quota will reset after 4m50s"}}`)
		hdr := http.Header{"Retry-After": []string{"30"}}
		svc.handleUpstreamError(context.Background(), "[test]", account, http.StatusTooManyRequests, hdr, body, "gemini-3-pro", 0, "", false)

		require.Empty(t, repo.rateCalls, "must never call account-level SetRateLimited")
		require.Empty(t, repo.modelRateLimitCalls, "must write to ModelCooldownCache instead of legacy SetModelRateLimit")

		entry, err := cdCache.GetCooldown(context.Background(), 101, AntigravityBucketGeminiPro)
		require.NoError(t, err)
		require.NotNil(t, entry)
		require.WithinDuration(t, currentNow.Add(4*time.Minute+50*time.Second), entry.Until, 5*time.Second)
	})
}

// ---------------------------------------------------------------------------
// 2. Multi-account MODEL_CAPACITY_EXHAUSTED cap=2 + distributed ag:cap_exhausted
// ---------------------------------------------------------------------------

func TestAntigravityPR4_ModelCapacityExhausted_MultiAccountCapAndDistributedDedup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cdCache := newMockPR4ModelCooldownCache()
		repo := &stubAntigravityAccountRepo{}
		stickyCache := &stubSmartRetryCache{}
		svc := &AntigravityGatewayService{
			accountRepo: repo,
			cache:       stickyCache,
		}
		svc.SetModelCooldownCache(cdCache)

		body503 := []byte(`{
			"error": {
				"code": 503,
				"status": "UNAVAILABLE",
				"details": [
					{"@type": "type.googleapis.com/google.rpc.ErrorInfo", "metadata": {"model": "gemini-3-pro-high"}, "reason": "MODEL_CAPACITY_EXHAUSTED"},
					{"@type": "type.googleapis.com/google.rpc.RetryInfo", "retryDelay": "39s"}
				],
				"message": "No capacity available"
			}
		}`)

		upstream := &mockSmartRetryUpstream{
			responses: []*http.Response{
				{StatusCode: http.StatusServiceUnavailable, Header: http.Header{}, Body: io.NopCloser(bytes.NewReader(body503))},
			},
			errors:     []error{nil},
			repeatLast: true,
		}

		account := &Account{ID: 201, Name: "ag-cap", Type: AccountTypeOAuth, Platform: PlatformAntigravity}
		params := antigravityRetryLoopParams{
			ctx:             context.Background(), // multi-account mode (no SingleAccountRetry)
			prefix:          "[test]",
			account:         account,
			accessToken:     "tok",
			action:          "streamGenerateContent",
			body:            []byte(`{}`),
			httpUpstream:    upstream,
			accountRepo:     repo,
			requestedModel:  "gemini-3-pro-high",
			groupID:         11,
			sessionHash:     "sess-cap",
			isStickySession: true,
			handleError:     svc.handleUpstreamError,
		}

		resp := &http.Response{StatusCode: http.StatusServiceUnavailable, Header: http.Header{}, Body: io.NopCloser(bytes.NewReader(body503))}
		start := time.Now()
		res := svc.handleSmartRetry(params, resp, body503, "https://ag.test", 0, []string{"https://ag.test"})
		elapsed := time.Since(start)

		require.NotNil(t, res)
		require.Equal(t, smartRetryActionBreakWithResp, res.action)
		require.NotNil(t, res.switchError, "multi-account pool must switch account after 2 retries")
		require.Equal(t, int64(201), res.switchError.OriginalAccountID)
		require.Len(t, upstream.calls, 2, "multi-account MODEL_CAPACITY_EXHAUSTED must cap same-account retries at 2")
		require.Equal(t, 2*time.Second, elapsed)
		require.Len(t, stickyCache.deleteCalls, 1)
		require.Empty(t, repo.rateCalls, "503 must never write account-level cooldown")
		require.Empty(t, repo.modelRateLimitCalls, "503 capacity exhausted must not write legacy model rate limit")
		require.Empty(t, cdCache.setCalls, "503 capacity exhausted must not write per-account model cooldown")

		// Verify distributed ag:cap_exhausted:{model} was set with 15s TTL
		require.Equal(t, []string{"gemini-3-pro-high"}, cdCache.capSetCalls)
		require.Equal(t, []time.Duration{15 * time.Second}, cdCache.capSetTTLs)
		until, active, err := cdCache.GetModelCapacityExhaustedUntil(context.Background(), "gemini-3-pro-high")
		require.NoError(t, err)
		require.True(t, active)
		require.True(t, until.After(time.Now()))

		// Second request while distributed ag:cap_exhausted:{model} is active skips retries immediately
		upstream2 := &mockSmartRetryUpstream{
			responses: []*http.Response{{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("ok"))}},
			errors:    []error{nil},
		}
		params.httpUpstream = upstream2
		resp2 := &http.Response{StatusCode: http.StatusServiceUnavailable, Header: http.Header{}, Body: io.NopCloser(bytes.NewReader(body503))}
		res2 := svc.handleSmartRetry(params, resp2, body503, "https://ag.test", 0, []string{"https://ag.test"})
		require.NotNil(t, res2)
		require.NotNil(t, res2.resp)
		require.Equal(t, http.StatusServiceUnavailable, res2.resp.StatusCode)
		require.Empty(t, upstream2.calls, "dedup must skip same-account retries while distributed key is active")
	})
}

// ---------------------------------------------------------------------------
// 3. 529 (8s model cooldown), 500/503 (never account cooldown), no SetRateLimited
//    fallback, 403 requestedModel handoff, INSUFFICIENT_G1_CREDITS_BALANCE, passive FSM
// ---------------------------------------------------------------------------

func TestAntigravityPR4_Status529_500_503_NoAccountFallback_AndCreditsHandoff(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)

	t.Run("529 writes 8s model cooldown via ModelCooldownCache without account-level cooldown", func(t *testing.T) {
		cdCache := newMockPR4ModelCooldownCache()
		cdCache.nowFunc = func() time.Time { return now }
		repo := &stubAntigravityAccountRepo{}
		rlSvc := NewRateLimitService(repo, nil, &config.Config{}, nil, nil)
		rlSvc.SetModelCooldownCache(cdCache)

		svc := &AntigravityGatewayService{
			accountRepo:      repo,
			rateLimitService: rlSvc,
			nowFunc:          func() time.Time { return now },
		}
		svc.SetModelCooldownCache(cdCache)

		account := &Account{ID: 301, Name: "ag-529", Platform: PlatformAntigravity}
		svc.handleUpstreamError(context.Background(), "[test]", account, 529, http.Header{}, []byte(`{"error":{"message":"Overloaded"}}`), "claude-sonnet-4-5", 1, "sess-529", false)

		require.Empty(t, repo.rateCalls, "529 must not call SetRateLimited")
		require.Empty(t, repo.modelRateLimitCalls, "529 must use ModelCooldownCache, not legacy SetModelRateLimit")

		entryModel, err := cdCache.GetCooldown(context.Background(), 301, "claude-sonnet-4-5")
		require.NoError(t, err)
		require.NotNil(t, entryModel)
		require.Equal(t, now.Add(8*time.Second), entryModel.Until)
		require.False(t, entryModel.Hard)

		entryBucket, err := cdCache.GetCooldown(context.Background(), 301, AntigravityBucketClaude)
		require.NoError(t, err)
		require.NotNil(t, entryBucket)
		require.Equal(t, now.Add(8*time.Second), entryBucket.Until)
	})

	t.Run("500 and 503 never write account-level cooldown", func(t *testing.T) {
		cdCache := newMockPR4ModelCooldownCache()
		repo := &stubAntigravityAccountRepo{}
		rlSvc := NewRateLimitService(repo, nil, &config.Config{}, nil, nil)
		svc := &AntigravityGatewayService{
			accountRepo:      repo,
			rateLimitService: rlSvc,
		}
		svc.SetModelCooldownCache(cdCache)
		account := &Account{ID: 302, Name: "ag-5xx", Platform: PlatformAntigravity}

		svc.handleUpstreamError(context.Background(), "[test]", account, http.StatusInternalServerError, http.Header{}, []byte(`{"error":{"message":"internal"}}`), "gemini-3-pro", 0, "", false)
		svc.handleUpstreamError(context.Background(), "[test]", account, http.StatusServiceUnavailable, http.Header{}, []byte(`{"error":{"message":"unavailable"}}`), "gemini-3-pro", 0, "", false)

		require.Empty(t, repo.rateCalls)
		require.Empty(t, repo.modelRateLimitCalls)
		require.Empty(t, cdCache.setCalls)
	})

	t.Run("429 with empty requestedModel never falls back to account-level SetRateLimited", func(t *testing.T) {
		cdCache := newMockPR4ModelCooldownCache()
		repo := &stubAntigravityAccountRepo{}
		svc := &AntigravityGatewayService{accountRepo: repo}
		svc.SetModelCooldownCache(cdCache)
		account := &Account{ID: 303, Name: "ag-429-nomodel", Platform: PlatformAntigravity}

		svc.handleUpstreamError(context.Background(), "[test]", account, http.StatusTooManyRequests, http.Header{}, []byte(`{"error":{"message":"rate limited"}}`), "", 0, "", false)

		require.Empty(t, repo.rateCalls, "must never fall back to account-level SetRateLimited")
		require.Empty(t, cdCache.setCalls)
	})

	t.Run("403 forwards requestedModel to RateLimitService for 24h model grayscale cooldown", func(t *testing.T) {
		cdCache := newMockPR4ModelCooldownCache()
		repo := &stubAntigravityAccountRepo{}
		rlSvc := NewRateLimitService(repo, nil, &config.Config{}, nil, nil)
		rlSvc.SetModelCooldownCache(cdCache)

		svc := &AntigravityGatewayService{
			accountRepo:      repo,
			rateLimitService: rlSvc,
		}
		svc.SetModelCooldownCache(cdCache)
		account := &Account{ID: 304, Name: "ag-403", Platform: PlatformAntigravity}

		body403 := []byte(`{"error":{"code":403,"status":"PERMISSION_DENIED","message":"Model not supported for this account","details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"MODEL_NOT_SUPPORTED"}]}}`)
		svc.handleUpstreamError(context.Background(), "[test]", account, http.StatusForbidden, http.Header{}, body403, "gemini-4-neon", 0, "", false)

		entry, err := cdCache.GetCooldown(context.Background(), 304, "gemini-4-neon")
		require.NoError(t, err)
		require.NotNil(t, entry, "403 grayscale must write 24h hard cooldown for requestedModel")
		require.True(t, entry.Hard)
		require.Equal(t, antigravityModelGrayscaleCooldownReason, entry.Reason)
	})

	t.Run("INSUFFICIENT_G1_CREDITS_BALANCE writes 5h AICredits cooldown and switches account immediately", func(t *testing.T) {
		cdCache := newMockPR4ModelCooldownCache()
		cdCache.nowFunc = func() time.Time { return now }
		repo := &stubAntigravityAccountRepo{}
		stickyCache := &stubSmartRetryCache{}
		svc := &AntigravityGatewayService{
			accountRepo: repo,
			cache:       stickyCache,
			nowFunc:     func() time.Time { return now },
		}
		svc.SetModelCooldownCache(cdCache)

		creditsBody := []byte(`{
			"error": {
				"code": 429,
				"status": "RESOURCE_EXHAUSTED",
				"message": "Insufficient Google One AI credits balance",
				"details": [{"@type": "type.googleapis.com/google.rpc.ErrorInfo", "reason": "INSUFFICIENT_G1_CREDITS_BALANCE"}]
			}
		}`)
		upstream := &mockSmartRetryUpstream{
			responses: []*http.Response{{
				StatusCode: http.StatusTooManyRequests,
				Header:     http.Header{},
				Body:       io.NopCloser(bytes.NewReader(creditsBody)),
			}},
			errors: []error{nil},
		}
		account := &Account{
			ID:       305,
			Name:     "ag-credits",
			Type:     AccountTypeOAuth,
			Platform: PlatformAntigravity,
		}

		res, err := svc.antigravityRetryLoop(antigravityRetryLoopParams{
			ctx:             context.Background(),
			prefix:          "[test]",
			account:         account,
			accessToken:     "tok",
			action:          "streamGenerateContent",
			body:            []byte(`{}`),
			httpUpstream:    upstream,
			accountRepo:     repo,
			requestedModel:  "claude-sonnet-4-5",
			groupID:         9,
			sessionHash:     "sess-credits",
			isStickySession: true,
			handleError:     svc.handleUpstreamError,
		})
		require.Nil(t, res)
		require.Error(t, err)
		require.Len(t, upstream.calls, 1, "must switch immediately without burning retries")

		switchErr, ok := IsAntigravityAccountSwitchError(err)
		require.True(t, ok)
		failover := switchErr.failoverError()
		require.False(t, failover.RetryableOnSameAccount)
		require.True(t, failover.ForceCacheBilling)

		entry, getErr := cdCache.GetCooldown(context.Background(), 305, AICreditsCooldownBucket)
		require.NoError(t, getErr)
		require.NotNil(t, entry)
		require.True(t, entry.Hard)
		require.Equal(t, now.Add(5*time.Hour), entry.Until)
		require.Len(t, stickyCache.deleteCalls, 1)
	})
}

// ---------------------------------------------------------------------------
// 4. Gemini & Claude ThoughtSignature capture, pre-flight backfill & foreign sanitization
// ---------------------------------------------------------------------------

func TestAntigravityPR4_ThoughtSignature_GeminiAndClaude(t *testing.T) {
	gin.SetMode(gin.TestMode)

	const (
		accASigTool    = "real_account_a_tool_thought_signature_0123456789abcdef"
		accASigSession = "real_account_a_sess_thought_signature_fedcba9876543210"
		accBSigTool    = "real_account_b_tool_thought_signature_aaaaaaaaaaaaaaaa"
	)

	t.Run("Gemini streaming captures signatures asynchronously with WithoutCancel even if req ctx cancels", func(t *testing.T) {
		tsigCache := newMockPR4ThoughtSignatureCache()
		svc := &AntigravityGatewayService{
			settingService: &SettingService{cfg: &config.Config{}},
		}
		svc.SetThoughtSignatureCache(tsigCache)

		reqCtx, cancel := context.WithCancel(context.Background())
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest(http.MethodPost, "/v1beta/models/gemini-3-pro:streamGenerateContent", nil).WithContext(reqCtx)

		sse := strings.Join([]string{
			`data: {"response":{"candidates":[{"content":{"role":"model","parts":[{"text":"thinking...","thought":true,"thoughtSignature":"` + accASigSession + `"}]}}]}}`,
			``,
			`data: {"response":{"candidates":[{"content":{"role":"model","parts":[{"functionCall":{"id":"call_g1","name":"Read","args":{"p":"a.go"}},"thoughtSignature":"` + accASigTool + `"}]},"finishReason":"STOP"}]}}`,
			``,
		}, "\n")
		resp := &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
			Body:       io.NopCloser(strings.NewReader(sse)),
		}

		scope := thoughtSignatureScope{groupID: 7, accountID: 10, sessionHash: "sess-g1"}
		_, err := svc.handleGeminiStreamingResponse(c, resp, time.Now(), scope)
		require.NoError(t, err)
		cancel() // cancel caller context immediately to confirm WithoutCancel keeps async writes alive

		require.Eventually(t, func() bool {
			toolMap, _ := tsigCache.GetToolSignaturesBatch(context.Background(), 7, 10, []string{"call_g1"})
			sessSig, _ := tsigCache.GetSessionSignature(context.Background(), 7, 10, "sess-g1")
			return toolMap["call_g1"] == accASigTool && sessSig != ""
		}, 2*time.Second, 10*time.Millisecond)
		tsigCache.mu.RLock()
		require.True(t, tsigCache.lastWriteCtxAlive, "async write must use context.WithoutCancel")
		tsigCache.mu.RUnlock()
	})

	t.Run("Gemini pre-flight backfills same-account signatures and pre-sanitizes foreign signatures when !isStickySession", func(t *testing.T) {
		tsigCache := newMockPR4ThoughtSignatureCache()
		require.NoError(t, tsigCache.SetToolSignature(context.Background(), 7, 10, "call_g1", accASigTool))
		require.NoError(t, tsigCache.SetSessionSignature(context.Background(), 7, 10, "sess-g1", accASigSession))
		require.NoError(t, tsigCache.SetToolSignature(context.Background(), 7, 20, "call_other", accBSigTool))

		svc := &AntigravityGatewayService{}
		svc.SetThoughtSignatureCache(tsigCache)

		// 1) Same account (account 10, sticky=true): missing tool + thinking signatures are backfilled via single Pipeline
		incomingMissing := []byte(`{
			"contents": [
				{"role":"user","parts":[{"text":"run tool"}]},
				{"role":"model","parts":[
					{"text":"deep thought","thought":true},
					{"functionCall":{"id":"call_g1","name":"Read","args":{"p":"a.go"}}}
				]}
			]
		}`)
		backfilled := svc.preflightGeminiThoughtSignatures(context.Background(), incomingMissing, thoughtSignatureScope{
			groupID:     7,
			accountID:   10,
			sessionHash: "sess-g1",
		}, true)

		var parsedBackfill map[string]any
		require.NoError(t, json.Unmarshal(backfilled, &parsedBackfill))
		modelParts := parsedBackfill["contents"].([]any)[1].(map[string]any)["parts"].([]any)
		require.Equal(t, accASigSession, modelParts[0].(map[string]any)["thoughtSignature"])
		require.Equal(t, accASigTool, modelParts[1].(map[string]any)["thoughtSignature"])
		require.Equal(t, 1, tsigCache.batchCalls, "must batch-fetch tool signatures in a single pipeline call")

		// 2) Different account (account 20, !isStickySession): foreign real signature from account 10 is pre-sanitized to dummy
		incomingForeign := []byte(`{
			"contents": [
				{"role":"user","parts":[{"text":"continue"}]},
				{"role":"model","parts":[
					{"text":"deep thought","thought":true,"thoughtSignature":"` + accASigSession + `"},
					{"functionCall":{"id":"call_g1","name":"Read","args":{"p":"a.go"}},"thoughtSignature":"` + accASigTool + `"}
				]}
			]
		}`)
		sanitized := svc.preflightGeminiThoughtSignatures(context.Background(), incomingForeign, thoughtSignatureScope{
			groupID:     7,
			accountID:   20,
			sessionHash: "sess-g1",
		}, false)

		var parsedSanitized map[string]any
		require.NoError(t, json.Unmarshal(sanitized, &parsedSanitized))
		sanParts := parsedSanitized["contents"].([]any)[1].(map[string]any)["parts"].([]any)
		require.Equal(t, antigravity.DummyThoughtSignature, sanParts[0].(map[string]any)["thoughtSignature"])
		require.Equal(t, antigravity.DummyThoughtSignature, sanParts[1].(map[string]any)["thoughtSignature"])
	})

	t.Run("Claude streaming captures signatures via StreamingProcessor hook and subsequent request restores real sig + strips thinking.cache_control", func(t *testing.T) {
		tsigCache := newMockPR4ThoughtSignatureCache()
		svc := &AntigravityGatewayService{
			settingService: &SettingService{cfg: &config.Config{}},
		}
		svc.SetThoughtSignatureCache(tsigCache)

		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)

		sse := strings.Join([]string{
			`data: {"response":{"candidates":[{"content":{"role":"model","parts":[{"text":"planning","thought":true,"thoughtSignature":"` + accASigSession + `"},{"functionCall":{"id":"toolu_c1","name":"Bash","args":{"cmd":"ls"}},"thoughtSignature":"` + accASigTool + `"}]},"finishReason":"STOP"}]}}`,
			``,
		}, "\n")
		resp := &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
			Body:       io.NopCloser(strings.NewReader(sse)),
		}
		scope := thoughtSignatureScope{groupID: 5, accountID: 30, sessionHash: "sess-c1"}
		_, err := svc.handleClaudeStreamingResponse(c, resp, time.Now(), "gemini-3-pro", scope)
		require.NoError(t, err)

		require.Eventually(t, func() bool {
			m, _ := tsigCache.GetToolSignaturesBatch(context.Background(), 5, 30, []string{"toolu_c1"})
			s, _ := tsigCache.GetSessionSignature(context.Background(), 5, 30, "sess-c1")
			return m["toolu_c1"] == accASigTool && s != ""
		}, 2*time.Second, 10*time.Millisecond)

		// Now prepare a subsequent Claude request with missing signatures + illegal thinking.cache_control
		claudeReq := &antigravity.ClaudeRequest{
			Model:    "gemini-3-pro",
			Thinking: &antigravity.ThinkingConfig{Type: "enabled", BudgetTokens: 2048},
			Messages: []antigravity.ClaudeMessage{
				{Role: "user", Content: json.RawMessage(`"hello"`)},
				{Role: "assistant", Content: json.RawMessage(`[
					{"type":"thinking","thinking":"plan","signature":"","cache_control":{"type":"ephemeral"}},
					{"type":"tool_use","id":"toolu_c1","name":"Bash","input":{"cmd":"ls"}}
				]`)},
				{Role: "user", Content: json.RawMessage(`[{"type":"tool_result","tool_use_id":"toolu_c1","content":"ok"}]`)},
			},
		}
		opts := antigravity.DefaultTransformOptions()
		svc.prepareClaudeThoughtSignatures(context.Background(), claudeReq, scope, true, &opts)

		// Verify thinking.cache_control was stripped
		require.NotContains(t, string(claudeReq.Messages[1].Content), `"cache_control"`)
		require.NotNil(t, opts.SignatureResolver)

		geminiBody, err := antigravity.TransformClaudeToGeminiWithContext(context.Background(), claudeReq, "proj-1", "gemini-3-pro", opts)
		require.NoError(t, err)

		var v1 antigravity.V1InternalRequest
		require.NoError(t, json.Unmarshal(geminiBody, &v1))
		parts := v1.Request.Contents[1].Parts
		require.Len(t, parts, 2)
		require.True(t, parts[0].Thought)
		require.True(t, IsValidRealThoughtSignature(parts[0].ThoughtSignature), "thinking signature must be restored from cache")
		require.Equal(t, accASigTool, parts[1].ThoughtSignature, "tool signature must be restored from cache")

		// Non-sticky foreign-account request on account 31 must pre-sanitize foreign signatures to dummy
		foreignReq := &antigravity.ClaudeRequest{
			Model:    "gemini-3-pro",
			Thinking: &antigravity.ThinkingConfig{Type: "enabled", BudgetTokens: 2048},
			Messages: []antigravity.ClaudeMessage{
				{Role: "user", Content: json.RawMessage(`"hello"`)},
				{Role: "assistant", Content: json.RawMessage(`[
					{"type":"thinking","thinking":"plan","signature":"` + accASigSession + `"},
					{"type":"tool_use","id":"toolu_c1","name":"Bash","input":{"cmd":"ls"},"signature":"` + accASigTool + `"}
				]`)},
			},
		}
		foreignOpts := antigravity.DefaultTransformOptions()
		svc.prepareClaudeThoughtSignatures(context.Background(), foreignReq, thoughtSignatureScope{
			groupID:     5,
			accountID:   31,
			sessionHash: "sess-c1",
		}, false, &foreignOpts)

		foreignGeminiBody, err := antigravity.TransformClaudeToGeminiWithContext(context.Background(), foreignReq, "proj-1", "gemini-3-pro", foreignOpts)
		require.NoError(t, err)
		var v1Foreign antigravity.V1InternalRequest
		require.NoError(t, json.Unmarshal(foreignGeminiBody, &v1Foreign))
		foreignParts := v1Foreign.Request.Contents[1].Parts
		require.Equal(t, antigravity.DummyThoughtSignature, foreignParts[0].ThoughtSignature)
		require.Equal(t, antigravity.DummyThoughtSignature, foreignParts[1].ThoughtSignature)
	})
}

// ---------------------------------------------------------------------------
// 5. GatewayService scheduling skips Redis-cooled Antigravity buckets while
//    preserving unaffected model families (Image 429 does NOT block Pro/Neon!)
// ---------------------------------------------------------------------------

type mockPR4GatewayAccountRepo struct {
	AccountRepository
	accounts []Account
}

func (r *mockPR4GatewayAccountRepo) ListSchedulableByGroupIDAndPlatform(_ context.Context, _ int64, platform string) ([]Account, error) {
	var out []Account
	for _, a := range r.accounts {
		if a.Platform == platform {
			out = append(out, a)
		}
	}
	return out, nil
}

type mockPR4GatewayGroupRepo struct {
	GroupRepository
	group *Group
}

func (r *mockPR4GatewayGroupRepo) GetByIDLite(_ context.Context, _ int64) (*Group, error) {
	return r.group, nil
}

type mockPR4HTTPUpstream struct{}

func (m *mockPR4HTTPUpstream) Do(*http.Request, string, int64, int) (*http.Response, error) {
	return nil, nil
}
func (m *mockPR4HTTPUpstream) DoWithTLS(*http.Request, string, int64, int, *tlsfingerprint.Profile) (*http.Response, error) {
	return nil, nil
}

func TestAntigravityPR4_GatewayScheduling_RedisModelCooldownIsolation(t *testing.T) {
	cdCache := newMockPR4ModelCooldownCache()
	now := time.Now()

	groupID := int64(42)
	acc1 := Account{
		ID:          1,
		Name:        "ag-prio-1",
		Platform:    PlatformAntigravity,
		Type:        AccountTypeOAuth,
		Status:      StatusActive,
		Schedulable: true,
		Priority:    1, // higher priority (lower number) -> always preferred when not cooled down
		Concurrency: 5,
		AccountGroups: []AccountGroup{{GroupID: groupID}},
	}
	acc2 := Account{
		ID:          2,
		Name:        "ag-prio-2",
		Platform:    PlatformAntigravity,
		Type:        AccountTypeOAuth,
		Status:      StatusActive,
		Schedulable: true,
		Priority:    2,
		Concurrency: 5,
		AccountGroups: []AccountGroup{{GroupID: groupID}},
	}

	// Cool down Account 1 ONLY on gemini-3.1-flash-image + ag:gemini-image in Redis ModelCooldownCache
	// (Note: account.Extra is completely untouched -> simulates zero sched:meta:rev rebuild!)
	for _, bucket := range AntigravityModelCooldownBuckets("gemini-3.1-flash-image") {
		require.NoError(t, cdCache.SetCooldown(context.Background(), 1, bucket, now.Add(5*time.Minute), "rate_limit_429", false))
	}

	gw := &GatewayService{
		accountRepo: &mockPR4GatewayAccountRepo{accounts: []Account{acc1, acc2}},
		groupRepo: &mockPR4GatewayGroupRepo{group: &Group{
			ID:       groupID,
			Name:     "ag-group",
			Platform: PlatformAntigravity,
			Status:   StatusActive,
		}},
		cfg: &config.Config{},
	}
	gw.SetModelCooldownCache(cdCache)

	ctx := context.WithValue(context.Background(), ctxkey.ForcePlatform, PlatformAntigravity)

	// 1) Request for cooled Image model skips Account 1 and selects Account 2
	selImage, err := gw.SelectAccountForModel(ctx, &groupID, "", "gemini-3.1-flash-image")
	require.NoError(t, err)
	require.Equal(t, int64(2), selImage.ID, "Account 1 cooled on ag:gemini-image must be skipped for image requests")

	// 2) Request for unaffected Pro / Neon model STILL selects higher-priority Account 1!
	selPro, err := gw.SelectAccountForModel(ctx, &groupID, "", "gemini-3.1-pro-high")
	require.NoError(t, err)
	require.Equal(t, int64(1), selPro.ID, "Image 429 must NOT block Pro/Neon scheduling on Account 1")

	selNeon, err := gw.SelectAccountForModel(ctx, &groupID, "", "gemini-2.5-pro")
	require.NoError(t, err)
	require.Equal(t, int64(1), selNeon.ID, "Image 429 must NOT block Gemini Pro bucket scheduling on Account 1")

	// 3) Request for unaffected Claude model STILL selects higher-priority Account 1!
	selClaude, err := gw.SelectAccountForModel(ctx, &groupID, "", "claude-sonnet-4-6")
	require.NoError(t, err)
	require.Equal(t, int64(1), selClaude.ID, "Image 429 must NOT block Claude scheduling on Account 1")

	// 4) Hard 24h grayscale 403 cooldown on Account 1 for claude-sonnet-4-6 skips Account 1 even if overages enabled
	acc1Overages := acc1
	acc1Overages.Extra = map[string]any{"allow_overages": true}
	gw.accountRepo = &mockPR4GatewayAccountRepo{accounts: []Account{acc1Overages, acc2}}
	require.NoError(t, cdCache.SetCooldown(context.Background(), 1, "claude-sonnet-4-6", now.Add(24*time.Hour), antigravityModelGrayscaleCooldownReason, true))

	selGrayscale, err := gw.SelectAccountForModel(ctx, &groupID, "", "claude-sonnet-4-6")
	require.NoError(t, err)
	require.Equal(t, int64(2), selGrayscale.ID, "Hard 403 grayscale cooldown must skip Account 1 even with overages enabled")

	// 5) Soft 429 cooldown + overages enabled: allowed until AICredits is cooled down
	require.NoError(t, cdCache.SetCooldown(context.Background(), 1, AntigravityBucketGeminiFlash, now.Add(5*time.Minute), "rate_limit_429", false))
	selOveragesOK, err := gw.SelectAccountForModel(ctx, &groupID, "", "gemini-3-flash")
	require.NoError(t, err)
	require.Equal(t, int64(1), selOveragesOK.ID, "Soft 429 with overages enabled and healthy AICredits should still allow Account 1")

	require.NoError(t, cdCache.SetCooldown(context.Background(), 1, AICreditsCooldownBucket, now.Add(5*time.Hour), creditsExhaustedReasonG1Balance, true))
	selOveragesExhausted, err := gw.SelectAccountForModel(ctx, &groupID, "", "gemini-3-flash")
	require.NoError(t, err)
	require.Equal(t, int64(2), selOveragesExhausted.ID, "Soft 429 with exhausted AICredits in Redis must skip Account 1")
}

// ---------------------------------------------------------------------------
// 6. Passive FSM signal reporting from antigravityRetryLoop (2xx, 429, 5xx)
// ---------------------------------------------------------------------------

type mockPR4FSMAccountRepo struct {
	AccountRepository
	mu      sync.RWMutex
	account *Account
}

func (r *mockPR4FSMAccountRepo) GetByID(_ context.Context, _ int64) (*Account, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	cp := *r.account
	return &cp, nil
}

func (r *mockPR4FSMAccountRepo) UpdateExtra(_ context.Context, _ int64, updates map[string]any) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.account.Extra == nil {
		r.account.Extra = make(map[string]any)
	}
	for k, v := range updates {
		r.account.Extra[k] = v
	}
	return nil
}

type mockPR4FSMLifecycleRepo struct {
	mu      sync.Mutex
	updates []AccountLifecycleUpdate
}

func (l *mockPR4FSMLifecycleRepo) UpdateLifecycleState(_ context.Context, _ int64, update AccountLifecycleUpdate) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.updates = append(l.updates, update)
	return nil
}

func (l *mockPR4FSMLifecycleRepo) BulkQuarantineByProxyIDs(_ context.Context, _ []int64, _ string) ([]int64, error) {
	return nil, nil
}

func TestAntigravityPR4_PassiveFSMSignals(t *testing.T) {
	account := &Account{
		ID:             601,
		Name:           "ag-fsm",
		Platform:       PlatformAntigravity,
		Type:           AccountTypeOAuth,
		Status:         StatusActive,
		Schedulable:    true,
		LifecycleState: AccountLifecycleActive,
		HealthScore:    90,
	}
	accRepo := &mockPR4FSMAccountRepo{account: account}
	lifecycleRepo := &mockPR4FSMLifecycleRepo{}
	fsm := NewAccountFSMService(accRepo, lifecycleRepo, nil, nil, nil)

	svc := &AntigravityGatewayService{accountRepo: accRepo}
	svc.SetAccountFSMService(fsm)

	upstream := &mockSmartRetryUpstream{
		responses: []*http.Response{{
			StatusCode: http.StatusOK,
			Header:     http.Header{},
			Body:       io.NopCloser(strings.NewReader(`{"ok":true}`)),
		}},
		errors: []error{nil},
	}

	res, err := svc.antigravityRetryLoop(antigravityRetryLoopParams{
		ctx:            context.Background(),
		prefix:         "[test]",
		account:        account,
		accessToken:    "tok",
		action:         "streamGenerateContent",
		body:           []byte(`{}`),
		httpUpstream:   upstream,
		accountRepo:    accRepo,
		requestedModel: "gemini-3-flash",
		handleError:    svc.handleUpstreamError,
	})
	require.NoError(t, err)
	require.NotNil(t, res)
	require.Equal(t, http.StatusOK, res.resp.StatusCode)

	require.Eventually(t, func() bool {
		lifecycleRepo.mu.Lock()
		defer lifecycleRepo.mu.Unlock()
		return len(lifecycleRepo.updates) == 1 &&
			lifecycleRepo.updates[0].HealthScore != nil &&
			*lifecycleRepo.updates[0].HealthScore == 92
	}, 2*time.Second, 10*time.Millisecond, "2xx must asynchronously report OutcomeSuccess2xx (+2 health score)")
}
