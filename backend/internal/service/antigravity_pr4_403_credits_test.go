//go:build unit

package service

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
)

type pr4CooldownCall struct {
	accountID int64
	bucketKey string
	until     time.Time
	reason    string
	hard      bool
}

type pr4MockCooldownCache struct {
	mu         sync.Mutex
	setCalls   []pr4CooldownCall
	clearCalls []struct {
		accountID int64
		bucketKey string
	}
}

func (m *pr4MockCooldownCache) SetCooldown(_ context.Context, accountID int64, bucketKey string, until time.Time, reason string, hard bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.setCalls = append(m.setCalls, pr4CooldownCall{
		accountID: accountID,
		bucketKey: bucketKey,
		until:     until,
		reason:    reason,
		hard:      hard,
	})
	return nil
}

func (m *pr4MockCooldownCache) ClearCooldown(_ context.Context, accountID int64, bucketKey string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.clearCalls = append(m.clearCalls, struct {
		accountID int64
		bucketKey string
	}{accountID: accountID, bucketKey: bucketKey})
	return nil
}

type pr4AccountRepoWithTemp struct {
	*fsmFakeAccountRepo
	tempCalls []struct {
		id     int64
		until  time.Time
		reason string
	}
}

func newPR4AccountRepo(accounts ...*Account) *pr4AccountRepoWithTemp {
	return &pr4AccountRepoWithTemp{
		fsmFakeAccountRepo: newFSMFakeAccountRepo(accounts...),
	}
}

func (r *pr4AccountRepoWithTemp) SetTempUnschedulable(_ context.Context, id int64, until time.Time, reason string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.tempCalls = append(r.tempCalls, struct {
		id     int64
		until  time.Time
		reason string
	}{id: id, until: until, reason: reason})
	if a, ok := r.accounts[id]; ok {
		u := until
		a.TempUnschedulableUntil = &u
		a.TempUnschedulableReason = reason
	}
	return nil
}

type pr4ProxyQuarantineStub struct{}

func (p *pr4ProxyQuarantineStub) QuarantineProxiesByASNOrSubnet(_ context.Context, _ string, _ string, _ string, _ *time.Time) ([]int64, error) {
	return nil, nil
}

type pr4TestHarness struct {
	repo       *pr4AccountRepoWithTemp
	evictor    *fsmFakeEvictor
	cooldown   *pr4MockCooldownCache
	asnStore   *fsmFakeBanStore
	fsmService *AccountFSMService
	rlService  *RateLimitService
	account    *Account
}

func newPR4403Harness(t *testing.T, withFSM bool) *pr4TestHarness {
	t.Helper()
	proxyID := int64(88)
	proxy := &Proxy{
		ID:         proxyID,
		Host:       "203.0.113.10",
		ASN:        "AS64512",
		SubnetCIDR: "203.0.113.0/24",
	}
	account := &Account{
		ID:             4001,
		Name:           "ag-pr4-4001",
		Platform:       PlatformAntigravity,
		Type:           AccountTypeOAuth,
		Status:         StatusActive,
		Schedulable:    true,
		LifecycleState: AccountLifecycleActive,
		HealthScore:    90,
		ProxyID:        &proxyID,
		Proxy:          proxy,
		Credentials: map[string]any{
			"model_mapping": map[string]any{
				"claude-opus-4-6": "claude-opus-4-6-thinking",
				"gemini-4-neon":   "gemini-4-neon",
			},
		},
	}

	repo := newPR4AccountRepo(account)
	evictor := &fsmFakeEvictor{}
	cooldown := &pr4MockCooldownCache{}
	asnStore := newFSMFakeBanStore()
	breaker := NewProxyASNCircuitBreaker(asnStore, &pr4ProxyQuarantineStub{}, repo)
	fsmSvc := NewAccountFSMService(repo, repo, nil, breaker, evictor)

	rlSvc := NewRateLimitService(repo, nil, &config.Config{}, nil, nil)
	rlSvc.SetModelCooldownCache(cooldown)
	if withFSM {
		rlSvc.SetAccountFSMService(fsmSvc)
	}

	return &pr4TestHarness{
		repo:       repo,
		evictor:    evictor,
		cooldown:   cooldown,
		asnStore:   asnStore,
		fsmService: fsmSvc,
		rlService:  rlSvc,
		account:    account,
	}
}

func TestAntigravityPR4_403_RegionBlocked_SkipsPenalty(t *testing.T) {
	cases := []struct {
		name string
		body string
	}{
		{
			name: "user_location_not_supported_message",
			body: `{"error":{"code":403,"status":"PERMISSION_DENIED","message":"User location is not supported for the API use."}}`,
		},
		{
			name: "structured_location_not_supported_reason",
			body: `{"error":{"code":403,"status":"PERMISSION_DENIED","message":"Forbidden","details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"LOCATION_NOT_SUPPORTED"}]}}`,
		},
		{
			name: "country_region_territory_not_supported",
			body: `{"error":{"code":403,"message":"Country, region, or territory not supported"}}`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newPR4403Harness(t, true)

			shouldDisable := h.rlService.HandleUpstreamError(
				context.Background(),
				h.account,
				http.StatusForbidden,
				http.Header{},
				[]byte(tc.body),
				"gemini-4-neon",
			)

			require.False(t, shouldDisable, "egress IP region 403 must not disable account")
			require.Empty(t, h.repo.setErrCalls, "region 403 must never call SetError")
			require.Empty(t, h.repo.tempCalls, "region 403 must never temp-unschedule account")
			require.Empty(t, h.repo.updateCalls, "region 403 must not mutate FSM lifecycle state")
			require.Empty(t, h.cooldown.setCalls, "region 403 must not write model cooldown")
			require.Empty(t, h.evictor.evicted, "region 403 must not evict client")

			stored, err := h.repo.GetByID(context.Background(), h.account.ID)
			require.NoError(t, err)
			require.Equal(t, StatusActive, stored.Status)
			require.Equal(t, AccountLifecycleActive, stored.LifecycleState)
			require.True(t, stored.Schedulable)
		})
	}
}

func TestAntigravityPR4_403_ModelGrayscale_24hCooldownAccountHealthy(t *testing.T) {
	cases := []struct {
		name           string
		requestedModel string
		wantModelKey   string
		body           string
	}{
		{
			name:           "structured_model_not_supported",
			requestedModel: "gemini-4-neon",
			wantModelKey:   "gemini-4-neon",
			body:           `{"error":{"code":403,"status":"PERMISSION_DENIED","details":[{"reason":"MODEL_NOT_SUPPORTED"}]}}`,
		},
		{
			name:           "mapped_model_not_enabled_message",
			requestedModel: "claude-opus-4-6",
			wantModelKey:   "claude-opus-4-6-thinking",
			body:           `{"error":{"code":403,"status":"PERMISSION_DENIED","message":"Model claude-opus-4-6-thinking is not enabled for your account"}}`,
		},
		{
			name:           "permission_denied_with_model_metadata",
			requestedModel: "gemini-4-neon",
			wantModelKey:   "gemini-4-neon",
			body:           `{"error":{"code":403,"status":"PERMISSION_DENIED","message":"Permission denied","details":[{"reason":"PERMISSION_DENIED","metadata":{"model":"gemini-4-neon"}}]}}`,
		},
		{
			name:           "permission_denied_mentioning_model",
			requestedModel: "gemini-4-neon",
			wantModelKey:   "gemini-4-neon",
			body:           `{"error":{"code":403,"status":"PERMISSION_DENIED","message":"Access denied for model gemini-4-neon"}}`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newPR4403Harness(t, true)
			before := time.Now().UTC()

			shouldDisable := h.rlService.HandleUpstreamError(
				context.Background(),
				h.account,
				http.StatusForbidden,
				http.Header{},
				[]byte(tc.body),
				tc.requestedModel,
			)

			require.False(t, shouldDisable, "model grayscale 403 must keep account active for other models")
			require.Empty(t, h.repo.setErrCalls, "model grayscale 403 must never call SetError")
			require.Empty(t, h.repo.updateCalls, "model grayscale 403 must not degrade FSM state")
			require.Empty(t, h.evictor.evicted, "model grayscale 403 must not evict client")

			require.Len(t, h.cooldown.setCalls, 1)
			cd := h.cooldown.setCalls[0]
			require.Equal(t, h.account.ID, cd.accountID)
			require.Equal(t, tc.wantModelKey, cd.bucketKey)
			require.Equal(t, antigravityModelGrayscaleCooldownReason, cd.reason)
			require.True(t, cd.hard)
			require.WithinDuration(t, before.Add(24*time.Hour), cd.until, 5*time.Second)

			stored, err := h.repo.GetByID(context.Background(), h.account.ID)
			require.NoError(t, err)
			require.Equal(t, StatusActive, stored.Status)
			require.Equal(t, AccountLifecycleActive, stored.LifecycleState)
			require.True(t, stored.Schedulable)
		})
	}
}

func TestAntigravityPR4_403_ValidationRequired_TransitionsToQuarantined(t *testing.T) {
	t.Run("with_fsm_wired", func(t *testing.T) {
		h := newPR4403Harness(t, true)
		body := `{"error":{"code":403,"status":"PERMISSION_DENIED","message":"Verify your account to continue","details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"VALIDATION_REQUIRED","metadata":{"validation_url":"https://accounts.google.com/verify?t=123"}}]}}`

		shouldDisable := h.rlService.HandleUpstreamError(
			context.Background(),
			h.account,
			http.StatusForbidden,
			http.Header{},
			[]byte(body),
			"gemini-4-neon",
		)

		require.True(t, shouldDisable)
		require.Empty(t, h.repo.setErrCalls, "VALIDATION_REQUIRED must quarantine, NOT permanently mark Dead via SetError")
		require.Empty(t, h.cooldown.setCalls)

		stored, err := h.repo.GetByID(context.Background(), h.account.ID)
		require.NoError(t, err)
		require.Equal(t, AccountLifecycleQuarantined, stored.LifecycleState)
		require.Equal(t, "validation_required", stored.QuarantineReason)
		require.False(t, stored.Schedulable)
		require.Equal(t, StatusActive, stored.Status, "status must remain active (quarantined, not error/dead)")
		require.Equal(t, []int64{h.account.ID}, h.evictor.evicted, "quarantined account must evict upstream client")
		require.NotEmpty(t, h.asnStore.calls, "VALIDATION_REQUIRED must feed ASN circuit breaker")
	})

	t.Run("without_fsm_legacy_fallback_preserves_safe_quarantine", func(t *testing.T) {
		h := newPR4403Harness(t, false)
		body := `{"error":{"code":403,"message":"VALIDATION_REQUIRED","details":[{"metadata":{"validation_url":"https://accounts.google.com/verify"}}]}}`

		shouldDisable := h.rlService.HandleUpstreamError(
			context.Background(),
			h.account,
			http.StatusForbidden,
			http.Header{},
			[]byte(body),
		)

		require.True(t, shouldDisable)
		require.Empty(t, h.repo.setErrCalls, "legacy fallback must not permanently kill account on VALIDATION_REQUIRED")
		require.Len(t, h.repo.tempCalls, 1)
		require.Contains(t, h.repo.tempCalls[0].reason, "validation_url: https://accounts.google.com/verify")
	})
}

func TestAntigravityPR4_403_TOSViolation_TransitionsToDead(t *testing.T) {
	t.Run("with_fsm_wired", func(t *testing.T) {
		h := newPR4403Harness(t, true)
		body := `{"error":{"code":403,"status":"PERMISSION_DENIED","message":"Account suspended due to Terms of Service violation","details":[{"reason":"TOS_VIOLATION"}]}}`

		shouldDisable := h.rlService.HandleUpstreamError(
			context.Background(),
			h.account,
			http.StatusForbidden,
			http.Header{},
			[]byte(body),
			"gemini-4-neon",
		)

		require.True(t, shouldDisable)
		require.Len(t, h.repo.setErrCalls, 1)
		require.Contains(t, h.repo.setErrCalls[0].msg, "Terms of Service violation")

		stored, err := h.repo.GetByID(context.Background(), h.account.ID)
		require.NoError(t, err)
		require.Equal(t, AccountLifecycleDead, stored.LifecycleState)
		require.Equal(t, StatusError, stored.Status)
		require.False(t, stored.Schedulable)
		require.Equal(t, []int64{h.account.ID}, h.evictor.evicted, "dead account must evict upstream client")
		require.NotEmpty(t, h.asnStore.calls, "TOS_VIOLATION must feed ASN circuit breaker")
	})

	t.Run("without_fsm_fallback_calls_set_error", func(t *testing.T) {
		h := newPR4403Harness(t, false)
		body := `{"error":{"code":403,"message":"Terms of Service violation"}}`

		shouldDisable := h.rlService.HandleUpstreamError(
			context.Background(),
			h.account,
			http.StatusForbidden,
			http.Header{},
			[]byte(body),
		)

		require.True(t, shouldDisable)
		require.Len(t, h.repo.setErrCalls, 1)
		require.Contains(t, h.repo.setErrCalls[0].msg, "Terms of Service violation")
	})
}

func TestAntigravityPR4_403_Unclassified_TransitionsToSuspect(t *testing.T) {
	t.Run("with_fsm_wired_first_suspect_second_quarantined", func(t *testing.T) {
		h := newPR4403Harness(t, true)
		// Generic PERMISSION_DENIED without any model mention must NOT false-positive as model grayscale.
		body := `{"error":{"code":403,"status":"PERMISSION_DENIED","message":"The caller does not have permission"}}`

		shouldDisable := h.rlService.HandleUpstreamError(
			context.Background(),
			h.account,
			http.StatusForbidden,
			http.Header{},
			[]byte(body),
			"gemini-4-neon",
		)

		require.False(t, shouldDisable, "first unclassified 403 transitions to Suspect without permanently disabling")
		require.Empty(t, h.repo.setErrCalls, "unclassified 403 must not call SetError")
		require.Empty(t, h.cooldown.setCalls, "generic PERMISSION_DENIED without model signal must not write model cooldown")

		stored, err := h.repo.GetByID(context.Background(), h.account.ID)
		require.NoError(t, err)
		require.Equal(t, AccountLifecycleSuspect, stored.LifecycleState)
		require.Equal(t, StatusActive, stored.Status)
		require.True(t, stored.Schedulable)

		// Second unclassified 403 while in Suspect escalates to Quarantined (still not Dead).
		shouldDisable2 := h.rlService.HandleUpstreamError(
			context.Background(),
			stored,
			http.StatusForbidden,
			http.Header{},
			[]byte(body),
			"gemini-4-neon",
		)
		require.True(t, shouldDisable2, "escalation from Suspect to Quarantined stops scheduling")
		require.Empty(t, h.repo.setErrCalls, "escalation to Quarantined must still not mark Dead")

		stored2, err := h.repo.GetByID(context.Background(), h.account.ID)
		require.NoError(t, err)
		require.Equal(t, AccountLifecycleQuarantined, stored2.LifecycleState)
		require.False(t, stored2.Schedulable)
		require.Equal(t, []int64{h.account.ID}, h.evictor.evicted)
	})

	t.Run("without_fsm_fallback_does_not_permanently_kill", func(t *testing.T) {
		h := newPR4403Harness(t, false)
		body := `{"error":{"code":403,"message":"Forbidden"}}`

		shouldDisable := h.rlService.HandleUpstreamError(
			context.Background(),
			h.account,
			http.StatusForbidden,
			http.Header{},
			[]byte(body),
		)

		require.False(t, shouldDisable)
		require.Empty(t, h.repo.setErrCalls)
		require.Len(t, h.repo.tempCalls, 1)
	})
}

func TestAntigravityPR4_IsInsufficientG1CreditsBalance(t *testing.T) {
	cases := []struct {
		name string
		body string
		want bool
	}{
		{
			name: "standard_rpc_error_info",
			body: `{"error":{"code":429,"status":"RESOURCE_EXHAUSTED","message":"Insufficient credits","details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"INSUFFICIENT_G1_CREDITS_BALANCE","domain":"cloudcode-pa.googleapis.com"}]}}`,
			want: true,
		},
		{
			name: "case_insensitive_reason_with_non_string_metadata",
			body: `{"error":{"code":403,"details":[{"reason":"insufficient_g1_credits_balance","metadata":{"balance":0,"required":10}}]}}`,
			want: true,
		},
		{
			name: "array_wrapped_streaming_error",
			body: `[{"error":{"status":"RESOURCE_EXHAUSTED","details":[{"reason":"INSUFFICIENT_G1_CREDITS_BALANCE"}]}}]`,
			want: true,
		},
		{
			name: "different_rpc_reason",
			body: `{"error":{"status":"RESOURCE_EXHAUSTED","details":[{"reason":"RATE_LIMIT_EXCEEDED"}]}}`,
			want: false,
		},
		{
			name: "plain_text_not_structured_json",
			body: `INSUFFICIENT_G1_CREDITS_BALANCE`,
			want: false,
		},
		{
			name: "empty_body",
			body: ``,
			want: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, IsInsufficientG1CreditsBalance([]byte(tc.body)))
			require.Equal(t, tc.want, isInsufficientG1CreditsBalance([]byte(tc.body)))
		})
	}
}

func TestAntigravityPR4_ShouldMarkCreditsExhausted_G1BalanceOverridesRetryInfo(t *testing.T) {
	resp := &http.Response{StatusCode: http.StatusTooManyRequests}
	body := []byte(`{
		"error": {
			"code": 429,
			"status": "RESOURCE_EXHAUSTED",
			"details": [
				{"@type": "type.googleapis.com/google.rpc.ErrorInfo", "reason": "INSUFFICIENT_G1_CREDITS_BALANCE"},
				{"@type": "type.googleapis.com/google.rpc.RetryInfo", "retryDelay": "2s"}
			]
		}
	}`)
	require.True(t, shouldMarkCreditsExhausted(resp, body, nil))
}

func TestAntigravityPR4_AttemptCreditsOveragesRetry_G1BalanceWrites5hCooldownAndFailover(t *testing.T) {
	fixedNow := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)
	g1Body := `{"error":{"code":429,"status":"RESOURCE_EXHAUSTED","message":"Insufficient G1 credits balance","details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"INSUFFICIENT_G1_CREDITS_BALANCE"}]}}`

	upstream := &mockSmartRetryUpstream{
		responses: []*http.Response{
			{
				StatusCode: http.StatusTooManyRequests,
				Header:     http.Header{"X-Test": []string{"1"}},
				Body:       io.NopCloser(strings.NewReader(g1Body)),
			},
		},
		errors: []error{nil},
	}
	repo := &stubAntigravityAccountRepo{}
	cooldown := &pr4MockCooldownCache{}

	rlSvc := NewRateLimitService(nil, nil, &config.Config{}, nil, nil)
	rlSvc.SetModelCooldownCache(cooldown)

	svc := &AntigravityGatewayService{
		accountRepo:      repo,
		rateLimitService: rlSvc,
		nowFunc:          func() time.Time { return fixedNow },
	}
	account := &Account{
		ID:       501,
		Name:     "ag-g1-501",
		Type:     AccountTypeOAuth,
		Platform: PlatformAntigravity,
		Extra: map[string]any{
			"allow_overages": true,
		},
	}

	res := svc.attemptCreditsOveragesRetry(antigravityRetryLoopParams{
		ctx:             context.Background(),
		prefix:          "[test]",
		account:         account,
		accessToken:     "tok",
		action:          "generateContent",
		body:            []byte(`{"model":"claude-sonnet-4-5","request":{}}`),
		httpUpstream:    upstream,
		accountRepo:     repo,
		requestedModel:  "claude-sonnet-4-5",
		isStickySession: true,
	}, "https://ag-1.test", "claude-sonnet-4-5", 0, http.StatusTooManyRequests, []byte(`{"error":{"message":"QUOTA_EXHAUSTED"}}`))

	require.NotNil(t, res)
	require.True(t, res.handled)
	require.Nil(t, res.resp)
	require.NotNil(t, res.failoverErr, "INSUFFICIENT_G1_CREDITS_BALANCE must return immediate UpstreamFailoverError")
	require.Equal(t, http.StatusTooManyRequests, res.failoverErr.StatusCode)
	require.False(t, res.failoverErr.RetryableOnSameAccount, "must immediately switch accounts instead of retrying same account")
	require.True(t, res.failoverErr.ForceCacheBilling)
	require.Equal(t, g1Body, string(res.failoverErr.ResponseBody))

	// Verify 5h hard AICredits cooldown written to ModelCooldownCache
	require.Len(t, cooldown.setCalls, 1)
	cd := cooldown.setCalls[0]
	require.Equal(t, int64(501), cd.accountID)
	require.Equal(t, creditsExhaustedKey, cd.bucketKey)
	require.Equal(t, fixedNow.Add(5*time.Hour), cd.until)
	require.Equal(t, creditsExhaustedReasonG1Balance, cd.reason)
	require.True(t, cd.hard)

	// Verify DB legacy persistence + in-memory account state also reflect exhaustion
	require.Len(t, repo.modelRateLimitCalls, 1)
	require.Equal(t, creditsExhaustedKey, repo.modelRateLimitCalls[0].modelKey)
	require.True(t, account.isCreditsExhausted())
}

func TestAntigravityPR4_HandleInsufficientG1CreditsBalance_DirectHelper(t *testing.T) {
	fixedNow := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	cooldown := &pr4MockCooldownCache{}
	rlSvc := NewRateLimitService(nil, nil, &config.Config{}, nil, nil)
	rlSvc.SetModelCooldownCache(cooldown)
	svc := &AntigravityGatewayService{
		rateLimitService: rlSvc,
		nowFunc:          func() time.Time { return fixedNow },
	}
	account := &Account{ID: 502, Platform: PlatformAntigravity}
	g1Body := []byte(`{"error":{"code":403,"details":[{"reason":"INSUFFICIENT_G1_CREDITS_BALANCE"}]}}`)

	// 500 error should be ignored
	require.Nil(t, svc.HandleInsufficientG1CreditsBalance(context.Background(), account, http.StatusInternalServerError, nil, g1Body, false))
	require.Empty(t, cooldown.setCalls)

	// Non-G1 error should return nil
	require.Nil(t, svc.HandleInsufficientG1CreditsBalance(context.Background(), account, http.StatusTooManyRequests, nil, []byte(`{"error":{"details":[{"reason":"RATE_LIMIT_EXCEEDED"}]}}`), false))
	require.Empty(t, cooldown.setCalls)

	// Structured G1 balance error writes 5h AICredits cooldown & returns immediate failover error
	failover := svc.HandleInsufficientG1CreditsBalance(context.Background(), account, http.StatusForbidden, http.Header{"X-Req": []string{"abc"}}, g1Body, false)
	require.NotNil(t, failover)
	require.Equal(t, http.StatusForbidden, failover.StatusCode)
	require.False(t, failover.RetryableOnSameAccount)
	require.Equal(t, "abc", failover.ResponseHeaders.Get("X-Req"))
	require.True(t, bytes.Equal(g1Body, failover.ResponseBody))

	require.Len(t, cooldown.setCalls, 1)
	require.Equal(t, int64(502), cooldown.setCalls[0].accountID)
	require.Equal(t, "AICredits", cooldown.setCalls[0].bucketKey)
	require.Equal(t, fixedNow.Add(5*time.Hour), cooldown.setCalls[0].until)
	require.Equal(t, "insufficient_g1_credits_balance", cooldown.setCalls[0].reason)
	require.True(t, cooldown.setCalls[0].hard)
}

func TestAntigravityPR4_ClearCreditsExhausted_ClearsModelCooldownCache(t *testing.T) {
	cooldown := &pr4MockCooldownCache{}
	rlSvc := NewRateLimitService(nil, nil, &config.Config{}, nil, nil)
	rlSvc.SetModelCooldownCache(cooldown)
	svc := &AntigravityGatewayService{
		rateLimitService: rlSvc,
	}
	account := &Account{ID: 503, Platform: PlatformAntigravity}

	svc.clearCreditsExhausted(context.Background(), account)
	require.Len(t, cooldown.clearCalls, 1)
	require.Equal(t, int64(503), cooldown.clearCalls[0].accountID)
	require.Equal(t, "AICredits", cooldown.clearCalls[0].bucketKey)
}
