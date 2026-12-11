//go:build unit

package service

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
)

func TestTokenRefreshService_PR5AntigravityDefaultsAndOverrides(t *testing.T) {
	svc := NewTokenRefreshService(&tokenRefreshAccountRepo{}, nil, nil, nil, nil, nil, nil, &config.Config{}, nil)

	require.Equal(t, time.Minute, svc.checkInterval())
	require.Equal(t, 16, svc.providerConcurrencyFor(PlatformAntigravity))
	require.Equal(t, 12, svc.providerQPSFor(PlatformAntigravity))
	require.Equal(t, 4, svc.providerConcurrencyFor(PlatformOpenAI))
	require.Equal(t, 2, svc.providerQPSFor(PlatformOpenAI))

	// Explicit config overrides still take precedence.
	custom := NewTokenRefreshService(&tokenRefreshAccountRepo{}, nil, nil, nil, nil, nil, nil, &config.Config{
		TokenRefresh: config.TokenRefreshConfig{
			CheckIntervalMinutes: 3,
			ProviderConcurrency:  8,
			ProviderQPS:          20,
		},
	}, nil)
	require.Equal(t, 3*time.Minute, custom.checkInterval())
	require.Equal(t, 8, custom.providerConcurrencyFor(PlatformAntigravity))
	require.Equal(t, 20, custom.providerQPSFor(PlatformAntigravity))
}

func TestTokenRefreshService_AntigravityPerProxySubLimiter(t *testing.T) {
	repo := &tokenRefreshAccountRepo{}
	svc := NewTokenRefreshService(repo, nil, nil, nil, nil, nil, nil, &config.Config{
		TokenRefresh: config.TokenRefreshConfig{
			MaxRetries:          1,
			ProviderConcurrency: 16,
			ProviderQPS:         100,
		},
	}, nil)
	// Use a deterministic 40ms per-proxy spacing seam for fast unit execution.
	svc.proxyRateIntervalOverride = 40 * time.Millisecond

	var (
		mu         sync.Mutex
		startsByID = make(map[int64]time.Time)
	)
	refresher := &callbackTokenRefresher{
		refreshFn: func(_ context.Context, acc *Account) (map[string]any, error) {
			mu.Lock()
			startsByID[acc.ID] = time.Now()
			mu.Unlock()
			return map[string]any{
				"access_token": "tok-" + strconv.FormatInt(acc.ID, 10),
				"expires_at":   strconv.FormatInt(time.Now().Add(55*time.Minute).Unix(), 10),
			}, nil
		},
	}

	proxy1 := int64(11)
	proxy2 := int64(22)
	accounts := []*Account{
		{ID: 1, Platform: PlatformAntigravity, Type: AccountTypeOAuth, ProxyID: &proxy1, Extra: map[string]any{"privacy_mode": AntigravityPrivacySet}},
		{ID: 2, Platform: PlatformAntigravity, Type: AccountTypeOAuth, ProxyID: &proxy1, Extra: map[string]any{"privacy_mode": AntigravityPrivacySet}},
		{ID: 3, Platform: PlatformAntigravity, Type: AccountTypeOAuth, ProxyID: &proxy1, Extra: map[string]any{"privacy_mode": AntigravityPrivacySet}},
		{ID: 4, Platform: PlatformAntigravity, Type: AccountTypeOAuth, ProxyID: &proxy2, Extra: map[string]any{"privacy_mode": AntigravityPrivacySet}},
	}

	state := &tokenRefreshProviderState{
		service:      svc,
		registration: tokenRefreshRegistration{platform: PlatformAntigravity, refresher: refresher, executor: refresher},
		rateGate:     svc.providerRateGate(PlatformAntigravity),
		poolGate:     svc.providerConcurrencyGate(PlatformAntigravity),
	}

	refreshed, skipped, failed := svc.processProviderAccounts(context.Background(), state, accounts, time.Hour)
	require.Equal(t, 4, refreshed)
	require.Zero(t, skipped)
	require.Zero(t, failed)

	// 3 accounts on proxy1 with 40ms spacing must span at least ~70ms across first->last.
	p1Times := []time.Time{startsByID[1], startsByID[2], startsByID[3]}
	earliest, latest := p1Times[0], p1Times[0]
	for _, ts := range p1Times[1:] {
		if ts.Before(earliest) {
			earliest = ts
		}
		if ts.After(latest) {
			latest = ts
		}
	}
	require.GreaterOrEqual(t, latest.Sub(earliest), 70*time.Millisecond,
		"accounts sharing proxy_id must be paced by per-proxy sub-limiter")
	// Account 4 on proxy2 should start promptly alongside the first proxy1 refresh.
	require.Less(t, startsByID[4].Sub(earliest).Abs(), 40*time.Millisecond,
		"distinct proxy_id must not be blocked by proxy1's sub-limiter")
}

func TestTokenRefreshService_AntigravityRefreshJitterPersistedAndApplied(t *testing.T) {
	repo := &tokenRefreshAccountRepo{}
	svc := NewTokenRefreshService(repo, nil, nil, nil, nil, nil, nil, &config.Config{
		TokenRefresh: config.TokenRefreshConfig{MaxRetries: 1},
	}, nil)
	svc.jitterRandFn = func(maxInclusive int) int {
		require.Equal(t, 300, maxInclusive)
		return 240
	}

	account := &Account{
		ID:       501,
		Platform: PlatformAntigravity,
		Type:     AccountTypeOAuth,
		Extra:    map[string]any{"privacy_mode": AntigravityPrivacySet},
	}
	refresher := &tokenRefresherStub{
		credentials: map[string]any{
			"access_token": "tok-501",
			"expires_at":   strconv.FormatInt(time.Now().Add(55*time.Minute).Unix(), 10),
		},
	}

	err := svc.refreshWithRetry(context.Background(), account, refresher, refresher, time.Hour)
	require.NoError(t, err)
	require.Equal(t, 1, repo.updateExtraCalls)
	require.Equal(t, 240, repo.lastExtraUpdates[AntigravityRefreshJitterExtraKey])
	require.Equal(t, 240, account.Extra[AntigravityRefreshJitterExtraKey])

	// Verify jittered executor extends the 15m pre-refresh window by refresh_jitter_sec.
	jitterExec := &jitteredAntigravityRefreshExecutor{
		OAuthRefreshExecutor: NewAntigravityTokenRefresher(nil),
	}
	expIn18m := time.Now().Add(18 * time.Minute)
	accWithJitter := &Account{
		ID:       502,
		Platform: PlatformAntigravity,
		Type:     AccountTypeOAuth,
		Credentials: map[string]any{
			"expires_at": strconv.FormatInt(expIn18m.Unix(), 10),
		},
		Extra: map[string]any{
			AntigravityRefreshJitterExtraKey: 240, // 15m + 4m = 19m > 18m -> needs refresh
		},
	}
	require.True(t, jitterExec.NeedsRefresh(accWithJitter, time.Hour))

	accWithoutJitter := &Account{
		ID:       503,
		Platform: PlatformAntigravity,
		Type:     AccountTypeOAuth,
		Credentials: map[string]any{
			"expires_at": strconv.FormatInt(expIn18m.Unix(), 10),
		},
		Extra: map[string]any{
			AntigravityRefreshJitterExtraKey: 0, // 15m < 18m -> does not need refresh yet
		},
	}
	require.False(t, jitterExec.NeedsRefresh(accWithoutJitter, time.Hour))
}

type dueAwareTokenRefreshRepo struct {
	tokenRefreshAccountRepo
	dueCalls      int
	duePlatform   string
	dueAccounts   []Account
	pagerCalls    int
	pagerPlatform []string
}

func (r *dueAwareTokenRefreshRepo) ListOAuthRefreshCandidatePage(_ context.Context, options OAuthRefreshPageOptions) (*OAuthRefreshCandidatePage, error) {
	r.pagerCalls++
	r.pagerPlatform = append([]string(nil), options.Platforms...)
	return &OAuthRefreshCandidatePage{Accounts: []Account{}}, nil
}

func (r *dueAwareTokenRefreshRepo) ListOAuthRefreshCandidatePageDue(_ context.Context, platform string, _ time.Time, afterID int64, _ int) (*OAuthRefreshCandidatePage, error) {
	r.dueCalls++
	r.duePlatform = platform
	if afterID > 0 {
		return &OAuthRefreshCandidatePage{Accounts: []Account{}}, nil
	}
	var nextID int64
	if len(r.dueAccounts) > 0 {
		nextID = r.dueAccounts[len(r.dueAccounts)-1].ID
	}
	return &OAuthRefreshCandidatePage{
		Accounts:    r.dueAccounts,
		NextAfterID: nextID,
		HasMore:     false,
	}, nil
}

func TestTokenRefreshService_UsesIndexedDuePaginationForAntigravity(t *testing.T) {
	repo := &dueAwareTokenRefreshRepo{
		dueAccounts: []Account{
			{
				ID:       601,
				Platform: PlatformAntigravity,
				Type:     AccountTypeOAuth,
				Status:   StatusActive,
				Credentials: map[string]any{
					"refresh_token": "rt-601",
					"expires_at":    strconv.FormatInt(time.Now().Add(5*time.Minute).Unix(), 10),
				},
				Extra: map[string]any{"privacy_mode": AntigravityPrivacySet},
			},
		},
	}
	svc := NewTokenRefreshService(repo, nil, nil, nil, nil, nil, nil, &config.Config{
		TokenRefresh: config.TokenRefreshConfig{MaxRetries: 1},
	}, nil)
	stub := &tokenRefresherStub{
		credentials: map[string]any{
			"access_token": "tok-601-new",
			"expires_at":   strconv.FormatInt(time.Now().Add(55*time.Minute).Unix(), 10),
		},
	}
	for i := range svc.registrations {
		if svc.registrations[i].platform == PlatformAntigravity {
			svc.registrations[i].refresher = stub
			svc.registrations[i].executor = stub
		}
	}

	svc.processRefreshContext(context.Background())

	require.Equal(t, 1, repo.dueCalls)
	require.Equal(t, PlatformAntigravity, repo.duePlatform)
	require.Equal(t, 1, repo.pagerCalls)
	require.NotContains(t, repo.pagerPlatform, PlatformAntigravity)
	require.Equal(t, 1, repo.updateCredentialsCalls)
}

type invalidGrantFSMRepo struct {
	tokenRefreshAccountRepo
	mu              sync.Mutex
	lifecycleStates map[int64]string
	lastUpdate      AccountLifecycleUpdate
	updateCalls     int
}

func (r *invalidGrantFSMRepo) GetByID(_ context.Context, id int64) (*Account, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if acc, ok := r.accountsByID[id]; ok {
		cp := *acc
		if st, ok := r.lifecycleStates[id]; ok {
			cp.LifecycleState = st
		}
		return &cp, nil
	}
	return nil, ErrAccountNotFound
}

func (r *invalidGrantFSMRepo) UpdateLifecycleState(_ context.Context, accountID int64, update AccountLifecycleUpdate) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.updateCalls++
	r.lastUpdate = update
	if r.lifecycleStates == nil {
		r.lifecycleStates = make(map[int64]string)
	}
	if update.LifecycleState != "" {
		r.lifecycleStates[accountID] = update.LifecycleState
	}
	return nil
}

func (r *invalidGrantFSMRepo) BulkQuarantineByProxyIDs(_ context.Context, _ []int64, _ string) ([]int64, error) {
	return nil, nil
}

type recordingInvalidGrantCounter struct {
	mu          sync.Mutex
	counts      map[int64]int64
	lastTTL     time.Duration
	resetCalls  int
	incCalls    int
}

func (c *recordingInvalidGrantCounter) Increment(_ context.Context, accountID int64, ttl time.Duration) (int64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.counts == nil {
		c.counts = make(map[int64]int64)
	}
	c.incCalls++
	c.lastTTL = ttl
	c.counts[accountID]++
	return c.counts[accountID], nil
}

func (c *recordingInvalidGrantCounter) Reset(_ context.Context, accountID int64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.resetCalls++
	delete(c.counts, accountID)
	return nil
}

func TestTokenRefreshService_InvalidGrantConsecutive2Guard_WithFSMAndReset(t *testing.T) {
	account := &Account{
		ID:             701,
		Platform:       PlatformAntigravity,
		Type:           AccountTypeOAuth,
		Status:         StatusActive,
		Schedulable:    true,
		LifecycleState: AccountLifecycleActive,
		HealthScore:    100,
		Extra:          map[string]any{"privacy_mode": AntigravityPrivacySet},
	}
	repo := &invalidGrantFSMRepo{
		tokenRefreshAccountRepo: tokenRefreshAccountRepo{
			accountsByID: map[int64]*Account{account.ID: account},
		},
	}
	invalidator := &tokenCacheInvalidatorStub{}
	tempCache := &tempUnschedCacheStub{}
	fsm := NewAccountFSMService(repo, repo, nil, nil, nil)
	counter := &recordingInvalidGrantCounter{}

	svc := NewTokenRefreshService(repo, nil, nil, nil, nil, invalidator, nil, &config.Config{
		TokenRefresh: config.TokenRefreshConfig{MaxRetries: 3},
	}, tempCache)
	svc.SetAccountFSMService(fsm)
	svc.SetInvalidGrantCounter(counter)

	invalidGrantRefresher := &tokenRefresherStub{err: errors.New("invalid_grant: token revoked")}

	// 1st invalid_grant -> Suspect + 2m cooldown, NOT permanent error!
	err := svc.refreshWithRetry(context.Background(), account, invalidGrantRefresher, invalidGrantRefresher, time.Hour)
	require.Error(t, err)
	require.Equal(t, 1, counter.incCalls)
	require.Equal(t, 3600*time.Second, counter.lastTTL)
	require.Equal(t, 0, repo.setErrorCalls, "1st invalid_grant must NOT mark permanent error")
	require.Equal(t, 1, repo.setTempUnschedCalls, "1st invalid_grant must set 2m recheck cooldown")
	require.Equal(t, 1, tempCache.setCalls)
	require.Equal(t, AccountLifecycleSuspect, repo.lifecycleStates[account.ID])
	require.Equal(t, 0, invalidator.calls)

	// Successful refresh resets ag:invalid_grant:{accountID}!
	okRefresher := &tokenRefresherStub{
		credentials: map[string]any{
			"access_token": "tok-701-fresh",
			"expires_at":   strconv.FormatInt(time.Now().Add(55*time.Minute).Unix(), 10),
		},
	}
	err = svc.refreshWithRetry(context.Background(), account, okRefresher, okRefresher, time.Hour)
	require.NoError(t, err)
	require.Equal(t, 1, counter.resetCalls)
	require.Equal(t, 1, invalidator.calls)

	// Reset account back to Active after recovery, then trigger two consecutive invalid_grant errors.
	repo.lifecycleStates[account.ID] = AccountLifecycleActive

	// 1st after reset -> count == 1 -> Suspect again, still NOT permanent error.
	err = svc.refreshWithRetry(context.Background(), account, invalidGrantRefresher, invalidGrantRefresher, time.Hour)
	require.Error(t, err)
	require.Equal(t, 0, repo.setErrorCalls)
	require.Equal(t, AccountLifecycleSuspect, repo.lifecycleStates[account.ID])

	// 2nd consecutive invalid_grant -> count == 2 -> Dead + status=error + cache invalidated!
	err = svc.refreshWithRetry(context.Background(), account, invalidGrantRefresher, invalidGrantRefresher, time.Hour)
	require.Error(t, err)
	var permErr *accountPermanentRefreshError
	require.ErrorAs(t, err, &permErr)
	require.Equal(t, AccountLifecycleDead, repo.lifecycleStates[account.ID])
	require.Equal(t, 1, repo.setErrorCalls)
	require.Equal(t, 2, invalidator.calls)
}

func TestTokenRefreshService_InvalidGrantConsecutive2Guard_FallbackWithoutFSM(t *testing.T) {
	repo := &tokenRefreshAccountRepo{}
	invalidator := &tokenCacheInvalidatorStub{}
	svc := NewTokenRefreshService(repo, nil, nil, nil, nil, invalidator, nil, &config.Config{
		TokenRefresh: config.TokenRefreshConfig{MaxRetries: 2},
	}, nil)

	account := &Account{
		ID:       702,
		Platform: PlatformAntigravity,
		Type:     AccountTypeOAuth,
	}
	refresher := &tokenRefresherStub{err: errors.New("invalid_grant: token revoked")}

	// 1st invalid_grant with nil FSM + nil Redis counter (in-memory fallback):
	err := svc.refreshWithRetry(context.Background(), account, refresher, refresher, time.Hour)
	require.Error(t, err)
	require.Equal(t, 0, repo.setErrorCalls)
	require.Equal(t, 1, repo.setTempUnschedCalls)

	// 2nd consecutive invalid_grant -> falls back to SetError + cache invalidation!
	err = svc.refreshWithRetry(context.Background(), account, refresher, refresher, time.Hour)
	require.Error(t, err)
	require.Equal(t, 1, repo.setErrorCalls)
	require.Equal(t, 1, invalidator.calls)
}

type callbackTokenRefresher struct {
	calls     atomic.Int64
	refreshFn func(ctx context.Context, account *Account) (map[string]any, error)
}

func (c *callbackTokenRefresher) CanRefresh(account *Account) bool {
	return account != nil && account.Type == AccountTypeOAuth
}

func (c *callbackTokenRefresher) NeedsRefresh(_ *Account, _ time.Duration) bool {
	return true
}

func (c *callbackTokenRefresher) CacheKey(account *Account) string {
	return AntigravityTokenCacheKey(account)
}

func (c *callbackTokenRefresher) Refresh(ctx context.Context, account *Account) (map[string]any, error) {
	c.calls.Add(1)
	return c.refreshFn(ctx, account)
}
