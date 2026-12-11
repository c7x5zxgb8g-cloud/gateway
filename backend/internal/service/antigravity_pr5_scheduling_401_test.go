//go:build unit

package service

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/tlsfingerprint"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

// ---------------------------------------------------------------------------
// PR-5 Test Doubles (scoped with pr5Mock prefix to avoid collisions)
// ---------------------------------------------------------------------------

type pr5MockAccountRepo struct {
	AccountRepository
	mu         sync.RWMutex
	accounts   []Account
	byID       map[int64]*Account
	updateCall int
}

func newPR5MockAccountRepo(accounts []Account) *pr5MockAccountRepo {
	byID := make(map[int64]*Account, len(accounts))
	copied := make([]Account, len(accounts))
	copy(copied, accounts)
	for i := range copied {
		c := copied[i]
		byID[c.ID] = &c
	}
	return &pr5MockAccountRepo{
		accounts: copied,
		byID:     byID,
	}
}

func (r *pr5MockAccountRepo) ListSchedulableByGroupIDAndPlatform(_ context.Context, _ int64, platform string) ([]Account, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]Account, 0, len(r.accounts))
	for _, a := range r.accounts {
		if a.Platform == platform {
			out = append(out, a)
		}
	}
	return out, nil
}

func (r *pr5MockAccountRepo) ListSchedulableByPlatform(_ context.Context, platform string) ([]Account, error) {
	return r.ListSchedulableByGroupIDAndPlatform(context.Background(), 0, platform)
}

func (r *pr5MockAccountRepo) GetByID(_ context.Context, id int64) (*Account, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	acc, ok := r.byID[id]
	if !ok {
		return nil, errors.New("not found")
	}
	cp := *acc
	return &cp, nil
}

func (r *pr5MockAccountRepo) UpdateCredentials(_ context.Context, id int64, creds map[string]any) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.updateCall++
	if acc, ok := r.byID[id]; ok {
		acc.Credentials = creds
	}
	return nil
}

func (r *pr5MockAccountRepo) SetModelRateLimit(_ context.Context, _ int64, _ string, _ time.Time, _ ...string) error {
	return nil
}

type pr5MockGroupRepo struct {
	GroupRepository
	group *Group
}

func (r *pr5MockGroupRepo) GetByIDLite(_ context.Context, _ int64) (*Group, error) {
	return r.group, nil
}

type pr5MockConcurrencyCache struct {
	ConcurrencyCache
	mu                    sync.Mutex
	loadBatchCalls        [][]AccountWithConcurrency
	loads                 map[int64]*AccountLoadInfo
	failAcquireIDs        map[int64]bool
	acquiredMaxConc       map[int64]int
	activeSlots           map[int64]int
	acquireAttemptsOrder  []int64
	releasedAccountSlots  []int64
	defaultLoadRate       int
}

func newPR5MockConcurrencyCache() *pr5MockConcurrencyCache {
	return &pr5MockConcurrencyCache{
		loads:           make(map[int64]*AccountLoadInfo),
		failAcquireIDs:  make(map[int64]bool),
		acquiredMaxConc: make(map[int64]int),
		activeSlots:     make(map[int64]int),
	}
}

func (c *pr5MockConcurrencyCache) GetAccountsLoadBatch(_ context.Context, accounts []AccountWithConcurrency) (map[int64]*AccountLoadInfo, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	copied := make([]AccountWithConcurrency, len(accounts))
	copy(copied, accounts)
	c.loadBatchCalls = append(c.loadBatchCalls, copied)

	out := make(map[int64]*AccountLoadInfo, len(accounts))
	for _, a := range accounts {
		if info, ok := c.loads[a.ID]; ok {
			cp := *info
			out[a.ID] = &cp
		} else {
			out[a.ID] = &AccountLoadInfo{
				AccountID: a.ID,
				LoadRate:  c.defaultLoadRate,
			}
		}
	}
	return out, nil
}

func (c *pr5MockConcurrencyCache) AcquireAccountSlot(_ context.Context, accountID int64, maxConcurrency int, _ string) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.acquireAttemptsOrder = append(c.acquireAttemptsOrder, accountID)
	c.acquiredMaxConc[accountID] = maxConcurrency
	if c.failAcquireIDs[accountID] {
		return false, nil
	}
	if maxConcurrency > 0 && c.activeSlots[accountID] >= maxConcurrency {
		return false, nil
	}
	c.activeSlots[accountID]++
	return true, nil
}

func (c *pr5MockConcurrencyCache) ReleaseAccountSlot(_ context.Context, accountID int64, _ string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.activeSlots[accountID] > 0 {
		c.activeSlots[accountID]--
	}
	c.releasedAccountSlots = append(c.releasedAccountSlots, accountID)
	return nil
}

func (c *pr5MockConcurrencyCache) GetAccountWaitingCount(_ context.Context, _ int64) (int, error) {
	return 0, nil
}

type pr5MockQuotaWindowStore struct {
	mu            sync.Mutex
	windows       map[int64][]AccountQuotaWindow
	batchCalls    [][]int64
	scheduledSync map[int64]time.Time
	scheduleCh    chan int64
}

func newPR5MockQuotaWindowStore() *pr5MockQuotaWindowStore {
	return &pr5MockQuotaWindowStore{
		windows:       make(map[int64][]AccountQuotaWindow),
		scheduledSync: make(map[int64]time.Time),
		scheduleCh:    make(chan int64, 16),
	}
}

func (s *pr5MockQuotaWindowStore) SaveQuotaWindows(_ context.Context, accountID int64, windows []AccountQuotaWindow) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.windows[accountID] = windows
	return nil
}

func (s *pr5MockQuotaWindowStore) GetQuotaWindowsBatch(_ context.Context, accountIDs []int64) (map[int64][]AccountQuotaWindow, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	copied := append([]int64(nil), accountIDs...)
	s.batchCalls = append(s.batchCalls, copied)
	out := make(map[int64][]AccountQuotaWindow, len(accountIDs))
	for _, id := range accountIDs {
		if ws, ok := s.windows[id]; ok {
			out[id] = ws
		}
	}
	return out, nil
}

func (s *pr5MockQuotaWindowStore) ScheduleSync(_ context.Context, accountID int64, nextSyncAt time.Time) error {
	s.mu.Lock()
	s.scheduledSync[accountID] = nextSyncAt
	s.mu.Unlock()
	select {
	case s.scheduleCh <- accountID:
	default:
	}
	return nil
}

func (s *pr5MockQuotaWindowStore) PopDueSyncAccounts(_ context.Context, _ time.Time, _ int) ([]int64, error) {
	return nil, nil
}

type pr5MockBucketRPMCache struct {
	mu          sync.Mutex
	counts      map[string]int // "accountID:bucket" -> count
	batchCalls  []string       // buckets queried
	incrCalls   []string       // "accountID:bucket" incremented
}

func newPR5MockBucketRPMCache() *pr5MockBucketRPMCache {
	return &pr5MockBucketRPMCache{
		counts: make(map[string]int),
	}
}

func (c *pr5MockBucketRPMCache) IncrementBucketRPM(_ context.Context, accountID int64, bucket string) (int64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	k := fmt.Sprintf("%d:%s", accountID, bucket)
	c.counts[k]++
	c.incrCalls = append(c.incrCalls, k)
	return int64(c.counts[k]), nil
}

func (c *pr5MockBucketRPMCache) GetBucketRPMBatch(_ context.Context, accountIDs []int64, bucket string) (map[int64]int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.batchCalls = append(c.batchCalls, bucket)
	out := make(map[int64]int, len(accountIDs))
	for _, id := range accountIDs {
		out[id] = c.counts[fmt.Sprintf("%d:%s", id, bucket)]
	}
	return out, nil
}

type pr5MockImageConcurrencyCache struct {
	mu            sync.Mutex
	active        map[int64]map[string]struct{}
	acquireCalls  []int64
	acquireLimits []int
	releaseCalls  []int64
}

func newPR5MockImageConcurrencyCache() *pr5MockImageConcurrencyCache {
	return &pr5MockImageConcurrencyCache{
		active: make(map[int64]map[string]struct{}),
	}
}

func (c *pr5MockImageConcurrencyCache) AcquireAccountImageSlot(_ context.Context, accountID int64, maxConcurrency int, requestID string) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if maxConcurrency <= 0 {
		maxConcurrency = DefaultAntigravityImageMaxConcurrency
	}
	c.acquireCalls = append(c.acquireCalls, accountID)
	c.acquireLimits = append(c.acquireLimits, maxConcurrency)
	slots := c.active[accountID]
	if len(slots) >= maxConcurrency {
		return false, nil
	}
	if slots == nil {
		slots = make(map[string]struct{})
		c.active[accountID] = slots
	}
	slots[requestID] = struct{}{}
	return true, nil
}

func (c *pr5MockImageConcurrencyCache) ReleaseAccountImageSlot(_ context.Context, accountID int64, requestID string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.releaseCalls = append(c.releaseCalls, accountID)
	if slots := c.active[accountID]; slots != nil {
		delete(slots, requestID)
	}
	return nil
}

func (c *pr5MockImageConcurrencyCache) GetAccountImageConcurrency(_ context.Context, accountID int64) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.active[accountID]), nil
}

type pr5MockHTTPUpstream struct {
	mu        sync.Mutex
	handler   func(req *http.Request, attempt int) (*http.Response, error)
	authSeen  []string
	callCount atomic.Int32
}

func (m *pr5MockHTTPUpstream) Do(req *http.Request, _ string, _ int64, _ int) (*http.Response, error) {
	n := int(m.callCount.Add(1))
	m.mu.Lock()
	m.authSeen = append(m.authSeen, req.Header.Get("Authorization"))
	h := m.handler
	m.mu.Unlock()
	return h(req, n)
}

func (m *pr5MockHTTPUpstream) DoWithTLS(req *http.Request, proxyURL string, accountID int64, accountConcurrency int, _ *tlsfingerprint.Profile) (*http.Response, error) {
	return m.Do(req, proxyURL, accountID, accountConcurrency)
}

type pr5MockRefreshExecutor struct {
	mu       sync.Mutex
	newToken string
	err      error
	calls    int
}

func (e *pr5MockRefreshExecutor) CanRefresh(_ *Account) bool { return true }
func (e *pr5MockRefreshExecutor) NeedsRefresh(_ *Account, _ time.Duration) bool {
	return true
}
func (e *pr5MockRefreshExecutor) CacheKey(account *Account) string {
	return AntigravityTokenCacheKey(account)
}
func (e *pr5MockRefreshExecutor) Refresh(_ context.Context, _ *Account) (map[string]any, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.calls++
	if e.err != nil {
		return nil, e.err
	}
	return map[string]any{
		"access_token":  e.newToken,
		"refresh_token": "refresh-tok",
		"expires_at":    float64(time.Now().Add(time.Hour).Unix()),
	}, nil
}

func newPR5TestGatewayService(accounts []Account, concCache *pr5MockConcurrencyCache) (*GatewayService, int64) {
	groupID := int64(77)
	group := &Group{ID: groupID, Name: "ag-pool", Platform: PlatformAntigravity, Status: StatusActive}
	cfg := &config.Config{}
	cfg.Gateway.Scheduling.LoadBatchEnabled = true
	cfg.Gateway.Scheduling.StickySessionMaxWaiting = 3
	cfg.Gateway.Scheduling.StickySessionWaitTimeout = 5 * time.Second
	cfg.Gateway.Scheduling.FallbackWaitTimeout = 5 * time.Second
	cfg.Gateway.Scheduling.FallbackMaxWaiting = 10

	concSvc := NewConcurrencyService(concCache)
	svc := &GatewayService{
		accountRepo:        newPR5MockAccountRepo(accounts),
		groupRepo:          &pr5MockGroupRepo{group: group},
		cfg:                cfg,
		concurrencyService: concSvc,
	}
	return svc, groupID
}

func makePR5AntigravityAccount(id int64, priority int, planType string) Account {
	return Account{
		ID:             id,
		Name:           fmt.Sprintf("ag-%d", id),
		Platform:       PlatformAntigravity,
		Type:           AccountTypeOAuth,
		Status:         StatusActive,
		Schedulable:    true,
		LifecycleState: AccountLifecycleActive,
		Priority:       priority,
		Concurrency:    2,
		Credentials: map[string]any{
			"plan_type": planType,
		},
		Extra: map[string]any{},
	}
}

func pr5Float64Ptr(v float64) *float64 { return &v }

// ---------------------------------------------------------------------------
// 1. Top-64 Cap before GetAccountsLoadBatch
// ---------------------------------------------------------------------------

func TestAntigravityPR5_Top64CapBeforeGetAccountsLoadBatch(t *testing.T) {
	accounts := make([]Account, 0, 250)
	// 10 high-priority accounts (priority=1) + 240 standard accounts (priority=2)
	for i := int64(1); i <= 10; i++ {
		accounts = append(accounts, makePR5AntigravityAccount(i, 1, "Ultra"))
	}
	for i := int64(11); i <= 250; i++ {
		accounts = append(accounts, makePR5AntigravityAccount(i, 2, "Pro"))
	}

	concCache := newPR5MockConcurrencyCache()
	svc, groupID := newPR5TestGatewayService(accounts, concCache)

	res1, err := svc.SelectAccountWithLoadAwareness(context.Background(), &groupID, "", "claude-sonnet-4-5", nil, "", 0)
	require.NoError(t, err)
	require.NotNil(t, res1)
	require.True(t, res1.Acquired)
	defer res1.ReleaseFunc()

	// Priority 1 accounts must strictly win over priority 2 accounts.
	require.LessOrEqual(t, res1.Account.ID, int64(10))

	concCache.mu.Lock()
	require.Len(t, concCache.loadBatchCalls, 1)
	batch1 := concCache.loadBatchCalls[0]
	concCache.mu.Unlock()

	// Hard PR-5 requirement: GetAccountsLoadBatch receives <= 64 candidates even when 250 exist!
	require.LessOrEqual(t, len(batch1), 64)
	require.Equal(t, 64, len(batch1))

	// All 10 priority-1 accounts must be present in the Top-64 sample.
	seenP1 := 0
	batch1P2 := make(map[int64]struct{})
	for _, a := range batch1 {
		if a.ID <= 10 {
			seenP1++
		} else {
			batch1P2[a.ID] = struct{}{}
		}
	}
	require.Equal(t, 10, seenP1)
	require.Len(t, batch1P2, 54)

	// Consecutive request must rotate through the boundary priority-2 bucket.
	res2, err := svc.SelectAccountWithLoadAwareness(context.Background(), &groupID, "", "claude-sonnet-4-5", nil, "", 0)
	require.NoError(t, err)
	require.NotNil(t, res2)
	defer res2.ReleaseFunc()

	concCache.mu.Lock()
	require.Len(t, concCache.loadBatchCalls, 2)
	batch2 := concCache.loadBatchCalls[1]
	concCache.mu.Unlock()
	require.Equal(t, 64, len(batch2))

	differentP2 := 0
	for _, a := range batch2 {
		if a.ID > 10 {
			if _, inFirst := batch1P2[a.ID]; !inFirst {
				differentP2++
			}
		}
	}
	require.Greater(t, differentP2, 0, "boundary priority bucket should rotate across requests")
}

// ---------------------------------------------------------------------------
// 2. EDF 15-minute Time-Slice Bucketing + Known Exhausted + Proto3 Unknown Safety
// ---------------------------------------------------------------------------

func TestAntigravityPR5_EDF15MinBucketsAndQuotaSafety(t *testing.T) {
	now := time.Now().UTC()

	t.Run("weekly expiring <=24h & >10% promoted over non-expiring; exhausted skipped; unknown NOT skipped & NOT EDF-promoted", func(t *testing.T) {
		accExhausted := makePR5AntigravityAccount(1, 1, "Ultra")
		accUnknown := makePR5AntigravityAccount(2, 1, "Ultra")
		accNonExpiring := makePR5AntigravityAccount(3, 1, "Ultra")
		accWeeklyEDF := makePR5AntigravityAccount(4, 1, "Pro") // lower tier, but expiring weekly > 10% -> must win EDF!

		concCache := newPR5MockConcurrencyCache()
		svc, groupID := newPR5TestGatewayService([]Account{accExhausted, accUnknown, accNonExpiring, accWeeklyEDF}, concCache)

		qStore := newPR5MockQuotaWindowStore()
		resetFuture2h := now.Add(2 * time.Hour)
		resetFuture12h := now.Add(12 * time.Hour)
		resetFuture72h := now.Add(72 * time.Hour)

		// Account 1: known exhausted (0% remaining, future reset) -> MUST be skipped
		qStore.windows[1] = []AccountQuotaWindow{{
			AccountID: 1, BucketKey: AntigravityBucketClaude, WindowType: QuotaWindowType5h,
			RemainingFraction: pr5Float64Ptr(0.0), Known: true, ResetAt: &resetFuture2h,
		}}
		// Account 2: Proto3 unknown (Known=false, nil RemainingFraction) -> NOT skipped, NOT EDF-promoted
		qStore.windows[2] = []AccountQuotaWindow{{
			AccountID: 2, BucketKey: AntigravityBucketClaude, WindowType: QuotaWindowType5h,
			RemainingFraction: nil, Known: false, ResetAt: nil,
		}}
		// Account 3: Healthy non-expiring (resets in 72h, outside 24h weekly EDF horizon)
		qStore.windows[3] = []AccountQuotaWindow{{
			AccountID: 3, BucketKey: AntigravityBucketClaude, WindowType: QuotaWindowTypeWeekly,
			RemainingFraction: pr5Float64Ptr(0.95), Known: true, ResetAt: &resetFuture72h,
		}}
		// Account 4: Expiring weekly window (12h <= 24h, 0.35 > 0.10) -> EDF-promoted!
		qStore.windows[4] = []AccountQuotaWindow{{
			AccountID: 4, BucketKey: AntigravityBucketClaude, WindowType: QuotaWindowTypeWeekly,
			RemainingFraction: pr5Float64Ptr(0.35), Known: true, ResetAt: &resetFuture12h,
		}}
		svc.SetQuotaWindowStore(qStore)

		res, err := svc.SelectAccountWithLoadAwareness(context.Background(), &groupID, "", "claude-sonnet-4-5", nil, "", 0)
		require.NoError(t, err)
		require.True(t, res.Acquired)
		defer res.ReleaseFunc()
		require.Equal(t, int64(4), res.Account.ID, "weekly expiring EDF candidate must beat non-expiring and unknown")

		// Verify account 1 (known exhausted) was never even passed to GetAccountsLoadBatch!
		concCache.mu.Lock()
		require.Len(t, concCache.loadBatchCalls, 1)
		for _, a := range concCache.loadBatchCalls[0] {
			require.NotEqual(t, int64(1), a.ID, "known-exhausted account must be filtered before load batch")
		}
		concCache.mu.Unlock()
	})

	t.Run("unknown quota account is NEVER falsely skipped when it is the only candidate", func(t *testing.T) {
		accUnknown := makePR5AntigravityAccount(10, 1, "Pro")
		concCache := newPR5MockConcurrencyCache()
		svc, groupID := newPR5TestGatewayService([]Account{accUnknown}, concCache)

		qStore := newPR5MockQuotaWindowStore()
		resetFuture := now.Add(30 * time.Minute)
		// Known=false even with 0.0 / future reset must never skip!
		qStore.windows[10] = []AccountQuotaWindow{{
			AccountID: 10, BucketKey: AntigravityBucketClaude, WindowType: QuotaWindowType5h,
			RemainingFraction: pr5Float64Ptr(0.0), Known: false, ResetAt: &resetFuture,
		}}
		svc.SetQuotaWindowStore(qStore)

		res, err := svc.SelectAccountWithLoadAwareness(context.Background(), &groupID, "", "claude-sonnet-4-5", nil, "", 0)
		require.NoError(t, err)
		require.True(t, res.Acquired)
		defer res.ReleaseFunc()
		require.Equal(t, int64(10), res.Account.ID)
	})

	t.Run("5h window <=2h & >10% grouped by 15-minute EDF slices (same slice competes via P2C, earlier slice beats later slice)", func(t *testing.T) {
		baseSlice := now.Add(30 * time.Minute).Truncate(15 * time.Minute)
		if !baseSlice.After(now) {
			baseSlice = baseSlice.Add(15 * time.Minute)
		}
		slice1A := baseSlice.Add(2 * time.Minute)  // same 15m bucket as slice1B
		slice1B := baseSlice.Add(11 * time.Minute) // same 15m bucket as slice1A
		slice2 := baseSlice.Add(35 * time.Minute)  // later 15m bucket (still <= 2h)

		accSlice1A := makePR5AntigravityAccount(21, 1, "Pro")
		accSlice1B := makePR5AntigravityAccount(22, 1, "Ultra") // higher score in same 15m bucket!
		accSlice2 := makePR5AntigravityAccount(23, 1, "Ultra")

		concCache := newPR5MockConcurrencyCache()
		concCache.loads[21] = &AccountLoadInfo{AccountID: 21, LoadRate: 60}
		concCache.loads[22] = &AccountLoadInfo{AccountID: 22, LoadRate: 0}
		concCache.loads[23] = &AccountLoadInfo{AccountID: 23, LoadRate: 0}

		svc, groupID := newPR5TestGatewayService([]Account{accSlice1A, accSlice1B, accSlice2}, concCache)
		qStore := newPR5MockQuotaWindowStore()
		qStore.windows[21] = []AccountQuotaWindow{{
			AccountID: 21, BucketKey: AntigravityBucketGeminiPro, WindowType: QuotaWindowType5h,
			RemainingFraction: pr5Float64Ptr(0.50), Known: true, ResetAt: &slice1A,
		}}
		qStore.windows[22] = []AccountQuotaWindow{{
			AccountID: 22, BucketKey: AntigravityBucketGeminiPro, WindowType: QuotaWindowType5h,
			RemainingFraction: pr5Float64Ptr(0.80), Known: true, ResetAt: &slice1B,
		}}
		qStore.windows[23] = []AccountQuotaWindow{{
			AccountID: 23, BucketKey: AntigravityBucketGeminiPro, WindowType: QuotaWindowType5h,
			RemainingFraction: pr5Float64Ptr(0.99), Known: true, ResetAt: &slice2,
		}}
		svc.SetQuotaWindowStore(qStore)

		// Because 21 and 22 are in the SAME 15m slice (despite 21 having an earlier exact timestamp),
		// both stay in the earliest EDF bucket, 23 is excluded as a later slice, and weighted P2C
		// picks 22 (lower load + higher remaining + Ultra tier) over 21!
		res, err := svc.SelectAccountWithLoadAwareness(context.Background(), &groupID, "", "gemini-2.5-pro", nil, "", 0)
		require.NoError(t, err)
		require.True(t, res.Acquired)
		defer res.ReleaseFunc()
		require.Equal(t, int64(22), res.Account.ID)
	})
}

// ---------------------------------------------------------------------------
// 3. Dynamic P2C Window + Weighted Scoring (50/35/15) + O(1) Swap-Remove Contention
// ---------------------------------------------------------------------------

func TestAntigravityPR5_WeightedP2CAndSwapRemove(t *testing.T) {
	// Verify dynamic P2C window clamping: K = clamp(len(pool)/4, 8, 64) capped by len(pool)
	require.Equal(t, 2, dynamicP2CWindowSize(2))
	require.Equal(t, 8, dynamicP2CWindowSize(10))
	require.Equal(t, 8, dynamicP2CWindowSize(32))
	require.Equal(t, 16, dynamicP2CWindowSize(64))
	require.Equal(t, 32, dynamicP2CWindowSize(128))
	require.Equal(t, 64, dynamicP2CWindowSize(500))

	// Verify 50% LoadRate + 35% remainingPct + 15% tierBonus score calculation
	ultraLowLoad := accountWithLoad{
		account:  &Account{ID: 1, Platform: PlatformAntigravity, Credentials: map[string]any{"plan_type": "Ultra"}},
		loadInfo: &AccountLoadInfo{AccountID: 1, LoadRate: 0},
	}
	proHighLoad := accountWithLoad{
		account:  &Account{ID: 2, Platform: PlatformAntigravity, Credentials: map[string]any{"plan_type": "Pro"}},
		loadInfo: &AccountLoadInfo{AccountID: 2, LoadRate: 80},
	}
	s1 := weightedP2CScore(ultraLowLoad, antigravityQuotaEval{hasRemaining: true, remainingPct: 0.9})
	s2 := weightedP2CScore(proHighLoad, antigravityQuotaEval{hasRemaining: true, remainingPct: 0.2})
	require.InDelta(t, 0.50*1.0+0.35*0.9+0.15*1.0, s1, 1e-9)
	require.InDelta(t, 0.50*0.2+0.35*0.2+0.15*0.6, s2, 1e-9)
	require.Greater(t, s1, s2)

	// Verify tierBonus breaks tie when load & remaining are equal (Ultra > Pro > Free)
	freeAcc := accountWithLoad{
		account:  &Account{ID: 3, Platform: PlatformAntigravity, Credentials: map[string]any{"plan_type": "Free"}},
		loadInfo: &AccountLoadInfo{AccountID: 3, LoadRate: 20},
	}
	proAcc := accountWithLoad{
		account:  &Account{ID: 4, Platform: PlatformAntigravity, Credentials: map[string]any{"plan_type": "Pro"}},
		loadInfo: &AccountLoadInfo{AccountID: 4, LoadRate: 20},
	}
	ultraAcc := accountWithLoad{
		account:  &Account{ID: 5, Platform: PlatformAntigravity, Credentials: map[string]any{"plan_type": "Ultra"}},
		loadInfo: &AccountLoadInfo{AccountID: 5, LoadRate: 20},
	}
	eqEval := antigravityQuotaEval{hasRemaining: true, remainingPct: 0.7}
	require.Greater(t, weightedP2CScore(ultraAcc, eqEval), weightedP2CScore(proAcc, eqEval))
	require.Greater(t, weightedP2CScore(proAcc, eqEval), weightedP2CScore(freeAcc, eqEval))

	// Verify O(1) swap-remove retry on slot contention:
	// Best account (ID=101) fails slot acquisition -> swap-removed -> next best (ID=102) is acquired!
	a1 := makePR5AntigravityAccount(101, 1, "Ultra")
	a2 := makePR5AntigravityAccount(102, 1, "Pro")
	a3 := makePR5AntigravityAccount(103, 2, "Free")

	concCache := newPR5MockConcurrencyCache()
	concCache.loads[101] = &AccountLoadInfo{AccountID: 101, LoadRate: 0}
	concCache.loads[102] = &AccountLoadInfo{AccountID: 102, LoadRate: 25}
	concCache.loads[103] = &AccountLoadInfo{AccountID: 103, LoadRate: 0}
	concCache.failAcquireIDs[101] = true // simulate contention on #101

	svc, groupID := newPR5TestGatewayService([]Account{a1, a2, a3}, concCache)
	res, err := svc.SelectAccountWithLoadAwareness(context.Background(), &groupID, "", "claude-sonnet-4-5", nil, "", 0)
	require.NoError(t, err)
	require.True(t, res.Acquired)
	defer res.ReleaseFunc()

	require.Equal(t, int64(102), res.Account.ID)
	concCache.mu.Lock()
	require.Equal(t, []int64{101, 102}, concCache.acquireAttemptsOrder)
	concCache.mu.Unlock()
}

// ---------------------------------------------------------------------------
// 4. Antigravity Bucket RPM + Default Text Concurrency + Dedicated Image Slot
// ---------------------------------------------------------------------------

func TestAntigravityPR5_BucketRPMAndImageConcurrencyAndDefaultTextConcurrency(t *testing.T) {
	t.Run("bucket RPM prefetch filters saturated account and increments target bucket on acquire", func(t *testing.T) {
		accSaturated := makePR5AntigravityAccount(301, 1, "Ultra")
		accSaturated.Extra["base_rpm"] = 10
		accHealthy := makePR5AntigravityAccount(302, 1, "Pro")
		accHealthy.Extra["base_rpm"] = 10

		concCache := newPR5MockConcurrencyCache()
		svc, groupID := newPR5TestGatewayService([]Account{accSaturated, accHealthy}, concCache)

		rpmCache := newPR5MockBucketRPMCache()
		// Saturate account 301 on ag:claude bucket (15 >= 10 -> red/not schedulable)
		rpmCache.counts[fmt.Sprintf("301:%s", AntigravityBucketClaude)] = 15
		rpmCache.counts[fmt.Sprintf("302:%s", AntigravityBucketClaude)] = 2
		svc.SetBucketRPMCache(rpmCache)

		res, err := svc.SelectAccountWithLoadAwareness(context.Background(), &groupID, "", "claude-sonnet-4-5", nil, "", 0)
		require.NoError(t, err)
		require.True(t, res.Acquired)
		defer res.ReleaseFunc()

		require.Equal(t, int64(302), res.Account.ID)

		rpmCache.mu.Lock()
		require.Contains(t, rpmCache.batchCalls, AntigravityBucketClaude)
		require.Contains(t, rpmCache.incrCalls, fmt.Sprintf("302:%s", AntigravityBucketClaude))
		rpmCache.mu.Unlock()
	})

	t.Run("default text concurrency is 2 for active Antigravity with unset concurrency, capped to 1 for warmup/suspect", func(t *testing.T) {
		accActiveDefault := makePR5AntigravityAccount(401, 1, "Pro")
		accActiveDefault.Concurrency = 0 // unset -> should default to 2
		accWarmup := makePR5AntigravityAccount(402, 2, "Pro")
		accWarmup.Concurrency = 5
		accWarmup.LifecycleState = AccountLifecycleWarmup
		accSuspect := makePR5AntigravityAccount(403, 3, "Pro")
		accSuspect.Concurrency = 5
		accSuspect.LifecycleState = AccountLifecycleSuspect

		require.Equal(t, 2, effectiveSchedulingConcurrency(&accActiveDefault))
		require.Equal(t, 1, effectiveSchedulingConcurrency(&accWarmup))
		require.Equal(t, 1, effectiveSchedulingConcurrency(&accSuspect))

		concCache := newPR5MockConcurrencyCache()
		svc, groupID := newPR5TestGatewayService([]Account{accActiveDefault}, concCache)
		res, err := svc.SelectAccountWithLoadAwareness(context.Background(), &groupID, "", "claude-sonnet-4-5", nil, "", 0)
		require.NoError(t, err)
		require.True(t, res.Acquired)
		defer res.ReleaseFunc()

		concCache.mu.Lock()
		require.Equal(t, 2, concCache.acquiredMaxConc[401], "active Antigravity default text concurrency must be 2")
		concCache.mu.Unlock()
	})

	t.Run("image model acquires dedicated image slot (limit 1), falls back when image slot busy, and releases both slots", func(t *testing.T) {
		acc1 := makePR5AntigravityAccount(501, 1, "Ultra")
		acc2 := makePR5AntigravityAccount(502, 1, "Pro")

		concCache := newPR5MockConcurrencyCache()
		concCache.loads[501] = &AccountLoadInfo{AccountID: 501, LoadRate: 0}
		concCache.loads[502] = &AccountLoadInfo{AccountID: 502, LoadRate: 10}

		imgCache := newPR5MockImageConcurrencyCache()
		// Pre-occupy acc1's image slot (limit 1) so acc1 is busy for image requests even though text slots are free.
		ok, err := imgCache.AcquireAccountImageSlot(context.Background(), 501, 1, "existing-img-req")
		require.NoError(t, err)
		require.True(t, ok)

		svc, groupID := newPR5TestGatewayService([]Account{acc1, acc2}, concCache)
		svc.SetAntigravityImageConcurrencyCache(imgCache)

		res, err := svc.SelectAccountWithLoadAwareness(context.Background(), &groupID, "", "gemini-3.1-flash-image", nil, "", 0)
		require.NoError(t, err)
		require.True(t, res.Acquired)
		require.Equal(t, int64(502), res.Account.ID, "must skip account 501 whose image slot is busy and pick 502")

		// Account 501's primary slot must have been released when its image slot acquisition failed.
		concCache.mu.Lock()
		require.Equal(t, 0, concCache.activeSlots[501], "primary slot of 501 must be released when image slot fails")
		require.Equal(t, 1, concCache.activeSlots[502])
		concCache.mu.Unlock()

		// Image slot for 502 is currently held with limit 1.
		imgCount, err := imgCache.GetAccountImageConcurrency(context.Background(), 502)
		require.NoError(t, err)
		require.Equal(t, 1, imgCount)

		// Calling ReleaseFunc must release BOTH image slot AND primary slot!
		res.ReleaseFunc()

		imgCountAfter, err := imgCache.GetAccountImageConcurrency(context.Background(), 502)
		require.NoError(t, err)
		require.Equal(t, 0, imgCountAfter)

		concCache.mu.Lock()
		require.Equal(t, 0, concCache.activeSlots[502])
		concCache.mu.Unlock()
	})
}

// ---------------------------------------------------------------------------
// 5. HTTP 401 In-Place ForceRefreshOn401 Replay + HTTP 429 ScheduleAfterReset
// ---------------------------------------------------------------------------

func TestAntigravityPR5_401ForceRefreshInPlaceAnd429ScheduleAfterReset(t *testing.T) {
	gin.SetMode(gin.TestMode)

	newTestGinCtx := func() *gin.Context {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
		return c
	}

	t.Run("401 triggers ForceRefreshOn401 and replays ONCE in-place on same account with refreshed token", func(t *testing.T) {
		acc := makePR5AntigravityAccount(601, 1, "Ultra")
		acc.Credentials = map[string]any{
			"access_token":  "stale-token",
			"refresh_token": "refresh-tok",
			"expires_at":    float64(time.Now().Add(time.Hour).Unix()),
			"plan_type":     "Ultra",
		}
		repo := newPR5MockAccountRepo([]Account{acc})
		exec := &pr5MockRefreshExecutor{newToken: "fresh-token-v2"}
		refreshAPI := NewOAuthRefreshAPI(repo, nil)
		tokenProvider := NewAntigravityTokenProvider(repo, nil, nil)
		tokenProvider.SetRefreshAPI(refreshAPI, exec)
		tokenProvider.SetForceRefreshCooldownStore(NewInMemoryForceRefreshCooldownStore())

		upstream := &pr5MockHTTPUpstream{
			handler: func(req *http.Request, attempt int) (*http.Response, error) {
				if attempt == 1 {
					return &http.Response{
						StatusCode: http.StatusUnauthorized,
						Header:     make(http.Header),
						Body:       io.NopCloser(bytes.NewBufferString(`{"error":{"code":401,"message":"invalid token"}}`)),
					}, nil
				}
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     make(http.Header),
					Body:       io.NopCloser(bytes.NewBufferString(`{"ok":true}`)),
				}, nil
			},
		}

		svc := NewAntigravityGatewayService(repo, nil, nil, tokenProvider, nil, upstream, nil, nil)
		res, err := svc.antigravityRetryLoop(antigravityRetryLoopParams{
			ctx:            context.Background(),
			prefix:         "[test-401-ok]",
			account:        &acc,
			accessToken:    "stale-token",
			action:         "streamGenerateContent",
			body:           []byte(`{}`),
			c:              newTestGinCtx(),
			httpUpstream:   upstream,
			accountRepo:    repo,
			handleError:    svc.handleUpstreamError,
			requestedModel: "claude-sonnet-4-5",
		})
		require.NoError(t, err)
		require.NotNil(t, res)
		require.Equal(t, http.StatusOK, res.resp.StatusCode)
		_ = res.resp.Body.Close()

		require.Equal(t, int32(2), upstream.callCount.Load())
		upstream.mu.Lock()
		require.Equal(t, []string{"Bearer stale-token", "Bearer fresh-token-v2"}, upstream.authSeen)
		upstream.mu.Unlock()
		exec.mu.Lock()
		require.Equal(t, 1, exec.calls)
		exec.mu.Unlock()
	})

	t.Run("401 replay only happens ONCE even if refreshed token also returns 401", func(t *testing.T) {
		acc := makePR5AntigravityAccount(602, 1, "Pro")
		acc.Credentials = map[string]any{
			"access_token":  "stale-token",
			"refresh_token": "refresh-tok",
			"expires_at":    float64(time.Now().Add(time.Hour).Unix()),
		}
		repo := newPR5MockAccountRepo([]Account{acc})
		exec := &pr5MockRefreshExecutor{newToken: "fresh-but-still-401"}
		tokenProvider := NewAntigravityTokenProvider(repo, nil, nil)
		tokenProvider.SetRefreshAPI(NewOAuthRefreshAPI(repo, nil), exec)
		tokenProvider.SetForceRefreshCooldownStore(NewInMemoryForceRefreshCooldownStore())

		upstream := &pr5MockHTTPUpstream{
			handler: func(_ *http.Request, _ int) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusUnauthorized,
					Header:     make(http.Header),
					Body:       io.NopCloser(bytes.NewBufferString(`{"error":{"code":401,"message":"revoked"}}`)),
				}, nil
			},
		}

		svc := NewAntigravityGatewayService(repo, nil, nil, tokenProvider, nil, upstream, nil, nil)
		res, err := svc.antigravityRetryLoop(antigravityRetryLoopParams{
			ctx:            context.Background(),
			prefix:         "[test-401-once]",
			account:        &acc,
			accessToken:    "stale-token",
			action:         "streamGenerateContent",
			body:           []byte(`{}`),
			c:              newTestGinCtx(),
			httpUpstream:   upstream,
			accountRepo:    repo,
			handleError:    svc.handleUpstreamError,
			requestedModel: "claude-sonnet-4-5",
		})
		require.NoError(t, err)
		require.NotNil(t, res)
		require.Equal(t, http.StatusUnauthorized, res.resp.StatusCode)
		_ = res.resp.Body.Close()

		require.Equal(t, int32(2), upstream.callCount.Load(), "must replay at most ONCE")
		exec.mu.Lock()
		require.Equal(t, 1, exec.calls)
		exec.mu.Unlock()
	})

	t.Run("401 when ForceRefreshOn401 fails or hits cooldown proceeds immediately to normal 401 response/failover", func(t *testing.T) {
		acc := makePR5AntigravityAccount(603, 1, "Pro")
		acc.Credentials = map[string]any{
			"access_token":  "stale-token",
			"refresh_token": "refresh-tok",
			"expires_at":    float64(time.Now().Add(time.Hour).Unix()),
		}
		repo := newPR5MockAccountRepo([]Account{acc})
		exec := &pr5MockRefreshExecutor{err: errors.New("oauth refresh failed")}
		tokenProvider := NewAntigravityTokenProvider(repo, nil, nil)
		tokenProvider.SetRefreshAPI(NewOAuthRefreshAPI(repo, nil), exec)
		tokenProvider.SetForceRefreshCooldownStore(NewInMemoryForceRefreshCooldownStore())

		upstream := &pr5MockHTTPUpstream{
			handler: func(_ *http.Request, _ int) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusUnauthorized,
					Header:     make(http.Header),
					Body:       io.NopCloser(bytes.NewBufferString(`{"error":{"code":401,"message":"unauthorized"}}`)),
				}, nil
			},
		}

		svc := NewAntigravityGatewayService(repo, nil, nil, tokenProvider, nil, upstream, nil, nil)
		res, err := svc.antigravityRetryLoop(antigravityRetryLoopParams{
			ctx:            context.Background(),
			prefix:         "[test-401-fail]",
			account:        &acc,
			accessToken:    "stale-token",
			action:         "streamGenerateContent",
			body:           []byte(`{}`),
			c:              newTestGinCtx(),
			httpUpstream:   upstream,
			accountRepo:    repo,
			handleError:    svc.handleUpstreamError,
			requestedModel: "claude-sonnet-4-5",
		})
		require.NoError(t, err)
		require.NotNil(t, res)
		require.Equal(t, http.StatusUnauthorized, res.resp.StatusCode)
		_ = res.resp.Body.Close()
		require.Equal(t, int32(1), upstream.callCount.Load(), "must not replay when ForceRefreshOn401 fails")
	})

	t.Run("429 with parsed resetAt triggers non-blocking QuotaSyncService.ScheduleAfterReset", func(t *testing.T) {
		acc := makePR5AntigravityAccount(604, 1, "Pro")
		repo := newPR5MockAccountRepo([]Account{acc})
		qStore := newPR5MockQuotaWindowStore()
		syncSvc := NewAntigravityQuotaSyncService(repo, nil, qStore)

		svc := NewAntigravityGatewayService(repo, nil, nil, nil, nil, nil, nil, nil)
		svc.SetQuotaSyncService(syncSvc)

		before := time.Now()
		headers := make(http.Header)
		headers.Set("Retry-After", "120") // 120s parsed resetAt
		svc.handleUpstreamError(
			context.Background(),
			"[test-429-sync]",
			&acc,
			http.StatusTooManyRequests,
			headers,
			[]byte(`{"error":{"code":429,"message":"rate limit exceeded"}}`),
			"claude-sonnet-4-5",
			0,
			"",
			false,
		)

		select {
		case scheduledID := <-qStore.scheduleCh:
			require.Equal(t, int64(604), scheduledID)
		case <-time.After(2 * time.Second):
			t.Fatal("expected ScheduleAfterReset to schedule quota sync for account 604")
		}

		qStore.mu.Lock()
		nextSync := qStore.scheduledSync[604]
		qStore.mu.Unlock()
		// resetAt ~= before + 120s; ScheduleAfterReset adds 5..30s jitter -> [before+124s, before+155s]
		require.True(t, nextSync.After(before.Add(124*time.Second)), "nextSync=%v should be >= resetAt+5s", nextSync)
		require.True(t, nextSync.Before(before.Add(155*time.Second)), "nextSync=%v should be <= resetAt+30s", nextSync)
	})
}
