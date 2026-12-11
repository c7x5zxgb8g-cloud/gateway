//go:build unit

package service

import (
	"context"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/antigravity"
	"github.com/Wei-Shaw/sub2api/internal/pkg/tlsfingerprint"
	"github.com/stretchr/testify/require"
)

type memoryQuotaWindowStore struct {
	mu       sync.Mutex
	windows  map[int64][]AccountQuotaWindow
	schedule map[int64]time.Time
	saveCnt  int
}

func newMemoryQuotaWindowStore() *memoryQuotaWindowStore {
	return &memoryQuotaWindowStore{
		windows:  make(map[int64][]AccountQuotaWindow),
		schedule: make(map[int64]time.Time),
	}
}

func (m *memoryQuotaWindowStore) SaveQuotaWindows(_ context.Context, accountID int64, windows []AccountQuotaWindow) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	copied := make([]AccountQuotaWindow, len(windows))
	for i, w := range windows {
		copied[i] = cloneAccountQuotaWindow(w)
	}
	m.windows[accountID] = copied
	m.saveCnt++
	return nil
}

func (m *memoryQuotaWindowStore) GetQuotaWindowsBatch(_ context.Context, accountIDs []int64) (map[int64][]AccountQuotaWindow, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[int64][]AccountQuotaWindow, len(accountIDs))
	for _, id := range accountIDs {
		if ws, ok := m.windows[id]; ok {
			copied := make([]AccountQuotaWindow, len(ws))
			for i, w := range ws {
				copied[i] = cloneAccountQuotaWindow(w)
			}
			out[id] = copied
		}
	}
	return out, nil
}

func (m *memoryQuotaWindowStore) ScheduleSync(_ context.Context, accountID int64, nextSyncAt time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.schedule[accountID] = nextSyncAt
	return nil
}

func (m *memoryQuotaWindowStore) PopDueSyncAccounts(_ context.Context, now time.Time, limit int) ([]int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	type item struct {
		id  int64
		due time.Time
	}
	var due []item
	for id, t := range m.schedule {
		if !t.After(now) {
			due = append(due, item{id: id, due: t})
		}
	}
	sort.Slice(due, func(i, j int) bool {
		if !due[i].due.Equal(due[j].due) {
			return due[i].due.Before(due[j].due)
		}
		return due[i].id < due[j].id
	})
	if limit > 0 && len(due) > limit {
		due = due[:limit]
	}
	out := make([]int64, 0, len(due))
	for _, d := range due {
		delete(m.schedule, d.id)
		out = append(out, d.id)
	}
	return out, nil
}

func (m *memoryQuotaWindowStore) scheduledAt(accountID int64) (time.Time, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	t, ok := m.schedule[accountID]
	return t, ok
}

type quotaSyncAccountRepoStub struct {
	AccountRepository
	mu       sync.RWMutex
	accounts map[int64]*Account
}

func newQuotaSyncAccountRepoStub(accs ...*Account) *quotaSyncAccountRepoStub {
	m := make(map[int64]*Account, len(accs))
	for _, a := range accs {
		m[a.ID] = a
	}
	return &quotaSyncAccountRepoStub{accounts: m}
}

func (r *quotaSyncAccountRepoStub) GetByID(_ context.Context, id int64) (*Account, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.accounts[id], nil
}

func (r *quotaSyncAccountRepoStub) ListByPlatform(_ context.Context, platform string) ([]Account, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	var out []Account
	for _, a := range r.accounts {
		if a.Platform == platform {
			out = append(out, *a)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

type quotaSyncMockHTTPUpstream struct {
	mu        sync.Mutex
	tlsCalls  int
	doCalls   int
	responder func(req *http.Request) (*http.Response, error)
}

func (u *quotaSyncMockHTTPUpstream) Do(req *http.Request, _ string, _ int64, _ int) (*http.Response, error) {
	u.mu.Lock()
	u.doCalls++
	fn := u.responder
	u.mu.Unlock()
	return fn(req)
}

func (u *quotaSyncMockHTTPUpstream) DoWithTLS(req *http.Request, _ string, _ int64, _ int, _ *tlsfingerprint.Profile) (*http.Response, error) {
	u.mu.Lock()
	u.tlsCalls++
	fn := u.responder
	u.mu.Unlock()
	return fn(req)
}

func TestExtractAntigravityQuotaWindows_Proto3AndBuckets(t *testing.T) {
	now := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)
	modelsResp := &antigravity.FetchAvailableModelsResponse{
		Models: map[string]antigravity.ModelInfo{
			"gemini-3-pro": {
				QuotaInfo: &antigravity.ModelQuotaInfo{
					RemainingFraction: aqfFloat64Ptr(0.60),
					ResetTime:         "2026-12-12T15:00:00Z",
				},
			},
			"gemini-4-neon": {
				// Tighter Pro model -> wins ag:gemini-pro 5h
				QuotaInfo: &antigravity.ModelQuotaInfo{
					RemainingFraction: aqfFloat64Ptr(0.35),
					ResetTime:         "2026-12-12T14:00:00Z",
				},
			},
			"gemini-3-flash": {
				// Proto3 omitted zero WITH resetTime -> Known=true, 0.0
				QuotaInfo: &antigravity.ModelQuotaInfo{
					RemainingFraction: nil,
					ResetTime:         "2026-12-12T13:00:00Z",
				},
			},
			"gemini-3.1-flash-image": {
				// Proto3 omitted WITHOUT resetTime -> Known=false, nil
				QuotaInfo: &antigravity.ModelQuotaInfo{
					RemainingFraction: nil,
					ResetTime:         "",
				},
			},
			"claude-sonnet-4-6": {
				QuotaInfo: &antigravity.ModelQuotaInfo{
					RemainingFraction: aqfFloat64Ptr(0.20),
					ResetTime:         "2026-12-12T14:30:00Z",
				},
			},
		},
	}
	summary := &antigravity.QuotaSummaryResponse{
		Groups: []antigravity.QuotaSummaryGroup{
			{
				DisplayName: "Gemini Models",
				Buckets: []antigravity.QuotaSummaryBucket{
					{BucketID: "gemini-5h", Window: "5h", RemainingFraction: aqfFloat64Ptr(0.40), ResetTime: "2026-12-12T14:00:00Z"},
					{BucketID: "gemini-weekly", Window: "weekly", RemainingFraction: aqfFloat64Ptr(0.80), ResetTime: "2026-12-18T10:00:00Z"},
				},
			},
			{
				DisplayName: "Claude",
				Buckets: []antigravity.QuotaSummaryBucket{
					// Authoritative 5h vs weekly split overrides per-model tighter value for ag:claude
					{BucketID: "3p-5h", Window: "5h", RemainingFraction: aqfFloat64Ptr(0.50), ResetTime: "2026-12-12T14:30:00Z"},
					{BucketID: "3p-weekly", Window: "weekly", RemainingFraction: aqfFloat64Ptr(0.20), ResetTime: "2026-12-19T10:00:00Z"},
				},
			},
		},
	}

	windows := ExtractAntigravityQuotaWindows(42, modelsResp, summary, now)
	byKey := make(map[string]AccountQuotaWindow, len(windows))
	for _, w := range windows {
		require.Equal(t, int64(42), w.AccountID)
		byKey[w.BucketKey+":"+w.WindowType] = w
	}

	// ag:claude gets authoritative 5h=0.50 and weekly=0.20 from summary
	require.True(t, byKey["ag:claude:5h"].Known)
	require.InDelta(t, 0.50, *byKey["ag:claude:5h"].RemainingFraction, 1e-9)
	require.True(t, byKey["ag:claude:weekly"].Known)
	require.InDelta(t, 0.20, *byKey["ag:claude:weekly"].RemainingFraction, 1e-9)

	// ag:gemini-pro gets tighter 5h=0.35 from modelsResp and propagated weekly=0.80 from coarse gemini
	require.True(t, byKey["ag:gemini-pro:5h"].Known)
	require.InDelta(t, 0.35, *byKey["ag:gemini-pro:5h"].RemainingFraction, 1e-9)
	require.True(t, byKey["ag:gemini-pro:weekly"].Known)
	require.InDelta(t, 0.80, *byKey["ag:gemini-pro:weekly"].RemainingFraction, 1e-9)

	// ag:gemini-flash Proto3 omitted + resetTime -> Known=true, 0.0
	require.True(t, byKey["ag:gemini-flash:5h"].Known)
	require.NotNil(t, byKey["ag:gemini-flash:5h"].RemainingFraction)
	require.Equal(t, 0.0, *byKey["ag:gemini-flash:5h"].RemainingFraction)

	// ag:gemini-image Proto3 omitted without resetTime -> Known=false, nil
	require.False(t, byKey["ag:gemini-image:5h"].Known)
	require.Nil(t, byKey["ag:gemini-image:5h"].RemainingFraction)
}

func TestAntigravityQuotaSyncService_EnrollAndScheduleAfterReset(t *testing.T) {
	store := newMemoryQuotaWindowStore()
	now := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)

	activeAcc := &Account{
		ID:          1,
		Platform:    PlatformAntigravity,
		Status:      StatusActive,
		Schedulable: true,
		Credentials: map[string]any{"access_token": "tok-1"},
	}
	quarantinedAcc := &Account{
		ID:             2,
		Platform:       PlatformAntigravity,
		Status:         StatusActive,
		LifecycleState: AccountLifecycleQuarantined,
		Credentials:    map[string]any{"access_token": "tok-2"},
	}
	deadAcc := &Account{
		ID:             3,
		Platform:       PlatformAntigravity,
		Status:         StatusActive,
		LifecycleState: AccountLifecycleDead,
		Credentials:    map[string]any{"access_token": "tok-3"},
	}

	repo := newQuotaSyncAccountRepoStub(activeAcc, quarantinedAcc, deadAcc)
	svc := NewAntigravityQuotaSyncService(repo, nil, store)
	svc.nowFunc = func() time.Time { return now }
	svc.randFloat64 = func() float64 { return 0.5 } // midpoint of jitter range

	// EnrollAllAccounts enrolls only active non-quarantined/non-dead account with 0..30m jitter.
	count, err := svc.EnrollAllAccounts(context.Background())
	require.NoError(t, err)
	require.Equal(t, 1, count)

	due, ok := store.scheduledAt(1)
	require.True(t, ok)
	require.Equal(t, now.Add(15*time.Minute), due, "0.5 of 0..30m jitter = 15m")

	_, hasQuarantined := store.scheduledAt(2)
	require.False(t, hasQuarantined)
	_, hasDead := store.scheduledAt(3)
	require.False(t, hasDead)

	// ScheduleAfterReset schedules resetAt + rand(5..30s) -> 0.5 => 17.5s.
	resetAt := now.Add(4 * time.Minute)
	require.NoError(t, svc.ScheduleAfterReset(context.Background(), 1, resetAt))
	dueAfterReset, ok := store.scheduledAt(1)
	require.True(t, ok)
	expectedResetDue := resetAt.Add(5*time.Second + time.Duration(0.5*float64(25*time.Second)))
	require.Equal(t, expectedResetDue, dueAfterReset)
	require.True(t, dueAfterReset.Sub(resetAt) >= 5*time.Second && dueAfterReset.Sub(resetAt) <= 30*time.Second)
}

func TestAntigravityQuotaSyncService_SyncAccountActiveIdleAndQuarantined(t *testing.T) {
	now := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)
	recent := now.Add(-10 * time.Minute)
	old := now.Add(-5 * time.Hour)

	activeAcc := &Account{
		ID:          11,
		Platform:    PlatformAntigravity,
		Type:        AccountTypeOAuth,
		Status:      StatusActive,
		Schedulable: true,
		LastUsedAt:  &recent,
		Credentials: map[string]any{"access_token": "tok-11", "project_id": "proj-11"},
	}
	idleAcc := &Account{
		ID:          12,
		Platform:    PlatformAntigravity,
		Type:        AccountTypeOAuth,
		Status:      StatusActive,
		Schedulable: true,
		LastUsedAt:  &old,
		Credentials: map[string]any{"access_token": "tok-12", "project_id": "proj-12"},
	}
	quarantinedAcc := &Account{
		ID:             13,
		Platform:       PlatformAntigravity,
		Type:           AccountTypeOAuth,
		Status:         StatusActive,
		LifecycleState: AccountLifecycleQuarantined,
		Credentials:    map[string]any{"access_token": "tok-13", "project_id": "proj-13"},
	}

	upstream := &quotaSyncMockHTTPUpstream{
		responder: func(req *http.Request) (*http.Response, error) {
			var body string
			switch {
			case strings.HasSuffix(req.URL.Path, "/v1internal:fetchAvailableModels"):
				body = `{"models":{"gemini-3-pro":{"quotaInfo":{"remainingFraction":0.7,"resetTime":"2026-12-12T15:00:00Z"}}}}`
			case strings.HasSuffix(req.URL.Path, "/v1internal:retrieveUserQuotaSummary"):
				body = `{"groups":[{"displayName":"Gemini","buckets":[{"bucketId":"gemini-5h","window":"5h","remainingFraction":0.7,"resetTime":"2026-12-12T15:00:00Z"},{"bucketId":"gemini-weekly","window":"weekly","remainingFraction":0.9,"resetTime":"2026-12-18T10:00:00Z"}]}]}`
			default:
				return &http.Response{StatusCode: http.StatusNotFound, Body: io.NopCloser(strings.NewReader(`{}`)), Header: make(http.Header)}, nil
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(body)),
				Header:     http.Header{"Content-Type": []string{"application/json"}},
			}, nil
		},
	}

	fetcher := NewAntigravityQuotaFetcher(nil, &config.Config{}, upstream, nil)
	store := newMemoryQuotaWindowStore()
	repo := newQuotaSyncAccountRepoStub(activeAcc, idleAcc, quarantinedAcc)

	svc := NewAntigravityQuotaSyncServiceWithConfig(repo, fetcher, store, AntigravityQuotaSyncConfig{
		ProxyQPS:   100,
		ProxyBurst: 10,
	})
	svc.nowFunc = func() time.Time { return now }
	svc.randFloat64 = func() float64 { return 0.5 } // 15m..20m -> 17m30s

	// 1. Active account syncs via DoWithTLS, saves windows, and reschedules at 17m30s (within 15m..20m).
	require.NoError(t, svc.SyncAccount(context.Background(), 11))
	require.GreaterOrEqual(t, upstream.tlsCalls, 2, "must route through DoWithTLS (models + summary)")
	require.Equal(t, 0, upstream.doCalls, "must not bypass DoWithTLS")

	saved, err := store.GetQuotaWindowsBatch(context.Background(), []int64{11})
	require.NoError(t, err)
	require.NotEmpty(t, saved[11])
	nextActive, ok := store.scheduledAt(11)
	require.True(t, ok)
	require.Equal(t, now.Add(17*time.Minute+30*time.Second), nextActive)

	// 2. Idle account reschedules at 60m.
	require.NoError(t, svc.SyncAccount(context.Background(), 12))
	nextIdle, ok := store.scheduledAt(12)
	require.True(t, ok)
	require.Equal(t, now.Add(60*time.Minute), nextIdle)

	// 3. Quarantined account makes ZERO HTTP calls and is not rescheduled.
	callsBefore := upstream.tlsCalls
	require.NoError(t, svc.SyncAccount(context.Background(), 13))
	require.Equal(t, callsBefore, upstream.tlsCalls, "quarantined account must never hit upstream HTTP")
	_, hasQuarantinedSched := store.scheduledAt(13)
	require.False(t, hasQuarantinedSched)
}

func TestAntigravityQuotaSyncService_PerProxyRateLimiting(t *testing.T) {
	// 10 QPS (100ms spacing), burst=1:
	// - Two calls on same proxyID=100 must be spaced by >= ~90ms.
	// - Calls on distinct proxyIDs (100 vs 200) must not block each other.
	limiter := newProxyTokenBucket(10.0, 1, time.Now)

	start := time.Now()
	require.NoError(t, limiter.Wait(context.Background(), 100))
	require.NoError(t, limiter.Wait(context.Background(), 200))
	require.Less(t, time.Since(start), 50*time.Millisecond, "distinct proxy IDs must not share bucket")

	secondStart := time.Now()
	require.NoError(t, limiter.Wait(context.Background(), 100))
	require.GreaterOrEqual(t, time.Since(secondStart), 80*time.Millisecond, "same proxy ID must enforce QPS spacing")

	// Context cancellation returns immediately even when bucket is depleted.
	cancelCtx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, limiter.Wait(cancelCtx, 100), context.Canceled)
}

func TestAntigravityQuotaSyncService_StartStopAndPondDrain(t *testing.T) {
	now := time.Now().UTC()
	recent := now.Add(-5 * time.Minute)
	proxy1 := int64(1)
	proxy2 := int64(2)

	accs := []*Account{
		{ID: 101, Platform: PlatformAntigravity, Status: StatusActive, Schedulable: true, ProxyID: &proxy1, LastUsedAt: &recent, Credentials: map[string]any{"access_token": "t1"}},
		{ID: 102, Platform: PlatformAntigravity, Status: StatusActive, Schedulable: true, ProxyID: &proxy2, LastUsedAt: &recent, Credentials: map[string]any{"access_token": "t2"}},
		{ID: 103, Platform: PlatformAntigravity, Status: StatusActive, Schedulable: true, ProxyID: &proxy1, LastUsedAt: &recent, Credentials: map[string]any{"access_token": "t3"}},
	}

	repo := newQuotaSyncAccountRepoStub(accs...)
	store := newMemoryQuotaWindowStore()
	for _, a := range accs {
		require.NoError(t, store.ScheduleSync(context.Background(), a.ID, now.Add(-time.Second)))
	}

	var syncedCount atomic.Int32
	svc := NewAntigravityQuotaSyncServiceWithConfig(repo, nil, store, AntigravityQuotaSyncConfig{
		Workers:      4,
		PollInterval: 15 * time.Millisecond,
		BatchLimit:   16,
		ProxyQPS:     100,
		ProxyBurst:   10,
	})
	svc.fetchWindowsHook = func(_ context.Context, account *Account, _ string) ([]AccountQuotaWindow, *QuotaResult, error) {
		syncedCount.Add(1)
		f := 0.85
		return []AccountQuotaWindow{
			{
				AccountID:         account.ID,
				BucketKey:         AntigravityBucketGeminiPro,
				WindowType:        QuotaWindowType5h,
				RemainingFraction: &f,
				Known:             true,
				UpdatedAt:         time.Now().UTC(),
			},
		}, &QuotaResult{}, nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	svc.Start(ctx)

	require.Eventually(t, func() bool {
		return syncedCount.Load() == 3
	}, 2*time.Second, 10*time.Millisecond, "background pond/v2 loop must drain all 3 due accounts")

	// Clean Stop must be idempotent and leak-free.
	svc.Stop()
	svc.Stop()

	got, err := store.GetQuotaWindowsBatch(context.Background(), []int64{101, 102, 103})
	require.NoError(t, err)
	require.Len(t, got, 3)
	for _, id := range []int64{101, 102, 103} {
		nextDue, ok := store.scheduledAt(id)
		require.True(t, ok, "synced account %d must be rescheduled", id)
		require.True(t, nextDue.After(now.Add(14*time.Minute)))
	}
}
