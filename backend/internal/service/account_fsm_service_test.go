//go:build unit

package service

import (
	"context"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/tlsfingerprint"
	"github.com/stretchr/testify/require"
)

type fsmFakeAccountRepo struct {
	AccountRepository
	mu          sync.Mutex
	accounts    map[int64]*Account
	setErrCalls []struct {
		id  int64
		msg string
	}
	updateCalls []AccountLifecycleUpdate
}

func newFSMFakeAccountRepo(accounts ...*Account) *fsmFakeAccountRepo {
	r := &fsmFakeAccountRepo{
		accounts: make(map[int64]*Account, len(accounts)),
	}
	for _, a := range accounts {
		cp := *a
		if a.Extra != nil {
			cp.Extra = make(map[string]any, len(a.Extra))
			for k, v := range a.Extra {
				cp.Extra[k] = v
			}
		}
		r.accounts[a.ID] = &cp
	}
	return r
}

func (r *fsmFakeAccountRepo) GetByID(_ context.Context, id int64) (*Account, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	a, ok := r.accounts[id]
	if !ok {
		return nil, ErrAccountNotFound
	}
	cp := *a
	if a.Extra != nil {
		cp.Extra = make(map[string]any, len(a.Extra))
		for k, v := range a.Extra {
			cp.Extra[k] = v
		}
	}
	if a.WarmupUntil != nil {
		wu := *a.WarmupUntil
		cp.WarmupUntil = &wu
	}
	return &cp, nil
}

func (r *fsmFakeAccountRepo) UpdateLifecycleState(_ context.Context, accountID int64, update AccountLifecycleUpdate) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	a, ok := r.accounts[accountID]
	if !ok {
		return ErrAccountNotFound
	}
	r.updateCalls = append(r.updateCalls, update)
	if update.LifecycleState != "" {
		a.LifecycleState = update.LifecycleState
		if update.StateChangedAt != nil {
			a.StateChangedAt = *update.StateChangedAt
		}
	}
	if update.HealthScore != nil {
		a.HealthScore = *update.HealthScore
	}
	if update.ConsecutiveFailures != nil {
		a.ConsecutiveFailures = *update.ConsecutiveFailures
	}
	if update.ClearWarmupUntil {
		a.WarmupUntil = nil
	} else if update.WarmupUntil != nil {
		wu := *update.WarmupUntil
		a.WarmupUntil = &wu
	}
	if update.ClearQuarantineReason {
		a.QuarantineReason = ""
	} else if update.QuarantineReason != nil {
		a.QuarantineReason = *update.QuarantineReason
	}
	if update.Schedulable != nil {
		a.Schedulable = *update.Schedulable
	}
	return nil
}

func (r *fsmFakeAccountRepo) BulkQuarantineByProxyIDs(_ context.Context, _ []int64, _ string) ([]int64, error) {
	return nil, nil
}

func (r *fsmFakeAccountRepo) SetError(_ context.Context, id int64, errorMsg string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	a, ok := r.accounts[id]
	if !ok {
		return ErrAccountNotFound
	}
	a.Status = StatusError
	a.ErrorMessage = errorMsg
	a.Schedulable = false
	r.setErrCalls = append(r.setErrCalls, struct {
		id  int64
		msg string
	}{id: id, msg: errorMsg})
	return nil
}

func (r *fsmFakeAccountRepo) UpdateExtra(_ context.Context, id int64, updates map[string]any) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	a, ok := r.accounts[id]
	if !ok {
		return ErrAccountNotFound
	}
	if a.Extra == nil {
		a.Extra = make(map[string]any, len(updates))
	}
	for k, v := range updates {
		a.Extra[k] = v
	}
	return nil
}

func (r *fsmFakeAccountRepo) get(id int64) *Account {
	r.mu.Lock()
	defer r.mu.Unlock()
	cp := *r.accounts[id]
	return &cp
}

type fsmFakeProxyRepo struct {
	ProxyRepository
	proxies map[int64]*Proxy
}

func (r *fsmFakeProxyRepo) GetByID(_ context.Context, id int64) (*Proxy, error) {
	p, ok := r.proxies[id]
	if !ok {
		return nil, ErrProxyNotFound
	}
	cp := *p
	return &cp, nil
}

type fsmFakeEvictor struct {
	mu      sync.Mutex
	evicted []int64
}

func (e *fsmFakeEvictor) EvictAccountClient(accountID int64) {
	e.mu.Lock()
	e.evicted = append(e.evicted, accountID)
	e.mu.Unlock()
}

func (e *fsmFakeEvictor) ids() []int64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]int64, len(e.evicted))
	copy(out, e.evicted)
	return out
}

type fsmFakeBanStore struct {
	mu     sync.Mutex
	events map[string]map[int64]int64
	calls  []string
}

func newFSMFakeBanStore() *fsmFakeBanStore {
	return &fsmFakeBanStore{
		events: make(map[string]map[int64]int64),
	}
}

func (s *fsmFakeBanStore) RecordBanEvent(_ context.Context, key string, accountID int64, now time.Time, _ time.Duration) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, key)
	if s.events[key] == nil {
		s.events[key] = make(map[int64]int64)
	}
	s.events[key][accountID] = now.Unix()
	return int64(len(s.events[key])), nil
}

func (s *fsmFakeBanStore) CountBanEvents(_ context.Context, key string, _ time.Time, _ time.Duration) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return int64(len(s.events[key])), nil
}

func TestAccountFSMService_HealthScoreDeltasAndClamping(t *testing.T) {
	repo := newFSMFakeAccountRepo(&Account{
		ID:                  1,
		Platform:            PlatformAntigravity,
		Status:              StatusActive,
		Schedulable:         true,
		LifecycleState:      AccountLifecycleActive,
		HealthScore:         99,
		ConsecutiveFailures: 3,
	})
	svc := NewAccountFSMService(repo, repo, nil, nil, nil)

	// 2xx: +2 capped at 100 and resets consecutive failures to 0.
	res, err := svc.OnUpstreamOutcome(context.Background(), 1, UpstreamOutcome{Kind: OutcomeSuccess2xx})
	require.NoError(t, err)
	require.Equal(t, 100, res.HealthScore)
	require.Equal(t, 0, res.ConsecutiveFailures)
	require.Equal(t, AccountLifecycleActive, res.ToState)
	require.False(t, res.Transitioned)

	// 429: -3, consecutive failures++
	res, err = svc.OnUpstreamOutcome(context.Background(), 1, UpstreamOutcome{Kind: OutcomeRateLimit429})
	require.NoError(t, err)
	require.Equal(t, 97, res.HealthScore)
	require.Equal(t, 1, res.ConsecutiveFailures)

	// 5xx: -8, consecutive failures++
	res, err = svc.OnUpstreamOutcome(context.Background(), 1, UpstreamOutcome{Kind: OutcomeServerError5xx})
	require.NoError(t, err)
	require.Equal(t, 89, res.HealthScore)
	require.Equal(t, 2, res.ConsecutiveFailures)

	// High TTFT via flag: -5, consecutive failures reset to 0 on 2xx.
	res, err = svc.OnUpstreamOutcome(context.Background(), 1, UpstreamOutcome{Kind: OutcomeSuccess2xx, HighTTFT: true})
	require.NoError(t, err)
	require.Equal(t, 84, res.HealthScore)
	require.Equal(t, 0, res.ConsecutiveFailures)

	// High TTFT via duration (>10s): -5.
	res, err = svc.OnUpstreamOutcome(context.Background(), 1, UpstreamOutcome{Kind: OutcomeSuccess2xx, TTFT: 12 * time.Second})
	require.NoError(t, err)
	require.Equal(t, 79, res.HealthScore)
	require.Equal(t, 0, res.ConsecutiveFailures)

	// Floor at 0 (never negative).
	repoLow := newFSMFakeAccountRepo(&Account{
		ID:             2,
		Platform:       PlatformAntigravity,
		Status:         StatusActive,
		Schedulable:    true,
		LifecycleState: AccountLifecycleActive,
		HealthScore:    3,
	})
	svcLow := NewAccountFSMService(repoLow, repoLow, nil, nil, nil)
	res, err = svcLow.OnUpstreamOutcome(context.Background(), 2, UpstreamOutcome{Kind: OutcomeServerError5xx})
	require.NoError(t, err)
	require.Equal(t, 0, res.HealthScore)
	require.Equal(t, AccountLifecycleSuspect, res.ToState)
}

func TestAccountFSMService_WarmupToActiveTransition(t *testing.T) {
	base := time.Date(2026, 12, 12, 0, 0, 0, 0, time.UTC)
	warmupUntil := base.Add(24 * time.Hour)

	repo := newFSMFakeAccountRepo(&Account{
		ID:             10,
		Platform:       PlatformAntigravity,
		Status:         StatusActive,
		Schedulable:    true,
		LifecycleState: AccountLifecycleWarmup,
		HealthScore:    100,
		WarmupUntil:    &warmupUntil,
	})
	svc := NewAccountFSMService(repo, repo, nil, nil, nil)

	// Before 24h: even 10 consecutive 2xxs stay in Warmup.
	currentNow := base.Add(12 * time.Hour)
	svc.SetClock(func() time.Time { return currentNow })
	for i := 1; i <= 10; i++ {
		res, err := svc.OnUpstreamOutcome(context.Background(), 10, UpstreamOutcome{Kind: OutcomeSuccess2xx})
		require.NoError(t, err)
		require.Equal(t, AccountLifecycleWarmup, res.ToState)
		require.False(t, res.Transitioned)
		require.Equal(t, i, res.WarmupSuccessCount)
	}

	// After 24h: next 2xx promotes Warmup -> Active and clears WarmupUntil.
	currentNow = warmupUntil.Add(time.Second)
	res, err := svc.OnUpstreamOutcome(context.Background(), 10, UpstreamOutcome{Kind: OutcomeSuccess2xx})
	require.NoError(t, err)
	require.Equal(t, AccountLifecycleWarmup, res.FromState)
	require.Equal(t, AccountLifecycleActive, res.ToState)
	require.True(t, res.Transitioned)
	require.Nil(t, repo.get(10).WarmupUntil)

	// Separate account: after 24h, <10 2xxs stay in Warmup until 10th 2xx.
	repo2 := newFSMFakeAccountRepo(&Account{
		ID:             11,
		Platform:       PlatformAntigravity,
		Status:         StatusActive,
		Schedulable:    true,
		LifecycleState: AccountLifecycleWarmup,
		HealthScore:    100,
		WarmupUntil:    &warmupUntil,
	})
	svc2 := NewAccountFSMService(repo2, repo2, nil, nil, nil)
	svc2.SetClock(func() time.Time { return warmupUntil.Add(time.Minute) })

	for i := 1; i <= 9; i++ {
		res, err := svc2.OnUpstreamOutcome(context.Background(), 11, UpstreamOutcome{Kind: OutcomeSuccess2xx})
		require.NoError(t, err)
		require.Equal(t, AccountLifecycleWarmup, res.ToState, "should still be warmup on success %d", i)
	}
	res, err = svc2.OnUpstreamOutcome(context.Background(), 11, UpstreamOutcome{Kind: OutcomeSuccess2xx})
	require.NoError(t, err)
	require.Equal(t, AccountLifecycleActive, res.ToState)
	require.True(t, res.Transitioned)
}

func TestAccountFSMService_ActiveToSuspectTriggers(t *testing.T) {
	t.Run("health score drops below 60", func(t *testing.T) {
		repo := newFSMFakeAccountRepo(&Account{
			ID:             20,
			Platform:       PlatformAntigravity,
			Status:         StatusActive,
			Schedulable:    true,
			LifecycleState: AccountLifecycleActive,
			HealthScore:    65,
		})
		svc := NewAccountFSMService(repo, repo, nil, nil, nil)

		res, err := svc.OnUpstreamOutcome(context.Background(), 20, UpstreamOutcome{Kind: OutcomeServerError5xx})
		require.NoError(t, err)
		require.Equal(t, 57, res.HealthScore)
		require.Equal(t, AccountLifecycleSuspect, res.ToState)
		require.True(t, res.Transitioned)
	})

	t.Run("unclassified 403 enters suspect immediately", func(t *testing.T) {
		repo := newFSMFakeAccountRepo(&Account{
			ID:             21,
			Platform:       PlatformAntigravity,
			Status:         StatusActive,
			Schedulable:    true,
			LifecycleState: AccountLifecycleActive,
			HealthScore:    100,
		})
		svc := NewAccountFSMService(repo, repo, nil, nil, nil)

		res, err := svc.OnUpstreamOutcome(context.Background(), 21, UpstreamOutcome{Kind: OutcomeForbiddenUnclassified})
		require.NoError(t, err)
		require.Equal(t, AccountLifecycleSuspect, res.ToState)
		require.True(t, res.Transitioned)
	})

	t.Run("first invalid_grant enters suspect", func(t *testing.T) {
		repo := newFSMFakeAccountRepo(&Account{
			ID:             22,
			Platform:       PlatformAntigravity,
			Status:         StatusActive,
			Schedulable:    true,
			LifecycleState: AccountLifecycleActive,
			HealthScore:    100,
		})
		svc := NewAccountFSMService(repo, repo, nil, nil, nil)

		res, err := svc.OnUpstreamOutcome(context.Background(), 22, UpstreamOutcome{
			Kind:             OutcomeInvalidGrant,
			ConsecutiveCount: 1,
		})
		require.NoError(t, err)
		require.Equal(t, AccountLifecycleSuspect, res.ToState)
		require.True(t, res.Transitioned)
		require.Equal(t, StatusActive, repo.get(22).Status)
	})
}

func TestAccountFSMService_SuspectRecoveryAndEscalation(t *testing.T) {
	t.Run("3 consecutive 2xxs recover suspect to active with score lifted to 70", func(t *testing.T) {
		repo := newFSMFakeAccountRepo(&Account{
			ID:             30,
			Platform:       PlatformAntigravity,
			Status:         StatusActive,
			Schedulable:    true,
			LifecycleState: AccountLifecycleSuspect,
			HealthScore:    50,
		})
		svc := NewAccountFSMService(repo, repo, nil, nil, nil)

		// 2 clean 2xxs -> still Suspect
		for i := 1; i <= 2; i++ {
			res, err := svc.OnUpstreamOutcome(context.Background(), 30, UpstreamOutcome{Kind: OutcomeSuccess2xx})
			require.NoError(t, err)
			require.Equal(t, AccountLifecycleSuspect, res.ToState)
			require.Equal(t, i, res.SuspectRecoveryCount)
		}

		// 429 breaks consecutive recovery streak without escalating to Quarantined
		res, err := svc.OnUpstreamOutcome(context.Background(), 30, UpstreamOutcome{Kind: OutcomeRateLimit429})
		require.NoError(t, err)
		require.Equal(t, AccountLifecycleSuspect, res.ToState)
		require.Equal(t, 0, res.SuspectRecoveryCount)

		// Now 3 consecutive clean 2xxs recover to Active
		for i := 1; i <= 2; i++ {
			res, err = svc.OnUpstreamOutcome(context.Background(), 30, UpstreamOutcome{Kind: OutcomeSuccess2xx})
			require.NoError(t, err)
			require.Equal(t, AccountLifecycleSuspect, res.ToState)
		}
		res, err = svc.OnUpstreamOutcome(context.Background(), 30, UpstreamOutcome{Kind: OutcomeSuccess2xx})
		require.NoError(t, err)
		require.Equal(t, AccountLifecycleSuspect, res.FromState)
		require.Equal(t, AccountLifecycleActive, res.ToState)
		require.True(t, res.Transitioned)
		require.GreaterOrEqual(t, res.HealthScore, AccountFSMSuspectRecoveryFloorScore)
	})

	t.Run("error while suspect escalates to quarantined and evicts client", func(t *testing.T) {
		repo := newFSMFakeAccountRepo(&Account{
			ID:             31,
			Platform:       PlatformAntigravity,
			Status:         StatusActive,
			Schedulable:    true,
			LifecycleState: AccountLifecycleSuspect,
			HealthScore:    55,
		})
		evictor := &fsmFakeEvictor{}
		svc := NewAccountFSMService(repo, repo, nil, nil, evictor)

		res, err := svc.OnUpstreamOutcome(context.Background(), 31, UpstreamOutcome{
			Kind:   OutcomeServerError5xx,
			Reason: "upstream_502_while_suspect",
		})
		require.NoError(t, err)
		require.Equal(t, AccountLifecycleSuspect, res.FromState)
		require.Equal(t, AccountLifecycleQuarantined, res.ToState)
		require.True(t, res.Transitioned)
		require.True(t, res.ClientEvicted)
		require.Equal(t, []int64{31}, evictor.ids())

		persisted := repo.get(31)
		require.Equal(t, AccountLifecycleQuarantined, persisted.LifecycleState)
		require.False(t, persisted.Schedulable)
		require.Equal(t, "upstream_502_while_suspect", persisted.QuarantineReason)
	})
}

func TestAccountFSMService_QuarantineAndASNBreaker(t *testing.T) {
	proxyID := int64(500)
	repo := newFSMFakeAccountRepo(
		&Account{
			ID:             40,
			Platform:       PlatformAntigravity,
			Status:         StatusActive,
			Schedulable:    true,
			LifecycleState: AccountLifecycleActive,
			HealthScore:    100,
			ProxyID:        &proxyID,
		},
		&Account{
			ID:             41,
			Platform:       PlatformAntigravity,
			Status:         StatusActive,
			Schedulable:    true,
			LifecycleState: AccountLifecycleActive,
			HealthScore:    100,
			ProxyID:        &proxyID,
		},
	)
	proxyRepo := &fsmFakeProxyRepo{
		proxies: map[int64]*Proxy{
			proxyID: {
				ID:         proxyID,
				ASN:        "AS15169",
				SubnetCIDR: "203.0.113.0/24",
				Host:       "203.0.113.10",
			},
		},
	}
	banStore := newFSMFakeBanStore()
	evictor := &fsmFakeEvictor{}
	asnBreaker := NewProxyASNCircuitBreaker(banStore, nil, nil, WithASNBreakerEvictor(evictor))
	svc := NewAccountFSMService(repo, repo, proxyRepo, asnBreaker, evictor)

	// VALIDATION_REQUIRED -> Quarantined + Evict + ASN breaker invoked.
	res, err := svc.OnUpstreamOutcome(context.Background(), 40, UpstreamOutcome{
		Kind:   OutcomeValidationRequired,
		Reason: "google_validation_required",
	})
	require.NoError(t, err)
	require.Equal(t, AccountLifecycleQuarantined, res.ToState)
	require.True(t, res.ClientEvicted)
	require.NotNil(t, res.ASNBreakerResult)
	require.Equal(t, ASNBanTypeValidationRequired, res.ASNBreakerResult.BanType)
	require.Equal(t, int64(1), res.ASNBreakerResult.ASNCount)
	require.Equal(t, int64(1), res.ASNBreakerResult.SubnetCount)
	require.False(t, repo.get(40).Schedulable)
	require.Equal(t, "google_validation_required", repo.get(40).QuarantineReason)
	require.Equal(t, []int64{40}, evictor.ids())

	// ProxyDown -> Quarantined + Evict, WITHOUT invoking ASN breaker.
	res2, err := svc.OnUpstreamOutcome(context.Background(), 41, UpstreamOutcome{
		Kind: OutcomeProxyDown,
	})
	require.NoError(t, err)
	require.Equal(t, AccountLifecycleQuarantined, res2.ToState)
	require.True(t, res2.ClientEvicted)
	require.Nil(t, res2.ASNBreakerResult)
	require.False(t, repo.get(41).Schedulable)
	require.Equal(t, ProxyDownUnschedulableReason, repo.get(41).QuarantineReason)
	require.Equal(t, []int64{40, 41}, evictor.ids())
}

func TestAccountFSMService_DeadTransitionsAndTerminalGuard(t *testing.T) {
	proxyID := int64(600)
	repo := newFSMFakeAccountRepo(
		&Account{
			ID:             50,
			Platform:       PlatformAntigravity,
			Status:         StatusActive,
			Schedulable:    true,
			LifecycleState: AccountLifecycleActive,
			HealthScore:    90,
			ProxyID:        &proxyID,
		},
		&Account{
			ID:             51,
			Platform:       PlatformAntigravity,
			Status:         StatusActive,
			Schedulable:    true,
			LifecycleState: AccountLifecycleActive,
			HealthScore:    90,
		},
		&Account{
			ID:             52,
			Platform:       PlatformAntigravity,
			Status:         StatusActive,
			Schedulable:    true,
			LifecycleState: AccountLifecycleActive,
			HealthScore:    90,
		},
	)
	proxyRepo := &fsmFakeProxyRepo{
		proxies: map[int64]*Proxy{
			proxyID: {
				ID:   proxyID,
				ASN:  "AS13335",
				Host: "198.51.100.7",
			},
		},
	}
	banStore := newFSMFakeBanStore()
	evictor := &fsmFakeEvictor{}
	asnBreaker := NewProxyASNCircuitBreaker(banStore, nil, nil, WithASNBreakerEvictor(evictor))
	svc := NewAccountFSMService(repo, repo, proxyRepo, asnBreaker, evictor)

	// 1. TOS_VIOLATION -> Dead + StatusError + schedulable=false + Evict + ASN breaker.
	res, err := svc.OnUpstreamOutcome(context.Background(), 50, UpstreamOutcome{
		Kind:         OutcomeTOSViolation,
		ErrorMessage: "account suspended for TOS violation",
	})
	require.NoError(t, err)
	require.Equal(t, AccountLifecycleDead, res.ToState)
	require.True(t, res.Transitioned)
	require.True(t, res.ClientEvicted)
	require.NotNil(t, res.ASNBreakerResult)
	require.Equal(t, ASNBanTypeTOSViolation, res.ASNBreakerResult.BanType)
	require.Equal(t, int64(1), res.ASNBreakerResult.ASNCount)

	acc50 := repo.get(50)
	require.Equal(t, AccountLifecycleDead, acc50.LifecycleState)
	require.Equal(t, StatusError, acc50.Status)
	require.False(t, acc50.Schedulable)
	require.Equal(t, "account suspended for TOS violation", acc50.ErrorMessage)

	// Terminal guard: late 2xx must NOT revive a Dead account.
	lateRes, err := svc.OnUpstreamOutcome(context.Background(), 50, UpstreamOutcome{Kind: OutcomeSuccess2xx})
	require.NoError(t, err)
	require.Equal(t, AccountLifecycleDead, lateRes.ToState)
	require.False(t, lateRes.Transitioned)

	// 2. 2nd invalid_grant (explicit ConsecutiveCount: 2) -> Dead + SetError + Evict (no ASN breaker).
	res51, err := svc.OnUpstreamOutcome(context.Background(), 51, UpstreamOutcome{
		Kind:             OutcomeInvalidGrant,
		ConsecutiveCount: 2,
		ErrorMessage:     "oauth refresh token revoked",
	})
	require.NoError(t, err)
	require.Equal(t, AccountLifecycleDead, res51.ToState)
	require.True(t, res51.ClientEvicted)
	require.Nil(t, res51.ASNBreakerResult)
	acc51 := repo.get(51)
	require.Equal(t, StatusError, acc51.Status)
	require.False(t, acc51.Schedulable)
	require.Equal(t, "oauth refresh token revoked", acc51.ErrorMessage)

	// 3. Implicit consecutive invalid_grant counting: 1st -> Suspect, 2nd -> Dead.
	res52a, err := svc.OnUpstreamOutcome(context.Background(), 52, UpstreamOutcome{Kind: OutcomeInvalidGrant})
	require.NoError(t, err)
	require.Equal(t, AccountLifecycleSuspect, res52a.ToState)
	res52b, err := svc.OnUpstreamOutcome(context.Background(), 52, UpstreamOutcome{Kind: OutcomeInvalidGrant})
	require.NoError(t, err)
	require.Equal(t, AccountLifecycleDead, res52b.ToState)
	require.Equal(t, StatusError, repo.get(52).Status)
}

func TestAccountFSMService_TransitionHookAndConcurrentSafety(t *testing.T) {
	t.Cleanup(func() { SetAccountFSMTransitionHook(nil) })

	var globalEvents []string
	var globalMu sync.Mutex
	SetAccountFSMTransitionHook(func(platform, fromState, toState, reason string) {
		globalMu.Lock()
		globalEvents = append(globalEvents, platform+":"+fromState+"->"+toState+":"+reason)
		globalMu.Unlock()
	})

	var instanceEvents []string
	var instanceMu sync.Mutex

	repo := newFSMFakeAccountRepo(&Account{
		ID:             70,
		Platform:       PlatformAntigravity,
		Status:         StatusActive,
		Schedulable:    true,
		LifecycleState: AccountLifecycleActive,
		HealthScore:    100,
	})
	svc := NewAccountFSMService(repo, repo, nil, nil, nil)
	svc.SetTransitionHook(func(platform, fromState, toState, reason string) {
		instanceMu.Lock()
		instanceEvents = append(instanceEvents, platform+":"+fromState+"->"+toState+":"+reason)
		instanceMu.Unlock()
	})

	// Same-state update should NOT trigger transition hooks.
	_, err := svc.OnUpstreamOutcome(context.Background(), 70, UpstreamOutcome{Kind: OutcomeSuccess2xx})
	require.NoError(t, err)
	require.Empty(t, globalEvents)
	require.Empty(t, instanceEvents)

	// State change Active -> Suspect triggers both global & instance hooks.
	_, err = svc.OnUpstreamOutcome(context.Background(), 70, UpstreamOutcome{
		Kind:   OutcomeForbiddenUnclassified,
		Reason: "mystery_403",
	})
	require.NoError(t, err)
	require.Equal(t, []string{"antigravity:active->suspect:mystery_403"}, globalEvents)
	require.Equal(t, []string{"antigravity:active->suspect:mystery_403"}, instanceEvents)

	// Concurrent updates on the same account remain race-free under -race.
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			kind := OutcomeSuccess2xx
			if idx%3 == 0 {
				kind = OutcomeRateLimit429
			}
			_, callErr := svc.OnUpstreamOutcome(context.Background(), 70, UpstreamOutcome{Kind: kind})
			require.NoError(t, callErr)
		}(i)
	}
	wg.Wait()
}

type countingHTTPUpstream struct {
	calls atomic.Int64
}

func (u *countingHTTPUpstream) Do(_ *http.Request, _ string, _ int64, _ int) (*http.Response, error) {
	u.calls.Add(1)
	return nil, nil
}

func (u *countingHTTPUpstream) DoWithTLS(_ *http.Request, _ string, _ int64, _ int, _ *tlsfingerprint.Profile) (*http.Response, error) {
	u.calls.Add(1)
	return nil, nil
}

func TestAntigravityQuotaFetcher_SkipsQuarantinedAndDeadAccounts(t *testing.T) {
	upstream := &countingHTTPUpstream{}
	fetcher := NewAntigravityQuotaFetcher(nil, &config.Config{}, upstream, nil)

	for _, state := range []string{AccountLifecycleQuarantined, AccountLifecycleDead} {
		t.Run(state, func(t *testing.T) {
			acc := &Account{
				ID:             100,
				Platform:       PlatformAntigravity,
				Type:           AccountTypeOAuth,
				Status:         StatusActive,
				LifecycleState: state,
				Credentials: map[string]any{
					"access_token": "tok-secret",
					"project_id":   "proj-1",
				},
			}

			require.False(t, fetcher.CanFetch(acc), "CanFetch must return false for %s account", state)

			res, err := fetcher.FetchQuota(context.Background(), acc, "http://127.0.0.1:8080")
			require.NoError(t, err)
			require.NotNil(t, res)
			require.NotNil(t, res.UsageInfo)
			require.Zero(t, upstream.calls.Load(), "FetchQuota must not issue upstream HTTP calls for %s account", state)
		})
	}

	// Active account remains eligible for CanFetch.
	activeAcc := &Account{
		ID:             101,
		Platform:       PlatformAntigravity,
		Type:           AccountTypeOAuth,
		Status:         StatusActive,
		LifecycleState: AccountLifecycleActive,
		Credentials: map[string]any{
			"access_token": "tok-active",
		},
	}
	require.True(t, fetcher.CanFetch(activeAcc))
}
