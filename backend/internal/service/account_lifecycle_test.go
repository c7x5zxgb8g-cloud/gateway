//go:build unit

package service

import (
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/domain"
	"github.com/stretchr/testify/require"
)

func TestAccountLifecycleConstantsMatchDomain(t *testing.T) {
	require.Equal(t, domain.LifecycleWarmup, AccountLifecycleWarmup)
	require.Equal(t, domain.LifecycleActive, AccountLifecycleActive)
	require.Equal(t, domain.LifecycleCooldown, AccountLifecycleCooldown)
	require.Equal(t, domain.LifecycleSuspect, AccountLifecycleSuspect)
	require.Equal(t, domain.LifecycleQuarantined, AccountLifecycleQuarantined)
	require.Equal(t, domain.LifecycleDead, AccountLifecycleDead)
}

func TestAccountEffectiveLifecycleState(t *testing.T) {
	var nilAcc *Account
	require.Equal(t, AccountLifecycleActive, nilAcc.EffectiveLifecycleState())

	cases := []struct {
		name string
		raw  string
		want string
	}{
		{name: "empty defaults to active", raw: "", want: AccountLifecycleActive},
		{name: "whitespace defaults to active", raw: "   ", want: AccountLifecycleActive},
		{name: "warmup normalized", raw: " Warmup ", want: AccountLifecycleWarmup},
		{name: "active", raw: AccountLifecycleActive, want: AccountLifecycleActive},
		{name: "cooldown", raw: AccountLifecycleCooldown, want: AccountLifecycleCooldown},
		{name: "suspect", raw: AccountLifecycleSuspect, want: AccountLifecycleSuspect},
		{name: "quarantined", raw: AccountLifecycleQuarantined, want: AccountLifecycleQuarantined},
		{name: "dead", raw: AccountLifecycleDead, want: AccountLifecycleDead},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			acc := &Account{LifecycleState: tc.raw}
			require.Equal(t, tc.want, acc.EffectiveLifecycleState())
		})
	}
}

func TestAccountLifecycleSchedulableAndHealthy(t *testing.T) {
	var nilAcc *Account
	require.False(t, nilAcc.IsSchedulable())
	require.False(t, nilAcc.IsHealthyLifecycle())
	require.False(t, nilAcc.IsLifecycleSchedulable())

	cases := []struct {
		name            string
		lifecycleState  string
		wantSchedulable bool
		wantHealthy     bool
	}{
		{name: "empty legacy fixture defaults to active", lifecycleState: "", wantSchedulable: true, wantHealthy: true},
		{name: "active", lifecycleState: AccountLifecycleActive, wantSchedulable: true, wantHealthy: true},
		{name: "warmup", lifecycleState: AccountLifecycleWarmup, wantSchedulable: true, wantHealthy: true},
		{name: "suspect allows probe traffic at concurrency 1", lifecycleState: AccountLifecycleSuspect, wantSchedulable: true, wantHealthy: false},
		{name: "cooldown blocked", lifecycleState: AccountLifecycleCooldown, wantSchedulable: false, wantHealthy: false},
		{name: "quarantined blocked", lifecycleState: AccountLifecycleQuarantined, wantSchedulable: false, wantHealthy: false},
		{name: "dead blocked", lifecycleState: AccountLifecycleDead, wantSchedulable: false, wantHealthy: false},
		{name: "unknown state fails closed", lifecycleState: "invalid_state", wantSchedulable: false, wantHealthy: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			acc := &Account{
				Status:         StatusActive,
				Schedulable:    true,
				Concurrency:    5,
				LifecycleState: tc.lifecycleState,
			}
			require.Equal(t, tc.wantSchedulable, acc.IsSchedulable())
			require.Equal(t, tc.wantSchedulable, acc.IsLifecycleSchedulable())
			require.Equal(t, tc.wantHealthy, acc.IsHealthyLifecycle())
		})
	}

	t.Run("preserves existing status and schedulable guards", func(t *testing.T) {
		future := time.Now().Add(time.Hour)
		past := time.Now().Add(-time.Hour)

		require.False(t, (&Account{Status: StatusDisabled, Schedulable: true, LifecycleState: AccountLifecycleActive}).IsSchedulable())
		require.False(t, (&Account{Status: StatusActive, Schedulable: false, LifecycleState: AccountLifecycleActive}).IsSchedulable())
		require.False(t, (&Account{Status: StatusActive, Schedulable: true, LifecycleState: AccountLifecycleWarmup, AutoPauseOnExpired: true, ExpiresAt: &past}).IsSchedulable())
		require.False(t, (&Account{Status: StatusActive, Schedulable: true, LifecycleState: AccountLifecycleActive, RateLimitResetAt: &future}).IsSchedulable())
		require.False(t, (&Account{Status: StatusActive, Schedulable: true, LifecycleState: AccountLifecycleActive, OverloadUntil: &future}).IsSchedulable())
		require.False(t, (&Account{Status: StatusActive, Schedulable: true, LifecycleState: AccountLifecycleActive, TempUnschedulableUntil: &future}).IsSchedulable())
	})
}

func TestAccountLifecycleEffectiveConcurrency(t *testing.T) {
	var nilAcc *Account
	require.Equal(t, 1, nilAcc.EffectiveConcurrency())

	cases := []struct {
		name           string
		lifecycleState string
		concurrency    int
		want           int
	}{
		{name: "empty defaults to configured concurrency", lifecycleState: "", concurrency: 5, want: 5},
		{name: "active uses configured concurrency", lifecycleState: AccountLifecycleActive, concurrency: 8, want: 8},
		{name: "active zero concurrency defaults to 1", lifecycleState: AccountLifecycleActive, concurrency: 0, want: 1},
		{name: "warmup caps concurrency to 1", lifecycleState: AccountLifecycleWarmup, concurrency: 10, want: 1},
		{name: "suspect caps concurrency to 1", lifecycleState: AccountLifecycleSuspect, concurrency: 10, want: 1},
		{name: "cooldown preserves configured fallback", lifecycleState: AccountLifecycleCooldown, concurrency: 4, want: 4},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			acc := &Account{
				LifecycleState: tc.lifecycleState,
				Concurrency:    tc.concurrency,
			}
			require.Equal(t, tc.want, acc.EffectiveConcurrency())
		})
	}
}
