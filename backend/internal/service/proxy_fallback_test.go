//go:build unit

package service

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func mkProxy(id int64, mode string, backup *int64, expiresInDays *int, now time.Time) Proxy {
	p := Proxy{ID: id, Status: StatusActive, FallbackMode: mode, BackupProxyID: backup}
	if expiresInDays != nil {
		t := now.AddDate(0, 0, *expiresInDays)
		p.ExpiresAt = &t
	}
	return p
}
func i64(v int64) *int64 { return &v }
func di(v int) *int      { return &v }

func TestResolveFallbackTarget(t *testing.T) {
	now := time.Now()
	t.Run("none keeps original", func(t *testing.T) {
		a := mkProxy(1, FallbackModeNone, nil, di(-1), now)
		by := map[int64]Proxy{1: a}
		target, change := ResolveProxyFallbackTarget(a, by, now)
		require.False(t, change)
		require.Nil(t, target)
	})
	t.Run("direct -> nil target, change", func(t *testing.T) {
		a := mkProxy(1, FallbackModeDirect, nil, di(-1), now)
		by := map[int64]Proxy{1: a}
		target, change := ResolveProxyFallbackTarget(a, by, now)
		require.True(t, change)
		require.Nil(t, target)
	})
	t.Run("proxy -> healthy backup", func(t *testing.T) {
		b := mkProxy(2, FallbackModeNone, nil, di(30), now)
		a := mkProxy(1, FallbackModeProxy, i64(2), di(-1), now)
		by := map[int64]Proxy{1: a, 2: b}
		target, change := ResolveProxyFallbackTarget(a, by, now)
		require.True(t, change)
		require.NotNil(t, target)
		require.Equal(t, int64(2), *target)
	})
	t.Run("chain A->B(expired)->C(healthy)", func(t *testing.T) {
		c := mkProxy(3, FallbackModeNone, nil, di(30), now)
		b := mkProxy(2, FallbackModeProxy, i64(3), di(-1), now)
		a := mkProxy(1, FallbackModeProxy, i64(2), di(-1), now)
		by := map[int64]Proxy{1: a, 2: b, 3: c}
		target, change := ResolveProxyFallbackTarget(a, by, now)
		require.True(t, change)
		require.Equal(t, int64(3), *target)
	})
	t.Run("cycle A->B->A keeps original", func(t *testing.T) {
		b := mkProxy(2, FallbackModeProxy, i64(1), di(-1), now)
		a := mkProxy(1, FallbackModeProxy, i64(2), di(-1), now)
		by := map[int64]Proxy{1: a, 2: b}
		target, change := ResolveProxyFallbackTarget(a, by, now)
		require.False(t, change)
		require.Nil(t, target)
	})
	t.Run("chain tail direct fallback", func(t *testing.T) {
		b := mkProxy(2, FallbackModeDirect, nil, di(-1), now)
		a := mkProxy(1, FallbackModeProxy, i64(2), di(-1), now)
		by := map[int64]Proxy{1: a, 2: b}
		target, change := ResolveProxyFallbackTarget(a, by, now)
		require.True(t, change)
		require.Nil(t, target)
	})
}

func TestResolveFallbackSkipsInactiveBackup(t *testing.T) {
	now := time.Now()
	for _, mode := range []string{FallbackModeNone, FallbackModeProxy, FallbackModeDirect} {
		t.Run(mode, func(t *testing.T) {
			source := mkProxy(1, FallbackModeProxy, i64(2), di(-1), now)
			disabled := mkProxy(2, mode, i64(3), di(30), now)
			disabled.Status = "inactive"
			healthy := mkProxy(3, FallbackModeNone, nil, di(30), now)
			target, change := ResolveProxyFallbackTarget(source, map[int64]Proxy{1: source, 2: disabled, 3: healthy}, now)
			switch mode {
			case FallbackModeNone:
				require.False(t, change)
				require.Nil(t, target)
			case FallbackModeProxy:
				require.True(t, change)
				require.Equal(t, i64(3), target)
			case FallbackModeDirect:
				require.True(t, change)
				require.Nil(t, target)
			}
		})
	}
	t.Run("inactive cycle", func(t *testing.T) {
		source := mkProxy(1, FallbackModeProxy, i64(2), di(-1), now)
		disabled := mkProxy(2, FallbackModeProxy, i64(1), nil, now)
		disabled.Status = "inactive"
		target, change := ResolveProxyFallbackTarget(source, map[int64]Proxy{1: source, 2: disabled}, now)
		require.False(t, change)
		require.Nil(t, target)
	})
}

func TestProxyFallbackStrictPlatformRules(t *testing.T) {
	now := time.Now()

	t.Run("strict platform and account classification", func(t *testing.T) {
		require.True(t, IsStrictProxyPlatform(PlatformAntigravity))
		require.True(t, IsStrictProxyPlatform(PlatformGemini))
		require.True(t, IsStrictProxyPlatform(" ANTIGRAVITY "))
		require.False(t, IsStrictProxyPlatform(PlatformAnthropic))
		require.False(t, IsStrictProxyPlatform(PlatformOpenAI))

		require.True(t, IsStrictProxyAccount(PlatformAntigravity, AccountTypeOAuth))
		require.True(t, IsStrictProxyAccount(PlatformAntigravity, AccountTypeAPIKey))
		require.True(t, IsStrictProxyAccount(PlatformGemini, AccountTypeOAuth))
		require.True(t, IsStrictProxyAccount(PlatformGemini, ""))
		require.False(t, IsStrictProxyAccount(PlatformGemini, AccountTypeAPIKey))
		require.False(t, IsStrictProxyAccount(PlatformGemini, AccountTypeServiceAccount))
		require.False(t, IsStrictProxyAccount(PlatformOpenAI, AccountTypeOAuth))
	})

	t.Run("strict platform hard forbids direct fallback", func(t *testing.T) {
		for _, platform := range []string{PlatformAntigravity, PlatformGemini} {
			start := mkProxy(1, FallbackModeDirect, nil, di(-1), now)
			target, change, err := ResolveProxyFallbackTargetForPlatform(start, map[int64]Proxy{1: start}, now, platform, map[int64]int64{})
			require.ErrorIs(t, err, ErrProxyDirectFallbackForbidden)
			require.False(t, change)
			require.Nil(t, target)
		}
	})

	t.Run("strict platform hard forbids direct fallback at chain tail", func(t *testing.T) {
		tail := mkProxy(2, FallbackModeDirect, nil, di(-1), now)
		start := mkProxy(1, FallbackModeProxy, i64(2), di(-1), now)
		target, change, err := ResolveProxyFallbackTargetForPlatform(start, map[int64]Proxy{1: start, 2: tail}, now, PlatformAntigravity, map[int64]int64{})
		require.ErrorIs(t, err, ErrProxyDirectFallbackForbidden)
		require.False(t, change)
		require.Nil(t, target)
	})

	t.Run("strict platform forbids borrowing in-use shared backup", func(t *testing.T) {
		sharedBackup := mkProxy(2, FallbackModeNone, nil, di(30), now)
		start := mkProxy(1, FallbackModeProxy, i64(2), di(-1), now)
		counts := map[int64]int64{2: 1}

		target, change, err := ResolveProxyFallbackTargetForPlatform(start, map[int64]Proxy{1: start, 2: sharedBackup}, now, PlatformAntigravity, counts)
		require.NoError(t, err)
		require.False(t, change)
		require.Nil(t, target)
	})

	t.Run("strict platform skips in-use backup and selects unbound standby in chain", func(t *testing.T) {
		cleanStandby := mkProxy(3, FallbackModeNone, nil, di(30), now)
		cleanStandby.PoolRole = ProxyPoolRoleStandbyClean
		sharedBackup := mkProxy(2, FallbackModeProxy, i64(3), di(30), now)
		start := mkProxy(1, FallbackModeProxy, i64(2), di(-1), now)
		counts := map[int64]int64{2: 2, 3: 0}

		target, change, err := ResolveProxyFallbackTargetForPlatform(start, map[int64]Proxy{1: start, 2: sharedBackup, 3: cleanStandby}, now, PlatformGemini, counts)
		require.NoError(t, err)
		require.True(t, change)
		require.NotNil(t, target)
		require.Equal(t, int64(3), *target)
	})

	t.Run("strict platform fails closed when boundAccountCounts is nil for active backup", func(t *testing.T) {
		activeBackup := mkProxy(2, FallbackModeNone, nil, di(30), now)
		activeBackup.PoolRole = ProxyPoolRoleActive
		start := mkProxy(1, FallbackModeProxy, i64(2), di(-1), now)

		target, change, err := ResolveProxyFallbackTargetForPlatform(start, map[int64]Proxy{1: start, 2: activeBackup}, now, PlatformAntigravity, nil)
		require.NoError(t, err)
		require.False(t, change)
		require.Nil(t, target)
	})

	t.Run("strict platform allows standby_clean backup when boundAccountCounts is nil", func(t *testing.T) {
		standby := mkProxy(2, FallbackModeNone, nil, di(30), now)
		standby.PoolRole = ProxyPoolRoleStandbyClean
		start := mkProxy(1, FallbackModeProxy, i64(2), di(-1), now)

		target, change, err := ResolveProxyFallbackTargetForPlatform(start, map[int64]Proxy{1: start, 2: standby}, now, PlatformAntigravity, nil)
		require.NoError(t, err)
		require.True(t, change)
		require.NotNil(t, target)
		require.Equal(t, int64(2), *target)
	})

	t.Run("quarantined backup node is skipped", func(t *testing.T) {
		future := now.Add(2 * time.Hour)
		quarantinedByRole := mkProxy(2, FallbackModeProxy, i64(3), di(30), now)
		quarantinedByRole.PoolRole = ProxyPoolRoleQuarantined

		quarantinedByTime := mkProxy(3, FallbackModeProxy, i64(4), di(30), now)
		quarantinedByTime.PoolRole = ProxyPoolRoleStandbyClean
		quarantinedByTime.QuarantinedUntil = &future

		healthy := mkProxy(4, FallbackModeNone, nil, di(30), now)
		healthy.PoolRole = ProxyPoolRoleStandbyClean

		start := mkProxy(1, FallbackModeProxy, i64(2), di(-1), now)
		by := map[int64]Proxy{1: start, 2: quarantinedByRole, 3: quarantinedByTime, 4: healthy}

		require.True(t, quarantinedByRole.IsQuarantined(now))
		require.True(t, quarantinedByTime.IsQuarantined(now))
		require.False(t, healthy.IsQuarantined(now))

		target, change, err := ResolveProxyFallbackTargetForPlatform(start, by, now, PlatformAntigravity, map[int64]int64{})
		require.NoError(t, err)
		require.True(t, change)
		require.NotNil(t, target)
		require.Equal(t, int64(4), *target)
	})

	t.Run("non-strict platform preserves direct and shared backup behavior", func(t *testing.T) {
		directStart := mkProxy(1, FallbackModeDirect, nil, di(-1), now)
		target, change, err := ResolveProxyFallbackTargetForPlatform(directStart, map[int64]Proxy{1: directStart}, now, PlatformAnthropic, map[int64]int64{})
		require.NoError(t, err)
		require.True(t, change)
		require.Nil(t, target)

		sharedBackup := mkProxy(2, FallbackModeNone, nil, di(30), now)
		proxyStart := mkProxy(1, FallbackModeProxy, i64(2), di(-1), now)
		target, change, err = ResolveProxyFallbackTargetForPlatform(proxyStart, map[int64]Proxy{1: proxyStart, 2: sharedBackup}, now, PlatformOpenAI, map[int64]int64{2: 5})
		require.NoError(t, err)
		require.True(t, change)
		require.NotNil(t, target)
		require.Equal(t, int64(2), *target)
	})

	t.Run("gemini apikey keeps standard fallback via policy", func(t *testing.T) {
		directStart := mkProxy(1, FallbackModeDirect, nil, di(-1), now)
		target, change, err := ResolveProxyFallbackTargetWithPolicy(directStart, map[int64]Proxy{1: directStart}, now, ProxyFallbackPolicy{
			Platform:    PlatformGemini,
			AccountType: AccountTypeAPIKey,
		})
		require.NoError(t, err)
		require.True(t, change)
		require.Nil(t, target)
	})
}
