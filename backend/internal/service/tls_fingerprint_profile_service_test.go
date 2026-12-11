//go:build unit

package service

import (
	"sync"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/model"
	"github.com/stretchr/testify/require"
)

func TestTLSFingerprintProfileService_AntigravityDefaultProfile(t *testing.T) {
	svc := &TLSFingerprintProfileService{
		localCache: make(map[int64]*model.TLSFingerprintProfile),
	}

	// Antigravity account defaults to desktop Chromium H2 profile (NOT Node.js 24.x, NOT nil).
	agAccount := &Account{
		ID:       501,
		Platform: PlatformAntigravity,
		Type:     AccountTypeOAuth,
	}
	profile := svc.ResolveTLSProfile(agAccount)
	require.NotNil(t, profile)
	require.Contains(t, profile.Name, "Antigravity")
	require.NotContains(t, profile.Name, "Node.js")
	require.True(t, profile.EnableGREASE)
	require.Equal(t, []string{"h2", "http/1.1"}, profile.ALPNProtocols)
	require.True(t, profile.SupportsHTTP2())
	require.NotEmpty(t, profile.CipherSuites)
	require.NotEmpty(t, profile.Extensions)
	require.NotEqual(t, "default", profile.FingerprintDigest())

	// Explicitly disabling TLS fingerprint on an Antigravity account returns nil.
	disabledAG := &Account{
		ID:       502,
		Platform: PlatformAntigravity,
		Type:     AccountTypeOAuth,
		Extra: map[string]any{
			"enable_tls_fingerprint": false,
		},
	}
	require.Nil(t, svc.ResolveTLSProfile(disabledAG))

	// Nil receiver is safe for Antigravity accounts.
	var nilSvc *TLSFingerprintProfileService
	require.NotNil(t, nilSvc.ResolveTLSProfile(agAccount))

	// Anthropic OAuth account preserves existing behavior (opt-in + Node.js 24.x default).
	anthropicDisabled := &Account{
		ID:       601,
		Platform: PlatformAnthropic,
		Type:     AccountTypeOAuth,
	}
	require.Nil(t, svc.ResolveTLSProfile(anthropicDisabled))

	anthropicEnabled := &Account{
		ID:       602,
		Platform: PlatformAnthropic,
		Type:     AccountTypeOAuth,
		Extra: map[string]any{
			"enable_tls_fingerprint": true,
		},
	}
	claudeProfile := svc.ResolveTLSProfile(anthropicEnabled)
	require.NotNil(t, claudeProfile)
	require.Contains(t, claudeProfile.Name, "Node.js 24.x")
}

func TestTLSFingerprintProfileService_DeterministicBindingAndPinning(t *testing.T) {
	svc := &TLSFingerprintProfileService{}
	svc.setLocalCache([]*model.TLSFingerprintProfile{
		{ID: 10, Name: "chrome-win", ALPNProtocols: []string{"h2", "http/1.1"}, CipherSuites: []uint16{0x1301}},
		{ID: 20, Name: "chrome-mac", ALPNProtocols: []string{"h2", "http/1.1"}, CipherSuites: []uint16{0x1302}},
		{ID: 30, Name: "chrome-linux", ALPNProtocols: []string{"h2", "http/1.1"}, CipherSuites: []uint16{0x1303}},
		{ID: 40, Name: "edge-win", ALPNProtocols: []string{"h2", "http/1.1"}, CipherSuites: []uint16{0x1301, 0x1302}},
	})

	// Two independent copies of the same account with id == -1 must select the exact same profile.
	acc1 := &Account{
		ID:       4242,
		Platform: PlatformAntigravity,
		Type:     AccountTypeOAuth,
		Extra: map[string]any{
			AccountExtraTLSFingerprintProfileIDKey: int64(-1),
		},
	}
	acc2 := &Account{
		ID:       4242,
		Platform: PlatformAntigravity,
		Type:     AccountTypeOAuth,
		Extra: map[string]any{
			AccountExtraTLSFPProfileIDKey: int64(-1),
		},
	}

	p1 := svc.ResolveTLSProfile(acc1)
	require.NotNil(t, p1)

	// Verify pinning into account.Extra["tls_fp_profile_id"] and legacy key.
	pinnedID1, ok := acc1.Extra[AccountExtraTLSFPProfileIDKey].(int64)
	require.True(t, ok, "selected profile ID must be persisted to account.Extra[\"tls_fp_profile_id\"]")
	require.Greater(t, pinnedID1, int64(0))
	require.Equal(t, pinnedID1, acc1.GetTLSFingerprintProfileID())

	// Repeated resolutions across many iterations must stay identical.
	for i := 0; i < 20; i++ {
		pAgain := svc.ResolveTLSProfile(acc1)
		require.NotNil(t, pAgain)
		require.Equal(t, p1.Name, pAgain.Name)
		require.Equal(t, p1.FingerprintDigest(), pAgain.FingerprintDigest())
	}

	// Independent account copy with same ID must pick the exact same deterministic profile.
	p2 := svc.ResolveTLSProfile(acc2)
	require.NotNil(t, p2)
	require.Equal(t, p1.Name, p2.Name)
	require.Equal(t, pinnedID1, acc2.Extra[AccountExtraTLSFPProfileIDKey])

	// Adding more profiles later must NOT change an already-pinned account's profile!
	svc.setLocalCache([]*model.TLSFingerprintProfile{
		{ID: 10, Name: "chrome-win", ALPNProtocols: []string{"h2", "http/1.1"}, CipherSuites: []uint16{0x1301}},
		{ID: 20, Name: "chrome-mac", ALPNProtocols: []string{"h2", "http/1.1"}, CipherSuites: []uint16{0x1302}},
		{ID: 30, Name: "chrome-linux", ALPNProtocols: []string{"h2", "http/1.1"}, CipherSuites: []uint16{0x1303}},
		{ID: 40, Name: "edge-win", ALPNProtocols: []string{"h2", "http/1.1"}, CipherSuites: []uint16{0x1301, 0x1302}},
		{ID: 50, Name: "chrome-extra-1", ALPNProtocols: []string{"h2", "http/1.1"}, CipherSuites: []uint16{0x1301, 0x1303}},
		{ID: 60, Name: "chrome-extra-2", ALPNProtocols: []string{"h2", "http/1.1"}, CipherSuites: []uint16{0x1302, 0x1303}},
	})
	pAfterExpansion := svc.ResolveTLSProfile(acc1)
	require.NotNil(t, pAfterExpansion)
	require.Equal(t, p1.Name, pAfterExpansion.Name)

	// Different account IDs distribute across available profiles deterministically.
	selectedNames := make(map[string]struct{})
	for id := int64(1); id <= 50; id++ {
		acc := &Account{
			ID:       id,
			Platform: PlatformAnthropic,
			Type:     AccountTypeOAuth,
			Extra: map[string]any{
				"enable_tls_fingerprint":               true,
				AccountExtraTLSFingerprintProfileIDKey: int64(-1),
			},
		}
		p := svc.ResolveTLSProfile(acc)
		require.NotNil(t, p)
		selectedNames[p.Name] = struct{}{}
	}
	require.Greater(t, len(selectedNames), 1, "deterministic hash across 50 accounts should distribute across profiles")

	// Concurrent ResolveTLSProfile calls on the same account with id == -1 are race-free.
	raceAcc := &Account{
		ID:       9999,
		Platform: PlatformAntigravity,
		Type:     AccountTypeOAuth,
		Extra: map[string]any{
			AccountExtraTLSFPProfileIDKey: int64(-1),
		},
	}
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p := svc.ResolveTLSProfile(raceAcc)
			require.NotNil(t, p)
		}()
	}
	wg.Wait()
}
