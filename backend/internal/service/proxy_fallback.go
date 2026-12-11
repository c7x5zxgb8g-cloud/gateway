package service

import (
	"strings"
	"time"
)

// IsStrictProxyPlatform reports whether a platform requires strict 1:1 static
// proxy isolation (no direct fallback and no cross-account proxy sharing).
func IsStrictProxyPlatform(platform string) bool {
	switch strings.ToLower(strings.TrimSpace(platform)) {
	case PlatformAntigravity, PlatformGemini:
		return true
	default:
		return false
	}
}

// IsStrictProxyAccount reports whether a specific account (platform + type)
// requires strict 1:1 static proxy isolation.
// Antigravity accounts are always strict. Gemini accounts are strict for OAuth
// (and fail-closed when accountType is empty); API key / Vertex service accounts
// keep standard fallback semantics.
func IsStrictProxyAccount(platform, accountType string) bool {
	switch strings.ToLower(strings.TrimSpace(platform)) {
	case PlatformAntigravity:
		return true
	case PlatformGemini:
		trimmedType := strings.ToLower(strings.TrimSpace(accountType))
		return trimmedType == "" || trimmedType == AccountTypeOAuth
	default:
		return false
	}
}

// ProxyFallbackPolicy controls fallback restrictions when resolving a replacement
// proxy for an expired proxy node.
type ProxyFallbackPolicy struct {
	Platform            string
	AccountType         string
	ForbidDirect        bool
	ForbidSharedBackups bool
	// BoundAccountCounts maps proxy ID -> count of currently bound non-deleted accounts.
	// When strict/ForbidSharedBackups applies:
	//   - If non-nil: candidate backup nodes must have BoundAccountCounts[id] == 0.
	//   - If nil: fail-closed; only nodes with pool_role == standby_clean are eligible.
	BoundAccountCounts map[int64]int64
}

// ResolveProxyFallbackTarget 计算一个过期代理 start 应把账号改投到哪里。
// 返回 (targetID, change)：
//   - change=false：不改动账号（mode=none，或链路成环/无解的兜底）
//   - change=true, targetID=nil：改投为直连
//   - change=true, targetID!=nil：改投到该备用代理 id
//
// byID 是「全部代理」的快照（id -> Proxy），now 为判定基准时间。
func ResolveProxyFallbackTarget(start Proxy, byID map[int64]Proxy, now time.Time) (*int64, bool) {
	target, change, _ := ResolveProxyFallbackTargetWithPolicy(start, byID, now, ProxyFallbackPolicy{})
	return target, change
}

// ResolveProxyFallbackTargetForPlatform resolves an expired proxy's fallback
// target while enforcing strict-platform isolation rules (Antigravity & Gemini).
//
// For strict platforms:
//   - FallbackModeDirect (directly or at the end of a chain) is hard-forbidden
//     and returns (nil, false, ErrProxyDirectFallbackForbidden).
//   - Borrowing shared/in-use backup proxies (BoundAccountCounts[id] > 0, or
//     non-standby_clean when BoundAccountCounts is nil) is forbidden.
func ResolveProxyFallbackTargetForPlatform(
	start Proxy,
	byID map[int64]Proxy,
	now time.Time,
	platform string,
	boundAccountCounts map[int64]int64,
) (*int64, bool, error) {
	return ResolveProxyFallbackTargetWithPolicy(start, byID, now, ProxyFallbackPolicy{
		Platform:           platform,
		BoundAccountCounts: boundAccountCounts,
	})
}

// ResolveProxyFallbackTargetWithPolicy resolves an expired proxy's fallback
// target according to the given ProxyFallbackPolicy.
func ResolveProxyFallbackTargetWithPolicy(
	start Proxy,
	byID map[int64]Proxy,
	now time.Time,
	policy ProxyFallbackPolicy,
) (*int64, bool, error) {
	strictAccount := IsStrictProxyAccount(policy.Platform, policy.AccountType)
	forbidDirect := policy.ForbidDirect || strictAccount
	forbidShared := policy.ForbidSharedBackups || strictAccount

	switch start.FallbackMode {
	case FallbackModeDirect:
		if forbidDirect {
			return nil, false, ErrProxyDirectFallbackForbidden
		}
		return nil, true, nil
	case FallbackModeProxy:
		visited := map[int64]struct{}{start.ID: {}}
		curID := start.BackupProxyID
		for {
			if curID == nil {
				return nil, false, nil
			}
			if _, seen := visited[*curID]; seen {
				return nil, false, nil
			}
			p, ok := byID[*curID]
			if !ok {
				return nil, false, nil
			}
			// Disabled, expired, or quarantined nodes may define a fallback,
			// but cannot be selected as targets.
			if isFallbackCandidateEligible(p, now, forbidShared, policy.BoundAccountCounts) {
				id := p.ID
				return &id, true, nil
			}
			visited[*curID] = struct{}{}
			switch p.FallbackMode {
			case FallbackModeDirect:
				if forbidDirect {
					return nil, false, ErrProxyDirectFallbackForbidden
				}
				return nil, true, nil
			case FallbackModeProxy:
				curID = p.BackupProxyID
			default:
				return nil, false, nil
			}
		}
	default:
		return nil, false, nil
	}
}

func isFallbackCandidateEligible(p Proxy, now time.Time, forbidShared bool, boundAccountCounts map[int64]int64) bool {
	if !p.IsActive() || p.IsExpired(now) || p.IsQuarantined(now) {
		return false
	}
	if !forbidShared {
		return true
	}
	if boundAccountCounts != nil {
		return boundAccountCounts[p.ID] == 0
	}
	// Fail-closed when caller did not supply bound account counts: only a
	// standby_clean proxy is guaranteed not to be actively shared.
	return p.EffectivePoolRole() == ProxyPoolRoleStandbyClean
}
