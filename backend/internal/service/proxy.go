package service

import (
	"context"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"

	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
)

const (
	FallbackModeNone   = "none"
	FallbackModeProxy  = "proxy"
	FallbackModeDirect = "direct"

	ProxyPoolRoleActive       = "active"
	ProxyPoolRoleStandbyClean = "standby_clean"
	ProxyPoolRoleQuarantined  = "quarantined"

	ProxyDownUnschedulableReason = "proxy_down"
)

var (
	ErrProxyRequiredOrUnavailable   = infraerrors.ServiceUnavailable("PROXY_REQUIRED_OR_UNAVAILABLE", "proxy is required or unavailable")
	ErrProxyAccountCapacityExceeded = infraerrors.Conflict("PROXY_ACCOUNT_CAPACITY_EXCEEDED", "proxy account capacity exceeded")
	ErrProxyDirectFallbackForbidden = infraerrors.Forbidden("PROXY_DIRECT_FALLBACK_FORBIDDEN", "direct proxy fallback is forbidden for strict platforms")
)

// ProxyIsolationRepository defines atomic 1:1 proxy isolation operations
// without breaking existing ProxyRepository mocks.
type ProxyIsolationRepository interface {
	EnsureProxyCapacity(ctx context.Context, proxyID int64, excludeAccountID int64) error
	ClaimStandbyCleanProxy(ctx context.Context, regionHint string, accountID int64) (*Proxy, error)
}

type Proxy struct {
	ID               int64
	Name             string
	Protocol         string
	Host             string
	Port             int
	Username         string
	Password         string
	Status           string
	CreatedAt        time.Time
	UpdatedAt        time.Time
	ExpiresAt        *time.Time
	FallbackMode     string
	BackupProxyID    *int64
	ExpiryWarnDays   int
	ASN              string
	SubnetCIDR       string
	PoolRole         string
	MaxAccounts      int
	QuarantinedUntil *time.Time
	QuarantineReason string
}

func (p *Proxy) IsActive() bool {
	return p.Status == StatusActive
}

// IsExpired 报告代理是否已过期（基于 expires_at，与 status 无关）。
func (p *Proxy) IsExpired(now time.Time) bool {
	return p.ExpiresAt != nil && !p.ExpiresAt.After(now)
}

// IsQuarantined reports whether this proxy is currently quarantined, either by
// pool_role=quarantined or an active quarantined_until window in the future.
func (p *Proxy) IsQuarantined(now time.Time) bool {
	if p == nil {
		return false
	}
	if strings.EqualFold(strings.TrimSpace(p.PoolRole), ProxyPoolRoleQuarantined) {
		return true
	}
	return p.QuarantinedUntil != nil && p.QuarantinedUntil.After(now)
}

// EffectivePoolRole returns the normalized pool_role, defaulting to active.
func (p *Proxy) EffectivePoolRole() string {
	if p == nil {
		return ProxyPoolRoleActive
	}
	role := strings.TrimSpace(p.PoolRole)
	if role == "" {
		return ProxyPoolRoleActive
	}
	return role
}

// EffectiveMaxAccounts returns the effective account capacity, defaulting to 1.
func (p *Proxy) EffectiveMaxAccounts() int {
	if p == nil || p.MaxAccounts <= 0 {
		return 1
	}
	return p.MaxAccounts
}

func (p *Proxy) URL() string {
	u := &url.URL{
		Scheme: p.Protocol,
		Host:   net.JoinHostPort(p.Host, strconv.Itoa(p.Port)),
	}
	if p.Username != "" && p.Password != "" {
		u.User = url.UserPassword(p.Username, p.Password)
	}
	return u.String()
}

type ProxyWithAccountCount struct {
	Proxy
	AccountCount   int64
	LatencyMs      *int64
	LatencyStatus  string
	LatencyMessage string
	IPAddress      string
	Country        string
	CountryCode    string
	Region         string
	City           string
	QualityStatus  string
	QualityScore   *int
	QualityGrade   string
	QualitySummary string
	QualityChecked *int64
	LatencyChecked *time.Time
}

type ProxyAccountSummary struct {
	ID       int64
	Name     string
	Platform string
	Type     string
	Notes    *string
}
