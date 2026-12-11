package service

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	"go.uber.org/zap"
)

const (
	// ASNBlastRadiusWindow is the sliding window used to aggregate distinct
	// banned accounts per ASN and per /24 (or IPv6 /64) subnet.
	ASNBlastRadiusWindow = 15 * time.Minute

	// ASNBlastRadiusThreshold is the minimum number of distinct accounts banned
	// within ASNBlastRadiusWindow that trips the ASN/subnet blast-radius breaker.
	ASNBlastRadiusThreshold int64 = 3

	// ASNBlastRadiusQuarantineReason is recorded on quarantined proxies and
	// accounts when the ASN/subnet blast-radius circuit breaker trips.
	ASNBlastRadiusQuarantineReason = "asn_blast_radius_breaker"

	// ASNRiskKeyPrefix is the mandatory Redis key prefix for all risk/breaker keys.
	ASNRiskKeyPrefix = "sub2api:risk:"

	// ASNBanWindowKeyPrefix is the Redis Cluster-safe single-key prefix for ASN
	// sliding ban windows: sub2api:risk:ban_win:asn:{asn}.
	ASNBanWindowKeyPrefix = "sub2api:risk:ban_win:asn:"

	// SubnetBanWindowKeyPrefix is the Redis Cluster-safe single-key prefix for
	// subnet sliding ban windows: sub2api:risk:ban_win:subnet:{subnet_cidr}.
	SubnetBanWindowKeyPrefix = "sub2api:risk:ban_win:subnet:"

	// Canonical upstream ban types counted by the ASN/subnet circuit breaker.
	ASNBanTypeTOSViolation       = "TOS_VIOLATION"
	ASNBanTypeValidationRequired = "VALIDATION_REQUIRED"

	// TriggeredBy values in ASNBreakerResult.
	ASNTriggerScopeASN    = "asn"
	ASNTriggerScopeSubnet = "subnet"
	ASNTriggerScopeBoth   = "asn_and_subnet"
)

var (
	// ErrASNBanWindowStoreNotConfigured is returned when RecordUpstreamBan or
	// CountRecentBans is invoked without a configured ASNBanWindowStore.
	ErrASNBanWindowStoreNotConfigured = errors.New("asn ban window store is not configured")

	globalASNBreakerOpenHook atomic.Pointer[func(asn, subnetCIDR string, open bool)]
	globalAccountBanHook     atomic.Pointer[func(platform, asn, banType string)]
)

// SetASNBreakerOpenHook registers a process-wide optional metric hook invoked
// whenever an ASN/subnet blast-radius circuit breaker changes open state.
// Passing nil clears the hook.
func SetASNBreakerOpenHook(fn func(asn, subnetCIDR string, open bool)) {
	if fn == nil {
		globalASNBreakerOpenHook.Store(nil)
		return
	}
	globalASNBreakerOpenHook.Store(&fn)
}

// NotifyASNBreakerOpen invokes the global ASN breaker open metric hook if set.
func NotifyASNBreakerOpen(asn, subnetCIDR string, open bool) {
	if fnPtr := globalASNBreakerOpenHook.Load(); fnPtr != nil && *fnPtr != nil {
		(*fnPtr)(asn, subnetCIDR, open)
	}
}

// SetAccountBanEventHook registers a process-wide optional metric hook invoked
// whenever a real upstream account ban event (TOS_VIOLATION or VALIDATION_REQUIRED)
// is observed. Passing nil clears the hook.
func SetAccountBanEventHook(fn func(platform, asn, banType string)) {
	if fn == nil {
		globalAccountBanHook.Store(nil)
		return
	}
	globalAccountBanHook.Store(&fn)
}

// NotifyAccountBanEvent invokes the global account ban event metric hook if set.
func NotifyAccountBanEvent(platform, asn, banType string) {
	if fnPtr := globalAccountBanHook.Load(); fnPtr != nil && *fnPtr != nil {
		(*fnPtr)(platform, asn, banType)
	}
}

// ASNBanWindowStore persists per-key sliding-window distinct account ban counts.
// Implementations MUST use single-key operations only so they remain fully
// compatible with Redis Cluster.
type ASNBanWindowStore interface {
	RecordBanEvent(ctx context.Context, key string, accountID int64, now time.Time, window time.Duration) (int64, error)
	CountBanEvents(ctx context.Context, key string, now time.Time, window time.Duration) (int64, error)
}

// ASNProxyQuarantineRepo is a narrow repository port for quarantining proxies
// belonging to a tripped ASN and/or subnet CIDR.
type ASNProxyQuarantineRepo interface {
	QuarantineProxiesByASNOrSubnet(ctx context.Context, asn, subnetCIDR, reason string, until *time.Time) ([]int64, error)
}

// ASNAccountQuarantineRepo is a narrow repository port for bulk-quarantining
// active accounts bound to quarantined proxy IDs.
type ASNAccountQuarantineRepo interface {
	BulkQuarantineByProxyIDs(ctx context.Context, proxyIDs []int64, reason string) ([]int64, error)
}

// ASNBanInput describes an upstream ban signal attributed to an account and its proxy.
type ASNBanInput struct {
	AccountID  int64
	Platform   string
	BanType    string
	ASN        string
	SubnetCIDR string
	ProxyHost  string
	ProxyID    int64
	OccurredAt time.Time
}

// ASNBreakerResult summarizes the outcome of evaluating an upstream ban event.
type ASNBreakerResult struct {
	Ignored               bool
	Tripped               bool
	TriggeredBy           string
	ASN                   string
	SubnetCIDR            string
	BanType               string
	ASNCount              int64
	SubnetCount           int64
	DistinctAccountCount  int64
	QuarantinedProxyIDs   []int64
	QuarantinedAccountIDs []int64
	EvictedAccountIDs     []int64
}

// NormalizeASN trims and upper-cases an ASN string (e.g. "as15169" -> "AS15169").
func NormalizeASN(raw string) string {
	return strings.ToUpper(strings.TrimSpace(raw))
}

// NormalizeSubnetCIDR returns a canonical CIDR for blast-radius aggregation.
//   - If rawSubnet is non-empty and parses as a CIDR prefix, its masked canonical
//     form is returned (e.g. "203.0.113.42/24" -> "203.0.113.0/24").
//   - If rawSubnet is non-empty and parses as a bare IP address, it is converted
//     to /24 (IPv4) or /64 (IPv6).
//   - If rawSubnet is empty, proxyHost is parsed (stripping optional port/brackets)
//     and converted to <a.b.c.0>/24 for IPv4 (including IPv4-mapped IPv6) or /64
//     for IPv6. Non-IP hostnames return "".
func NormalizeSubnetCIDR(rawSubnet, proxyHost string) string {
	trimmedSubnet := strings.TrimSpace(rawSubnet)
	if trimmedSubnet != "" {
		if prefix, err := netip.ParsePrefix(trimmedSubnet); err == nil {
			return prefix.Masked().String()
		}
		if addr, err := netip.ParseAddr(trimmedSubnet); err == nil {
			return addrToDefaultSubnetCIDR(addr)
		}
		return trimmedSubnet
	}

	host := strings.TrimSpace(proxyHost)
	if host == "" {
		return ""
	}
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	host = strings.TrimPrefix(host, "[")
	host = strings.TrimSuffix(host, "]")
	host = strings.TrimSpace(host)
	if host == "" {
		return ""
	}

	addr, err := netip.ParseAddr(host)
	if err != nil {
		return ""
	}
	return addrToDefaultSubnetCIDR(addr)
}

func addrToDefaultSubnetCIDR(addr netip.Addr) string {
	addr = addr.Unmap().WithZone("")
	if !addr.IsValid() {
		return ""
	}
	if addr.Is4() {
		return netip.PrefixFrom(addr, 24).Masked().String()
	}
	return netip.PrefixFrom(addr, 64).Masked().String()
}

// NormalizeASNBanType checks whether raw represents a real upstream ban event
// (TOS_VIOLATION or VALIDATION_REQUIRED) that should count toward the ASN/subnet
// blast-radius circuit breaker. Non-ban errors (429, 5xx, region_403, generic
// forbidden, etc.) return ("", false).
func NormalizeASNBanType(raw string) (string, bool) {
	normalized := strings.ToUpper(strings.TrimSpace(raw))
	switch normalized {
	case ASNBanTypeTOSViolation, "VIOLATION":
		return ASNBanTypeTOSViolation, true
	case ASNBanTypeValidationRequired, "VALIDATION":
		return ASNBanTypeValidationRequired, true
	default:
		return "", false
	}
}

// BuildASNBanWindowKey builds the Redis Cluster-safe sliding-window key for an ASN.
func BuildASNBanWindowKey(asn string) string {
	norm := NormalizeASN(asn)
	if norm == "" {
		return ""
	}
	return ASNBanWindowKeyPrefix + norm
}

// BuildSubnetBanWindowKey builds the Redis Cluster-safe sliding-window key for a subnet CIDR.
func BuildSubnetBanWindowKey(subnetCIDR string) string {
	norm := NormalizeSubnetCIDR(subnetCIDR, "")
	if norm == "" {
		return ""
	}
	return SubnetBanWindowKeyPrefix + norm
}

// ProxyASNCircuitBreakerOption customizes a ProxyASNCircuitBreaker.
type ProxyASNCircuitBreakerOption func(*ProxyASNCircuitBreaker)

// WithASNBreakerWindow overrides the sliding window duration (default 15m).
func WithASNBreakerWindow(window time.Duration) ProxyASNCircuitBreakerOption {
	return func(b *ProxyASNCircuitBreaker) {
		if window > 0 {
			b.window = window
		}
	}
}

// WithASNBreakerThreshold overrides the distinct-account trip threshold (default 3).
func WithASNBreakerThreshold(threshold int64) ProxyASNCircuitBreakerOption {
	return func(b *ProxyASNCircuitBreaker) {
		if threshold > 0 {
			b.threshold = threshold
		}
	}
}

// WithASNBreakerQuarantineDuration configures an optional quarantined_until duration
// passed to QuarantineProxiesByASNOrSubnet. Zero/negative leaves until nil (manual release).
func WithASNBreakerQuarantineDuration(d time.Duration) ProxyASNCircuitBreakerOption {
	return func(b *ProxyASNCircuitBreaker) {
		if d > 0 {
			b.quarantineDuration = d
		}
	}
}

// WithASNBreakerClock injects a deterministic clock function for tests.
func WithASNBreakerClock(nowFn func() time.Time) ProxyASNCircuitBreakerOption {
	return func(b *ProxyASNCircuitBreaker) {
		if nowFn != nil {
			b.nowFn = nowFn
		}
	}
}

// WithASNBreakerEvictor injects an UpstreamClientEvictor at construction time.
func WithASNBreakerEvictor(evictor UpstreamClientEvictor) ProxyASNCircuitBreakerOption {
	return func(b *ProxyASNCircuitBreaker) {
		b.evictor = evictor
	}
}

// ProxyASNCircuitBreaker detects correlated upstream ban waves across an ASN or
// /24 (/64 IPv6) subnet within a sliding window and automatically quarantines
// all proxies and remaining active accounts in that blast radius.
type ProxyASNCircuitBreaker struct {
	store              ASNBanWindowStore
	proxyRepo          ASNProxyQuarantineRepo
	accountRepo        ASNAccountQuarantineRepo
	window             time.Duration
	threshold          int64
	quarantineDuration time.Duration
	nowFn              func() time.Time

	mu      sync.RWMutex
	evictor UpstreamClientEvictor

	asnBreakerOpenHook  atomic.Pointer[func(asn, subnetCIDR string, open bool)]
	accountBanEventHook atomic.Pointer[func(platform, asn, banType string)]
}

// NewProxyASNCircuitBreaker creates a new ASN/subnet blast-radius circuit breaker.
func NewProxyASNCircuitBreaker(
	store ASNBanWindowStore,
	proxyRepo ASNProxyQuarantineRepo,
	accountRepo ASNAccountQuarantineRepo,
	opts ...ProxyASNCircuitBreakerOption,
) *ProxyASNCircuitBreaker {
	b := &ProxyASNCircuitBreaker{
		store:       store,
		proxyRepo:   proxyRepo,
		accountRepo: accountRepo,
		window:      ASNBlastRadiusWindow,
		threshold:   ASNBlastRadiusThreshold,
		nowFn:       func() time.Time { return time.Now().UTC() },
	}
	for _, opt := range opts {
		if opt != nil {
			opt(b)
		}
	}
	return b
}

// SetUpstreamClientEvictor configures an optional evictor called for every
// affected account when the breaker trips.
func (b *ProxyASNCircuitBreaker) SetUpstreamClientEvictor(evictor UpstreamClientEvictor) {
	if b == nil {
		return
	}
	b.mu.Lock()
	b.evictor = evictor
	b.mu.Unlock()
}

// SetASNBreakerOpenHook registers an instance-level metric hook for breaker open events.
func (b *ProxyASNCircuitBreaker) SetASNBreakerOpenHook(fn func(asn, subnetCIDR string, open bool)) {
	if b == nil {
		return
	}
	if fn == nil {
		b.asnBreakerOpenHook.Store(nil)
		return
	}
	b.asnBreakerOpenHook.Store(&fn)
}

// SetAccountBanEventHook registers an instance-level metric hook for real upstream ban events.
func (b *ProxyASNCircuitBreaker) SetAccountBanEventHook(fn func(platform, asn, banType string)) {
	if b == nil {
		return
	}
	if fn == nil {
		b.accountBanEventHook.Store(nil)
		return
	}
	b.accountBanEventHook.Store(&fn)
}

// RecordUpstreamBan records a real upstream ban event (TOS_VIOLATION or
// VALIDATION_REQUIRED) in the sliding ASN and subnet windows. When either
// dimension reaches at least threshold distinct accounts within the window, it
// quarantines matching proxies, bulk-quarantines remaining active accounts on
// those proxies, evicts cached upstream clients, and emits P0 warning + hooks.
func (b *ProxyASNCircuitBreaker) RecordUpstreamBan(ctx context.Context, input ASNBanInput) (*ASNBreakerResult, error) {
	if b == nil {
		return &ASNBreakerResult{Ignored: true}, nil
	}

	banType, validBan := NormalizeASNBanType(input.BanType)
	if !validBan {
		return &ASNBreakerResult{Ignored: true}, nil
	}

	asn := NormalizeASN(input.ASN)
	subnet := NormalizeSubnetCIDR(input.SubnetCIDR, input.ProxyHost)
	platform := strings.TrimSpace(input.Platform)

	b.emitAccountBanEvent(platform, asn, banType)

	result := &ASNBreakerResult{
		ASN:        asn,
		SubnetCIDR: subnet,
		BanType:    banType,
	}

	if input.AccountID <= 0 || (asn == "" && subnet == "") {
		result.Ignored = true
		return result, nil
	}

	if b.store == nil {
		return result, ErrASNBanWindowStoreNotConfigured
	}

	now := input.OccurredAt
	if now.IsZero() {
		now = b.now()
	}

	var (
		asnCount    int64
		subnetCount int64
		storeErrs   []error
		recordedAny bool
	)

	if asn != "" {
		asnKey := BuildASNBanWindowKey(asn)
		cnt, err := b.store.RecordBanEvent(ctx, asnKey, input.AccountID, now, b.window)
		if err != nil {
			storeErrs = append(storeErrs, err)
			logger.L().With(zap.String("component", "service.proxy_asn_circuit_breaker")).Warn(
				"failed to record ASN ban window event",
				zap.String("key", asnKey),
				zap.String("asn", asn),
				zap.Int64("account_id", input.AccountID),
				zap.Error(err),
			)
		} else {
			asnCount = cnt
			recordedAny = true
		}
	}

	if subnet != "" {
		subnetKey := BuildSubnetBanWindowKey(subnet)
		cnt, err := b.store.RecordBanEvent(ctx, subnetKey, input.AccountID, now, b.window)
		if err != nil {
			storeErrs = append(storeErrs, err)
			logger.L().With(zap.String("component", "service.proxy_asn_circuit_breaker")).Warn(
				"failed to record subnet ban window event",
				zap.String("key", subnetKey),
				zap.String("subnet_cidr", subnet),
				zap.Int64("account_id", input.AccountID),
				zap.Error(err),
			)
		} else {
			subnetCount = cnt
			recordedAny = true
		}
	}

	result.ASNCount = asnCount
	result.SubnetCount = subnetCount
	result.DistinctAccountCount = maxInt64(asnCount, subnetCount)

	if !recordedAny && len(storeErrs) > 0 {
		return result, errors.Join(storeErrs...)
	}

	asnTripped := asn != "" && asnCount >= b.threshold
	subnetTripped := subnet != "" && subnetCount >= b.threshold
	if !asnTripped && !subnetTripped {
		return result, errors.Join(storeErrs...)
	}

	result.Tripped = true
	var quarantineASN, quarantineSubnet string
	switch {
	case asnTripped && subnetTripped:
		result.TriggeredBy = ASNTriggerScopeBoth
		result.DistinctAccountCount = maxInt64(asnCount, subnetCount)
		quarantineASN = asn
		quarantineSubnet = subnet
	case asnTripped:
		result.TriggeredBy = ASNTriggerScopeASN
		result.DistinctAccountCount = asnCount
		quarantineASN = asn
	default:
		result.TriggeredBy = ASNTriggerScopeSubnet
		result.DistinctAccountCount = subnetCount
		quarantineSubnet = subnet
	}

	var until *time.Time
	if b.quarantineDuration > 0 {
		t := now.Add(b.quarantineDuration)
		until = &t
	}

	var opErrs []error
	opErrs = append(opErrs, storeErrs...)

	if b.proxyRepo != nil {
		proxyIDs, err := b.proxyRepo.QuarantineProxiesByASNOrSubnet(
			ctx,
			quarantineASN,
			quarantineSubnet,
			ASNBlastRadiusQuarantineReason,
			until,
		)
		if err != nil {
			opErrs = append(opErrs, err)
			logger.L().With(zap.String("component", "service.proxy_asn_circuit_breaker")).Error(
				"P0: failed to quarantine proxies for tripped ASN/subnet breaker",
				zap.String("triggered_by", result.TriggeredBy),
				zap.String("asn", quarantineASN),
				zap.String("subnet_cidr", quarantineSubnet),
				zap.Int64("distinct_accounts", result.DistinctAccountCount),
				zap.Error(err),
			)
		} else {
			result.QuarantinedProxyIDs = proxyIDs
		}
	}

	if b.accountRepo != nil && len(result.QuarantinedProxyIDs) > 0 {
		accountIDs, err := b.accountRepo.BulkQuarantineByProxyIDs(
			ctx,
			result.QuarantinedProxyIDs,
			ASNBlastRadiusQuarantineReason,
		)
		if err != nil {
			opErrs = append(opErrs, err)
			logger.L().With(zap.String("component", "service.proxy_asn_circuit_breaker")).Error(
				"P0: failed to bulk-quarantine accounts for tripped ASN/subnet breaker",
				zap.String("triggered_by", result.TriggeredBy),
				zap.String("asn", quarantineASN),
				zap.String("subnet_cidr", quarantineSubnet),
				zap.Int64s("quarantined_proxy_ids", result.QuarantinedProxyIDs),
				zap.Error(err),
			)
		} else {
			result.QuarantinedAccountIDs = accountIDs
		}
	}

	evictor := b.getEvictor()
	if evictor != nil {
		evicted := deduplicatePositiveIDs(result.QuarantinedAccountIDs, input.AccountID)
		for _, accountID := range evicted {
			evictor.EvictAccountClient(accountID)
		}
		result.EvictedAccountIDs = evicted
	}

	b.emitASNBreakerOpen(quarantineASN, quarantineSubnet, true)

	logger.L().With(zap.String("component", "service.proxy_asn_circuit_breaker")).Warn(
		"P0: ASN/subnet blast-radius circuit breaker TRIPPED — quarantined proxies and accounts",
		zap.String("triggered_by", result.TriggeredBy),
		zap.String("platform", platform),
		zap.String("ban_type", banType),
		zap.String("asn", quarantineASN),
		zap.String("subnet_cidr", quarantineSubnet),
		zap.Int64("asn_distinct_accounts", asnCount),
		zap.Int64("subnet_distinct_accounts", subnetCount),
		zap.Int64("threshold", b.threshold),
		zap.Duration("window", b.window),
		zap.Int("quarantined_proxy_count", len(result.QuarantinedProxyIDs)),
		zap.Int("quarantined_account_count", len(result.QuarantinedAccountIDs)),
		zap.Int("evicted_client_count", len(result.EvictedAccountIDs)),
	)

	return result, errors.Join(opErrs...)
}

// CountRecentBans queries the current distinct banned account counts within the
// sliding window for the given ASN and/or subnet/proxyHost.
func (b *ProxyASNCircuitBreaker) CountRecentBans(
	ctx context.Context,
	asn, subnetCIDR, proxyHost string,
) (asnCount int64, subnetCount int64, err error) {
	if b == nil {
		return 0, 0, nil
	}
	if b.store == nil {
		return 0, 0, ErrASNBanWindowStoreNotConfigured
	}
	now := b.now()
	normASN := NormalizeASN(asn)
	normSubnet := NormalizeSubnetCIDR(subnetCIDR, proxyHost)

	var errs []error
	if normASN != "" {
		cnt, countErr := b.store.CountBanEvents(ctx, BuildASNBanWindowKey(normASN), now, b.window)
		if countErr != nil {
			errs = append(errs, countErr)
		} else {
			asnCount = cnt
		}
	}
	if normSubnet != "" {
		cnt, countErr := b.store.CountBanEvents(ctx, BuildSubnetBanWindowKey(normSubnet), now, b.window)
		if countErr != nil {
			errs = append(errs, countErr)
		} else {
			subnetCount = cnt
		}
	}
	return asnCount, subnetCount, errors.Join(errs...)
}

// IsBreakerOpen reports whether the ASN or subnet currently meets or exceeds
// the blast-radius trip threshold within the sliding window.
func (b *ProxyASNCircuitBreaker) IsBreakerOpen(ctx context.Context, asn, subnetCIDR, proxyHost string) (bool, error) {
	if b == nil {
		return false, nil
	}
	asnCount, subnetCount, err := b.CountRecentBans(ctx, asn, subnetCIDR, proxyHost)
	return asnCount >= b.threshold || subnetCount >= b.threshold, err
}

func (b *ProxyASNCircuitBreaker) now() time.Time {
	if b != nil && b.nowFn != nil {
		return b.nowFn()
	}
	return time.Now().UTC()
}

func (b *ProxyASNCircuitBreaker) getEvictor() UpstreamClientEvictor {
	b.mu.RLock()
	evictor := b.evictor
	b.mu.RUnlock()
	return evictor
}

func (b *ProxyASNCircuitBreaker) emitASNBreakerOpen(asn, subnetCIDR string, open bool) {
	if fnPtr := b.asnBreakerOpenHook.Load(); fnPtr != nil && *fnPtr != nil {
		(*fnPtr)(asn, subnetCIDR, open)
	}
	NotifyASNBreakerOpen(asn, subnetCIDR, open)
}

func (b *ProxyASNCircuitBreaker) emitAccountBanEvent(platform, asn, banType string) {
	if fnPtr := b.accountBanEventHook.Load(); fnPtr != nil && *fnPtr != nil {
		(*fnPtr)(platform, asn, banType)
	}
	NotifyAccountBanEvent(platform, asn, banType)
}

func maxInt64(a, b int64) int64 {
	if a >= b {
		return a
	}
	return b
}

func deduplicatePositiveIDs(ids []int64, extra ...int64) []int64 {
	seen := make(map[int64]struct{}, len(ids)+len(extra))
	out := make([]int64, 0, len(ids)+len(extra))
	for _, id := range ids {
		if id <= 0 {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	for _, id := range extra {
		if id <= 0 {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	return out
}
