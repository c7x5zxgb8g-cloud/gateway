//go:build unit

package service

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type stubASNBanWindowStore struct {
	mu           sync.Mutex
	buckets      map[string]map[int64]int64
	recordedKeys []string
}

func newStubASNBanWindowStore() *stubASNBanWindowStore {
	return &stubASNBanWindowStore{
		buckets: make(map[string]map[int64]int64),
	}
}

func (s *stubASNBanWindowStore) RecordBanEvent(
	_ context.Context,
	key string,
	accountID int64,
	now time.Time,
	window time.Duration,
) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.recordedKeys = append(s.recordedKeys, key)
	if window <= 0 {
		window = ASNBlastRadiusWindow
	}
	nowUnix := now.Unix()
	cutoff := nowUnix - int64(window/time.Second)

	bucket := s.buckets[key]
	if bucket == nil {
		bucket = make(map[int64]int64)
		s.buckets[key] = bucket
	}
	bucket[accountID] = nowUnix
	for id, ts := range bucket {
		if ts <= cutoff {
			delete(bucket, id)
		}
	}
	return int64(len(bucket)), nil
}

func (s *stubASNBanWindowStore) CountBanEvents(
	_ context.Context,
	key string,
	now time.Time,
	window time.Duration,
) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if window <= 0 {
		window = ASNBlastRadiusWindow
	}
	cutoff := now.Unix() - int64(window/time.Second)
	bucket := s.buckets[key]
	for id, ts := range bucket {
		if ts <= cutoff {
			delete(bucket, id)
		}
	}
	return int64(len(bucket)), nil
}

func (s *stubASNBanWindowStore) keysSnapshot() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, len(s.recordedKeys))
	copy(out, s.recordedKeys)
	return out
}

type quarantineProxyCall struct {
	asn        string
	subnetCIDR string
	reason     string
	until      *time.Time
}

type stubASNProxyQuarantineRepo struct {
	mu       sync.Mutex
	calls    []quarantineProxyCall
	returnID []int64
	err      error
}

func (r *stubASNProxyQuarantineRepo) QuarantineProxiesByASNOrSubnet(
	_ context.Context,
	asn, subnetCIDR, reason string,
	until *time.Time,
) ([]int64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, quarantineProxyCall{
		asn:        asn,
		subnetCIDR: subnetCIDR,
		reason:     reason,
		until:      until,
	})
	if r.err != nil {
		return nil, r.err
	}
	out := make([]int64, len(r.returnID))
	copy(out, r.returnID)
	return out, nil
}

type bulkQuarantineCall struct {
	proxyIDs []int64
	reason   string
}

type stubASNAccountQuarantineRepo struct {
	mu       sync.Mutex
	calls    []bulkQuarantineCall
	returnID []int64
	err      error
}

func (r *stubASNAccountQuarantineRepo) BulkQuarantineByProxyIDs(
	_ context.Context,
	proxyIDs []int64,
	reason string,
) ([]int64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	copied := make([]int64, len(proxyIDs))
	copy(copied, proxyIDs)
	r.calls = append(r.calls, bulkQuarantineCall{
		proxyIDs: copied,
		reason:   reason,
	})
	if r.err != nil {
		return nil, r.err
	}
	out := make([]int64, len(r.returnID))
	copy(out, r.returnID)
	return out, nil
}

type stubUpstreamClientEvictor struct {
	mu      sync.Mutex
	evicted []int64
}

func (e *stubUpstreamClientEvictor) EvictAccountClient(accountID int64) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.evicted = append(e.evicted, accountID)
}

func (e *stubUpstreamClientEvictor) snapshot() []int64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]int64, len(e.evicted))
	copy(out, e.evicted)
	return out
}

func TestNormalizeSubnetCIDR(t *testing.T) {
	tests := []struct {
		name      string
		rawSubnet string
		proxyHost string
		want      string
	}{
		{
			name:      "explicit ipv4 cidr normalized to masked network",
			rawSubnet: "203.0.113.42/24",
			proxyHost: "10.0.0.1",
			want:      "203.0.113.0/24",
		},
		{
			name:      "explicit ipv6 cidr normalized",
			rawSubnet: "2001:0db8:0000:0001::1234/64",
			proxyHost: "",
			want:      "2001:db8:0:1::/64",
		},
		{
			name:      "explicit bare ipv4 in raw subnet normalized to /24",
			rawSubnet: "198.51.100.77",
			proxyHost: "",
			want:      "198.51.100.0/24",
		},
		{
			name:      "empty raw subnet auto-derives ipv4 /24 from proxy host",
			rawSubnet: "",
			proxyHost: "203.0.113.88",
			want:      "203.0.113.0/24",
		},
		{
			name:      "proxy host with port strips port and derives /24",
			rawSubnet: "",
			proxyHost: "203.0.113.88:1080",
			want:      "203.0.113.0/24",
		},
		{
			name:      "ipv4-mapped ipv6 host unmapped to ipv4 /24",
			rawSubnet: "",
			proxyHost: "::ffff:198.51.100.99",
			want:      "198.51.100.0/24",
		},
		{
			name:      "ipv6 proxy host auto-derives /64",
			rawSubnet: "",
			proxyHost: "2001:db8:abcd:12::99",
			want:      "2001:db8:abcd:12::/64",
		},
		{
			name:      "bracketed ipv6 proxy host with port derives /64",
			rawSubnet: "",
			proxyHost: "[2001:db8:abcd:12::99]:8080",
			want:      "2001:db8:abcd:12::/64",
		},
		{
			name:      "hostname without ip returns empty",
			rawSubnet: "",
			proxyHost: "proxy-us-1.example.com",
			want:      "",
		},
		{
			name:      "both empty returns empty",
			rawSubnet: "   ",
			proxyHost: "   ",
			want:      "",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := NormalizeSubnetCIDR(tc.rawSubnet, tc.proxyHost)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestProxyASNCircuitBreaker_SlidingWindowDeduplication(t *testing.T) {
	ctx := context.Background()
	base := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)

	store := newStubASNBanWindowStore()
	proxyRepo := &stubASNProxyQuarantineRepo{returnID: []int64{10, 11}}
	accountRepo := &stubASNAccountQuarantineRepo{returnID: []int64{101, 102}}
	evictor := &stubUpstreamClientEvictor{}

	breaker := NewProxyASNCircuitBreaker(store, proxyRepo, accountRepo, WithASNBreakerEvictor(evictor))

	var openEvents int
	var banEvents int
	breaker.SetASNBreakerOpenHook(func(asn, subnetCIDR string, open bool) {
		openEvents++
	})
	breaker.SetAccountBanEventHook(func(platform, asn, banType string) {
		banEvents++
	})

	// Same accountID firing 3 times within 15 minutes must NOT trip the breaker.
	for i := 0; i < 3; i++ {
		res, err := breaker.RecordUpstreamBan(ctx, ASNBanInput{
			AccountID:  42,
			Platform:   PlatformAntigravity,
			BanType:    ASNBanTypeTOSViolation,
			ASN:        "AS15169",
			SubnetCIDR: "203.0.113.0/24",
			OccurredAt: base.Add(time.Duration(i) * time.Minute),
		})
		require.NoError(t, err)
		require.False(t, res.Ignored)
		require.False(t, res.Tripped, "same account repeated ban must not trip breaker")
		require.Equal(t, int64(1), res.ASNCount)
		require.Equal(t, int64(1), res.SubnetCount)
		require.Equal(t, int64(1), res.DistinctAccountCount)
	}

	require.Equal(t, 3, banEvents)
	require.Equal(t, 0, openEvents)
	require.Empty(t, proxyRepo.calls)
	require.Empty(t, accountRepo.calls)
	require.Empty(t, evictor.snapshot())
}

func TestProxyASNCircuitBreaker_ASNTripQuarantinesAndEvicts(t *testing.T) {
	ctx := context.Background()
	base := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)
	now := base

	store := newStubASNBanWindowStore()
	proxyRepo := &stubASNProxyQuarantineRepo{returnID: []int64{501, 502, 503}}
	accountRepo := &stubASNAccountQuarantineRepo{returnID: []int64{2001, 2002}}
	evictor := &stubUpstreamClientEvictor{}

	breaker := NewProxyASNCircuitBreaker(
		store,
		proxyRepo,
		accountRepo,
		WithASNBreakerClock(func() time.Time { return now }),
		WithASNBreakerEvictor(evictor),
	)

	type openHookCall struct {
		asn    string
		subnet string
		open   bool
	}
	type banHookCall struct {
		platform string
		asn      string
		banType  string
	}
	var openCalls []openHookCall
	var banCalls []banHookCall

	breaker.SetASNBreakerOpenHook(func(asn, subnetCIDR string, open bool) {
		openCalls = append(openCalls, openHookCall{asn: asn, subnet: subnetCIDR, open: open})
	})
	breaker.SetAccountBanEventHook(func(platform, asn, banType string) {
		banCalls = append(banCalls, banHookCall{platform: platform, asn: asn, banType: banType})
	})

	// 3 distinct accounts on the same ASN across 3 different /24 subnets.
	// Only the ASN counter reaches 3, while each /24 subnet counter stays at 1.
	inputs := []ASNBanInput{
		{
			AccountID:  1001,
			Platform:   PlatformAntigravity,
			BanType:    "tos_violation",
			ASN:        "as7018",
			ProxyHost:  "198.51.100.10",
			OccurredAt: base,
		},
		{
			AccountID:  1002,
			Platform:   PlatformAntigravity,
			BanType:    ASNBanTypeValidationRequired,
			ASN:        "AS7018",
			ProxyHost:  "198.51.101.20",
			OccurredAt: base.Add(4 * time.Minute),
		},
		{
			AccountID:  1003,
			Platform:   PlatformAntigravity,
			BanType:    ASNBanTypeTOSViolation,
			ASN:        "AS7018",
			ProxyHost:  "198.51.102.30",
			OccurredAt: base.Add(9 * time.Minute),
		},
	}

	res1, err := breaker.RecordUpstreamBan(ctx, inputs[0])
	require.NoError(t, err)
	require.False(t, res1.Tripped)
	require.Equal(t, int64(1), res1.ASNCount)

	res2, err := breaker.RecordUpstreamBan(ctx, inputs[1])
	require.NoError(t, err)
	require.False(t, res2.Tripped)
	require.Equal(t, int64(2), res2.ASNCount)

	now = base.Add(9 * time.Minute)
	res3, err := breaker.RecordUpstreamBan(ctx, inputs[2])
	require.NoError(t, err)
	require.True(t, res3.Tripped)
	require.Equal(t, ASNTriggerScopeASN, res3.TriggeredBy)
	require.Equal(t, "AS7018", res3.ASN)
	require.Equal(t, "198.51.102.0/24", res3.SubnetCIDR)
	require.Equal(t, int64(3), res3.ASNCount)
	require.Equal(t, int64(1), res3.SubnetCount)
	require.Equal(t, int64(3), res3.DistinctAccountCount)
	require.Equal(t, []int64{501, 502, 503}, res3.QuarantinedProxyIDs)
	require.Equal(t, []int64{2001, 2002}, res3.QuarantinedAccountIDs)

	// Proxy quarantine invoked with ASN only (subnet did not trip).
	require.Len(t, proxyRepo.calls, 1)
	require.Equal(t, "AS7018", proxyRepo.calls[0].asn)
	require.Equal(t, "", proxyRepo.calls[0].subnetCIDR)
	require.Equal(t, ASNBlastRadiusQuarantineReason, proxyRepo.calls[0].reason)
	require.Nil(t, proxyRepo.calls[0].until)

	// Remaining active accounts on quarantined proxies were bulk-quarantined.
	require.Len(t, accountRepo.calls, 1)
	require.Equal(t, []int64{501, 502, 503}, accountRepo.calls[0].proxyIDs)
	require.Equal(t, ASNBlastRadiusQuarantineReason, accountRepo.calls[0].reason)

	// Evictor called for all quarantined accounts plus the triggering account (deduped).
	require.Equal(t, []int64{2001, 2002, 1003}, evictor.snapshot())
	require.Equal(t, []int64{2001, 2002, 1003}, res3.EvictedAccountIDs)

	// Metric hooks fired accurately.
	require.Len(t, banCalls, 3)
	require.Equal(t, banHookCall{platform: PlatformAntigravity, asn: "AS7018", banType: ASNBanTypeTOSViolation}, banCalls[0])
	require.Equal(t, banHookCall{platform: PlatformAntigravity, asn: "AS7018", banType: ASNBanTypeValidationRequired}, banCalls[1])
	require.Equal(t, banHookCall{platform: PlatformAntigravity, asn: "AS7018", banType: ASNBanTypeTOSViolation}, banCalls[2])

	require.Len(t, openCalls, 1)
	require.Equal(t, openHookCall{asn: "AS7018", subnet: "", open: true}, openCalls[0])

	// Breaker open query reports true.
	open, err := breaker.IsBreakerOpen(ctx, "AS7018", "", "")
	require.NoError(t, err)
	require.True(t, open)

	// Verify Redis Cluster key formats used.
	keys := store.keysSnapshot()
	require.Contains(t, keys, "sub2api:risk:ban_win:asn:AS7018")
	require.Contains(t, keys, "sub2api:risk:ban_win:subnet:198.51.100.0/24")
	require.Contains(t, keys, "sub2api:risk:ban_win:subnet:198.51.101.0/24")
	require.Contains(t, keys, "sub2api:risk:ban_win:subnet:198.51.102.0/24")
	for _, k := range keys {
		require.True(t, strings.HasPrefix(k, ASNRiskKeyPrefix), "unexpected key prefix: %s", k)
	}
}

func TestProxyASNCircuitBreaker_AutoDerivedIPv4SubnetTrip(t *testing.T) {
	ctx := context.Background()
	base := time.Date(2026, 12, 12, 11, 0, 0, 0, time.UTC)

	store := newStubASNBanWindowStore()
	proxyRepo := &stubASNProxyQuarantineRepo{returnID: []int64{701, 702}}
	accountRepo := &stubASNAccountQuarantineRepo{returnID: []int64{3001, 3003}}
	evictor := &stubUpstreamClientEvictor{}

	breaker := NewProxyASNCircuitBreaker(store, proxyRepo, accountRepo, WithASNBreakerEvictor(evictor))

	var hookASN, hookSubnet string
	var hookOpen bool
	breaker.SetASNBreakerOpenHook(func(asn, subnetCIDR string, open bool) {
		hookASN = asn
		hookSubnet = subnetCIDR
		hookOpen = open
	})

	// Empty ASN and empty SubnetCIDR — only ProxyHost IPs in the same /24.
	hosts := []string{"203.0.113.11", "203.0.113.42:8080", "203.0.113.250"}
	accountIDs := []int64{3001, 3002, 3003}

	var lastRes *ASNBreakerResult
	for i := range hosts {
		res, err := breaker.RecordUpstreamBan(ctx, ASNBanInput{
			AccountID:  accountIDs[i],
			Platform:   PlatformAntigravity,
			BanType:    ASNBanTypeValidationRequired,
			ProxyHost:  hosts[i],
			OccurredAt: base.Add(time.Duration(i*3) * time.Minute),
		})
		require.NoError(t, err)
		lastRes = res
		if i < 2 {
			require.False(t, res.Tripped)
		}
	}

	require.True(t, lastRes.Tripped)
	require.Equal(t, ASNTriggerScopeSubnet, lastRes.TriggeredBy)
	require.Equal(t, "", lastRes.ASN)
	require.Equal(t, "203.0.113.0/24", lastRes.SubnetCIDR)
	require.Equal(t, int64(3), lastRes.SubnetCount)
	require.Equal(t, int64(3), lastRes.DistinctAccountCount)

	require.Len(t, proxyRepo.calls, 1)
	require.Equal(t, "", proxyRepo.calls[0].asn)
	require.Equal(t, "203.0.113.0/24", proxyRepo.calls[0].subnetCIDR)
	require.Equal(t, ASNBlastRadiusQuarantineReason, proxyRepo.calls[0].reason)

	require.Len(t, accountRepo.calls, 1)
	require.Equal(t, []int64{701, 702}, accountRepo.calls[0].proxyIDs)

	// 3003 appears in both QuarantinedAccountIDs and input.AccountID -> evicted once.
	require.Equal(t, []int64{3001, 3003}, evictor.snapshot())

	require.Equal(t, "", hookASN)
	require.Equal(t, "203.0.113.0/24", hookSubnet)
	require.True(t, hookOpen)
}

func TestProxyASNCircuitBreaker_OldEventsPrunedDoNotTrip(t *testing.T) {
	ctx := context.Background()
	base := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)

	store := newStubASNBanWindowStore()
	proxyRepo := &stubASNProxyQuarantineRepo{returnID: []int64{801}}
	accountRepo := &stubASNAccountQuarantineRepo{returnID: []int64{4001}}

	breaker := NewProxyASNCircuitBreaker(store, proxyRepo, accountRepo)

	// Account 1 banned at t=0m, Account 2 banned at t=2m.
	res, err := breaker.RecordUpstreamBan(ctx, ASNBanInput{
		AccountID:  1,
		Platform:   PlatformAntigravity,
		BanType:    ASNBanTypeTOSViolation,
		ASN:        "AS64512",
		OccurredAt: base,
	})
	require.NoError(t, err)
	require.False(t, res.Tripped)
	require.Equal(t, int64(1), res.ASNCount)

	res, err = breaker.RecordUpstreamBan(ctx, ASNBanInput{
		AccountID:  2,
		Platform:   PlatformAntigravity,
		BanType:    ASNBanTypeTOSViolation,
		ASN:        "AS64512",
		OccurredAt: base.Add(2 * time.Minute),
	})
	require.NoError(t, err)
	require.False(t, res.Tripped)
	require.Equal(t, int64(2), res.ASNCount)

	// Account 3 banned at t=16m -> Account 1 (>15m ago) is pruned, count stays 2.
	res, err = breaker.RecordUpstreamBan(ctx, ASNBanInput{
		AccountID:  3,
		Platform:   PlatformAntigravity,
		BanType:    ASNBanTypeTOSViolation,
		ASN:        "AS64512",
		OccurredAt: base.Add(16 * time.Minute),
	})
	require.NoError(t, err)
	require.False(t, res.Tripped)
	require.Equal(t, int64(2), res.ASNCount)
	require.Empty(t, proxyRepo.calls)

	// Account 4 banned at t=18m -> Account 2 (>15m ago) is pruned, count stays 2.
	res, err = breaker.RecordUpstreamBan(ctx, ASNBanInput{
		AccountID:  4,
		Platform:   PlatformAntigravity,
		BanType:    ASNBanTypeTOSViolation,
		ASN:        "AS64512",
		OccurredAt: base.Add(18 * time.Minute),
	})
	require.NoError(t, err)
	require.False(t, res.Tripped)
	require.Equal(t, int64(2), res.ASNCount)
	require.Empty(t, proxyRepo.calls)

	// Account 5 banned at t=19m -> Accounts 3, 4, 5 are all within 15m -> trips!
	res, err = breaker.RecordUpstreamBan(ctx, ASNBanInput{
		AccountID:  5,
		Platform:   PlatformAntigravity,
		BanType:    ASNBanTypeTOSViolation,
		ASN:        "AS64512",
		OccurredAt: base.Add(19 * time.Minute),
	})
	require.NoError(t, err)
	require.True(t, res.Tripped)
	require.Equal(t, int64(3), res.ASNCount)
	require.Len(t, proxyRepo.calls, 1)
}

func TestProxyASNCircuitBreaker_IgnoresNonBanReasons(t *testing.T) {
	ctx := context.Background()
	base := time.Date(2026, 12, 12, 13, 0, 0, 0, time.UTC)

	store := newStubASNBanWindowStore()
	proxyRepo := &stubASNProxyQuarantineRepo{returnID: []int64{901}}
	accountRepo := &stubASNAccountQuarantineRepo{returnID: []int64{5001}}

	breaker := NewProxyASNCircuitBreaker(store, proxyRepo, accountRepo)

	var banHookCalls int
	breaker.SetAccountBanEventHook(func(platform, asn, banType string) {
		banHookCalls++
	})

	ignoredReasons := []string{
		"",
		"429",
		"rate_limit",
		"RESOURCE_EXHAUSTED",
		"region_403",
		"forbidden",
		"500",
		"502",
		"503",
		"timeout",
	}

	for i, reason := range ignoredReasons {
		res, err := breaker.RecordUpstreamBan(ctx, ASNBanInput{
			AccountID:  int64(100 + i),
			Platform:   PlatformAntigravity,
			BanType:    reason,
			ASN:        "AS15169",
			SubnetCIDR: "203.0.113.0/24",
			OccurredAt: base.Add(time.Duration(i) * time.Second),
		})
		require.NoError(t, err)
		require.True(t, res.Ignored, "reason %q must be ignored", reason)
		require.False(t, res.Tripped, "reason %q must not trip breaker", reason)
	}

	require.Equal(t, 0, banHookCalls)
	require.Empty(t, store.keysSnapshot())
	require.Empty(t, proxyRepo.calls)
	require.Empty(t, accountRepo.calls)
}

func TestProxyASNCircuitBreaker_ConcurrentRaceSafe(t *testing.T) {
	ctx := context.Background()
	base := time.Date(2026, 12, 12, 14, 0, 0, 0, time.UTC)

	store := newStubASNBanWindowStore()
	proxyRepo := &stubASNProxyQuarantineRepo{returnID: []int64{1001}}
	accountRepo := &stubASNAccountQuarantineRepo{returnID: []int64{6001}}
	evictor := &stubUpstreamClientEvictor{}

	breaker := NewProxyASNCircuitBreaker(store, proxyRepo, accountRepo, WithASNBreakerEvictor(evictor))

	var wg sync.WaitGroup
	for i := int64(1); i <= 12; i++ {
		wg.Add(1)
		go func(id int64) {
			defer wg.Done()
			_, err := breaker.RecordUpstreamBan(ctx, ASNBanInput{
				AccountID:  id,
				Platform:   PlatformAntigravity,
				BanType:    ASNBanTypeTOSViolation,
				ASN:        "AS65001",
				ProxyHost:  "198.51.100.5",
				OccurredAt: base.Add(time.Duration(id) * time.Second),
			})
			require.NoError(t, err)
		}(i)
	}
	wg.Wait()

	require.NotEmpty(t, proxyRepo.calls)
	require.NotEmpty(t, evictor.snapshot())
}
