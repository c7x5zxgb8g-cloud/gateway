//go:build unit

package repository

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func TestASNBanWindowStore_RedisClusterSingleKeyLuaFormat(t *testing.T) {
	scripts := map[string]string{
		"record": asnBanWindowRecordLua,
		"count":  asnBanWindowCountLua,
	}

	for name, src := range scripts {
		t.Run(name, func(t *testing.T) {
			require.Contains(t, src, "KEYS[1]", "Lua script %s must address KEYS[1]", name)
			require.NotContains(t, src, "KEYS[2]", "Lua script %s must be single-key for Redis Cluster", name)
			require.NotContains(t, src, "MGET", "Lua script %s must not use cross-slot MGET", name)
			require.NotContains(t, src, "MSET", "Lua script %s must not use cross-slot MSET", name)
			require.NotContains(t, src, "SCAN", "Lua script %s must not use SCAN", name)
		})
	}

	require.Contains(t, asnBanWindowRecordLua, "ZADD")
	require.Contains(t, asnBanWindowRecordLua, "ZREMRANGEBYSCORE")
	require.Contains(t, asnBanWindowRecordLua, "EXPIRE")
	require.Contains(t, asnBanWindowRecordLua, "ZCARD")

	require.Equal(t, "sub2api:risk:ban_win:asn:AS15169", service.BuildASNBanWindowKey("as15169"))
	require.Equal(t, "sub2api:risk:ban_win:subnet:203.0.113.0/24", service.BuildSubnetBanWindowKey("203.0.113.42/24"))
	require.True(t, strings.HasPrefix(service.BuildASNBanWindowKey("AS15169"), "sub2api:risk:ban_win:asn:"))
	require.True(t, strings.HasPrefix(service.BuildSubnetBanWindowKey("203.0.113.0/24"), "sub2api:risk:ban_win:subnet:"))
}

func TestASNBanWindowStore_RedisMiniredisSlidingWindowAndTTL(t *testing.T) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })

	store := NewASNBanWindowStore(client)
	ctx := context.Background()
	base := time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC)

	asnKey := service.BuildASNBanWindowKey("AS15169")
	subnetKey := service.BuildSubnetBanWindowKey("203.0.113.0/24")
	require.Equal(t, "sub2api:risk:ban_win:asn:AS15169", asnKey)
	require.Equal(t, "sub2api:risk:ban_win:subnet:203.0.113.0/24", subnetKey)

	// Invalid key prefix rejected.
	_, err := store.RecordBanEvent(ctx, "wrong:prefix:AS15169", 1, base, service.ASNBlastRadiusWindow)
	require.Error(t, err)
	_, err = store.CountBanEvents(ctx, "wrong:prefix:AS15169", base, service.ASNBlastRadiusWindow)
	require.Error(t, err)

	// Same accountID repeated 3 times deduplicates to 1 in the ZSET.
	for i := 0; i < 3; i++ {
		cnt, recErr := store.RecordBanEvent(ctx, asnKey, 101, base.Add(time.Duration(i)*time.Minute), service.ASNBlastRadiusWindow)
		require.NoError(t, recErr)
		require.Equal(t, int64(1), cnt)
	}

	// TTL must be set to 900s (15m).
	ttl := mr.TTL(asnKey)
	require.Greater(t, ttl, 14*time.Minute)
	require.LessOrEqual(t, ttl, 15*time.Minute)

	// 2nd and 3rd distinct accounts within 15m increment count to 2 and 3.
	cnt, err := store.RecordBanEvent(ctx, asnKey, 102, base.Add(5*time.Minute), service.ASNBlastRadiusWindow)
	require.NoError(t, err)
	require.Equal(t, int64(2), cnt)

	cnt, err = store.RecordBanEvent(ctx, asnKey, 103, base.Add(10*time.Minute), service.ASNBlastRadiusWindow)
	require.NoError(t, err)
	require.Equal(t, int64(3), cnt)

	// Subnet key is completely independent (single-key isolation).
	cnt, err = store.RecordBanEvent(ctx, subnetKey, 101, base.Add(10*time.Minute), service.ASNBlastRadiusWindow)
	require.NoError(t, err)
	require.Equal(t, int64(1), cnt)

	// Advancing past 15m from account 101's last event (t=2m) prunes account 101 at t=18m.
	// Remaining accounts are 102 (t=5m) and 103 (t=10m) => count 2.
	cnt, err = store.CountBanEvents(ctx, asnKey, base.Add(18*time.Minute), service.ASNBlastRadiusWindow)
	require.NoError(t, err)
	require.Equal(t, int64(2), cnt)

	// Advancing past 15m from all events (t=30m) prunes all entries => count 0.
	cnt, err = store.CountBanEvents(ctx, asnKey, base.Add(30*time.Minute), service.ASNBlastRadiusWindow)
	require.NoError(t, err)
	require.Equal(t, int64(0), cnt)
}

func TestASNBanWindowStore_InMemoryFallbackParity(t *testing.T) {
	// NewASNBanWindowStore(nil) must return the in-memory fallback.
	store := NewASNBanWindowStore(nil)
	ctx := context.Background()
	base := time.Date(2026, 12, 12, 16, 0, 0, 0, time.UTC)
	asnKey := service.BuildASNBanWindowKey("AS7018")

	// Rejects non-sub2api:risk: keys and invalid account IDs.
	_, err := store.RecordBanEvent(ctx, "invalid:key", 1, base, service.ASNBlastRadiusWindow)
	require.Error(t, err)
	_, err = store.RecordBanEvent(ctx, asnKey, 0, base, service.ASNBlastRadiusWindow)
	require.Error(t, err)

	// Deduplicates same accountID.
	for i := 0; i < 3; i++ {
		cnt, recErr := store.RecordBanEvent(ctx, asnKey, 55, base.Add(time.Duration(i)*time.Minute), service.ASNBlastRadiusWindow)
		require.NoError(t, recErr)
		require.Equal(t, int64(1), cnt)
	}

	// Counts distinct accounts and prunes expired (>15m) ones.
	cnt, err := store.RecordBanEvent(ctx, asnKey, 56, base.Add(6*time.Minute), service.ASNBlastRadiusWindow)
	require.NoError(t, err)
	require.Equal(t, int64(2), cnt)

	cnt, err = store.RecordBanEvent(ctx, asnKey, 57, base.Add(12*time.Minute), service.ASNBlastRadiusWindow)
	require.NoError(t, err)
	require.Equal(t, int64(3), cnt)

	// At t=18m, account 55 (last seen at t=2m) is pruned -> 2 remain.
	cnt, err = store.CountBanEvents(ctx, asnKey, base.Add(18*time.Minute), service.ASNBlastRadiusWindow)
	require.NoError(t, err)
	require.Equal(t, int64(2), cnt)

	// Concurrent safety under -race.
	var wg sync.WaitGroup
	for i := int64(100); i < 120; i++ {
		wg.Add(1)
		go func(id int64) {
			defer wg.Done()
			_, recErr := store.RecordBanEvent(ctx, asnKey, id, base.Add(20*time.Minute), service.ASNBlastRadiusWindow)
			require.NoError(t, recErr)
		}(i)
	}
	wg.Wait()
}

type testASNProxyQuarantineRepo struct {
	quarantinedASN    string
	quarantinedSubnet string
	quarantinedReason string
	returnProxyIDs    []int64
}

func (r *testASNProxyQuarantineRepo) QuarantineProxiesByASNOrSubnet(
	_ context.Context,
	asn, subnetCIDR, reason string,
	_ *time.Time,
) ([]int64, error) {
	r.quarantinedASN = asn
	r.quarantinedSubnet = subnetCIDR
	r.quarantinedReason = reason
	return r.returnProxyIDs, nil
}

type testASNAccountQuarantineRepo struct {
	proxyIDs         []int64
	reason           string
	returnAccountIDs []int64
}

func (r *testASNAccountQuarantineRepo) BulkQuarantineByProxyIDs(
	_ context.Context,
	proxyIDs []int64,
	reason string,
) ([]int64, error) {
	r.proxyIDs = proxyIDs
	r.reason = reason
	return r.returnAccountIDs, nil
}

func TestASNBanWindowStore_RedisEndToEndWithCircuitBreaker(t *testing.T) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })

	store := NewASNBanWindowStore(client)
	proxyRepo := &testASNProxyQuarantineRepo{returnProxyIDs: []int64{401, 402}}
	accountRepo := &testASNAccountQuarantineRepo{returnAccountIDs: []int64{9001, 9002}}

	breaker := service.NewProxyASNCircuitBreaker(store, proxyRepo, accountRepo)
	ctx := context.Background()
	base := time.Date(2026, 12, 12, 17, 0, 0, 0, time.UTC)

	for i, accID := range []int64{8001, 8002, 8003} {
		res, err := breaker.RecordUpstreamBan(ctx, service.ASNBanInput{
			AccountID:  accID,
			Platform:   service.PlatformAntigravity,
			BanType:    service.ASNBanTypeTOSViolation,
			ASN:        "AS13335",
			ProxyHost:  "198.51.100.77",
			OccurredAt: base.Add(time.Duration(i*2) * time.Minute),
		})
		require.NoError(t, err)
		if i < 2 {
			require.False(t, res.Tripped)
		} else {
			require.True(t, res.Tripped)
			require.Equal(t, service.ASNTriggerScopeBoth, res.TriggeredBy)
			require.Equal(t, int64(3), res.DistinctAccountCount)
			require.Equal(t, []int64{401, 402}, res.QuarantinedProxyIDs)
			require.Equal(t, []int64{9001, 9002}, res.QuarantinedAccountIDs)
		}
	}

	require.Equal(t, "AS13335", proxyRepo.quarantinedASN)
	require.Equal(t, "198.51.100.0/24", proxyRepo.quarantinedSubnet)
	require.Equal(t, service.ASNBlastRadiusQuarantineReason, proxyRepo.quarantinedReason)
	require.Equal(t, []int64{401, 402}, accountRepo.proxyIDs)

	// Verify exact keys stored in Redis (and no unexpected keys).
	require.True(t, mr.Exists("sub2api:risk:ban_win:asn:AS13335"))
	require.True(t, mr.Exists("sub2api:risk:ban_win:subnet:198.51.100.0/24"))
	require.ElementsMatch(t, []string{
		"sub2api:risk:ban_win:asn:AS13335",
		"sub2api:risk:ban_win:subnet:198.51.100.0/24",
	}, mr.Keys())
}
