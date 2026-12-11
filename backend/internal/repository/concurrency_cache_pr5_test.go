//go:build unit

package repository

import (
	"context"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func TestRedisClockCalibrator_CachesOffsetFor30sAndResyncs(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })

	hook := &redisCommandRecorderHook{}
	rdb.AddHook(hook)

	baseLocal := time.Date(2026, time.December, 12, 10, 0, 0, 0, time.UTC)
	serverSkew := 45 * time.Second
	mr.SetTime(baseLocal.Add(serverSkew))

	var localMu sync.Mutex
	currentLocal := baseLocal
	cal := newRedisClockCalibrator(30 * time.Second)
	cal.localNow = func() time.Time {
		localMu.Lock()
		defer localMu.Unlock()
		return currentLocal
	}

	ctx := context.Background()

	// Concurrent cold-start callers must coalesce into a single TIME command.
	const workers = 16
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	times := make(chan time.Time, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			got, err := cal.Now(ctx, rdb)
			if err != nil {
				errs <- err
				return
			}
			times <- got
		}()
	}
	wg.Wait()
	close(errs)
	close(times)
	for err := range errs {
		require.NoError(t, err)
	}
	for got := range times {
		require.WithinDuration(t, baseLocal.Add(serverSkew), got, time.Second)
	}

	cmds := hook.snapshot()
	timeCount := 0
	for _, cmd := range cmds {
		if cmd == "time" {
			timeCount++
		}
	}
	require.Equal(t, 1, timeCount, "cold start must issue exactly 1 TIME command even under concurrency")
	require.InDelta(t, serverSkew.Seconds(), cal.Offset().Seconds(), 1.0)
	require.Equal(t, baseLocal.UnixNano(), cal.LastSyncedUnixNano())

	// Subsequent calls within 30s must issue ZERO TIME commands and advance with local clock.
	hook.reset()
	for _, delta := range []time.Duration{1 * time.Second, 15 * time.Second, 29 * time.Second} {
		localMu.Lock()
		currentLocal = baseLocal.Add(delta)
		localMu.Unlock()

		got, err := cal.Now(ctx, rdb)
		require.NoError(t, err)
		require.WithinDuration(t, baseLocal.Add(delta).Add(serverSkew), got, time.Second)
	}
	require.Empty(t, hook.snapshot(), "hot-path reads within 30s must perform ZERO Redis commands")

	// After 30s elapse, calibrator re-syncs once and picks up updated Redis server offset.
	newSkew := -20 * time.Second
	localMu.Lock()
	currentLocal = baseLocal.Add(30 * time.Second)
	localMu.Unlock()
	mr.SetTime(baseLocal.Add(30 * time.Second).Add(newSkew))

	got, err := cal.Now(ctx, rdb)
	require.NoError(t, err)
	require.WithinDuration(t, baseLocal.Add(30*time.Second).Add(newSkew), got, time.Second)
	require.Equal(t, []string{"time"}, hook.snapshot(), "re-calibration after 30s must issue exactly 1 TIME command")

	// Next read within new 30s window is again zero-Redis.
	hook.reset()
	localMu.Lock()
	currentLocal = baseLocal.Add(40 * time.Second)
	localMu.Unlock()
	got, err = cal.Now(ctx, rdb)
	require.NoError(t, err)
	require.WithinDuration(t, baseLocal.Add(40*time.Second).Add(newSkew), got, time.Second)
	require.Empty(t, hook.snapshot())
}

func TestConcurrencyCache_GetAccountsLoadBatch_ZeroWritesZeroTimeZeroMGet(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })

	hook := &redisCommandRecorderHook{}
	rdb.AddHook(hook)

	const slotTTLMinutes = 15
	cache := NewConcurrencyCache(rdb, slotTTLMinutes, 900)
	ctx := context.Background()

	// Calibrate clock once on cold start so subsequent hot-path calls have zero TIME commands.
	serverNow, err := redisNow(ctx, rdb)
	require.NoError(t, err)
	nowUnix := serverNow.Unix()
	slotTTLSec := int64(slotTTLMinutes * 60)

	// Account 1: 2 active regular slots + 2 expired regular slots + 1 active live lease + 1 expired live lease + 2 waiting.
	// Active concurrency = 2 + 1 = 3, waiting = 2, max = 5 => loadRate = 100.
	require.NoError(t, rdb.ZAdd(ctx, accountSlotKey(1),
		redis.Z{Score: float64(nowUnix - 10), Member: "active-1"},
		redis.Z{Score: float64(nowUnix - 100), Member: "active-2"},
		redis.Z{Score: float64(nowUnix - slotTTLSec), Member: "expired-boundary"},
		redis.Z{Score: float64(nowUnix - slotTTLSec - 30), Member: "expired-old"},
	).Err())
	require.NoError(t, rdb.ZAdd(ctx, liveAccountSlotKey(1),
		redis.Z{Score: float64(nowUnix - 5), Member: "live-active"},
		redis.Z{Score: float64(nowUnix - liveLeaseTTLSeconds), Member: "live-expired-boundary"},
		redis.Z{Score: float64(nowUnix - liveLeaseTTLSeconds - 20), Member: "live-expired-old"},
	).Err())
	require.NoError(t, rdb.Set(ctx, accountWaitKey(1), "2", 0).Err())

	// Account 2: 1 active regular slot, 0 live, 0 waiting, max = 4 => loadRate = 25.
	require.NoError(t, rdb.ZAdd(ctx, accountSlotKey(2),
		redis.Z{Score: float64(nowUnix - 1), Member: "active-a2"},
	).Err())

	// Account 3: only expired slots (should read as 0 concurrency).
	require.NoError(t, rdb.ZAdd(ctx, accountSlotKey(3),
		redis.Z{Score: float64(nowUnix - slotTTLSec - 5), Member: "stale-a3"},
	).Err())

	// Account 4: completely idle (no keys exist).
	accounts := []service.AccountWithConcurrency{
		{ID: 1, MaxConcurrency: 5},
		{ID: 2, MaxConcurrency: 4},
		{ID: 3, MaxConcurrency: 2},
		{ID: 4, MaxConcurrency: 3},
	}

	hook.reset()
	loads, err := cache.GetAccountsLoadBatch(ctx, accounts)
	require.NoError(t, err)

	// Assert Redis command invariants on hot read path.
	cmds := hook.snapshot()
	require.NotEmpty(t, cmds)
	require.LessOrEqual(t, len(cmds), 3*len(accounts), "must issue at most 3N commands (got %d for N=%d)", len(cmds), len(accounts))
	for _, cmd := range cmds {
		require.NotEqual(t, "zremrangebyscore", cmd, "GetAccountsLoadBatch must NEVER issue ZREMRANGEBYSCORE write commands")
		require.NotEqual(t, "time", cmd, "GetAccountsLoadBatch must NEVER issue TIME on calibrated hot path")
		require.NotEqual(t, "mget", cmd, "GetAccountsLoadBatch must NEVER issue cross-slot MGET")
		require.Contains(t, []string{"zcount", "get"}, cmd, "only pure single-key read commands allowed")
	}

	// Verify accurate non-expired counts and load rates.
	require.Len(t, loads, 4)
	require.Equal(t, 3, loads[1].CurrentConcurrency)
	require.Equal(t, 2, loads[1].WaitingCount)
	require.Equal(t, 100, loads[1].LoadRate)

	require.Equal(t, 1, loads[2].CurrentConcurrency)
	require.Equal(t, 0, loads[2].WaitingCount)
	require.Equal(t, 25, loads[2].LoadRate)

	require.Equal(t, 0, loads[3].CurrentConcurrency)
	require.Equal(t, 0, loads[3].WaitingCount)
	require.Equal(t, 0, loads[3].LoadRate)

	require.Equal(t, 0, loads[4].CurrentConcurrency)
	require.Equal(t, 0, loads[4].WaitingCount)
	require.Equal(t, 0, loads[4].LoadRate)

	// Confirm read path did NOT mutate the ZSET (expired members remain untouched for background sweep).
	rawCard, err := rdb.ZCard(ctx, accountSlotKey(1)).Result()
	require.NoError(t, err)
	require.Equal(t, int64(4), rawCard, "read path must not delete expired members from ZSET")

	// Also check GetAccountConcurrencyBatch and GetUsersLoadBatch obey the same pure-read invariant.
	hook.reset()
	concMap, err := cache.GetAccountConcurrencyBatch(ctx, []int64{1, 2, 3, 4})
	require.NoError(t, err)
	require.Equal(t, map[int64]int{1: 3, 2: 1, 3: 0, 4: 0}, concMap)
	for _, cmd := range hook.snapshot() {
		require.Equal(t, "zcount", cmd)
	}

	hook.reset()
	userLoads, err := cache.GetUsersLoadBatch(ctx, []service.UserWithConcurrency{{ID: 10, MaxConcurrency: 2}})
	require.NoError(t, err)
	require.Equal(t, 0, userLoads[10].CurrentConcurrency)
	for _, cmd := range hook.snapshot() {
		require.NotEqual(t, "zremrangebyscore", cmd)
		require.NotEqual(t, "time", cmd)
		require.NotEqual(t, "mget", cmd)
	}
}

func TestConcurrencyCache_AntigravityImageSlot_AtomicLimitOneAndIsolation(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })

	hook := &redisCommandRecorderHook{}
	rdb.AddHook(hook)

	regular := NewConcurrencyCache(rdb, 15, 900)
	imgCache, ok := regular.(service.AntigravityImageConcurrencyCache)
	require.True(t, ok, "concurrencyCache must implement service.AntigravityImageConcurrencyCache")

	ctx := context.Background()
	const accountID int64 = 777

	// Warm calibrated clock once.
	_, err := redisNow(ctx, rdb)
	require.NoError(t, err)

	// Regular account slot must NOT block dedicated image slot.
	regOK, err := regular.AcquireAccountSlot(ctx, accountID, 1, "req-regular")
	require.NoError(t, err)
	require.True(t, regOK)

	// Default maxConcurrency (<= 0) enforces limit 1 on concurrency:ag_img:{accountID}.
	acquired, err := imgCache.AcquireAccountImageSlot(ctx, accountID, 0, "img-req-1")
	require.NoError(t, err)
	require.True(t, acquired)

	// Exact Redis key format check.
	expectedKey := "concurrency:ag_img:777"
	require.True(t, mr.Exists(expectedKey), "expected Redis key %s", expectedKey)
	ttl := mr.TTL(expectedKey)
	require.Greater(t, ttl, 14*time.Minute)

	// Second distinct request is rejected atomically.
	acquired2, err := imgCache.AcquireAccountImageSlot(ctx, accountID, 1, "img-req-2")
	require.NoError(t, err)
	require.False(t, acquired2)

	// Same requestID retry refreshes slot idempotently.
	refreshed, err := imgCache.AcquireAccountImageSlot(ctx, accountID, 1, "img-req-1")
	require.NoError(t, err)
	require.True(t, refreshed)

	// GetAccountImageConcurrency is a pure read with zero TIME and zero ZREMRANGEBYSCORE.
	hook.reset()
	count, err := imgCache.GetAccountImageConcurrency(ctx, accountID)
	require.NoError(t, err)
	require.Equal(t, 1, count)
	require.Equal(t, []string{"zcount"}, hook.snapshot())

	// Release frees the slot for the next request.
	require.NoError(t, imgCache.ReleaseAccountImageSlot(ctx, accountID, "img-req-1"))
	count, err = imgCache.GetAccountImageConcurrency(ctx, accountID)
	require.NoError(t, err)
	require.Equal(t, 0, count)

	// Concurrent race across 12 goroutines must admit exactly 1 winner under limit 1.
	const contenders = 12
	var winners atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < contenders; i++ {
		wg.Add(1)
		reqID := "race-img-" + strconv.Itoa(i)
		go func(id string) {
			defer wg.Done()
			won, err := imgCache.AcquireAccountImageSlot(ctx, accountID, 1, id)
			require.NoError(t, err)
			if won {
				winners.Add(1)
			}
		}(reqID)
	}
	wg.Wait()
	require.Equal(t, int32(1), winners.Load(), "atomic Lua script must enforce limit=1 under concurrency")
}
