//go:build unit

package repository

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func TestRPMCache_BucketRPMAndCalibratedClock_ZeroTimeZeroMGet(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })

	hook := &redisCommandRecorderHook{}
	rdb.AddHook(hook)

	rpm := NewRPMCache(rdb)
	bucketRPM, ok := rpm.(service.BucketRPMCache)
	require.True(t, ok, "RPMCacheImpl must implement service.BucketRPMCache")

	ctx := context.Background()

	// Warm calibrated clock once on cold start.
	serverNow, err := redisNow(ctx, rdb)
	require.NoError(t, err)
	minuteTS := serverNow.Unix() / 60

	// Reset command recorder to verify hot-path commands after calibration.
	hook.reset()

	// Increment bucket-scoped RPM for multiple accounts and buckets.
	c1, err := bucketRPM.IncrementBucketRPM(ctx, 101, service.AntigravityBucketClaude)
	require.NoError(t, err)
	require.Equal(t, int64(1), c1)

	c2, err := bucketRPM.IncrementBucketRPM(ctx, 101, service.AntigravityBucketClaude)
	require.NoError(t, err)
	require.Equal(t, int64(2), c2)

	c3, err := bucketRPM.IncrementBucketRPM(ctx, 101, service.AntigravityBucketGeminiPro)
	require.NoError(t, err)
	require.Equal(t, int64(1), c3)

	c4, err := bucketRPM.IncrementBucketRPM(ctx, 102, service.AntigravityBucketClaude)
	require.NoError(t, err)
	require.Equal(t, int64(1), c4)

	// Verify zero TIME commands were issued by IncrementBucketRPM.
	for _, cmd := range hook.snapshot() {
		require.NotEqual(t, "time", cmd, "IncrementBucketRPM must not call TIME on calibrated hot path")
	}

	// Verify exact Redis key format rpm:{accountID}:{bucket}:{minuteTS} and ~120s TTL.
	expectedClaudeKey := fmt.Sprintf("rpm:101:%s:%d", service.AntigravityBucketClaude, minuteTS)
	expectedGeminiKey := fmt.Sprintf("rpm:101:%s:%d", service.AntigravityBucketGeminiPro, minuteTS)
	require.True(t, mr.Exists(expectedClaudeKey), "expected key %s", expectedClaudeKey)
	require.True(t, mr.Exists(expectedGeminiKey), "expected key %s", expectedGeminiKey)
	ttl := mr.TTL(expectedClaudeKey)
	require.Greater(t, ttl, 100*time.Second)
	require.LessOrEqual(t, ttl, 120*time.Second)

	// Verify GetBucketRPMBatch uses Pipeline single-key GET (ZERO MGET, ZERO TIME).
	hook.reset()
	gotClaude, err := bucketRPM.GetBucketRPMBatch(ctx, []int64{101, 102, 103, 101, 0, -1}, service.AntigravityBucketClaude)
	require.NoError(t, err)

	cmds := hook.snapshot()
	require.Len(t, cmds, 3, "3 unique valid account IDs must produce exactly 3 pipelined GETs")
	for _, cmd := range cmds {
		require.Equal(t, "get", cmd, "GetBucketRPMBatch must only issue single-key GET")
		require.NotEqual(t, "mget", cmd, "GetBucketRPMBatch must NEVER issue MGET")
		require.NotEqual(t, "time", cmd, "GetBucketRPMBatch must NEVER issue TIME on hot path")
	}
	require.Equal(t, map[int64]int{101: 2, 102: 1, 103: 0}, gotClaude)

	// Verify bucket isolation: gemini-pro bucket has count 1 for account 101 and 0 for 102.
	hook.reset()
	gotGemini, err := bucketRPM.GetBucketRPMBatch(ctx, []int64{101, 102}, service.AntigravityBucketGeminiPro)
	require.NoError(t, err)
	require.Equal(t, map[int64]int{101: 1, 102: 0}, gotGemini)
	for _, cmd := range hook.snapshot() {
		require.Equal(t, "get", cmd)
	}

	// Verify existing RPMCache methods also issue ZERO TIME commands on calibrated hot path.
	hook.reset()
	plainCount, err := rpm.IncrementRPM(ctx, 201)
	require.NoError(t, err)
	require.Equal(t, 1, plainCount)
	plainGot, err := rpm.GetRPM(ctx, 201)
	require.NoError(t, err)
	require.Equal(t, 1, plainGot)
	plainBatch, err := rpm.GetRPMBatch(ctx, []int64{201, 202})
	require.NoError(t, err)
	require.Equal(t, map[int64]int{201: 1, 202: 0}, plainBatch)
	for _, cmd := range hook.snapshot() {
		require.NotEqual(t, "time", cmd, "RPMCache methods must not call TIME on calibrated hot path")
		require.NotEqual(t, "mget", cmd)
	}
}

func TestRPMCache_BucketRPM_EmptyAndInvalidInputs(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })

	bucketRPM := NewRPMCache(rdb).(service.BucketRPMCache)
	ctx := context.Background()

	n, err := bucketRPM.IncrementBucketRPM(ctx, 0, "ag:claude")
	require.NoError(t, err)
	require.Zero(t, n)

	n, err = bucketRPM.IncrementBucketRPM(ctx, 101, "   ")
	require.NoError(t, err)
	require.Zero(t, n)

	res, err := bucketRPM.GetBucketRPMBatch(ctx, nil, "ag:claude")
	require.NoError(t, err)
	require.Empty(t, res)

	res, err = bucketRPM.GetBucketRPMBatch(ctx, []int64{101}, "")
	require.NoError(t, err)
	require.Empty(t, res)

	res, err = bucketRPM.GetBucketRPMBatch(ctx, []int64{0, -5}, "ag:claude")
	require.NoError(t, err)
	require.Empty(t, res)
}
