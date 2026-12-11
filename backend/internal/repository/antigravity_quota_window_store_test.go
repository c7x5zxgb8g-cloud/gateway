//go:build unit

package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"testing"
	"time"

	sqlmock "github.com/DATA-DOG/go-sqlmock"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func float64Ptr(v float64) *float64 { return &v }

func TestAntigravityQuotaWindowStore_SaveAndBatchReadPipelineHGetAll(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer func() { _ = rdb.Close() }()

	hook := &redisCommandRecorderHook{}
	rdb.AddHook(hook)

	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	store := NewAntigravityQuotaWindowStore(rdb, db)
	now := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)
	store.nowFunc = func() time.Time { return now }

	reset5h := now.Add(3 * time.Hour)
	resetWeekly := now.Add(72 * time.Hour)

	windowsAcc1 := []service.AccountQuotaWindow{
		{
			AccountID:         101,
			BucketKey:         service.AntigravityBucketClaude,
			WindowType:        service.QuotaWindowType5h,
			RemainingFraction: float64Ptr(0.0), // Proto3 exhausted zero (known=true)
			Known:             true,
			ResetAt:           &reset5h,
			UpdatedAt:         now,
		},
		{
			AccountID:         101,
			BucketKey:         service.AntigravityBucketClaude,
			WindowType:        service.QuotaWindowTypeWeekly,
			RemainingFraction: float64Ptr(0.75),
			Known:             true,
			ResetAt:           &resetWeekly,
			UpdatedAt:         now,
		},
		{
			AccountID:         101,
			BucketKey:         service.AntigravityBucketGeminiFlash,
			WindowType:        service.QuotaWindowType5h,
			RemainingFraction: nil, // Genuinely unknown -> SQL NULL, NOT 0.0
			Known:             false,
			ResetAt:           nil,
			UpdatedAt:         now,
		},
	}

	// Sorted order by (BucketKey, WindowType): ag:claude 5h, ag:claude weekly, ag:gemini-flash 5h
	mock.ExpectExec("INSERT INTO account_quota_windows \\(account_id, bucket_key, window_type, remaining_fraction, reset_at, updated_at\\) VALUES .+ ON CONFLICT \\(account_id, bucket_key, window_type\\) DO UPDATE").
		WithArgs(
			int64(101), service.AntigravityBucketClaude, service.QuotaWindowType5h,
			sql.NullFloat64{Float64: 0.0, Valid: true}, sql.NullTime{Time: reset5h, Valid: true}, now,
			int64(101), service.AntigravityBucketClaude, service.QuotaWindowTypeWeekly,
			sql.NullFloat64{Float64: 0.75, Valid: true}, sql.NullTime{Time: resetWeekly, Valid: true}, now,
			int64(101), service.AntigravityBucketGeminiFlash, service.QuotaWindowType5h,
			sql.NullFloat64{Valid: false}, sql.NullTime{Valid: false}, now,
		).
		WillReturnResult(sqlmock.NewResult(0, 3))

	require.NoError(t, store.SaveQuotaWindows(context.Background(), 101, windowsAcc1))
	require.NoError(t, mock.ExpectationsWereMet())

	// Verify Redis key format, hash fields, and 2h TTL.
	hashKey := AntigravityQuotaHashKey(101)
	require.Equal(t, "ag:quota:101", hashKey)
	ttl := mr.TTL(hashKey)
	require.InDelta(t, AntigravityQuotaHashTTL.Seconds(), ttl.Seconds(), 5.0)

	rawField := mr.HGet(hashKey, "ag:claude:5h")
	require.NotEmpty(t, rawField)
	var decoded service.AccountQuotaWindow
	require.NoError(t, json.Unmarshal([]byte(rawField), &decoded))
	require.True(t, decoded.Known)
	require.NotNil(t, decoded.RemainingFraction)
	require.Equal(t, 0.0, *decoded.RemainingFraction)

	// Save a second account (without PG mock check by using nil db store sharing same Redis).
	redisOnlyStore := NewAntigravityQuotaWindowStore(rdb, nil)
	redisOnlyStore.nowFunc = func() time.Time { return now }
	require.NoError(t, redisOnlyStore.SaveQuotaWindows(context.Background(), 202, []service.AccountQuotaWindow{
		{
			AccountID:         202,
			BucketKey:         service.AntigravityBucketGeminiPro,
			WindowType:        service.QuotaWindowType5h,
			RemainingFraction: float64Ptr(0.6),
			Known:             true,
			ResetAt:           &reset5h,
			UpdatedAt:         now,
		},
	}))

	// Batch read must strictly use Pipeline HGETALL (ZERO MGET).
	hook.reset()
	got, err := redisOnlyStore.GetQuotaWindowsBatch(context.Background(), []int64{101, 202, 303, 101})
	require.NoError(t, err)

	cmds := hook.snapshot()
	require.NotEmpty(t, cmds)
	hgetallCount := 0
	for _, cmd := range cmds {
		require.NotEqual(t, "mget", cmd, "cross-slot MGET is forbidden in Redis Cluster")
		if cmd == "hgetall" {
			hgetallCount++
		}
	}
	require.Equal(t, 3, hgetallCount, "expected deduplicated Pipeline HGETALL for 3 distinct account IDs")

	require.Len(t, got, 2)
	require.Len(t, got[101], 3)
	require.Equal(t, service.AntigravityBucketClaude, got[101][0].BucketKey)
	require.Equal(t, service.QuotaWindowType5h, got[101][0].WindowType)
	require.True(t, got[101][0].Known)
	require.NotNil(t, got[101][0].RemainingFraction)
	require.Equal(t, 0.0, *got[101][0].RemainingFraction)

	require.Equal(t, service.AntigravityBucketGeminiFlash, got[101][2].BucketKey)
	require.False(t, got[101][2].Known)
	require.Nil(t, got[101][2].RemainingFraction)

	require.Len(t, got[202], 1)
	require.InDelta(t, 0.6, *got[202][0].RemainingFraction, 1e-9)
	_, hasMissing := got[303]
	require.False(t, hasMissing)
}

func TestAntigravityQuotaWindowStore_ScheduleAndPopDueSyncAccounts(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer func() { _ = rdb.Close() }()

	store := NewAntigravityQuotaWindowStore(rdb, nil)
	base := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)

	ctx := context.Background()
	require.NoError(t, store.ScheduleSync(ctx, 10, base.Add(-2*time.Minute)))
	require.NoError(t, store.ScheduleSync(ctx, 20, base.Add(-1*time.Minute)))
	require.NoError(t, store.ScheduleSync(ctx, 30, base))
	require.NoError(t, store.ScheduleSync(ctx, 40, base.Add(5*time.Minute)))

	// Verify ZSET key name strictly matches ag:quota_sync:schedule.
	require.True(t, mr.Exists("ag:quota_sync:schedule"))

	// Pop with limit 2 -> earliest 2 due accounts (10, 20) popped atomically.
	due1, err := store.PopDueSyncAccounts(ctx, base, 2)
	require.NoError(t, err)
	require.Equal(t, []int64{10, 20}, due1)

	// Next pop at same timestamp -> only remaining due account (30); 40 stays scheduled.
	due2, err := store.PopDueSyncAccounts(ctx, base, 10)
	require.NoError(t, err)
	require.Equal(t, []int64{30}, due2)

	// Re-popping at same timestamp returns empty.
	due3, err := store.PopDueSyncAccounts(ctx, base, 10)
	require.NoError(t, err)
	require.Empty(t, due3)

	// Advance past account 40's schedule.
	due4, err := store.PopDueSyncAccounts(ctx, base.Add(5*time.Minute), 10)
	require.NoError(t, err)
	require.Equal(t, []int64{40}, due4)
}

func TestAntigravityQuotaWindowStore_NilRedisInMemoryFallback(t *testing.T) {
	store := NewAntigravityQuotaWindowStore(nil, nil)
	now := time.Date(2026, 12, 12, 14, 0, 0, 0, time.UTC)
	store.nowFunc = func() time.Time { return now }

	ctx := context.Background()
	resetAt := now.Add(2 * time.Hour)
	require.NoError(t, store.SaveQuotaWindows(ctx, 7, []service.AccountQuotaWindow{
		{
			AccountID:         7,
			BucketKey:         service.AntigravityBucketGeminiPro,
			WindowType:        service.QuotaWindowType5h,
			RemainingFraction: float64Ptr(0.55),
			Known:             true,
			ResetAt:           &resetAt,
		},
	}))

	got, err := store.GetQuotaWindowsBatch(ctx, []int64{7, 8})
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Len(t, got[7], 1)
	require.InDelta(t, 0.55, *got[7][0].RemainingFraction, 1e-9)

	// Mutating returned pointer must not corrupt cached state.
	*got[7][0].RemainingFraction = 0.01
	gotAgain, err := store.GetQuotaWindowsBatch(ctx, []int64{7})
	require.NoError(t, err)
	require.InDelta(t, 0.55, *gotAgain[7][0].RemainingFraction, 1e-9)

	// After 2h TTL expires, batch read omits expired entry.
	store.nowFunc = func() time.Time { return now.Add(AntigravityQuotaHashTTL + time.Second) }
	expired, err := store.GetQuotaWindowsBatch(ctx, []int64{7})
	require.NoError(t, err)
	require.Empty(t, expired)

	// Schedule & PopDueSyncAccounts in-memory fallback.
	require.NoError(t, store.ScheduleSync(ctx, 50, now.Add(10*time.Second)))
	require.NoError(t, store.ScheduleSync(ctx, 51, now.Add(5*time.Second)))
	require.NoError(t, store.ScheduleSync(ctx, 52, now.Add(60*time.Second)))

	popped, err := store.PopDueSyncAccounts(ctx, now.Add(15*time.Second), 5)
	require.NoError(t, err)
	require.Equal(t, []int64{51, 50}, popped)

	poppedLater, err := store.PopDueSyncAccounts(ctx, now.Add(60*time.Second), 5)
	require.NoError(t, err)
	require.Equal(t, []int64{52}, poppedLater)
}
