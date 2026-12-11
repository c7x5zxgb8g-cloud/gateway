//go:build unit

package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"net"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	sqlmock "github.com/DATA-DOG/go-sqlmock"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/Wei-Shaw/sub2api/migrations"
	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

type redisCommandRecorderHook struct {
	mu       sync.Mutex
	commands []string
}

func (h *redisCommandRecorderHook) DialHook(next redis.DialHook) redis.DialHook {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		return next(ctx, network, addr)
	}
}

func (h *redisCommandRecorderHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		h.mu.Lock()
		h.commands = append(h.commands, strings.ToLower(cmd.Name()))
		h.mu.Unlock()
		return next(ctx, cmd)
	}
}

func (h *redisCommandRecorderHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		h.mu.Lock()
		for _, cmd := range cmds {
			h.commands = append(h.commands, strings.ToLower(cmd.Name()))
		}
		h.mu.Unlock()
		return next(ctx, cmds)
	}
}

func (h *redisCommandRecorderHook) snapshot() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]string, len(h.commands))
	copy(out, h.commands)
	return out
}

func (h *redisCommandRecorderHook) reset() {
	h.mu.Lock()
	h.commands = nil
	h.mu.Unlock()
}

func TestAccountQuotaAndCooldownsMigration256(t *testing.T) {
	const filename = "256_account_quota_and_cooldowns.sql"

	content, err := migrations.FS.ReadFile(filename)
	require.NoError(t, err)

	sqlText := string(content)
	nonTx, err := validateMigrationExecutionMode(filename, sqlText)
	require.NoError(t, err)
	require.False(t, nonTx, "256 must be transactional")

	normalized := strings.Join(strings.Fields(sqlText), " ")
	require.NotContains(t, strings.ToUpper(normalized), "CONCURRENTLY")

	for _, expected := range []string{
		"CREATE TABLE IF NOT EXISTS account_model_cooldowns",
		"account_id BIGINT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE",
		"bucket_key VARCHAR(128) NOT NULL",
		"cooldown_until TIMESTAMPTZ NOT NULL",
		"reason VARCHAR(64) NOT NULL DEFAULT ''",
		"is_hard BOOLEAN NOT NULL DEFAULT FALSE",
		"PRIMARY KEY (account_id, bucket_key)",
		"CREATE INDEX IF NOT EXISTS idx_account_model_cooldowns_until ON account_model_cooldowns (cooldown_until)",
		"CREATE TABLE IF NOT EXISTS account_quota_windows",
		"window_type VARCHAR(16) NOT NULL",
		"remaining_fraction DOUBLE PRECISION",
		"reset_at TIMESTAMPTZ",
		"PRIMARY KEY (account_id, bucket_key, window_type)",
		"CREATE INDEX IF NOT EXISTS idx_account_quota_windows_reset ON account_quota_windows (bucket_key, window_type, reset_at)",
	} {
		require.Contains(t, normalized, expected)
	}

	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	prepareMigrationsBootstrapExpectations(mock)
	mock.ExpectQuery("SELECT checksum FROM schema_migrations WHERE filename = \\$1").
		WithArgs(filename).
		WillReturnError(sql.ErrNoRows)
	mock.ExpectBegin()
	mock.ExpectExec("CREATE TABLE IF NOT EXISTS account_model_cooldowns").
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec("INSERT INTO schema_migrations \\(filename, checksum\\) VALUES \\(\\$1, \\$2\\)").
		WithArgs(filename, sqlmock.AnyArg()).
		WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectCommit()
	mock.ExpectExec("SELECT pg_advisory_unlock\\(\\$1\\)").
		WithArgs(migrationsAdvisoryLockID).
		WillReturnResult(sqlmock.NewResult(0, 1))

	fsys := fstest.MapFS{
		filename: &fstest.MapFile{Data: content},
	}

	err = applyMigrationsFS(context.Background(), db, fsys)
	require.NoError(t, err)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestModelCooldownCache_RedisSetGetClearAndNoSchedMetaWrites(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })

	repo := NewModelCooldownCache(rdb, nil)
	t.Cleanup(func() { _ = repo.Close() })

	ctx := context.Background()
	until := time.Now().Add(2 * time.Minute).Truncate(time.Second)

	require.NoError(t, repo.SetCooldown(ctx, 101, service.AntigravityBucketGeminiPro, until, "quota_exhausted", true))

	// Verify exact key format and JSON payload shape.
	rawKey := "ag:cd:101:ag:gemini-pro"
	rawVal, err := mr.Get(rawKey)
	require.NoError(t, err)

	var decoded map[string]any
	require.NoError(t, json.Unmarshal([]byte(rawVal), &decoded))
	require.Equal(t, float64(until.Unix()), decoded["until"])
	require.Equal(t, "quota_exhausted", decoded["reason"])
	require.Equal(t, true, decoded["hard"])

	ttl := mr.TTL(rawKey)
	require.Greater(t, ttl, 90*time.Second)
	require.LessOrEqual(t, ttl, 2*time.Minute+time.Second)

	// Strictly no sched:meta:* keys written or sched:meta:rev bumped.
	for _, k := range mr.Keys() {
		require.True(t, strings.HasPrefix(k, "ag:"), "unexpected non-ag key: %s", k)
		require.False(t, strings.HasPrefix(k, "sched:meta"), "must never write sched:meta*: %s", k)
	}

	// Read back via GetCooldown.
	entry, err := repo.GetCooldown(ctx, 101, service.AntigravityBucketGeminiPro)
	require.NoError(t, err)
	require.NotNil(t, entry)
	require.Equal(t, int64(101), entry.AccountID)
	require.Equal(t, service.AntigravityBucketGeminiPro, entry.BucketKey)
	require.Equal(t, until.Unix(), entry.Until.Unix())
	require.Equal(t, "quota_exhausted", entry.Reason)
	require.True(t, entry.Hard)

	// Expired until is a no-op.
	require.NoError(t, repo.SetCooldown(ctx, 102, service.AntigravityBucketClaude, time.Now().Add(-time.Second), "expired", false))
	require.False(t, mr.Exists("ag:cd:102:ag:claude"))

	// ClearCooldown removes key.
	require.NoError(t, repo.ClearCooldown(ctx, 101, service.AntigravityBucketGeminiPro))
	entry, err = repo.GetCooldown(ctx, 101, service.AntigravityBucketGeminiPro)
	require.NoError(t, err)
	require.Nil(t, entry)
	require.False(t, mr.Exists(rawKey))
}

func TestModelCooldownCache_RedisGetCooldownsBatchUsesPipelineSingleKeyGetNeverMGET(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })

	hook := &redisCommandRecorderHook{}
	rdb.AddHook(hook)

	repo := NewModelCooldownCache(rdb, nil)
	t.Cleanup(func() { _ = repo.Close() })

	ctx := context.Background()
	now := time.Now().Truncate(time.Second)
	shortUntil := now.Add(45 * time.Second)
	longUntil := now.Add(5 * time.Minute)
	creditsUntil := now.Add(5 * time.Hour)

	// Account 1: both model-specific (45s) and family bucket (5m) -> must pick longest (5m).
	require.NoError(t, repo.SetCooldown(ctx, 1, "gemini-3-pro-high", shortUntil, "model_429", false))
	require.NoError(t, repo.SetCooldown(ctx, 1, service.AntigravityBucketGeminiPro, longUntil, "family_429", true))
	// Account 2: AICredits bucket (5h).
	require.NoError(t, repo.SetCooldown(ctx, 2, service.AICreditsCooldownBucket, creditsUntil, "insufficient_g1_credits_balance", true))
	// Account 3: no cooldowns.

	hook.reset()

	got, err := repo.GetCooldownsBatch(ctx,
		[]int64{1, 2, 3, 1, 0, -5},
		[]string{"gemini-3-pro-high", service.AntigravityBucketGeminiPro, service.AICreditsCooldownBucket, "gemini-3-pro-high", ""},
	)
	require.NoError(t, err)

	// Verify zero MGET commands; only single-key GET commands issued.
	cmds := hook.snapshot()
	require.NotEmpty(t, cmds)
	for _, cmd := range cmds {
		require.NotEqual(t, "mget", cmd, "GetCooldownsBatch must NEVER use cross-slot MGET")
		require.Equal(t, "get", cmd)
	}
	// 3 unique valid accounts x 3 unique valid buckets = 9 pipelined GETs.
	require.Len(t, cmds, 9)

	require.Len(t, got, 2)
	require.NotNil(t, got[1])
	require.Equal(t, service.AntigravityBucketGeminiPro, got[1].BucketKey)
	require.Equal(t, longUntil.Unix(), got[1].Until.Unix())
	require.Equal(t, "family_429", got[1].Reason)
	require.True(t, got[1].Hard)

	require.NotNil(t, got[2])
	require.Equal(t, service.AICreditsCooldownBucket, got[2].BucketKey)
	require.Equal(t, creditsUntil.Unix(), got[2].Until.Unix())
	require.Equal(t, "insufficient_g1_credits_balance", got[2].Reason)

	require.Nil(t, got[3])
}

func TestModelCooldownCache_RedisModelCapacityExhausted(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })

	repo := NewModelCooldownCache(rdb, nil)
	t.Cleanup(func() { _ = repo.Close() })

	ctx := context.Background()

	// Default TTL (15s) when ttl <= 0.
	require.NoError(t, repo.SetModelCapacityExhausted(ctx, "gemini-4-neon", 0))
	require.True(t, mr.Exists("ag:cap_exhausted:gemini-4-neon"))
	require.Equal(t, 15*time.Second, mr.TTL("ag:cap_exhausted:gemini-4-neon"))

	until, ok, err := repo.GetModelCapacityExhaustedUntil(ctx, "gemini-4-neon")
	require.NoError(t, err)
	require.True(t, ok)
	require.WithinDuration(t, time.Now().Add(15*time.Second), until, 2*time.Second)

	// Custom TTL.
	require.NoError(t, repo.SetModelCapacityExhausted(ctx, "gemini-3-flash", 30*time.Second))
	require.Equal(t, 30*time.Second, mr.TTL("ag:cap_exhausted:gemini-3-flash"))

	// Fast-forward past 15s -> gemini-4-neon expires while gemini-3-flash remains.
	mr.FastForward(16 * time.Second)
	_, ok, err = repo.GetModelCapacityExhaustedUntil(ctx, "gemini-4-neon")
	require.NoError(t, err)
	require.False(t, ok)

	// Unset model returns false, nil.
	_, ok, err = repo.GetModelCapacityExhaustedUntil(ctx, "claude-opus-4-6-thinking")
	require.NoError(t, err)
	require.False(t, ok)
}

func TestModelCooldownCache_InMemoryFallbackAndRaceSafety(t *testing.T) {
	repo := NewModelCooldownCache(nil, nil)
	t.Cleanup(func() { _ = repo.Close() })

	ctx := context.Background()
	now := time.Now()
	repo.nowFunc = func() time.Time { return now }

	require.NoError(t, repo.SetCooldown(ctx, 10, "gemini-3-flash", now.Add(30*time.Second), "short", false))
	require.NoError(t, repo.SetCooldown(ctx, 10, service.AntigravityBucketGeminiFlash, now.Add(2*time.Minute), "long", true))
	require.NoError(t, repo.SetModelCapacityExhausted(ctx, "gemini-3-flash", 0))

	entry, err := repo.GetCooldown(ctx, 10, "gemini-3-flash")
	require.NoError(t, err)
	require.NotNil(t, entry)
	require.Equal(t, "short", entry.Reason)

	batch, err := repo.GetCooldownsBatch(ctx, []int64{10, 11}, []string{"gemini-3-flash", service.AntigravityBucketGeminiFlash})
	require.NoError(t, err)
	require.Len(t, batch, 1)
	require.Equal(t, service.AntigravityBucketGeminiFlash, batch[10].BucketKey)
	require.Equal(t, "long", batch[10].Reason)

	capUntil, ok, err := repo.GetModelCapacityExhaustedUntil(ctx, "gemini-3-flash")
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, now.Add(15*time.Second), capUntil)

	// Advance past 15s capacity exhaustion and 30s short cooldown.
	now = now.Add(40 * time.Second)
	_, ok, err = repo.GetModelCapacityExhaustedUntil(ctx, "gemini-3-flash")
	require.NoError(t, err)
	require.False(t, ok)

	entry, err = repo.GetCooldown(ctx, 10, "gemini-3-flash")
	require.NoError(t, err)
	require.Nil(t, entry)

	// Long cooldown still active.
	entry, err = repo.GetCooldown(ctx, 10, service.AntigravityBucketGeminiFlash)
	require.NoError(t, err)
	require.NotNil(t, entry)

	// ClearCooldown deletes it.
	require.NoError(t, repo.ClearCooldown(ctx, 10, service.AntigravityBucketGeminiFlash))
	entry, err = repo.GetCooldown(ctx, 10, service.AntigravityBucketGeminiFlash)
	require.NoError(t, err)
	require.Nil(t, entry)

	// Concurrent safety under -race.
	repo.nowFunc = time.Now
	var wg sync.WaitGroup
	for i := int64(1); i <= 16; i++ {
		wg.Add(1)
		go func(id int64) {
			defer wg.Done()
			_ = repo.SetCooldown(ctx, id, service.AntigravityBucketGeminiPro, time.Now().Add(time.Minute), "concurrent", true)
			_, _ = repo.GetCooldown(ctx, id, service.AntigravityBucketGeminiPro)
			_, _ = repo.GetCooldownsBatch(ctx, []int64{id, id + 1}, []string{service.AntigravityBucketGeminiPro})
			_ = repo.SetModelCapacityExhausted(ctx, "gemini-4-neon", 15*time.Second)
			_, _, _ = repo.GetModelCapacityExhaustedUntil(ctx, "gemini-4-neon")
			_ = repo.ClearCooldown(ctx, id, service.AntigravityBucketGeminiPro)
		}(i)
	}
	wg.Wait()
}

func TestModelCooldownCache_AsyncPGPersistBatchUpsertAndDelete(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	// Use a long periodic interval so Close() deterministically flushes one coalesced batch.
	repo := newModelCooldownCacheWithOptions(nil, db, time.Hour, defaultModelCooldownMaxBatchSize)

	ctx := context.Background()
	until1 := time.Now().Add(5 * time.Minute).Truncate(time.Second).UTC()
	until2 := time.Now().Add(10 * time.Minute).Truncate(time.Second).UTC()

	// Expect one sorted batch upsert for (1, ag:gemini-pro) [coalesced to until2] and (2, AICredits),
	// followed by one batch delete for (3, ag:claude).
	mock.ExpectExec("INSERT INTO account_model_cooldowns \\(account_id, bucket_key, cooldown_until, reason, is_hard, updated_at\\) VALUES \\(\\$1, \\$2, \\$3, \\$4, \\$5, NOW\\(\\)\\), \\(\\$6, \\$7, \\$8, \\$9, \\$10, NOW\\(\\)\\) ON CONFLICT \\(account_id, bucket_key\\) DO UPDATE").
		WithArgs(
			int64(1), service.AntigravityBucketGeminiPro, until2, "hard_429", true,
			int64(2), service.AICreditsCooldownBucket, until1, "insufficient_g1_credits_balance", true,
		).
		WillReturnResult(sqlmock.NewResult(0, 2))
	mock.ExpectExec("DELETE FROM account_model_cooldowns WHERE \\(account_id, bucket_key\\) IN \\(\\(\\$1, \\$2\\)\\)").
		WithArgs(int64(3), service.AntigravityBucketClaude).
		WillReturnResult(sqlmock.NewResult(0, 1))

	require.NoError(t, repo.SetCooldown(ctx, 1, service.AntigravityBucketGeminiPro, until1, "soft_429", false))
	require.NoError(t, repo.SetCooldown(ctx, 1, service.AntigravityBucketGeminiPro, until2, "hard_429", true))
	require.NoError(t, repo.SetCooldown(ctx, 2, service.AICreditsCooldownBucket, until1, "insufficient_g1_credits_balance", true))
	require.NoError(t, repo.ClearCooldown(ctx, 3, service.AntigravityBucketClaude))

	// Close flushes pending batch and is idempotent.
	require.NoError(t, repo.Close())
	require.NoError(t, repo.Close())

	// Subsequent writes after Close must not panic.
	require.NoError(t, repo.SetCooldown(ctx, 9, service.AntigravityBucketGeminiFlash, until1, "after_close", false))

	require.NoError(t, mock.ExpectationsWereMet())
}
