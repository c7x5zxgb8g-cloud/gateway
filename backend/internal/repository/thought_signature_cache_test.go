//go:build unit

package repository

import (
	"context"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/antigravity"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

const (
	testRealThoughtSig1 = "real_thought_sig_alpha_0123456789abcdef_v1"
	testRealThoughtSig2 = "real_thought_sig_bravo_9876543210fedcba_v2"
	testRealThoughtSig3 = "real_thought_sig_charlie_abcdef01234567_v3"
)

// redisCommandRecorder records single and pipelined Redis command names to verify
// Redis Cluster compatibility (single-key pipeline GET, never cross-slot MGET).
type redisCommandRecorder struct {
	mu           sync.Mutex
	singleCmds   []string
	pipelineCmds [][]string
}

func (r *redisCommandRecorder) DialHook(next redis.DialHook) redis.DialHook {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		return next(ctx, network, addr)
	}
}

func (r *redisCommandRecorder) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		r.mu.Lock()
		r.singleCmds = append(r.singleCmds, cmd.Name())
		r.mu.Unlock()
		return next(ctx, cmd)
	}
}

func (r *redisCommandRecorder) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		batch := make([]string, len(cmds))
		for i, cmd := range cmds {
			batch[i] = cmd.Name()
		}
		r.mu.Lock()
		r.pipelineCmds = append(r.pipelineCmds, batch)
		r.mu.Unlock()
		return next(ctx, cmds)
	}
}

func newThoughtSignatureTestRedis(t *testing.T) (*miniredis.Miniredis, *redis.Client, *redisCommandRecorder) {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	rec := &redisCommandRecorder{}
	rdb.AddHook(rec)
	t.Cleanup(func() { _ = rdb.Close() })
	return mr, rdb, rec
}

func TestThoughtSignatureKeyBuildersAndValidation(t *testing.T) {
	require.Equal(t, "ag:tsig:tool:10:42:toolu_abc", service.BuildToolThoughtSignatureKey(10, 42, "toolu_abc"))
	require.Equal(t, "ag:tsig:sess:10:42:sess_xyz", service.BuildSessionThoughtSignatureKey(10, 42, "sess_xyz"))
	require.Equal(t, 2*time.Hour, service.ThoughtSignatureCacheTTL)
	require.Equal(t, 32, service.ThoughtSignatureMinRealLength)

	require.False(t, service.IsValidRealThoughtSignature(""))
	require.False(t, service.IsValidRealThoughtSignature("   "))
	require.False(t, service.IsValidRealThoughtSignature("short_sig_under_32_bytes"))
	require.False(t, service.IsValidRealThoughtSignature("1234567890123456789012345678901")) // 31 bytes
	require.False(t, service.IsValidRealThoughtSignature(antigravity.DummyThoughtSignature))
	require.False(t, service.IsValidRealThoughtSignature("SKIP_THOUGHT_SIGNATURE_VALIDATOR"))
	require.False(t, service.IsValidRealThoughtSignature("vertex-thought-v1:"+antigravity.DummyThoughtSignature))
	require.False(t, service.IsValidRealThoughtSignature("context_engineering_is_the_way_to_go"))

	require.True(t, service.IsValidRealThoughtSignature("12345678901234567890123456789012")) // 32 bytes real
	require.True(t, service.IsValidRealThoughtSignature("  "+testRealThoughtSig1+"  "))
}

func TestThoughtSignatureCache_RedisPipelineGetAndTTL(t *testing.T) {
	mr, rdb, rec := newThoughtSignatureTestRedis(t)
	cache := NewThoughtSignatureCache(rdb)
	ctx := context.Background()

	require.NoError(t, cache.SetToolSignature(ctx, 1, 100, "toolu_1", testRealThoughtSig1))
	require.NoError(t, cache.SetToolSignature(ctx, 1, 100, "toolu_2", testRealThoughtSig2))

	// Verify exact key format and 2h TTL in Redis.
	key1 := service.BuildToolThoughtSignatureKey(1, 100, "toolu_1")
	require.True(t, mr.Exists(key1))
	require.Equal(t, 2*time.Hour, mr.TTL(key1))

	// Reset recorder after connection handshake/SETs so we inspect only GetToolSignaturesBatch.
	rec.mu.Lock()
	rec.singleCmds = nil
	rec.pipelineCmds = nil
	rec.mu.Unlock()

	// Batch read with duplicates, empty IDs, and missing ID.
	got, err := cache.GetToolSignaturesBatch(ctx, 1, 100, []string{
		"toolu_1",
		"  ",
		"toolu_1", // duplicate
		"toolu_missing",
		"toolu_2",
	})
	require.NoError(t, err)
	require.Equal(t, map[string]string{
		"toolu_1": testRealThoughtSig1,
		"toolu_2": testRealThoughtSig2,
	}, got)

	// Assert Redis Cluster safety: batch read used pipelined single-key GET, NEVER MGET.
	rec.mu.Lock()
	require.Len(t, rec.pipelineCmds, 1, "expected exactly 1 pipeline execution for batch read")
	require.Equal(t, []string{"get", "get", "get"}, rec.pipelineCmds[0], "expected deduplicated single-key GET commands")
	for _, cmd := range rec.singleCmds {
		require.NotEqual(t, "mget", cmd)
	}
	rec.mu.Unlock()

	// Verify 2h TTL expiration.
	mr.FastForward(2*time.Hour + time.Second)
	gotAfterExpire, err := cache.GetToolSignaturesBatch(ctx, 1, 100, []string{"toolu_1", "toolu_2"})
	require.NoError(t, err)
	require.Empty(t, gotAfterExpire)
}

func TestThoughtSignatureCache_RejectsShortAndDummySignatures(t *testing.T) {
	mr, rdb, _ := newThoughtSignatureTestRedis(t)
	cache := NewThoughtSignatureCache(rdb)
	ctx := context.Background()

	// Writes with empty ID, short sig, or dummy sig must be no-ops.
	require.NoError(t, cache.SetToolSignature(ctx, 1, 10, "", testRealThoughtSig1))
	require.NoError(t, cache.SetToolSignature(ctx, 1, 10, "toolu_short", "too_short"))
	require.NoError(t, cache.SetToolSignature(ctx, 1, 10, "toolu_dummy", antigravity.DummyThoughtSignature))
	require.NoError(t, cache.SetSessionSignature(ctx, 1, 10, "", testRealThoughtSig1))
	require.NoError(t, cache.SetSessionSignature(ctx, 1, 10, "sess_short", "short"))
	require.NoError(t, cache.SetSessionSignature(ctx, 1, 10, "sess_dummy", antigravity.DummyThoughtSignature))
	require.Empty(t, mr.Keys(), "invalid/dummy signatures must not write any Redis keys")

	// Even if Redis directly contains a polluted short/dummy value, reads must filter it out.
	require.NoError(t, mr.Set(service.BuildToolThoughtSignatureKey(1, 10, "toolu_polluted_dummy"), antigravity.DummyThoughtSignature))
	require.NoError(t, mr.Set(service.BuildToolThoughtSignatureKey(1, 10, "toolu_polluted_short"), "short_sig"))
	require.NoError(t, mr.Set(service.BuildToolThoughtSignatureKey(1, 10, "toolu_valid"), testRealThoughtSig1))
	require.NoError(t, mr.Set(service.BuildSessionThoughtSignatureKey(1, 10, "sess_polluted"), antigravity.DummyThoughtSignature))

	got, err := cache.GetToolSignaturesBatch(ctx, 1, 10, []string{"toolu_polluted_dummy", "toolu_polluted_short", "toolu_valid"})
	require.NoError(t, err)
	require.Equal(t, map[string]string{"toolu_valid": testRealThoughtSig1}, got)

	sessSig, err := cache.GetSessionSignature(ctx, 1, 10, "sess_polluted")
	require.NoError(t, err)
	require.Empty(t, sessSig)
}

func TestThoughtSignatureCache_CrossAccountAndGroupIsolation(t *testing.T) {
	mr, rdb, _ := newThoughtSignatureTestRedis(t)
	cache := NewThoughtSignatureCache(rdb)
	ctx := context.Background()

	// Write under group=5, account=1.
	require.NoError(t, cache.SetToolSignature(ctx, 5, 1, "toolu_shared", testRealThoughtSig1))
	require.NoError(t, cache.SetSessionSignature(ctx, 5, 1, "sess_shared", testRealThoughtSig2))

	// Same group, account=2 MUST NOT see account=1 signatures.
	gotAcc2, err := cache.GetToolSignaturesBatch(ctx, 5, 2, []string{"toolu_shared"})
	require.NoError(t, err)
	require.Empty(t, gotAcc2)

	sessAcc2, err := cache.GetSessionSignature(ctx, 5, 2, "sess_shared")
	require.NoError(t, err)
	require.Empty(t, sessAcc2)

	// Different group=6, same account=1 MUST NOT see group=5 signatures.
	gotGroup6, err := cache.GetToolSignaturesBatch(ctx, 6, 1, []string{"toolu_shared"})
	require.NoError(t, err)
	require.Empty(t, gotGroup6)

	sessGroup6, err := cache.GetSessionSignature(ctx, 6, 1, "sess_shared")
	require.NoError(t, err)
	require.Empty(t, sessGroup6)

	// Original (group=5, account=1) reads back intact with 2h TTL.
	gotAcc1, err := cache.GetToolSignaturesBatch(ctx, 5, 1, []string{"toolu_shared"})
	require.NoError(t, err)
	require.Equal(t, map[string]string{"toolu_shared": testRealThoughtSig1}, gotAcc1)

	sessAcc1, err := cache.GetSessionSignature(ctx, 5, 1, "sess_shared")
	require.NoError(t, err)
	require.Equal(t, testRealThoughtSig2, sessAcc1)
	require.Equal(t, 2*time.Hour, mr.TTL(service.BuildSessionThoughtSignatureKey(5, 1, "sess_shared")))
}

func TestThoughtSignatureCache_NilRedisMemoryFallback(t *testing.T) {
	cacheImpl := NewThoughtSignatureCache(nil).(*thoughtSignatureCache)
	current := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)
	var mu sync.Mutex
	cacheImpl.now = func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return current
	}

	ctx := context.Background()
	require.NoError(t, cacheImpl.SetToolSignature(ctx, 1, 1, "toolu_1", testRealThoughtSig1))
	require.NoError(t, cacheImpl.SetToolSignature(ctx, 1, 2, "toolu_1", testRealThoughtSig2))
	require.NoError(t, cacheImpl.SetSessionSignature(ctx, 1, 1, "sess_1", testRealThoughtSig3))

	// Rejects dummy/short in fallback mode too.
	require.NoError(t, cacheImpl.SetToolSignature(ctx, 1, 1, "toolu_bad", antigravity.DummyThoughtSignature))

	// Concurrent reads and writes under -race.
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			id := fmt.Sprintf("toolu_concurrent_%d", idx)
			_ = cacheImpl.SetToolSignature(ctx, 1, 1, id, testRealThoughtSig1)
			res, err := cacheImpl.GetToolSignaturesBatch(ctx, 1, 1, []string{"toolu_1", id, "toolu_bad"})
			require.NoError(t, err)
			require.Equal(t, testRealThoughtSig1, res["toolu_1"])
			require.NotContains(t, res, "toolu_bad")
		}(i)
	}
	wg.Wait()

	// Cross-account isolation in memory fallback.
	got1, err := cacheImpl.GetToolSignaturesBatch(ctx, 1, 1, []string{"toolu_1"})
	require.NoError(t, err)
	require.Equal(t, testRealThoughtSig1, got1["toolu_1"])

	got2, err := cacheImpl.GetToolSignaturesBatch(ctx, 1, 2, []string{"toolu_1"})
	require.NoError(t, err)
	require.Equal(t, testRealThoughtSig2, got2["toolu_1"])

	sess1, err := cacheImpl.GetSessionSignature(ctx, 1, 1, "sess_1")
	require.NoError(t, err)
	require.Equal(t, testRealThoughtSig3, sess1)

	// Advance clock past 2h TTL -> entries expire.
	mu.Lock()
	current = current.Add(2*time.Hour + time.Minute)
	mu.Unlock()

	gotExpired, err := cacheImpl.GetToolSignaturesBatch(ctx, 1, 1, []string{"toolu_1"})
	require.NoError(t, err)
	require.Empty(t, gotExpired)

	sessExpired, err := cacheImpl.GetSessionSignature(ctx, 1, 1, "sess_1")
	require.NoError(t, err)
	require.Empty(t, sessExpired)
}
