package repository

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/redis/go-redis/v9"
)

const thoughtSigMemSweepThreshold = 4096

type thoughtSigMemEntry struct {
	value     string
	expiresAt time.Time
}

type thoughtSignatureCache struct {
	rdb *redis.Client

	mu  sync.RWMutex
	mem map[string]thoughtSigMemEntry
	now func() time.Time
}

// NewThoughtSignatureCache creates a Redis Cluster-safe ThoughtSignatureCache.
// When rdb is nil, it falls back to a thread-safe in-memory TTL store.
func NewThoughtSignatureCache(rdb *redis.Client) service.ThoughtSignatureCache {
	c := &thoughtSignatureCache{
		rdb: rdb,
		now: time.Now,
	}
	if rdb == nil {
		c.mem = make(map[string]thoughtSigMemEntry)
	}
	return c
}

func (c *thoughtSignatureCache) SetToolSignature(ctx context.Context, groupID, accountID int64, toolCallID, sig string) error {
	toolCallID = strings.TrimSpace(toolCallID)
	sig = strings.TrimSpace(sig)
	if toolCallID == "" || !service.IsValidRealThoughtSignature(sig) {
		return nil
	}
	key := service.BuildToolThoughtSignatureKey(groupID, accountID, toolCallID)
	return c.setSingle(ctx, key, sig)
}

func (c *thoughtSignatureCache) GetToolSignaturesBatch(ctx context.Context, groupID, accountID int64, toolCallIDs []string) (map[string]string, error) {
	if len(toolCallIDs) == 0 {
		return map[string]string{}, nil
	}

	uniqueIDs := make([]string, 0, len(toolCallIDs))
	seen := make(map[string]struct{}, len(toolCallIDs))
	for _, rawID := range toolCallIDs {
		id := strings.TrimSpace(rawID)
		if id == "" {
			continue
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		uniqueIDs = append(uniqueIDs, id)
	}
	if len(uniqueIDs) == 0 {
		return map[string]string{}, nil
	}

	if c.rdb == nil {
		return c.getBatchMemory(groupID, accountID, uniqueIDs), nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	// Redis Cluster-safe batching: use pipelined single-key GET commands, NEVER cross-slot MGET.
	pipe := c.rdb.Pipeline()
	cmds := make([]*redis.StringCmd, len(uniqueIDs))
	for i, id := range uniqueIDs {
		key := service.BuildToolThoughtSignatureKey(groupID, accountID, id)
		cmds[i] = pipe.Get(ctx, key)
	}
	_, _ = pipe.Exec(ctx)

	result := make(map[string]string, len(uniqueIDs))
	var firstErr error
	for i, cmd := range cmds {
		val, err := cmd.Result()
		if err != nil {
			if errors.Is(err, redis.Nil) {
				continue
			}
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		trimmed := strings.TrimSpace(val)
		if service.IsValidRealThoughtSignature(trimmed) {
			result[uniqueIDs[i]] = trimmed
		}
	}
	if firstErr != nil && len(result) == 0 {
		return nil, firstErr
	}
	return result, firstErr
}

func (c *thoughtSignatureCache) SetSessionSignature(ctx context.Context, groupID, accountID int64, sessionHash, sig string) error {
	sessionHash = strings.TrimSpace(sessionHash)
	sig = strings.TrimSpace(sig)
	if sessionHash == "" || !service.IsValidRealThoughtSignature(sig) {
		return nil
	}
	key := service.BuildSessionThoughtSignatureKey(groupID, accountID, sessionHash)
	return c.setSingle(ctx, key, sig)
}

func (c *thoughtSignatureCache) GetSessionSignature(ctx context.Context, groupID, accountID int64, sessionHash string) (string, error) {
	sessionHash = strings.TrimSpace(sessionHash)
	if sessionHash == "" {
		return "", nil
	}
	key := service.BuildSessionThoughtSignatureKey(groupID, accountID, sessionHash)
	if c.rdb == nil {
		val, ok := c.getMemory(key)
		if !ok || !service.IsValidRealThoughtSignature(val) {
			return "", nil
		}
		return val, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	val, err := c.rdb.Get(ctx, key).Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return "", nil
		}
		return "", err
	}
	trimmed := strings.TrimSpace(val)
	if !service.IsValidRealThoughtSignature(trimmed) {
		return "", nil
	}
	return trimmed, nil
}

func (c *thoughtSignatureCache) setSingle(ctx context.Context, key, sig string) error {
	if c.rdb == nil {
		c.setMemory(key, sig)
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return c.rdb.Set(ctx, key, sig, service.ThoughtSignatureCacheTTL).Err()
}

func (c *thoughtSignatureCache) setMemory(key, sig string) {
	now := c.now()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.mem == nil {
		c.mem = make(map[string]thoughtSigMemEntry)
	}
	if len(c.mem) >= thoughtSigMemSweepThreshold {
		for k, entry := range c.mem {
			if !now.Before(entry.expiresAt) {
				delete(c.mem, k)
			}
		}
	}
	c.mem[key] = thoughtSigMemEntry{
		value:     sig,
		expiresAt: now.Add(service.ThoughtSignatureCacheTTL),
	}
}

func (c *thoughtSignatureCache) getMemory(key string) (string, bool) {
	now := c.now()
	c.mu.RLock()
	entry, ok := c.mem[key]
	c.mu.RUnlock()
	if !ok {
		return "", false
	}
	if !now.Before(entry.expiresAt) {
		c.mu.Lock()
		if cur, exists := c.mem[key]; exists && !now.Before(cur.expiresAt) {
			delete(c.mem, key)
		}
		c.mu.Unlock()
		return "", false
	}
	return strings.TrimSpace(entry.value), true
}

func (c *thoughtSignatureCache) getBatchMemory(groupID, accountID int64, uniqueIDs []string) map[string]string {
	now := c.now()
	result := make(map[string]string, len(uniqueIDs))
	var expiredKeys []string

	c.mu.RLock()
	for _, id := range uniqueIDs {
		key := service.BuildToolThoughtSignatureKey(groupID, accountID, id)
		entry, ok := c.mem[key]
		if !ok {
			continue
		}
		if !now.Before(entry.expiresAt) {
			expiredKeys = append(expiredKeys, key)
			continue
		}
		trimmed := strings.TrimSpace(entry.value)
		if service.IsValidRealThoughtSignature(trimmed) {
			result[id] = trimmed
		}
	}
	c.mu.RUnlock()

	if len(expiredKeys) > 0 {
		c.mu.Lock()
		for _, k := range expiredKeys {
			if cur, exists := c.mem[k]; exists && !now.Before(cur.expiresAt) {
				delete(c.mem, k)
			}
		}
		c.mu.Unlock()
	}
	return result
}
