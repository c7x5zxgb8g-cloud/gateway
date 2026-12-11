package repository

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/redis/go-redis/v9"
)

const (
	// asnBanWindowDefaultSeconds is the default sliding window duration (15m = 900s).
	asnBanWindowDefaultSeconds int64 = 900

	// Redis Cluster-safe single-key Lua script for recording a distinct account ban
	// event inside a sliding window and returning the active distinct account count.
	//
	// KEYS[1] = sub2api:risk:ban_win:asn:{asn} OR sub2api:risk:ban_win:subnet:{subnet_cidr}
	// ARGV[1] = nowUnix (int64 seconds)
	// ARGV[2] = accountID (string member)
	// ARGV[3] = cutoffUnix (nowUnix - windowSeconds)
	// ARGV[4] = ttlSeconds (windowSeconds, default 900)
	asnBanWindowRecordLua = `
local key = KEYS[1]
local nowUnix = tonumber(ARGV[1])
local member = ARGV[2]
local cutoff = tonumber(ARGV[3])
local ttl = tonumber(ARGV[4])
redis.call('ZADD', key, nowUnix, member)
redis.call('ZREMRANGEBYSCORE', key, '-inf', cutoff)
redis.call('EXPIRE', key, ttl)
return redis.call('ZCARD', key)
`

	// Redis Cluster-safe single-key Lua script for pruning expired ban entries and
	// returning the current distinct account count in the sliding window.
	//
	// KEYS[1] = sub2api:risk:ban_win:asn:{asn} OR sub2api:risk:ban_win:subnet:{subnet_cidr}
	// ARGV[1] = cutoffUnix (nowUnix - windowSeconds)
	asnBanWindowCountLua = `
local key = KEYS[1]
local cutoff = tonumber(ARGV[1])
redis.call('ZREMRANGEBYSCORE', key, '-inf', cutoff)
return redis.call('ZCARD', key)
`
)

var (
	asnBanWindowRecordScript = redis.NewScript(asnBanWindowRecordLua)
	asnBanWindowCountScript  = redis.NewScript(asnBanWindowCountLua)

	// Compile-time interface assertions.
	_ service.ASNBanWindowStore = (*redisASNBanWindowStore)(nil)
	_ service.ASNBanWindowStore = (*inMemoryASNBanWindowStore)(nil)
)

// NewASNBanWindowStore creates a Redis-backed ASNBanWindowStore when rdb is non-nil,
// or falls back to an in-memory implementation when Redis is unavailable (rdb == nil).
func NewASNBanWindowStore(rdb *redis.Client) service.ASNBanWindowStore {
	if rdb == nil {
		return NewInMemoryASNBanWindowStore()
	}
	return &redisASNBanWindowStore{rdb: rdb}
}

type redisASNBanWindowStore struct {
	rdb *redis.Client
}

func (s *redisASNBanWindowStore) RecordBanEvent(
	ctx context.Context,
	key string,
	accountID int64,
	now time.Time,
	window time.Duration,
) (int64, error) {
	if err := validateASNBanWindowKey(key); err != nil {
		return 0, err
	}
	if accountID <= 0 {
		return 0, fmt.Errorf("invalid account id: %d", accountID)
	}
	nowUnix, cutoffUnix, windowSeconds := resolveASNBanWindowBounds(now, window)

	res, err := asnBanWindowRecordScript.Run(
		ctx,
		s.rdb,
		[]string{key},
		nowUnix,
		strconv.FormatInt(accountID, 10),
		cutoffUnix,
		windowSeconds,
	).Int64()
	if err != nil {
		return 0, fmt.Errorf("record asn ban event for key %q: %w", key, err)
	}
	return res, nil
}

func (s *redisASNBanWindowStore) CountBanEvents(
	ctx context.Context,
	key string,
	now time.Time,
	window time.Duration,
) (int64, error) {
	if err := validateASNBanWindowKey(key); err != nil {
		return 0, err
	}
	_, cutoffUnix, _ := resolveASNBanWindowBounds(now, window)

	res, err := asnBanWindowCountScript.Run(
		ctx,
		s.rdb,
		[]string{key},
		cutoffUnix,
	).Int64()
	if err != nil {
		return 0, fmt.Errorf("count asn ban events for key %q: %w", key, err)
	}
	return res, nil
}

// NewInMemoryASNBanWindowStore returns a thread-safe in-memory ASNBanWindowStore
// with identical sliding-window and distinct-member semantics to the Redis store.
// Intended for unit tests and graceful fallback when Redis is nil.
func NewInMemoryASNBanWindowStore() service.ASNBanWindowStore {
	return &inMemoryASNBanWindowStore{
		buckets: make(map[string]map[int64]int64),
	}
}

type inMemoryASNBanWindowStore struct {
	mu      sync.Mutex
	buckets map[string]map[int64]int64
}

func (s *inMemoryASNBanWindowStore) RecordBanEvent(
	ctx context.Context,
	key string,
	accountID int64,
	now time.Time,
	window time.Duration,
) (int64, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
	}
	if err := validateASNBanWindowKey(key); err != nil {
		return 0, err
	}
	if accountID <= 0 {
		return 0, fmt.Errorf("invalid account id: %d", accountID)
	}
	nowUnix, cutoffUnix, _ := resolveASNBanWindowBounds(now, window)

	s.mu.Lock()
	defer s.mu.Unlock()

	bucket := s.buckets[key]
	if bucket == nil {
		bucket = make(map[int64]int64)
		s.buckets[key] = bucket
	}
	bucket[accountID] = nowUnix
	for memberID, score := range bucket {
		if score <= cutoffUnix {
			delete(bucket, memberID)
		}
	}
	if len(bucket) == 0 {
		delete(s.buckets, key)
		return 0, nil
	}
	return int64(len(bucket)), nil
}

func (s *inMemoryASNBanWindowStore) CountBanEvents(
	ctx context.Context,
	key string,
	now time.Time,
	window time.Duration,
) (int64, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
	}
	if err := validateASNBanWindowKey(key); err != nil {
		return 0, err
	}
	_, cutoffUnix, _ := resolveASNBanWindowBounds(now, window)

	s.mu.Lock()
	defer s.mu.Unlock()

	bucket := s.buckets[key]
	if len(bucket) == 0 {
		return 0, nil
	}
	for memberID, score := range bucket {
		if score <= cutoffUnix {
			delete(bucket, memberID)
		}
	}
	if len(bucket) == 0 {
		delete(s.buckets, key)
		return 0, nil
	}
	return int64(len(bucket)), nil
}

func validateASNBanWindowKey(key string) error {
	if strings.TrimSpace(key) == "" {
		return errors.New("asn ban window key must not be empty")
	}
	if !strings.HasPrefix(key, service.ASNRiskKeyPrefix) {
		return fmt.Errorf("asn ban window key %q must start with %q", key, service.ASNRiskKeyPrefix)
	}
	return nil
}

func resolveASNBanWindowBounds(now time.Time, window time.Duration) (nowUnix int64, cutoffUnix int64, windowSeconds int64) {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if window <= 0 {
		windowSeconds = asnBanWindowDefaultSeconds
	} else {
		windowSeconds = int64(window / time.Second)
		if windowSeconds <= 0 {
			windowSeconds = 1
		}
	}
	nowUnix = now.Unix()
	cutoffUnix = nowUnix - windowSeconds
	return nowUnix, cutoffUnix, windowSeconds
}
