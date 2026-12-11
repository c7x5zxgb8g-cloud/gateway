package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/redis/go-redis/v9"
)

const (
	modelCooldownKeyPrefix          = "ag:cd:"
	modelCapacityExhaustedKeyPrefix = "ag:cap_exhausted:"

	defaultModelCooldownPersistBuffer   = 1024
	defaultModelCooldownFlushInterval   = 250 * time.Millisecond
	defaultModelCooldownMaxBatchSize    = 64
	defaultModelCooldownFlushTimeout    = 5 * time.Second
	maxModelCooldownBucketKeyPGBytes    = 128
	maxModelCooldownReasonPGBytes       = 64
)

// ModelCooldownKey builds the Redis Cluster-safe single-key cooldown name:
// ag:cd:<accountID>:<bucketKey>.
func ModelCooldownKey(accountID int64, bucketKey string) string {
	return fmt.Sprintf("%s%d:%s", modelCooldownKeyPrefix, accountID, bucketKey)
}

// ModelCapacityExhaustedKey builds the Redis key for short-lived cluster-wide
// model capacity exhaustion: ag:cap_exhausted:<model>.
func ModelCapacityExhaustedKey(model string) string {
	return modelCapacityExhaustedKeyPrefix + model
}

type modelCooldownPayload struct {
	Until  int64  `json:"until"`
	Reason string `json:"reason"`
	Hard   bool   `json:"hard"`
}

type modelCooldownPersistKey struct {
	accountID int64
	bucketKey string
}

type modelCooldownPersistOp struct {
	accountID int64
	bucketKey string
	until     time.Time
	reason    string
	hard      bool
	clear     bool
}

// ModelCooldownCacheRepo implements service.ModelCooldownCache using Redis as the
// hot layer (strictly single-key SET/GET/DEL and Pipeline GET — never MGET) with
// an optional nil-safe in-memory fallback and non-blocking async PostgreSQL batch
// persistence to account_model_cooldowns.
type ModelCooldownCacheRepo struct {
	rdb     *redis.Client
	db      *sql.DB
	nowFunc func() time.Time

	// In-memory fallback used when rdb == nil.
	memMu           sync.RWMutex
	memCooldowns    map[string]modelCooldownPayload
	memCapExhausted map[string]time.Time

	// Async PG persistence worker (only started when db != nil).
	persistMu     sync.RWMutex
	persistClosed bool
	persistCh     chan modelCooldownPersistOp
	flushInterval time.Duration
	maxBatchSize  int
	closeOnce     sync.Once
	wg            sync.WaitGroup
}

var _ service.ModelCooldownCache = (*ModelCooldownCacheRepo)(nil)

// NewModelCooldownCache creates a ModelCooldownCacheRepo.
// Both rdb and db are optional (nil-safe):
//   - If rdb == nil, a thread-safe in-memory TTL map is used.
//   - If db != nil, cooldown writes/clears are asynchronously batch-persisted to
//     account_model_cooldowns so hot-path 429 handling never blocks on PostgreSQL.
func NewModelCooldownCache(rdb *redis.Client, db *sql.DB) *ModelCooldownCacheRepo {
	return newModelCooldownCacheWithOptions(rdb, db, defaultModelCooldownFlushInterval, defaultModelCooldownMaxBatchSize)
}

func newModelCooldownCacheWithOptions(rdb *redis.Client, db *sql.DB, flushInterval time.Duration, maxBatchSize int) *ModelCooldownCacheRepo {
	if flushInterval <= 0 {
		flushInterval = defaultModelCooldownFlushInterval
	}
	if maxBatchSize <= 0 {
		maxBatchSize = defaultModelCooldownMaxBatchSize
	}
	r := &ModelCooldownCacheRepo{
		rdb:           rdb,
		db:            db,
		nowFunc:       time.Now,
		flushInterval: flushInterval,
		maxBatchSize:  maxBatchSize,
	}
	if rdb == nil {
		r.memCooldowns = make(map[string]modelCooldownPayload)
		r.memCapExhausted = make(map[string]time.Time)
	}
	if db != nil {
		r.persistCh = make(chan modelCooldownPersistOp, defaultModelCooldownPersistBuffer)
		r.wg.Add(1)
		go r.persistLoop()
	}
	return r
}

func (r *ModelCooldownCacheRepo) now() time.Time {
	if r != nil && r.nowFunc != nil {
		return r.nowFunc()
	}
	return time.Now()
}

// Close flushes any queued async PostgreSQL cooldown operations and stops the
// background persistence worker. Safe to call multiple times or when db == nil.
func (r *ModelCooldownCacheRepo) Close() error {
	if r == nil || r.db == nil {
		return nil
	}
	r.closeOnce.Do(func() {
		r.persistMu.Lock()
		r.persistClosed = true
		close(r.persistCh)
		r.persistMu.Unlock()
		r.wg.Wait()
	})
	return nil
}

// SetCooldown records an active cooldown for (accountID, bucketKey) with auto-TTL.
func (r *ModelCooldownCacheRepo) SetCooldown(ctx context.Context, accountID int64, bucketKey string, until time.Time, reason string, hard bool) error {
	if r == nil {
		return nil
	}
	bucketKey = strings.TrimSpace(bucketKey)
	if accountID <= 0 || bucketKey == "" {
		return nil
	}

	now := r.now()
	ttl := until.Sub(now)
	if ttl <= 0 {
		return nil
	}

	ttlSec := int64(math.Ceil(ttl.Seconds()))
	if ttlSec < 1 {
		ttlSec = 1
	}
	untilUnix := until.Unix()
	if untilUnix <= now.Unix() {
		untilUnix = now.Unix() + 1
	}

	reason = strings.TrimSpace(reason)
	payload := modelCooldownPayload{
		Until:  untilUnix,
		Reason: reason,
		Hard:   hard,
	}
	key := ModelCooldownKey(accountID, bucketKey)

	if r.rdb == nil {
		r.memMu.Lock()
		r.memCooldowns[key] = payload
		r.memMu.Unlock()
	} else {
		data, err := json.Marshal(payload)
		if err != nil {
			return fmt.Errorf("marshal model cooldown: %w", err)
		}
		if err := r.rdb.Set(ctx, key, data, time.Duration(ttlSec)*time.Second).Err(); err != nil {
			return err
		}
	}

	r.enqueuePersist(modelCooldownPersistOp{
		accountID: accountID,
		bucketKey: bucketKey,
		until:     time.Unix(untilUnix, 0).UTC(),
		reason:    reason,
		hard:      hard,
	})
	return nil
}

// GetCooldown returns the active cooldown entry for (accountID, bucketKey), or nil
// when absent or expired.
func (r *ModelCooldownCacheRepo) GetCooldown(ctx context.Context, accountID int64, bucketKey string) (*service.ModelCooldownEntry, error) {
	if r == nil {
		return nil, nil
	}
	bucketKey = strings.TrimSpace(bucketKey)
	if accountID <= 0 || bucketKey == "" {
		return nil, nil
	}

	now := r.now()
	key := ModelCooldownKey(accountID, bucketKey)

	var payload modelCooldownPayload
	if r.rdb == nil {
		r.memMu.RLock()
		p, ok := r.memCooldowns[key]
		r.memMu.RUnlock()
		if !ok {
			return nil, nil
		}
		payload = p
	} else {
		val, err := r.rdb.Get(ctx, key).Result()
		if errors.Is(err, redis.Nil) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		if err := json.Unmarshal([]byte(val), &payload); err != nil {
			return nil, fmt.Errorf("unmarshal model cooldown: %w", err)
		}
	}

	until := time.Unix(payload.Until, 0)
	if !now.Before(until) {
		return nil, nil
	}
	return &service.ModelCooldownEntry{
		AccountID: accountID,
		BucketKey: bucketKey,
		Until:     until,
		Reason:    payload.Reason,
		Hard:      payload.Hard,
	}, nil
}

// GetCooldownsBatch fetches active cooldowns for the Cartesian product of accountIDs
// and bucketKeys using Redis Pipeline single-key GET (never cross-slot MGET).
// For each account with one or more active cooldowns across bucketKeys, the entry
// with the longest active Until timestamp is returned.
func (r *ModelCooldownCacheRepo) GetCooldownsBatch(ctx context.Context, accountIDs []int64, bucketKeys []string) (map[int64]*service.ModelCooldownEntry, error) {
	result := make(map[int64]*service.ModelCooldownEntry)
	if r == nil || len(accountIDs) == 0 || len(bucketKeys) == 0 {
		return result, nil
	}

	dedupAccounts := make([]int64, 0, len(accountIDs))
	seenAccounts := make(map[int64]struct{}, len(accountIDs))
	for _, id := range accountIDs {
		if id <= 0 {
			continue
		}
		if _, ok := seenAccounts[id]; ok {
			continue
		}
		seenAccounts[id] = struct{}{}
		dedupAccounts = append(dedupAccounts, id)
	}

	dedupBuckets := make([]string, 0, len(bucketKeys))
	seenBuckets := make(map[string]struct{}, len(bucketKeys))
	for _, bucket := range bucketKeys {
		bucket = strings.TrimSpace(bucket)
		if bucket == "" {
			continue
		}
		if _, ok := seenBuckets[bucket]; ok {
			continue
		}
		seenBuckets[bucket] = struct{}{}
		dedupBuckets = append(dedupBuckets, bucket)
	}

	if len(dedupAccounts) == 0 || len(dedupBuckets) == 0 {
		return result, nil
	}

	now := r.now()

	if r.rdb == nil {
		r.memMu.RLock()
		for _, accountID := range dedupAccounts {
			for _, bucketKey := range dedupBuckets {
				p, ok := r.memCooldowns[ModelCooldownKey(accountID, bucketKey)]
				if !ok {
					continue
				}
				until := time.Unix(p.Until, 0)
				if !now.Before(until) {
					continue
				}
				if existing, exists := result[accountID]; !exists || until.After(existing.Until) {
					result[accountID] = &service.ModelCooldownEntry{
						AccountID: accountID,
						BucketKey: bucketKey,
						Until:     until,
						Reason:    p.Reason,
						Hard:      p.Hard,
					}
				}
			}
		}
		r.memMu.RUnlock()
		return result, nil
	}

	type batchCmd struct {
		accountID int64
		bucketKey string
		cmd       *redis.StringCmd
	}

	cmds := make([]batchCmd, 0, len(dedupAccounts)*len(dedupBuckets))
	pipe := r.rdb.Pipeline()
	for _, accountID := range dedupAccounts {
		for _, bucketKey := range dedupBuckets {
			cmds = append(cmds, batchCmd{
				accountID: accountID,
				bucketKey: bucketKey,
				cmd:       pipe.Get(ctx, ModelCooldownKey(accountID, bucketKey)),
			})
		}
	}

	_, execErr := pipe.Exec(ctx)
	if execErr != nil && !errors.Is(execErr, redis.Nil) {
		return nil, execErr
	}

	for _, item := range cmds {
		val, err := item.cmd.Result()
		if errors.Is(err, redis.Nil) {
			continue
		}
		if err != nil {
			return nil, err
		}

		var payload modelCooldownPayload
		if err := json.Unmarshal([]byte(val), &payload); err != nil {
			continue
		}
		until := time.Unix(payload.Until, 0)
		if !now.Before(until) {
			continue
		}
		if existing, exists := result[item.accountID]; !exists || until.After(existing.Until) {
			result[item.accountID] = &service.ModelCooldownEntry{
				AccountID: item.accountID,
				BucketKey: item.bucketKey,
				Until:     until,
				Reason:    payload.Reason,
				Hard:      payload.Hard,
			}
		}
	}

	return result, nil
}

// ClearCooldown deletes the cooldown for (accountID, bucketKey) from the hot cache
// and enqueues an async PostgreSQL delete.
func (r *ModelCooldownCacheRepo) ClearCooldown(ctx context.Context, accountID int64, bucketKey string) error {
	if r == nil {
		return nil
	}
	bucketKey = strings.TrimSpace(bucketKey)
	if accountID <= 0 || bucketKey == "" {
		return nil
	}

	key := ModelCooldownKey(accountID, bucketKey)
	if r.rdb == nil {
		r.memMu.Lock()
		delete(r.memCooldowns, key)
		r.memMu.Unlock()
	} else {
		if err := r.rdb.Del(ctx, key).Err(); err != nil {
			return err
		}
	}

	r.enqueuePersist(modelCooldownPersistOp{
		accountID: accountID,
		bucketKey: bucketKey,
		clear:     true,
	})
	return nil
}

// SetModelCapacityExhausted marks a model as globally capacity-exhausted for ttl
// (defaults to 15s when ttl <= 0).
func (r *ModelCooldownCacheRepo) SetModelCapacityExhausted(ctx context.Context, model string, ttl time.Duration) error {
	if r == nil {
		return nil
	}
	model = strings.TrimSpace(model)
	if model == "" {
		return nil
	}
	if ttl <= 0 {
		ttl = service.DefaultModelCapacityExhaustedTTL
	}

	ttlSec := int64(math.Ceil(ttl.Seconds()))
	if ttlSec < 1 {
		ttlSec = 1
	}
	until := r.now().Add(time.Duration(ttlSec) * time.Second)
	key := ModelCapacityExhaustedKey(model)

	if r.rdb == nil {
		r.memMu.Lock()
		r.memCapExhausted[key] = until
		r.memMu.Unlock()
		return nil
	}

	return r.rdb.Set(ctx, key, strconv.FormatInt(until.Unix(), 10), time.Duration(ttlSec)*time.Second).Err()
}

// GetModelCapacityExhaustedUntil returns the active global capacity-exhausted
// deadline for model, if any.
func (r *ModelCooldownCacheRepo) GetModelCapacityExhaustedUntil(ctx context.Context, model string) (time.Time, bool, error) {
	if r == nil {
		return time.Time{}, false, nil
	}
	model = strings.TrimSpace(model)
	if model == "" {
		return time.Time{}, false, nil
	}

	now := r.now()
	key := ModelCapacityExhaustedKey(model)

	if r.rdb == nil {
		r.memMu.RLock()
		until, ok := r.memCapExhausted[key]
		r.memMu.RUnlock()
		if !ok || !now.Before(until) {
			return time.Time{}, false, nil
		}
		return until, true, nil
	}

	val, err := r.rdb.Get(ctx, key).Result()
	if errors.Is(err, redis.Nil) {
		return time.Time{}, false, nil
	}
	if err != nil {
		return time.Time{}, false, err
	}

	unixSec, err := strconv.ParseInt(strings.TrimSpace(val), 10, 64)
	if err != nil {
		return time.Time{}, false, fmt.Errorf("parse model capacity exhausted until: %w", err)
	}
	until := time.Unix(unixSec, 0)
	if !now.Before(until) {
		return time.Time{}, false, nil
	}
	return until, true, nil
}

func (r *ModelCooldownCacheRepo) enqueuePersist(op modelCooldownPersistOp) {
	if r == nil || r.db == nil {
		return
	}
	r.persistMu.RLock()
	defer r.persistMu.RUnlock()
	if r.persistClosed {
		return
	}
	select {
	case r.persistCh <- op:
	default:
		// Never block the hot path when PG persistence falls behind.
		logger.LegacyPrintf("repository.model_cooldown_cache", "async pg persist buffer full; dropping cooldown write account=%d bucket=%s", op.accountID, op.bucketKey)
	}
}

func (r *ModelCooldownCacheRepo) persistLoop() {
	defer r.wg.Done()

	ticker := time.NewTicker(r.flushInterval)
	defer ticker.Stop()

	pending := make(map[modelCooldownPersistKey]modelCooldownPersistOp)

	flush := func() {
		if len(pending) == 0 {
			return
		}
		batch := pending
		pending = make(map[modelCooldownPersistKey]modelCooldownPersistOp)
		r.flushPersistBatch(batch)
	}

	for {
		select {
		case op, ok := <-r.persistCh:
			if !ok {
				flush()
				return
			}
			pending[modelCooldownPersistKey{accountID: op.accountID, bucketKey: op.bucketKey}] = op
			if len(pending) >= r.maxBatchSize {
				flush()
			}
		case <-ticker.C:
			flush()
		}
	}
}

func (r *ModelCooldownCacheRepo) flushPersistBatch(batch map[modelCooldownPersistKey]modelCooldownPersistOp) {
	if r == nil || r.db == nil || len(batch) == 0 {
		return
	}

	upserts := make([]modelCooldownPersistOp, 0, len(batch))
	deletes := make([]modelCooldownPersistOp, 0)
	for _, op := range batch {
		if op.clear {
			deletes = append(deletes, op)
		} else {
			upserts = append(upserts, op)
		}
	}

	sortPersistOps := func(ops []modelCooldownPersistOp) {
		sort.Slice(ops, func(i, j int) bool {
			if ops[i].accountID != ops[j].accountID {
				return ops[i].accountID < ops[j].accountID
			}
			return ops[i].bucketKey < ops[j].bucketKey
		})
	}
	sortPersistOps(upserts)
	sortPersistOps(deletes)

	ctx, cancel := context.WithTimeout(context.Background(), defaultModelCooldownFlushTimeout)
	defer cancel()

	if len(upserts) > 0 {
		if err := r.execBatchUpsert(ctx, upserts); err != nil {
			logger.LegacyPrintf("repository.model_cooldown_cache", "async pg batch upsert failed count=%d err=%v", len(upserts), err)
		}
	}
	if len(deletes) > 0 {
		if err := r.execBatchDelete(ctx, deletes); err != nil {
			logger.LegacyPrintf("repository.model_cooldown_cache", "async pg batch delete failed count=%d err=%v", len(deletes), err)
		}
	}
}

func (r *ModelCooldownCacheRepo) execBatchUpsert(ctx context.Context, ops []modelCooldownPersistOp) error {
	var sb strings.Builder
	sb.WriteString("INSERT INTO account_model_cooldowns (account_id, bucket_key, cooldown_until, reason, is_hard, updated_at) VALUES ")
	args := make([]any, 0, len(ops)*5)
	for i, op := range ops {
		if i > 0 {
			sb.WriteString(", ")
		}
		base := i * 5
		fmt.Fprintf(&sb, "($%d, $%d, $%d, $%d, $%d, NOW())", base+1, base+2, base+3, base+4, base+5)
		args = append(args,
			op.accountID,
			truncateUTF8Bytes(op.bucketKey, maxModelCooldownBucketKeyPGBytes),
			op.until.UTC(),
			truncateUTF8Bytes(op.reason, maxModelCooldownReasonPGBytes),
			op.hard,
		)
	}
	sb.WriteString(" ON CONFLICT (account_id, bucket_key) DO UPDATE SET cooldown_until = EXCLUDED.cooldown_until, reason = EXCLUDED.reason, is_hard = EXCLUDED.is_hard, updated_at = NOW()")

	_, err := r.db.ExecContext(ctx, sb.String(), args...)
	return err
}

func (r *ModelCooldownCacheRepo) execBatchDelete(ctx context.Context, ops []modelCooldownPersistOp) error {
	var sb strings.Builder
	sb.WriteString("DELETE FROM account_model_cooldowns WHERE (account_id, bucket_key) IN (")
	args := make([]any, 0, len(ops)*2)
	for i, op := range ops {
		if i > 0 {
			sb.WriteString(", ")
		}
		base := i * 2
		fmt.Fprintf(&sb, "($%d, $%d)", base+1, base+2)
		args = append(args, op.accountID, truncateUTF8Bytes(op.bucketKey, maxModelCooldownBucketKeyPGBytes))
	}
	sb.WriteString(")")

	_, err := r.db.ExecContext(ctx, sb.String(), args...)
	return err
}

func truncateUTF8Bytes(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	// Walk back from maxBytes to a valid UTF-8 rune boundary.
	n := maxBytes
	for n > 0 && (s[n]&0xc0) == 0x80 {
		n--
	}
	return s[:n]
}
