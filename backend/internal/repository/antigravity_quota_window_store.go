package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/redis/go-redis/v9"
)

const (
	// AntigravityQuotaSyncScheduleKey is the Redis ZSET key storing account IDs
	// scored by their next due quota sync timestamp (Unix seconds).
	AntigravityQuotaSyncScheduleKey = "ag:quota_sync:schedule"

	antigravityQuotaHashKeyPrefix  = "ag:quota:"
	AntigravityQuotaHashTTL        = 2 * time.Hour
	maxQuotaWindowBucketKeyPGBytes = 128
	maxQuotaWindowTypePGBytes      = 16
)

// popDueSyncAccountsScript atomically pops up to ARGV[2] due account IDs whose
// score is <= ARGV[1] from the single-key ZSET KEYS[1] (Redis Cluster safe).
var popDueSyncAccountsScript = redis.NewScript(`
local members = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, tonumber(ARGV[2]))
if #members == 0 then
	return {}
end
for i = 1, #members, 100 do
	local j = math.min(i + 99, #members)
	redis.call('ZREM', KEYS[1], unpack(members, i, j))
end
return members
`)

// AntigravityQuotaHashKey builds the Redis Cluster-safe single-key Hash name:
// ag:quota:{accountID}.
func AntigravityQuotaHashKey(accountID int64) string {
	return fmt.Sprintf("%s%d", antigravityQuotaHashKeyPrefix, accountID)
}

// AntigravityQuotaFieldKey builds the Hash field name `{bucket}:{windowType}`.
func AntigravityQuotaFieldKey(bucketKey, windowType string) string {
	return bucketKey + ":" + windowType
}

type memQuotaWindowBucket struct {
	fields    map[string]service.AccountQuotaWindow
	expiresAt time.Time
}

// AntigravityQuotaWindowStore implements service.QuotaWindowStore using:
//   - PostgreSQL `account_quota_windows` upsert (when db != nil)
//   - Redis Hash `ag:quota:{accountID}` (TTL 2h, field `{bucket}:{windowType}`)
//   - Redis Pipeline single-key `HGETALL` for batch reads (zero cross-slot MGET)
//   - Redis ZSET `ag:quota_sync:schedule` with single-key Lua atomic pop
//   - Thread-safe in-memory fallback when rdb == nil (for unit tests)
type AntigravityQuotaWindowStore struct {
	rdb     *redis.Client
	db      *sql.DB
	nowFunc func() time.Time

	memMu       sync.RWMutex
	memWindows  map[int64]*memQuotaWindowBucket
	memSchedule map[int64]time.Time
}

var _ service.QuotaWindowStore = (*AntigravityQuotaWindowStore)(nil)

// NewAntigravityQuotaWindowStore creates an AntigravityQuotaWindowStore.
// Both rdb and db are optional (nil-safe).
func NewAntigravityQuotaWindowStore(rdb *redis.Client, db *sql.DB) *AntigravityQuotaWindowStore {
	s := &AntigravityQuotaWindowStore{
		rdb:     rdb,
		db:      db,
		nowFunc: time.Now,
	}
	if rdb == nil {
		s.memWindows = make(map[int64]*memQuotaWindowBucket)
		s.memSchedule = make(map[int64]time.Time)
	}
	return s
}

func (s *AntigravityQuotaWindowStore) now() time.Time {
	if s != nil && s.nowFunc != nil {
		return s.nowFunc()
	}
	return time.Now()
}

// SaveQuotaWindows upserts account quota windows into PG `account_quota_windows`
// (when db != nil) and writes them into Redis Hash `ag:quota:{accountID}` with
// 2h TTL (or the in-memory fallback when rdb == nil).
func (s *AntigravityQuotaWindowStore) SaveQuotaWindows(ctx context.Context, accountID int64, windows []service.AccountQuotaWindow) error {
	if s == nil || accountID <= 0 || len(windows) == 0 {
		return nil
	}

	now := s.now().UTC()
	dedup := make(map[string]service.AccountQuotaWindow, len(windows))
	for _, w := range windows {
		bucketKey := strings.TrimSpace(w.BucketKey)
		windowType := strings.TrimSpace(w.WindowType)
		if bucketKey == "" || windowType == "" {
			continue
		}
		normalized := service.AccountQuotaWindow{
			AccountID:  accountID,
			BucketKey:  bucketKey,
			WindowType: windowType,
			Known:      w.Known,
			UpdatedAt:  w.UpdatedAt.UTC(),
		}
		if normalized.UpdatedAt.IsZero() {
			normalized.UpdatedAt = now
		}
		if w.Known {
			val := 0.0
			if w.RemainingFraction != nil {
				val = *w.RemainingFraction
			}
			normalized.RemainingFraction = &val
		}
		if w.ResetAt != nil && !w.ResetAt.IsZero() {
			rt := w.ResetAt.UTC()
			normalized.ResetAt = &rt
		}
		dedup[AntigravityQuotaFieldKey(bucketKey, windowType)] = normalized
	}
	if len(dedup) == 0 {
		return nil
	}

	normalizedList := make([]service.AccountQuotaWindow, 0, len(dedup))
	for _, w := range dedup {
		normalizedList = append(normalizedList, w)
	}
	sortQuotaWindows(normalizedList)

	var pgErr error
	if s.db != nil {
		pgErr = s.upsertQuotaWindowsPG(ctx, normalizedList)
	}

	var cacheErr error
	if s.rdb == nil {
		s.memMu.Lock()
		bucket, ok := s.memWindows[accountID]
		if !ok || !now.Before(bucket.expiresAt) {
			bucket = &memQuotaWindowBucket{
				fields: make(map[string]service.AccountQuotaWindow, len(normalizedList)),
			}
			s.memWindows[accountID] = bucket
		}
		for _, w := range normalizedList {
			bucket.fields[AntigravityQuotaFieldKey(w.BucketKey, w.WindowType)] = cloneQuotaWindow(w)
		}
		bucket.expiresAt = now.Add(AntigravityQuotaHashTTL)
		s.memMu.Unlock()
	} else {
		hashKey := AntigravityQuotaHashKey(accountID)
		hsetArgs := make([]any, 0, len(normalizedList)*2)
		for _, w := range normalizedList {
			raw, err := json.Marshal(w)
			if err != nil {
				cacheErr = fmt.Errorf("marshal quota window: %w", err)
				break
			}
			hsetArgs = append(hsetArgs, AntigravityQuotaFieldKey(w.BucketKey, w.WindowType), raw)
		}
		if cacheErr == nil {
			pipe := s.rdb.Pipeline()
			pipe.HSet(ctx, hashKey, hsetArgs...)
			pipe.Expire(ctx, hashKey, AntigravityQuotaHashTTL)
			if _, err := pipe.Exec(ctx); err != nil {
				cacheErr = err
			}
		}
	}

	return errors.Join(pgErr, cacheErr)
}

func (s *AntigravityQuotaWindowStore) upsertQuotaWindowsPG(ctx context.Context, windows []service.AccountQuotaWindow) error {
	var sb strings.Builder
	sb.WriteString("INSERT INTO account_quota_windows (account_id, bucket_key, window_type, remaining_fraction, reset_at, updated_at) VALUES ")
	args := make([]any, 0, len(windows)*6)
	for i, w := range windows {
		if i > 0 {
			sb.WriteString(", ")
		}
		base := i * 6
		fmt.Fprintf(&sb, "($%d, $%d, $%d, $%d, $%d, $%d)", base+1, base+2, base+3, base+4, base+5, base+6)

		var rf sql.NullFloat64
		if w.Known && w.RemainingFraction != nil {
			rf = sql.NullFloat64{Float64: *w.RemainingFraction, Valid: true}
		}
		var resetAt sql.NullTime
		if w.ResetAt != nil {
			resetAt = sql.NullTime{Time: w.ResetAt.UTC(), Valid: true}
		}
		args = append(args,
			w.AccountID,
			truncateUTF8Bytes(w.BucketKey, maxQuotaWindowBucketKeyPGBytes),
			truncateUTF8Bytes(w.WindowType, maxQuotaWindowTypePGBytes),
			rf,
			resetAt,
			w.UpdatedAt.UTC(),
		)
	}
	sb.WriteString(" ON CONFLICT (account_id, bucket_key, window_type) DO UPDATE SET remaining_fraction = EXCLUDED.remaining_fraction, reset_at = EXCLUDED.reset_at, updated_at = EXCLUDED.updated_at")

	_, err := s.db.ExecContext(ctx, sb.String(), args...)
	return err
}

// GetQuotaWindowsBatch reads quota windows for accountIDs using Redis Pipeline
// single-key `HGETALL ag:quota:{accountID}` (never cross-slot MGET), with a
// nil-Redis in-memory fallback for unit tests.
func (s *AntigravityQuotaWindowStore) GetQuotaWindowsBatch(ctx context.Context, accountIDs []int64) (map[int64][]service.AccountQuotaWindow, error) {
	result := make(map[int64][]service.AccountQuotaWindow)
	if s == nil || len(accountIDs) == 0 {
		return result, nil
	}

	dedupIDs := make([]int64, 0, len(accountIDs))
	seen := make(map[int64]struct{}, len(accountIDs))
	for _, id := range accountIDs {
		if id <= 0 {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		dedupIDs = append(dedupIDs, id)
	}
	if len(dedupIDs) == 0 {
		return result, nil
	}

	now := s.now().UTC()
	if s.rdb == nil {
		s.memMu.RLock()
		for _, id := range dedupIDs {
			bucket, ok := s.memWindows[id]
			if !ok || !now.Before(bucket.expiresAt) || len(bucket.fields) == 0 {
				continue
			}
			list := make([]service.AccountQuotaWindow, 0, len(bucket.fields))
			for _, w := range bucket.fields {
				list = append(list, cloneQuotaWindow(w))
			}
			sortQuotaWindows(list)
			result[id] = list
		}
		s.memMu.RUnlock()
		return result, nil
	}

	type batchCmd struct {
		accountID int64
		cmd       *redis.MapStringStringCmd
	}
	cmds := make([]batchCmd, 0, len(dedupIDs))
	pipe := s.rdb.Pipeline()
	for _, id := range dedupIDs {
		cmds = append(cmds, batchCmd{
			accountID: id,
			cmd:       pipe.HGetAll(ctx, AntigravityQuotaHashKey(id)),
		})
	}
	_, execErr := pipe.Exec(ctx)
	if execErr != nil && !errors.Is(execErr, redis.Nil) {
		return nil, execErr
	}

	for _, item := range cmds {
		fields, err := item.cmd.Result()
		if errors.Is(err, redis.Nil) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if len(fields) == 0 {
			continue
		}
		list := make([]service.AccountQuotaWindow, 0, len(fields))
		for fieldKey, raw := range fields {
			var w service.AccountQuotaWindow
			if err := json.Unmarshal([]byte(raw), &w); err != nil {
				continue
			}
			w.AccountID = item.accountID
			if w.BucketKey == "" || w.WindowType == "" {
				if idx := strings.LastIndex(fieldKey, ":"); idx > 0 && idx < len(fieldKey)-1 {
					if w.BucketKey == "" {
						w.BucketKey = fieldKey[:idx]
					}
					if w.WindowType == "" {
						w.WindowType = fieldKey[idx+1:]
					}
				}
			}
			list = append(list, w)
		}
		if len(list) > 0 {
			sortQuotaWindows(list)
			result[item.accountID] = list
		}
	}
	return result, nil
}

// ScheduleSync adds or updates accountID in the Redis ZSET
// `ag:quota_sync:schedule` with score = nextSyncAt (Unix seconds).
func (s *AntigravityQuotaWindowStore) ScheduleSync(ctx context.Context, accountID int64, nextSyncAt time.Time) error {
	if s == nil || accountID <= 0 {
		return nil
	}
	if s.rdb == nil {
		s.memMu.Lock()
		s.memSchedule[accountID] = nextSyncAt.UTC()
		s.memMu.Unlock()
		return nil
	}
	score := quotaSyncScore(nextSyncAt)
	return s.rdb.ZAdd(ctx, AntigravityQuotaSyncScheduleKey, redis.Z{
		Score:  score,
		Member: strconv.FormatInt(accountID, 10),
	}).Err()
}

// PopDueSyncAccounts atomically pops up to limit accounts with due time <= now
// from `ag:quota_sync:schedule` using a single-key Lua script (or in-memory
// fallback when rdb == nil).
func (s *AntigravityQuotaWindowStore) PopDueSyncAccounts(ctx context.Context, now time.Time, limit int) ([]int64, error) {
	if s == nil || limit <= 0 {
		return nil, nil
	}
	if s.rdb == nil {
		nowUTC := now.UTC()
		type dueEntry struct {
			accountID int64
			dueAt     time.Time
		}
		s.memMu.Lock()
		due := make([]dueEntry, 0)
		for id, dueAt := range s.memSchedule {
			if !dueAt.After(nowUTC) {
				due = append(due, dueEntry{accountID: id, dueAt: dueAt})
			}
		}
		sort.Slice(due, func(i, j int) bool {
			if !due[i].dueAt.Equal(due[j].dueAt) {
				return due[i].dueAt.Before(due[j].dueAt)
			}
			return due[i].accountID < due[j].accountID
		})
		if len(due) > limit {
			due = due[:limit]
		}
		out := make([]int64, 0, len(due))
		for _, item := range due {
			delete(s.memSchedule, item.accountID)
			out = append(out, item.accountID)
		}
		s.memMu.Unlock()
		return out, nil
	}

	maxScore := strconv.FormatFloat(quotaSyncScore(now), 'f', 3, 64)
	members, err := popDueSyncAccountsScript.Run(ctx, s.rdb, []string{AntigravityQuotaSyncScheduleKey}, maxScore, limit).StringSlice()
	if errors.Is(err, redis.Nil) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	out := make([]int64, 0, len(members))
	for _, member := range members {
		id, parseErr := strconv.ParseInt(strings.TrimSpace(member), 10, 64)
		if parseErr != nil || id <= 0 {
			continue
		}
		out = append(out, id)
	}
	return out, nil
}

func quotaSyncScore(t time.Time) float64 {
	return float64(t.UTC().UnixMilli()) / 1000.0
}

func cloneQuotaWindow(w service.AccountQuotaWindow) service.AccountQuotaWindow {
	out := w
	if w.RemainingFraction != nil {
		v := *w.RemainingFraction
		out.RemainingFraction = &v
	}
	if w.ResetAt != nil {
		t := *w.ResetAt
		out.ResetAt = &t
	}
	return out
}

func sortQuotaWindows(windows []service.AccountQuotaWindow) {
	sort.Slice(windows, func(i, j int) bool {
		if windows[i].BucketKey != windows[j].BucketKey {
			return windows[i].BucketKey < windows[j].BucketKey
		}
		oi := repoQuotaWindowOrder(windows[i].WindowType)
		oj := repoQuotaWindowOrder(windows[j].WindowType)
		if oi != oj {
			return oi < oj
		}
		return windows[i].WindowType < windows[j].WindowType
	})
}

func repoQuotaWindowOrder(windowType string) int {
	switch windowType {
	case service.QuotaWindowType5h:
		return 0
	case service.QuotaWindowTypeWeekly:
		return 1
	default:
		return 2
	}
}
