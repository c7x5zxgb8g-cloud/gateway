package service

import "context"

const (
	// DefaultAntigravityImageMaxConcurrency is the default per-account concurrency
	// limit for Antigravity image generation requests (concurrency:ag_img:{accountID}).
	DefaultAntigravityImageMaxConcurrency = 1
)

// BucketRPMCache defines bucket-scoped per-account RPM tracking as a narrow
// optional extension interface implemented by repository.RPMCacheImpl so
// existing RPMCache mocks remain unaffected.
type BucketRPMCache interface {
	// IncrementBucketRPM atomically increments the current-minute RPM counter
	// for (accountID, bucket) using key rpm:{accountID}:{bucket}:{minuteTS}
	// with TTL 120s.
	IncrementBucketRPM(ctx context.Context, accountID int64, bucket string) (int64, error)

	// GetBucketRPMBatch reads current-minute RPM counters for accountIDs under
	// the given bucket via Redis Pipeline single-key GET (cluster-safe, zero MGET).
	GetBucketRPMBatch(ctx context.Context, accountIDs []int64, bucket string) (map[int64]int, error)
}

// AntigravityImageConcurrencyCache defines dedicated Antigravity image
// generation concurrency ZSET operations (concurrency:ag_img:{accountID}) as a
// narrow optional extension interface implemented by repository.concurrencyCache
// so existing ConcurrencyCache mocks remain unaffected.
type AntigravityImageConcurrencyCache interface {
	// AcquireAccountImageSlot atomically acquires a dedicated image slot for
	// accountID. If maxConcurrency <= 0, DefaultAntigravityImageMaxConcurrency
	// (1) is enforced.
	AcquireAccountImageSlot(ctx context.Context, accountID int64, maxConcurrency int, requestID string) (bool, error)

	// ReleaseAccountImageSlot releases a previously acquired image slot.
	ReleaseAccountImageSlot(ctx context.Context, accountID int64, requestID string) error

	// GetAccountImageConcurrency returns the current active (non-expired) image
	// concurrency count for accountID.
	GetAccountImageConcurrency(ctx context.Context, accountID int64) (int, error)
}

// SchedulerPriorityBucket groups read-only snapshot accounts that share the
// same scheduling priority. Buckets in SchedulerSnapshotIndex are ordered by
// ascending Priority (lower numeric value = higher scheduling priority).
type SchedulerPriorityBucket struct {
	Priority int
	Accounts []*Account
}

// SchedulerSnapshotIndex is a pre-built, immutable in-process index over a
// scheduler bucket snapshot. Built once per snapshot reload so hot-path
// scheduling can perform O(1) account lookups and priority-bucketed Top-K
// candidate sampling locally without scanning or re-sorting the full account
// slice on every request.
//
// All *Account pointers inside this index are shared read-only masters; callers
// must never mutate them in place.
type SchedulerSnapshotIndex struct {
	// Accounts holds all read-only master accounts in snapshot order.
	Accounts []*Account
	// ByID provides O(1) lookup from Account.ID to the read-only master account.
	ByID map[int64]*Account
	// PriorityBuckets groups accounts by ascending Account.Priority (highest priority first).
	PriorityBuckets []SchedulerPriorityBucket
}

// Len returns the total number of accounts in the indexed snapshot.
func (idx *SchedulerSnapshotIndex) Len() int {
	if idx == nil {
		return 0
	}
	return len(idx.Accounts)
}

// GetByID returns the read-only master account for id in O(1) time.
func (idx *SchedulerSnapshotIndex) GetByID(id int64) (*Account, bool) {
	if idx == nil || len(idx.ByID) == 0 {
		return nil, false
	}
	acc, ok := idx.ByID[id]
	return acc, ok
}

// SampleTopCandidates returns up to limit read-only master accounts walking
// PriorityBuckets in ascending priority order (highest priority first). If
// match is non-nil, only accounts for which match(acc) returns true are
// included. If limit <= 0, all matching accounts are returned.
func (idx *SchedulerSnapshotIndex) SampleTopCandidates(limit int, match func(*Account) bool) []*Account {
	return idx.SampleTopCandidatesWithOffset(limit, 0, match)
}

// SampleTopCandidatesWithOffset behaves like SampleTopCandidates, but starts
// scanning each priority bucket at offset % len(bucket.Accounts) (wrapping once
// around the bucket) so consecutive requests distribute smoothly across large
// single-priority tiers while inspecting only O(limit) candidates when match
// rates are high.
func (idx *SchedulerSnapshotIndex) SampleTopCandidatesWithOffset(limit int, offset uint64, match func(*Account) bool) []*Account {
	if idx == nil || len(idx.PriorityBuckets) == 0 {
		return nil
	}
	capHint := len(idx.Accounts)
	if limit > 0 && limit < capHint {
		capHint = limit
	}
	out := make([]*Account, 0, capHint)
	for _, bucket := range idx.PriorityBuckets {
		n := len(bucket.Accounts)
		if n == 0 {
			continue
		}
		start := int(offset % uint64(n))
		for i := 0; i < n; i++ {
			acc := bucket.Accounts[(start+i)%n]
			if acc == nil {
				continue
			}
			if match != nil && !match(acc) {
				continue
			}
			out = append(out, acc)
			if limit > 0 && len(out) >= limit {
				return out
			}
		}
	}
	return out
}

// SchedulerSnapshotIndexReader is an optional extension interface implemented
// by repository.schedulerCache exposing pre-built read-only in-process snapshot
// indexes without allocating or copying the entire account slice on every read.
type SchedulerSnapshotIndexReader interface {
	GetSnapshotIndex(ctx context.Context, bucket SchedulerBucket) (*SchedulerSnapshotIndex, bool, error)
}
