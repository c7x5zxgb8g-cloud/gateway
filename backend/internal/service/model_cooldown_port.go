package service

import (
	"context"
	"time"
)

const (
	// AICreditsCooldownBucket is the dedicated cooldown bucket written when an
	// Antigravity account exhausts its Google One AI Credits balance
	// (INSUFFICIENT_G1_CREDITS_BALANCE).
	AICreditsCooldownBucket = "AICredits"

	// DefaultModelCapacityExhaustedTTL is the default short cluster-wide TTL
	// for model-level capacity exhaustion (ag:cap_exhausted:<model>).
	DefaultModelCapacityExhaustedTTL = 15 * time.Second
)

// ModelCooldownEntry represents an active model or family-bucket cooldown for an account.
type ModelCooldownEntry struct {
	AccountID int64     `json:"account_id,omitempty"`
	BucketKey string    `json:"bucket_key,omitempty"`
	Until     time.Time `json:"until"`
	Reason    string    `json:"reason,omitempty"`
	Hard      bool      `json:"hard,omitempty"`
}

// ModelCooldownCache stores per-account model/bucket cooldowns and cluster-wide
// short-lived model capacity exhaustion signals independently of scheduler metadata
// snapshots (never writing sched:meta:* or bumping sched:meta:rev).
type ModelCooldownCache interface {
	SetCooldown(ctx context.Context, accountID int64, bucketKey string, until time.Time, reason string, hard bool) error
	GetCooldown(ctx context.Context, accountID int64, bucketKey string) (*ModelCooldownEntry, error)
	// GetCooldownsBatch returns the active cooldown entry per account if ANY of
	// bucketKeys is currently cooled down, choosing the entry with the longest
	// active Until timestamp.
	GetCooldownsBatch(ctx context.Context, accountIDs []int64, bucketKeys []string) (map[int64]*ModelCooldownEntry, error)
	ClearCooldown(ctx context.Context, accountID int64, bucketKey string) error
	SetModelCapacityExhausted(ctx context.Context, model string, ttl time.Duration) error
	GetModelCapacityExhaustedUntil(ctx context.Context, model string) (time.Time, bool, error)
}
