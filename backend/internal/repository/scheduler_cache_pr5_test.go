//go:build unit

package repository

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

func TestSchedulerCache_SnapshotIndex_ByIDAndPriorityBucketsAndTop64Sampling(t *testing.T) {
	ctx := context.Background()
	cache := newSchedulerCacheUnit(t)

	idxReader, ok := service.SchedulerCache(cache).(service.SchedulerSnapshotIndexReader)
	require.True(t, ok, "schedulerCache must implement service.SchedulerSnapshotIndexReader")

	bucket := service.SchedulerBucket{GroupID: 55, Platform: service.PlatformAntigravity, Mode: service.SchedulerModeSingle}
	token, err := cache.CaptureBucketWriteToken(ctx, bucket)
	require.NoError(t, err)

	// Build 150 accounts across priorities 30, 10, 20 (unsorted input order).
	accounts := make([]service.Account, 0, 150)
	for i := 1; i <= 50; i++ {
		accounts = append(accounts, service.Account{
			ID: int64(300 + i), Name: "p30", Platform: service.PlatformAntigravity,
			Type: service.AccountTypeOAuth, Status: service.StatusActive, Schedulable: true,
			Priority: 30, LifecycleState: service.AccountLifecycleActive, HealthScore: 90,
		})
	}
	for i := 1; i <= 50; i++ {
		accounts = append(accounts, service.Account{
			ID: int64(100 + i), Name: "p10", Platform: service.PlatformAntigravity,
			Type: service.AccountTypeOAuth, Status: service.StatusActive, Schedulable: true,
			Priority: 10, LifecycleState: service.AccountLifecycleActive, HealthScore: 95,
		})
	}
	for i := 1; i <= 50; i++ {
		accounts = append(accounts, service.Account{
			ID: int64(200 + i), Name: "p20", Platform: service.PlatformAntigravity,
			Type: service.AccountTypeOAuth, Status: service.StatusActive, Schedulable: true,
			Priority: 20, LifecycleState: service.AccountLifecycleActive, HealthScore: 85,
		})
	}
	require.NoError(t, cache.SetSnapshot(ctx, bucket, token, accounts))

	idx, hit, err := idxReader.GetSnapshotIndex(ctx, bucket)
	require.NoError(t, err)
	require.True(t, hit)
	require.NotNil(t, idx)
	require.Equal(t, 150, idx.Len())

	// O(1) ByID lookup.
	acc125, found := idx.GetByID(125)
	require.True(t, found)
	require.Equal(t, int64(125), acc125.ID)
	require.Equal(t, 10, acc125.Priority)
	require.Equal(t, service.AccountLifecycleActive, acc125.LifecycleState)
	require.Equal(t, 95, acc125.HealthScore)

	missing, found := idx.GetByID(999999)
	require.False(t, found)
	require.Nil(t, missing)

	// PriorityBuckets are sorted ascending: 10 -> 20 -> 30.
	require.Len(t, idx.PriorityBuckets, 3)
	require.Equal(t, 10, idx.PriorityBuckets[0].Priority)
	require.Len(t, idx.PriorityBuckets[0].Accounts, 50)
	require.Equal(t, 20, idx.PriorityBuckets[1].Priority)
	require.Len(t, idx.PriorityBuckets[1].Accounts, 50)
	require.Equal(t, 30, idx.PriorityBuckets[2].Priority)
	require.Len(t, idx.PriorityBuckets[2].Accounts, 50)

	// SampleTopCandidates(64, nil) returns all 50 priority-10 accounts + 14 priority-20 accounts.
	top64 := idx.SampleTopCandidates(64, nil)
	require.Len(t, top64, 64)
	for i := 0; i < 50; i++ {
		require.Equal(t, 10, top64[i].Priority)
		require.Equal(t, int64(101+i), top64[i].ID)
	}
	for i := 50; i < 64; i++ {
		require.Equal(t, 20, top64[i].Priority)
		require.Equal(t, int64(201+(i-50)), top64[i].ID)
	}

	// SampleTopCandidatesWithOffset rotates within buckets so consecutive calls cover different accounts.
	rotated := idx.SampleTopCandidatesWithOffset(10, 25, nil)
	require.Len(t, rotated, 10)
	require.Equal(t, int64(126), rotated[0].ID)
	require.Equal(t, int64(135), rotated[9].ID)

	// Predicate filtering stops early once limit is reached without scanning later tiers.
	evenOnly := idx.SampleTopCandidates(10, func(a *service.Account) bool {
		return a.ID%2 == 0
	})
	require.Len(t, evenOnly, 10)
	for _, a := range evenOnly {
		require.Equal(t, 10, a.Priority)
		require.Zero(t, a.ID%2)
	}

	// Warm subsequent call returns the exact same pre-built index pointer (zero rebuild).
	idx2, hit2, err := idxReader.GetSnapshotIndex(ctx, bucket)
	require.NoError(t, err)
	require.True(t, hit2)
	require.Same(t, idx, idx2, "warm snapshot read must reuse the exact same pre-built index")
}

func TestSchedulerCache_LeanSchedMeta_StripsBulkyBlobsKeepsSchedulingFields(t *testing.T) {
	ctx := context.Background()
	cache := newSchedulerCacheUnit(t)

	proxyID := int64(88)
	warmupUntil := time.Date(2026, time.December, 12, 14, 0, 0, 0, time.UTC)
	stateChangedAt := time.Date(2026, time.December, 12, 12, 0, 0, 0, time.UTC)
	hugeModelList := make([]string, 0, 200)
	for i := 0; i < 200; i++ {
		hugeModelList = append(hugeModelList, "cached-model-name-entry-"+strings.Repeat("x", 32))
	}
	hugeDebugDump := strings.Repeat("verbose_debug_trace_payload_", 400)
	hugeRawQuota := strings.Repeat("raw_quota_json_dump_", 400)

	account := service.Account{
		ID:                  501,
		Name:                "ag-lean-meta",
		Platform:            service.PlatformAntigravity,
		Type:                service.AccountTypeOAuth,
		Status:              service.StatusActive,
		Schedulable:         true,
		ProxyID:             &proxyID,
		Priority:            10,
		Concurrency:         3,
		LifecycleState:      service.AccountLifecycleWarmup,
		HealthScore:         82,
		ConsecutiveFailures: 1,
		StateChangedAt:      stateChangedAt,
		WarmupUntil:         &warmupUntil,
		QuarantineReason:    "",
		Credentials: map[string]any{
			"plan_type":     "Pro",
			"access_token":  "secret-token-never-in-meta",
			"refresh_token": "secret-refresh-never-in-meta",
		},
		Extra: map[string]any{
			// Scheduling-relevant fields that MUST be preserved:
			"model_rate_limits": map[string]any{
				"antigravity:claude": map[string]any{"rate_limit_reset_at": "2026-12-12T15:00:00Z"},
			},
			service.AccountExtraTLSFPProfileIDKey:          42,
			"enable_tls_fingerprint":                       true,
			"tier":                                         "ultra",
			"plan_type":                                    "Pro",
			service.AccountFSMExtraWarmupSuccessCount:      7,
			"codex_primary_used_percent":                   42.5,
			"codex_primary_window_minutes":                 300,
			"codex_primary_reset_after_seconds":            1800,
			"codex_primary_over_secondary_percent":         15.0,
			"grok_sched_utilization":                       0.65,
			"allow_overages":                               true,
			// Bulky non-scheduling blobs that MUST be stripped from sched:meta:{id}:
			"cached_models":            hugeModelList,
			"available_models":         hugeModelList,
			"verbose_debug_payload":    hugeDebugDump,
			"raw_quota_dump":           hugeRawQuota,
			"antigravity_raw_response": hugeRawQuota,
		},
	}

	require.NoError(t, cache.SetAccount(ctx, &account))

	fullRaw, err := cache.rdb.Get(ctx, schedulerAccountKey("501")).Bytes()
	require.NoError(t, err)
	metaRaw, err := cache.rdb.Get(ctx, schedulerAccountMetaKey("501")).Bytes()
	require.NoError(t, err)

	// Lean sched:meta payload must be dramatically smaller than full payload and drop all bulky blobs.
	require.Less(t, len(metaRaw)*5, len(fullRaw), "sched:meta must strip bulky non-scheduling Extra blobs")
	metaStr := string(metaRaw)
	for _, strippedKey := range []string{
		"cached_models",
		"available_models",
		"verbose_debug_payload",
		"raw_quota_dump",
		"antigravity_raw_response",
		"secret-token-never-in-meta",
		"secret-refresh-never-in-meta",
	} {
		require.NotContains(t, metaStr, strippedKey, "sched:meta must strip %s", strippedKey)
	}

	// Unmarshal sched:meta and verify every scheduling-relevant field survived round-trip.
	var meta service.Account
	require.NoError(t, json.Unmarshal(metaRaw, &meta))

	require.NotNil(t, meta.ProxyID)
	require.Equal(t, proxyID, *meta.ProxyID)
	require.Equal(t, service.AccountLifecycleWarmup, meta.LifecycleState)
	require.Equal(t, 82, meta.HealthScore)
	require.Equal(t, 1, meta.ConsecutiveFailures)
	require.NotNil(t, meta.WarmupUntil)
	require.True(t, meta.WarmupUntil.Equal(warmupUntil))
	require.Equal(t, "Pro", meta.GetCredential("plan_type"))

	require.Contains(t, meta.Extra, "model_rate_limits")
	require.Equal(t, float64(42), meta.Extra[service.AccountExtraTLSFPProfileIDKey])
	require.Equal(t, true, meta.Extra["enable_tls_fingerprint"])
	require.Equal(t, "ultra", meta.Extra["tier"])
	require.Equal(t, "Pro", meta.Extra["plan_type"])
	require.Equal(t, float64(7), meta.Extra[service.AccountFSMExtraWarmupSuccessCount])
	require.Equal(t, 42.5, meta.Extra["codex_primary_used_percent"])
	require.Equal(t, float64(300), meta.Extra["codex_primary_window_minutes"])
	require.Equal(t, float64(1800), meta.Extra["codex_primary_reset_after_seconds"])
	require.Equal(t, 15.0, meta.Extra["codex_primary_over_secondary_percent"])
	require.Equal(t, 0.65, meta.Extra["grok_sched_utilization"])
	require.Equal(t, true, meta.Extra["allow_overages"])
}
