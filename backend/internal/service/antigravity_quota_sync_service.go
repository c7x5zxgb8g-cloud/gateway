package service

import (
	"context"
	"log/slog"
	"math"
	"math/rand/v2"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/antigravity"
	"github.com/alitto/pond/v2"
)

const (
	// QuotaWindowType5h identifies a 5-hour rolling quota window.
	QuotaWindowType5h = "5h"
	// QuotaWindowTypeWeekly identifies a weekly quota window.
	QuotaWindowTypeWeekly = "weekly"
	// AntigravityBucketGemini is the coarse Gemini group bucket key returned by
	// retrieveUserQuotaSummary when Google groups Gemini models together.
	AntigravityBucketGemini = "ag:gemini"

	defaultQuotaSyncWorkers             = 16
	defaultQuotaSyncPollInterval        = 5 * time.Second
	defaultQuotaSyncBatchLimit          = 64
	defaultQuotaSyncProxyQPS            = 1.5
	defaultQuotaSyncProxyBurst          = 1
	defaultQuotaSyncActiveMinInterval   = 15 * time.Minute
	defaultQuotaSyncActiveMaxInterval   = 20 * time.Minute
	defaultQuotaSyncIdleInterval        = 60 * time.Minute
	defaultQuotaSyncActiveRecencyWindow = 2 * time.Hour
	defaultQuotaSyncEnrollMaxJitter     = 30 * time.Minute
	defaultQuotaSyncResetJitterMin      = 5 * time.Second
	defaultQuotaSyncResetJitterMax      = 30 * time.Second
	defaultQuotaSyncPerAccountTimeout   = 30 * time.Second
)

// AccountQuotaWindow represents one quota window ("5h" or "weekly") for an
// account + model-family bucket, preserving Proto3 zero-value semantics via
// RemainingFraction (*float64) and Known.
type AccountQuotaWindow struct {
	AccountID         int64      `json:"account_id"`
	BucketKey         string     `json:"bucket_key"`
	WindowType        string     `json:"window_type"` // "5h" | "weekly"
	RemainingFraction *float64   `json:"remaining_fraction,omitempty"`
	Known             bool       `json:"known"`
	ResetAt           *time.Time `json:"reset_at,omitempty"`
	UpdatedAt         time.Time  `json:"updated_at"`
}

// QuotaWindowStore persists per-account quota windows (PG account_quota_windows
// + Redis Hash ag:quota:{accountID} TTL 2h) and manages the staggered sync
// schedule (Redis ZSET ag:quota_sync:schedule).
type QuotaWindowStore interface {
	SaveQuotaWindows(ctx context.Context, accountID int64, windows []AccountQuotaWindow) error
	GetQuotaWindowsBatch(ctx context.Context, accountIDs []int64) (map[int64][]AccountQuotaWindow, error)
	ScheduleSync(ctx context.Context, accountID int64, nextSyncAt time.Time) error
	PopDueSyncAccounts(ctx context.Context, now time.Time, limit int) ([]int64, error)
}

// AntigravityQuotaSyncConfig configures AntigravityQuotaSyncService intervals,
// worker concurrency, and per-proxy QPS throttling. Zero values fall back to
// production defaults.
type AntigravityQuotaSyncConfig struct {
	Workers             int
	PollInterval        time.Duration
	BatchLimit          int
	ProxyQPS            float64
	ProxyBurst          int
	ActiveMinInterval   time.Duration
	ActiveMaxInterval   time.Duration
	IdleInterval        time.Duration
	ActiveRecencyWindow time.Duration
	EnrollMaxJitter     time.Duration
	ResetJitterMin      time.Duration
	ResetJitterMax      time.Duration
	SyncTimeout         time.Duration
}

func (c AntigravityQuotaSyncConfig) withDefaults() AntigravityQuotaSyncConfig {
	if c.Workers <= 0 {
		c.Workers = defaultQuotaSyncWorkers
	}
	if c.PollInterval <= 0 {
		c.PollInterval = defaultQuotaSyncPollInterval
	}
	if c.BatchLimit <= 0 {
		c.BatchLimit = defaultQuotaSyncBatchLimit
	}
	if c.ProxyQPS <= 0 {
		c.ProxyQPS = defaultQuotaSyncProxyQPS
	}
	if c.ProxyBurst <= 0 {
		c.ProxyBurst = defaultQuotaSyncProxyBurst
	}
	if c.ActiveMinInterval <= 0 {
		c.ActiveMinInterval = defaultQuotaSyncActiveMinInterval
	}
	if c.ActiveMaxInterval < c.ActiveMinInterval {
		c.ActiveMaxInterval = defaultQuotaSyncActiveMaxInterval
		if c.ActiveMaxInterval < c.ActiveMinInterval {
			c.ActiveMaxInterval = c.ActiveMinInterval
		}
	}
	if c.IdleInterval <= 0 {
		c.IdleInterval = defaultQuotaSyncIdleInterval
	}
	if c.ActiveRecencyWindow <= 0 {
		c.ActiveRecencyWindow = defaultQuotaSyncActiveRecencyWindow
	}
	if c.EnrollMaxJitter <= 0 {
		c.EnrollMaxJitter = defaultQuotaSyncEnrollMaxJitter
	}
	if c.ResetJitterMin <= 0 {
		c.ResetJitterMin = defaultQuotaSyncResetJitterMin
	}
	if c.ResetJitterMax < c.ResetJitterMin {
		c.ResetJitterMax = defaultQuotaSyncResetJitterMax
		if c.ResetJitterMax < c.ResetJitterMin {
			c.ResetJitterMax = c.ResetJitterMin
		}
	}
	if c.SyncTimeout <= 0 {
		c.SyncTimeout = defaultQuotaSyncPerAccountTimeout
	}
	return c
}

// AntigravityQuotaSyncService executes staggered, per-proxy rate-limited, and
// event-driven (post-429 reset) Antigravity quota synchronization using a
// bounded pond/v2 worker pool and Redis ZSET schedule (ag:quota_sync:schedule).
type AntigravityQuotaSyncService struct {
	accountRepo  AccountRepository
	quotaFetcher *AntigravityQuotaFetcher
	store        QuotaWindowStore
	cfg          AntigravityQuotaSyncConfig

	proxyLimiter *proxyTokenBucket

	nowFunc     func() time.Time
	randFloat64 func() float64
	// fetchWindowsHook is an optional test seam; when nil, delegates to quotaFetcher.FetchQuotaWindows.
	fetchWindowsHook func(ctx context.Context, account *Account, proxyURL string) ([]AccountQuotaWindow, *QuotaResult, error)

	mu       sync.Mutex
	started  bool
	cancel   context.CancelFunc
	pool     pond.Pool
	loopWG   sync.WaitGroup
	inFlight map[int64]struct{}
}

// NewAntigravityQuotaSyncService constructs an AntigravityQuotaSyncService with
// default production tuning (16 pond workers, 1.5 QPS per proxy_id, 15-20m
// active / 60m idle sync intervals, 0-30m enrollment jitter, 5-30s post-reset
// jitter).
func NewAntigravityQuotaSyncService(
	accountRepo AccountRepository,
	quotaFetcher *AntigravityQuotaFetcher,
	store QuotaWindowStore,
) *AntigravityQuotaSyncService {
	return NewAntigravityQuotaSyncServiceWithConfig(accountRepo, quotaFetcher, store, AntigravityQuotaSyncConfig{})
}

// NewAntigravityQuotaSyncServiceWithConfig constructs an AntigravityQuotaSyncService
// with custom configuration.
func NewAntigravityQuotaSyncServiceWithConfig(
	accountRepo AccountRepository,
	quotaFetcher *AntigravityQuotaFetcher,
	store QuotaWindowStore,
	cfg AntigravityQuotaSyncConfig,
) *AntigravityQuotaSyncService {
	cfg = cfg.withDefaults()
	s := &AntigravityQuotaSyncService{
		accountRepo:  accountRepo,
		quotaFetcher: quotaFetcher,
		store:        store,
		cfg:          cfg,
		nowFunc:      time.Now,
		randFloat64:  rand.Float64,
		inFlight:     make(map[int64]struct{}),
	}
	s.proxyLimiter = newProxyTokenBucket(cfg.ProxyQPS, cfg.ProxyBurst, s.now)
	return s
}

func (s *AntigravityQuotaSyncService) now() time.Time {
	if s != nil && s.nowFunc != nil {
		return s.nowFunc()
	}
	return time.Now()
}

func (s *AntigravityQuotaSyncService) jitterDuration(minDur, maxDur time.Duration) time.Duration {
	if maxDur <= minDur {
		return minDur
	}
	f := 0.5
	if s != nil && s.randFloat64 != nil {
		f = s.randFloat64()
	} else {
		f = rand.Float64()
	}
	if f < 0 {
		f = 0
	} else if f > 1 {
		f = 1
	}
	span := maxDur - minDur
	return minDur + time.Duration(f*float64(span))
}

func (s *AntigravityQuotaSyncService) ensurePool() pond.Pool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pool == nil {
		s.pool = pond.NewPool(s.cfg.Workers)
	}
	return s.pool
}

// Start launches the background loop that drains due accounts from
// ag:quota_sync:schedule and dispatches them into the pond/v2 worker pool.
// Safe to call multiple times (subsequent calls are no-ops until Stop).
func (s *AntigravityQuotaSyncService) Start(ctx context.Context) {
	if s == nil || s.store == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}

	s.mu.Lock()
	if s.started {
		s.mu.Unlock()
		return
	}
	runCtx, cancel := context.WithCancel(ctx)
	s.cancel = cancel
	if s.pool == nil {
		s.pool = pond.NewPool(s.cfg.Workers)
	}
	s.started = true
	s.loopWG.Add(1)
	s.mu.Unlock()

	go s.runLoop(runCtx)
}

// Stop stops the background polling loop and waits for all in-flight pond/v2
// sync workers to complete cleanly. Safe to call multiple times or before Start.
func (s *AntigravityQuotaSyncService) Stop() {
	if s == nil {
		return
	}

	s.mu.Lock()
	cancel := s.cancel
	wasStarted := s.started
	s.started = false
	s.cancel = nil
	s.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if wasStarted {
		s.loopWG.Wait()
	}

	s.mu.Lock()
	pool := s.pool
	s.pool = nil
	s.mu.Unlock()

	if pool != nil {
		pool.StopAndWait()
	}
}

func (s *AntigravityQuotaSyncService) runLoop(ctx context.Context) {
	defer s.loopWG.Done()

	ticker := time.NewTicker(s.cfg.PollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if _, err := s.DrainOnce(ctx); err != nil && ctx.Err() == nil {
				slog.Warn("antigravity quota sync drain failed", "error", err)
			}
		}
	}
}

// DrainOnce pops up to BatchLimit due accounts from ag:quota_sync:schedule and
// submits each non-in-flight account to the pond/v2 worker pool.
func (s *AntigravityQuotaSyncService) DrainOnce(ctx context.Context) (int, error) {
	if s == nil || s.store == nil {
		return 0, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	accountIDs, err := s.store.PopDueSyncAccounts(ctx, s.now(), s.cfg.BatchLimit)
	if err != nil {
		return 0, err
	}
	if len(accountIDs) == 0 {
		return 0, nil
	}

	pool := s.ensurePool()
	submitted := 0
	for _, id := range accountIDs {
		if id <= 0 {
			continue
		}
		if !s.tryMarkInFlight(id) {
			continue
		}
		accountID := id
		submitted++
		pool.Submit(func() {
			defer s.clearInFlight(accountID)
			syncCtx, cancel := context.WithTimeout(ctx, s.cfg.SyncTimeout)
			defer cancel()
			if syncErr := s.SyncAccount(syncCtx, accountID); syncErr != nil && ctx.Err() == nil {
				slog.Debug("antigravity quota sync account failed", "account_id", accountID, "error", syncErr)
			}
		})
	}
	return submitted, nil
}

func (s *AntigravityQuotaSyncService) tryMarkInFlight(accountID int64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.inFlight[accountID]; exists {
		return false
	}
	s.inFlight[accountID] = struct{}{}
	return true
}

func (s *AntigravityQuotaSyncService) clearInFlight(accountID int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.inFlight, accountID)
}

// EnrollAccount schedules a newly enrolled Antigravity account with random
// jitter in [0, 30m] to prevent thundering herd bursts at startup or bulk import.
func (s *AntigravityQuotaSyncService) EnrollAccount(ctx context.Context, accountID int64) error {
	if s == nil || s.store == nil || accountID <= 0 {
		return nil
	}
	jitter := s.jitterDuration(0, s.cfg.EnrollMaxJitter)
	nextSyncAt := s.now().Add(jitter)
	return s.store.ScheduleSync(ctx, accountID, nextSyncAt)
}

// EnrollAllAccounts lists all Antigravity accounts and enrolls each fetchable
// (non-quarantined, non-dead, active) account with 0..30m staggered jitter.
func (s *AntigravityQuotaSyncService) EnrollAllAccounts(ctx context.Context) (int, error) {
	if s == nil || s.store == nil || s.accountRepo == nil {
		return 0, nil
	}
	accounts, err := s.accountRepo.ListByPlatform(ctx, PlatformAntigravity)
	if err != nil {
		return 0, err
	}
	enrolled := 0
	for i := range accounts {
		acc := &accounts[i]
		if !s.isAccountEligibleForSync(acc) {
			continue
		}
		if err := s.EnrollAccount(ctx, acc.ID); err != nil {
			return enrolled, err
		}
		enrolled++
	}
	return enrolled, nil
}

// ScheduleAfterReset is the event-driven 429 hook: it schedules a targeted
// quota sync at resetAt + rand(5..30s) in ag:quota_sync:schedule so quota
// recovery is observed promptly without polling storms.
func (s *AntigravityQuotaSyncService) ScheduleAfterReset(ctx context.Context, accountID int64, resetAt time.Time) error {
	if s == nil || s.store == nil || accountID <= 0 {
		return nil
	}
	base := resetAt
	now := s.now()
	if base.IsZero() || base.Before(now) {
		base = now
	}
	jitter := s.jitterDuration(s.cfg.ResetJitterMin, s.cfg.ResetJitterMax)
	return s.store.ScheduleSync(ctx, accountID, base.Add(jitter))
}

// NextSyncInterval returns the jittered next polling interval for account:
//   - Active accounts (active, schedulable, active lifecycle, used within
//     ActiveRecencyWindow): 15m..20m jittered.
//   - Idle/dormant accounts: 60m.
func (s *AntigravityQuotaSyncService) NextSyncInterval(account *Account, now time.Time) time.Duration {
	if s == nil {
		return defaultQuotaSyncIdleInterval
	}
	if s.isAccountActive(account, now) {
		return s.jitterDuration(s.cfg.ActiveMinInterval, s.cfg.ActiveMaxInterval)
	}
	return s.cfg.IdleInterval
}

func (s *AntigravityQuotaSyncService) isAccountActive(account *Account, now time.Time) bool {
	if account == nil || !account.IsActive() || !account.Schedulable {
		return false
	}
	switch account.EffectiveLifecycleState() {
	case AccountLifecycleQuarantined, AccountLifecycleDead:
		return false
	}
	if account.LastUsedAt == nil || account.LastUsedAt.IsZero() {
		return false
	}
	return now.Sub(*account.LastUsedAt) <= s.cfg.ActiveRecencyWindow
}

func (s *AntigravityQuotaSyncService) isAccountEligibleForSync(account *Account) bool {
	if account == nil || account.Platform != PlatformAntigravity {
		return false
	}
	if !account.IsActive() {
		return false
	}
	if isAntigravityQuotaFetchBlockedByLifecycle(account) {
		return false
	}
	if s.quotaFetcher != nil && s.fetchWindowsHook == nil {
		return s.quotaFetcher.CanFetch(account)
	}
	return account.GetCredential("access_token") != ""
}

// SyncAccount fetches quota windows for a single Antigravity account through
// the per-proxy_id rate limiter, persists extracted 5h/weekly AccountQuotaWindow
// rows to QuotaWindowStore, and schedules the next staggered sync.
func (s *AntigravityQuotaSyncService) SyncAccount(ctx context.Context, accountID int64) error {
	if s == nil || s.store == nil || s.accountRepo == nil || accountID <= 0 {
		return nil
	}

	account, err := s.accountRepo.GetByID(ctx, accountID)
	if err != nil {
		return err
	}
	if !s.isAccountEligibleForSync(account) {
		// Quarantined, dead, disabled, or non-Antigravity: skip HTTP fetch and do not reschedule.
		return nil
	}

	var proxyID int64
	if account.ProxyID != nil {
		proxyID = *account.ProxyID
	}
	if err := s.proxyLimiter.Wait(ctx, proxyID); err != nil {
		return err
	}

	var proxyURL string
	if s.quotaFetcher != nil {
		proxyURL = s.quotaFetcher.GetProxyURL(ctx, account)
	}

	var (
		windows  []AccountQuotaWindow
		result   *QuotaResult
		fetchErr error
	)
	if s.fetchWindowsHook != nil {
		windows, result, fetchErr = s.fetchWindowsHook(ctx, account, proxyURL)
	} else if s.quotaFetcher != nil {
		windows, result, fetchErr = s.quotaFetcher.FetchQuotaWindows(ctx, account, proxyURL)
	} else {
		return nil
	}

	now := s.now()
	nextInterval := s.NextSyncInterval(account, now)
	if result != nil && result.UsageInfo != nil && result.UsageInfo.IsForbidden {
		nextInterval = s.cfg.IdleInterval
	}

	var saveErr error
	if fetchErr == nil && len(windows) > 0 {
		saveErr = s.store.SaveQuotaWindows(ctx, account.ID, windows)
	}

	// Reschedule unless context was canceled so transient upstream errors do not
	// permanently evict an active account from ag:quota_sync:schedule.
	if ctx.Err() == nil {
		if schedErr := s.store.ScheduleSync(ctx, account.ID, now.Add(nextInterval)); schedErr != nil && fetchErr == nil && saveErr == nil {
			return schedErr
		}
	}

	if fetchErr != nil {
		return fetchErr
	}
	return saveErr
}

// ExtractAntigravityQuotaWindows extracts per-bucket 5h and weekly
// AccountQuotaWindow rows from fetchAvailableModels and retrieveUserQuotaSummary
// responses using antigravity.ResolveProto3RemainingFraction.
func ExtractAntigravityQuotaWindows(
	accountID int64,
	modelsResp *antigravity.FetchAvailableModelsResponse,
	summary *antigravity.QuotaSummaryResponse,
	now time.Time,
) []AccountQuotaWindow {
	if modelsResp == nil && summary == nil {
		return nil
	}
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}

	type windowKey struct {
		bucketKey  string
		windowType string
	}
	windowsMap := make(map[windowKey]AccountQuotaWindow)
	discoveredGeminiBuckets := make(map[string]struct{})

	// 1. Per-model 5h windows from fetchAvailableModels mapped to the 5 family buckets.
	if modelsResp != nil {
		// Deterministic iteration over models for stable tie-breaking.
		modelNames := make([]string, 0, len(modelsResp.Models))
		for name := range modelsResp.Models {
			modelNames = append(modelNames, name)
		}
		sort.Strings(modelNames)

		for _, modelName := range modelNames {
			modelInfo := modelsResp.Models[modelName]
			if modelInfo.QuotaInfo == nil {
				continue
			}
			bucketKey := AntigravityModelFamilyBucket(modelName)
			if bucketKey == "" {
				continue
			}
			if isGeminiFamilyBucket(bucketKey) {
				discoveredGeminiBuckets[bucketKey] = struct{}{}
			}

			frac, known := antigravity.ResolveProto3RemainingFraction(
				modelInfo.QuotaInfo.RemainingFraction,
				modelInfo.QuotaInfo.ResetTime,
			)
			resetAt := parseQuotaWindowResetAt(modelInfo.QuotaInfo.ResetTime)
			candidate := AccountQuotaWindow{
				AccountID:  accountID,
				BucketKey:  bucketKey,
				WindowType: QuotaWindowType5h,
				Known:      known,
				ResetAt:    resetAt,
				UpdatedAt:  now,
			}
			if known {
				f := frac
				candidate.RemainingFraction = &f
			}

			key := windowKey{bucketKey: bucketKey, windowType: QuotaWindowType5h}
			existing, exists := windowsMap[key]
			if !exists || shouldReplaceQuotaWindow(existing, candidate) {
				windowsMap[key] = candidate
			}
		}
	}

	// 2. Authoritative 5h and weekly windows from retrieveUserQuotaSummary.
	var coarseGeminiWeekly *AccountQuotaWindow
	if summary != nil {
		for _, group := range summary.Groups {
			for _, bucket := range group.Buckets {
				windowType := normalizeQuotaWindowType(bucket.Window, bucket.BucketID)
				if windowType == "" {
					continue
				}
				bucketKey := normalizeSummaryQuotaBucketKey(bucket.BucketID, windowType)
				if bucketKey == "" {
					continue
				}

				frac, known := antigravity.ResolveProto3RemainingFraction(
					bucket.RemainingFraction,
					bucket.ResetTime,
				)
				resetAt := parseQuotaWindowResetAt(bucket.ResetTime)
				w := AccountQuotaWindow{
					AccountID:  accountID,
					BucketKey:  bucketKey,
					WindowType: windowType,
					Known:      known,
					ResetAt:    resetAt,
					UpdatedAt:  now,
				}
				if known {
					f := frac
					w.RemainingFraction = &f
				}

				windowsMap[windowKey{bucketKey: bucketKey, windowType: windowType}] = w
				if bucketKey == AntigravityBucketGemini && windowType == QuotaWindowTypeWeekly {
					copied := cloneAccountQuotaWindow(w)
					coarseGeminiWeekly = &copied
				}
			}
		}
	}

	// 3. Propagate coarse Gemini weekly window to discovered Gemini family buckets
	// when no more specific weekly window exists for that family.
	if coarseGeminiWeekly != nil {
		for geminiBucket := range discoveredGeminiBuckets {
			key := windowKey{bucketKey: geminiBucket, windowType: QuotaWindowTypeWeekly}
			if _, exists := windowsMap[key]; !exists {
				propagated := cloneAccountQuotaWindow(*coarseGeminiWeekly)
				propagated.BucketKey = geminiBucket
				windowsMap[key] = propagated
			}
		}
	}

	if len(windowsMap) == 0 {
		return nil
	}

	out := make([]AccountQuotaWindow, 0, len(windowsMap))
	for _, w := range windowsMap {
		out = append(out, w)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].BucketKey != out[j].BucketKey {
			return out[i].BucketKey < out[j].BucketKey
		}
		return quotaWindowTypeOrder(out[i].WindowType) < quotaWindowTypeOrder(out[j].WindowType)
	})
	return out
}

func cloneAccountQuotaWindow(w AccountQuotaWindow) AccountQuotaWindow {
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

func quotaWindowTypeOrder(windowType string) int {
	switch windowType {
	case QuotaWindowType5h:
		return 0
	case QuotaWindowTypeWeekly:
		return 1
	default:
		return 2
	}
}

func shouldReplaceQuotaWindow(existing, candidate AccountQuotaWindow) bool {
	if candidate.Known && !existing.Known {
		return true
	}
	if !candidate.Known {
		return false
	}
	// Both known: prefer the tighter (smaller) remaining fraction; on tie, earlier ResetAt.
	ef := 0.0
	if existing.RemainingFraction != nil {
		ef = *existing.RemainingFraction
	}
	cf := 0.0
	if candidate.RemainingFraction != nil {
		cf = *candidate.RemainingFraction
	}
	if cf < ef {
		return true
	}
	if cf > ef {
		return false
	}
	if candidate.ResetAt != nil && (existing.ResetAt == nil || candidate.ResetAt.Before(*existing.ResetAt)) {
		return true
	}
	return false
}

func isGeminiFamilyBucket(bucketKey string) bool {
	switch bucketKey {
	case AntigravityBucketGeminiPro,
		AntigravityBucketGeminiArgon,
		AntigravityBucketGeminiFlash,
		AntigravityBucketGeminiImage:
		return true
	default:
		return false
	}
}

func parseQuotaWindowResetAt(raw string) *time.Time {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil
	}
	if t, err := time.Parse(time.RFC3339Nano, trimmed); err == nil {
		utc := t.UTC()
		return &utc
	}
	if t, err := time.Parse(time.RFC3339, trimmed); err == nil {
		utc := t.UTC()
		return &utc
	}
	return nil
}

func normalizeQuotaWindowType(window, bucketID string) string {
	switch strings.ToLower(strings.TrimSpace(window)) {
	case QuotaWindowType5h:
		return QuotaWindowType5h
	case QuotaWindowTypeWeekly:
		return QuotaWindowTypeWeekly
	}
	lowerID := strings.ToLower(strings.TrimSpace(bucketID))
	switch {
	case strings.HasSuffix(lowerID, "-5h"):
		return QuotaWindowType5h
	case strings.HasSuffix(lowerID, "-weekly"):
		return QuotaWindowTypeWeekly
	default:
		return ""
	}
}

func normalizeSummaryQuotaBucketKey(bucketID, windowType string) string {
	raw := strings.ToLower(strings.TrimSpace(bucketID))
	if raw == "" {
		return ""
	}
	if windowType != "" {
		raw = strings.TrimSuffix(raw, "-"+windowType)
	}
	raw = strings.TrimSuffix(raw, "-5h")
	raw = strings.TrimSuffix(raw, "-weekly")
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}

	switch raw {
	case "3p", "claude", AntigravityBucketClaude:
		return AntigravityBucketClaude
	case "gemini-pro", AntigravityBucketGeminiPro:
		return AntigravityBucketGeminiPro
	case "gemini-argon", AntigravityBucketGeminiArgon:
		return AntigravityBucketGeminiArgon
	case "gemini-flash", AntigravityBucketGeminiFlash:
		return AntigravityBucketGeminiFlash
	case "gemini-image", AntigravityBucketGeminiImage:
		return AntigravityBucketGeminiImage
	case "gemini", AntigravityBucketGemini:
		return AntigravityBucketGemini
	default:
		if family := AntigravityModelFamilyBucket(raw); family != "" {
			return family
		}
		return raw
	}
}

// proxyTokenBucket enforces a per-proxy_id QPS token bucket with sequential
// reservation slots and zero external dependencies.
type proxyTokenBucket struct {
	mu      sync.Mutex
	rate    float64
	burst   float64
	nowFunc func() time.Time
	buckets map[int64]*tokenBucketState
}

type tokenBucketState struct {
	tokens     float64
	lastRefill time.Time
}

func newProxyTokenBucket(qps float64, burst int, nowFunc func() time.Time) *proxyTokenBucket {
	if qps <= 0 {
		qps = defaultQuotaSyncProxyQPS
	}
	if burst <= 0 {
		burst = defaultQuotaSyncProxyBurst
	}
	if nowFunc == nil {
		nowFunc = time.Now
	}
	return &proxyTokenBucket{
		rate:    qps,
		burst:   float64(burst),
		nowFunc: nowFunc,
		buckets: make(map[int64]*tokenBucketState),
	}
}

// Wait blocks until a token is available for proxyID or ctx is canceled.
func (b *proxyTokenBucket) Wait(ctx context.Context, proxyID int64) error {
	if b == nil {
		return nil
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}

	b.mu.Lock()
	now := b.nowFunc()
	st, ok := b.buckets[proxyID]
	if !ok {
		st = &tokenBucketState{
			tokens:     b.burst,
			lastRefill: now,
		}
		b.buckets[proxyID] = st
	} else if elapsed := now.Sub(st.lastRefill).Seconds(); elapsed > 0 {
		st.tokens = math.Min(b.burst, st.tokens+elapsed*b.rate)
		st.lastRefill = now
	}

	st.tokens -= 1.0
	if st.tokens >= 0 {
		b.mu.Unlock()
		return nil
	}

	waitSeconds := -st.tokens / b.rate
	waitDur := time.Duration(math.Ceil(waitSeconds * float64(time.Second)))
	if waitDur < time.Millisecond {
		waitDur = time.Millisecond
	}
	b.mu.Unlock()

	timer := time.NewTimer(waitDur)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		// Refund the unused reservation token on cancellation.
		b.mu.Lock()
		if cur, exists := b.buckets[proxyID]; exists {
			cur.tokens = math.Min(b.burst, cur.tokens+1.0)
		}
		b.mu.Unlock()
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
