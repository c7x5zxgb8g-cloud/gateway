package service

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	"github.com/alitto/pond/v2"
	"go.uber.org/zap"
)

const (
	gptDegradationAccountLockStripes = 256
	defaultGPTDegradationProxyQPS    = 1.0
	defaultGPTDegradationProxyBurst  = 1
	defaultGPTDegradationLoopTick    = 1 * time.Minute
)

// GPTDegradationServiceOption customizes optional GPTDegradationService
// runtime parameters (primarily useful for tuning and deterministic testing).
type GPTDegradationServiceOption func(*GPTDegradationService)

// WithGPTDegradationProxyRateLimit configures the per-proxy_id QPS and burst
// limit applied before dispatching reasoning probes.
func WithGPTDegradationProxyRateLimit(qps float64, burst int) GPTDegradationServiceOption {
	return func(s *GPTDegradationService) {
		if qps > 0 && burst > 0 {
			s.proxyQPS = qps
			s.proxyBurst = burst
		}
	}
}

// WithGPTDegradationNowFunc overrides the clock (for deterministic unit tests).
func WithGPTDegradationNowFunc(fn func() time.Time) GPTDegradationServiceOption {
	return func(s *GPTDegradationService) {
		if fn != nil {
			s.nowFunc = fn
		}
	}
}

// WithGPTDegradationSeedFunc overrides the challenge seed generator (for
// deterministic unit tests).
func WithGPTDegradationSeedFunc(fn func(accountID int64) int64) GPTDegradationServiceOption {
	return func(s *GPTDegradationService) {
		if fn != nil {
			s.seedFunc = fn
		}
	}
}

// WithGPTDegradationLoopTick overrides the background scheduler wakeup tick.
func WithGPTDegradationLoopTick(d time.Duration) GPTDegradationServiceOption {
	return func(s *GPTDegradationService) {
		if d > 0 {
			s.loopTick = d
		}
	}
}

// WithGPTDegradationDubiasVerifier attaches a Dubias model-identity fingerprint
// verifier used for dual verification alongside reasoning probes.
func WithGPTDegradationDubiasVerifier(verifier GPTDegradationDubiasVerifier) GPTDegradationServiceOption {
	return func(s *GPTDegradationService) {
		s.dubiasVerifier = verifier
	}
}

// GPTDegradationService detects reasoning degradation on ChatGPT OAuth
// (Plus/Team/Pro) accounts via clean-room mathematical reasoning probes and
// passive telemetry triggers, and performs strictly one-way atomic migrations
// into a configured Ultrafast degraded group.
//
// Invariant: Once an account transitions to state "degraded", automated sweeps
// and passive telemetry NEVER probe or migrate it back to normal groups.
// Restoration is exclusively via ManualRestoreAccount.
type GPTDegradationService struct {
	accountReader  GPTDegradationAccountReader
	migrationRepo  GPTDegradationMigrationRepo
	groupReader    GPTDegradationGroupReader
	probeExecutor  GPTDegradationProbeExecutor
	dubiasVerifier GPTDegradationDubiasVerifier
	configProvider GPTDegradationConfigProvider

	proxyQPS     float64
	proxyBurst   int
	proxyLimiter *proxyTokenBucket

	nowFunc  func() time.Time
	seedFunc func(accountID int64) int64
	loopTick time.Duration

	accountLocks [gptDegradationAccountLockStripes]sync.Mutex

	stateMu         sync.Mutex
	lastProbeAt     map[int64]time.Time
	passiveStreaks  map[int64]int
	passiveInFlight map[int64]struct{}

	hookMu        sync.RWMutex
	checkHook     func(result string)
	migrationHook func(direction, trigger string)
	snapshotHook  func(counts map[string]int)

	lifecycleMu sync.Mutex
	started     bool
	cancel      context.CancelFunc
	loopWG      sync.WaitGroup
	asyncPool   pond.Pool
	lastSweepAt time.Time

	seedCounter atomic.Int64
	bankSeq     atomic.Int64
}

// NewGPTDegradationService constructs a GPTDegradationService.
func NewGPTDegradationService(
	accountReader GPTDegradationAccountReader,
	migrationRepo GPTDegradationMigrationRepo,
	groupReader GPTDegradationGroupReader,
	probeExecutor GPTDegradationProbeExecutor,
	configProvider GPTDegradationConfigProvider,
	opts ...GPTDegradationServiceOption,
) *GPTDegradationService {
	s := &GPTDegradationService{
		accountReader:   accountReader,
		migrationRepo:   migrationRepo,
		groupReader:     groupReader,
		probeExecutor:   probeExecutor,
		configProvider:  configProvider,
		proxyQPS:        defaultGPTDegradationProxyQPS,
		proxyBurst:      defaultGPTDegradationProxyBurst,
		nowFunc:         time.Now,
		loopTick:        defaultGPTDegradationLoopTick,
		lastProbeAt:     make(map[int64]time.Time),
		passiveStreaks:  make(map[int64]int),
		passiveInFlight: make(map[int64]struct{}),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	s.proxyLimiter = newProxyTokenBucket(s.proxyQPS, s.proxyBurst, s.now)
	return s
}

// SetCheckHook registers an optional instance-level probe outcome hook in
// addition to the process-wide hook set via SetGPTDegradationCheckHook.
func (s *GPTDegradationService) SetCheckHook(fn func(result string)) {
	if s == nil {
		return
	}
	s.hookMu.Lock()
	s.checkHook = fn
	s.hookMu.Unlock()
}

// SetMigrationHook registers an optional instance-level migration hook in
// addition to the process-wide hook set via SetGPTDegradedMigrationHook.
func (s *GPTDegradationService) SetMigrationHook(fn func(direction, trigger string)) {
	if s == nil {
		return
	}
	s.hookMu.Lock()
	s.migrationHook = fn
	s.hookMu.Unlock()
}

// SetSnapshotHook registers an optional instance-level degraded-account count
// snapshot hook in addition to SetGPTDegradedAccountsSnapshotHook.
func (s *GPTDegradationService) SetSnapshotHook(fn func(counts map[string]int)) {
	if s == nil {
		return
	}
	s.hookMu.Lock()
	s.snapshotHook = fn
	s.hookMu.Unlock()
}

func (s *GPTDegradationService) emitCheckMetric(result string) {
	NotifyGPTDegradationCheck(result)
	s.hookMu.RLock()
	fn := s.checkHook
	s.hookMu.RUnlock()
	if fn != nil {
		fn(result)
	}
}

func (s *GPTDegradationService) emitMigrationMetric(direction, trigger string) {
	NotifyGPTDegradedMigration(direction, trigger)
	s.hookMu.RLock()
	fn := s.migrationHook
	s.hookMu.RUnlock()
	if fn != nil {
		fn(direction, trigger)
	}
}

func (s *GPTDegradationService) emitSnapshotMetric(counts map[string]int) {
	NotifyGPTDegradedAccountsSnapshot(counts)
	s.hookMu.RLock()
	fn := s.snapshotHook
	s.hookMu.RUnlock()
	if fn != nil {
		fn(counts)
	}
}

func (s *GPTDegradationService) now() time.Time {
	if s != nil && s.nowFunc != nil {
		return s.nowFunc()
	}
	return time.Now()
}

func (s *GPTDegradationService) nextSeed(accountID int64) int64 {
	if s != nil && s.seedFunc != nil {
		return s.seedFunc(accountID)
	}
	var buf [8]byte
	if _, err := rand.Read(buf[:]); err == nil {
		return int64(binary.LittleEndian.Uint64(buf[:]))
	}
	n := s.seedCounter.Add(1)
	return s.now().UnixNano() ^ (accountID * 0x9e3779b9) ^ n
}

func (s *GPTDegradationService) accountLock(accountID int64) *sync.Mutex {
	idx := accountID % gptDegradationAccountLockStripes
	if idx < 0 {
		idx = -idx
	}
	return &s.accountLocks[idx]
}

func (s *GPTDegradationService) effectiveConfig(ctx context.Context) *GPTDegradationConfig {
	if s == nil || s.configProvider == nil {
		return DefaultGPTDegradationConfig()
	}
	cfg := s.configProvider(ctx)
	if cfg == nil {
		return DefaultGPTDegradationConfig()
	}
	return cfg.Clone().Normalize()
}

func (s *GPTDegradationService) ensureAsyncPool(concurrency int) pond.Pool {
	if concurrency < minGPTDegradationConcurrency {
		concurrency = defaultGPTDegradationConcurrency
	} else if concurrency > maxGPTDegradationConcurrency {
		concurrency = maxGPTDegradationConcurrency
	}
	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()
	if s.asyncPool == nil {
		s.asyncPool = pond.NewPool(concurrency)
	}
	return s.asyncPool
}

// Start launches the background periodic sweep loop. The loop only executes
// sweeps when cfg.Enabled == true, and NEVER probes or restores already-degraded
// accounts. Safe to call multiple times until Stop.
func (s *GPTDegradationService) Start(ctx context.Context) {
	if s == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}

	s.lifecycleMu.Lock()
	if s.started {
		s.lifecycleMu.Unlock()
		return
	}
	runCtx, cancel := context.WithCancel(ctx)
	s.cancel = cancel
	s.started = true
	s.loopWG.Add(1)
	s.lifecycleMu.Unlock()

	go s.runLoop(runCtx)
}

// Stop halts the background sweep loop and waits for all in-flight passive and
// scheduled probes to complete cleanly. Safe to call multiple times or before Start.
func (s *GPTDegradationService) Stop() {
	if s == nil {
		return
	}

	s.lifecycleMu.Lock()
	cancel := s.cancel
	s.cancel = nil
	s.started = false
	pool := s.asyncPool
	s.asyncPool = nil
	s.lifecycleMu.Unlock()

	if cancel != nil {
		cancel()
	}
	s.loopWG.Wait()
	if pool != nil {
		pool.StopAndWait()
	}
}

func (s *GPTDegradationService) runLoop(ctx context.Context) {
	defer s.loopWG.Done()

	tick := s.loopTick
	if tick <= 0 {
		tick = defaultGPTDegradationLoopTick
	}
	ticker := time.NewTicker(tick)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			cfg := s.effectiveConfig(ctx)
			if !cfg.Enabled {
				continue
			}
			interval := time.Duration(cfg.ProbeIntervalMinutes) * time.Minute
			now := s.now()

			s.lifecycleMu.Lock()
			due := s.lastSweepAt.IsZero() || now.Sub(s.lastSweepAt) >= interval
			if due {
				s.lastSweepAt = now
			}
			s.lifecycleMu.Unlock()

			if !due {
				continue
			}

			if _, err := s.RunSweepOnce(ctx); err != nil && !errors.Is(err, context.Canceled) {
				logger.L().Warn("gpt degradation background sweep failed", zap.Error(err))
			}
		}
	}
}

// RunSweepOnce executes a single bounded-concurrency sweep over eligible
// non-degraded ChatGPT OAuth accounts bound to mapped normal groups.
// Already-degraded accounts are strictly skipped and NEVER auto-restored.
func (s *GPTDegradationService) RunSweepOnce(ctx context.Context) (*GPTDegradationSweepSummary, error) {
	if s == nil || s.migrationRepo == nil || s.accountReader == nil || s.probeExecutor == nil {
		return nil, ErrGPTDegradationNotConfigured
	}
	if ctx == nil {
		ctx = context.Background()
	}

	summary := &GPTDegradationSweepSummary{
		StartedAt: s.now(),
	}
	defer func() {
		summary.FinishedAt = s.now()
	}()

	cfg := s.effectiveConfig(ctx)
	if !cfg.Enabled {
		return summary, nil
	}

	candidates, err := s.migrationRepo.ListOpenAIOAuthDegradationCandidates(ctx)
	if err != nil {
		return summary, fmt.Errorf("list gpt degradation candidates: %w", err)
	}
	summary.Candidates = len(candidates)

	now := s.now()
	cooldown := time.Duration(cfg.PerAccountProbeCooldownMinutes) * time.Minute

	eligibleIDs := make([]int64, 0, len(candidates))
	for _, acc := range candidates {
		if !isGPTDegradationEligibleAccount(acc) || !acc.IsSchedulable() {
			summary.Skipped++
			continue
		}
		// STRICT ONE-WAY INVARIANT: never probe or restore already-degraded accounts.
		if ParseGPTDegradationRecord(acc.Extra).IsDegraded() {
			summary.Skipped++
			continue
		}
		targetID, removeIDs, ok := matchTargetDegradedGroup(acc, cfg)
		if !ok || targetID <= 0 || len(removeIDs) == 0 {
			summary.Skipped++
			continue
		}
		if s.isInProbeCooldown(acc.ID, now, cooldown) {
			summary.Skipped++
			continue
		}
		eligibleIDs = append(eligibleIDs, acc.ID)
	}

	if len(eligibleIDs) > 0 {
		var sumMu sync.Mutex
		pool := pond.NewPool(cfg.ProbeConcurrency)
		for _, accountID := range eligibleIDs {
			id := accountID
			pool.Submit(func() {
				if ctx.Err() != nil {
					return
				}
				res, checkErr := s.CheckAccount(ctx, id, GPTDegradationTriggerAutoProbe)
				sumMu.Lock()
				defer sumMu.Unlock()
				if checkErr != nil {
					if errors.Is(checkErr, ErrGPTDegradationAlreadyDegraded) ||
						errors.Is(checkErr, ErrGPTDegradationAccountIneligible) ||
						errors.Is(checkErr, ErrGPTDegradationTargetGroupMissing) {
						summary.Skipped++
						return
					}
					summary.Errors++
					return
				}
				if res == nil || res.Skipped {
					summary.Skipped++
					return
				}
				summary.Probed++
				switch res.Outcome {
				case GPTDegradationProbeOutcomePass:
					summary.Passed++
				case GPTDegradationProbeOutcomeFailAnswer,
					GPTDegradationProbeOutcomeFailReasoningTruncated,
					GPTDegradationProbeOutcomeFailFingerprint:
					if res.Migrated {
						summary.Migrated++
					} else {
						summary.Suspect++
					}
				case GPTDegradationProbeOutcomeError:
					summary.Errors++
				}
			})
		}
		pool.StopAndWait()
	}

	_, _ = s.RefreshDegradedAccountsMetric(ctx)
	return summary, nil
}

// CheckAccount executes a clean-room reasoning probe against a single eligible
// ChatGPT OAuth account and updates its degradation state.
//
// Transient upstream errors (429/5xx/timeout/network) are recorded with outcome
// "error" without incrementing consecutive_failures and never trigger migration.
// Reaching cfg.DegradeThreshold consecutive failures triggers an atomic one-way
// migration to the resolved Ultrafast degraded group.
func (s *GPTDegradationService) CheckAccount(
	ctx context.Context,
	accountID int64,
	trigger string,
) (*GPTDegradationCheckResult, error) {
	if s == nil || s.accountReader == nil || s.migrationRepo == nil || s.probeExecutor == nil {
		return nil, ErrGPTDegradationNotConfigured
	}
	if ctx == nil {
		ctx = context.Background()
	}
	trigger = normalizeGPTDegradationTrigger(trigger)

	mu := s.accountLock(accountID)
	mu.Lock()
	defer mu.Unlock()

	acc, err := s.accountReader.GetByID(ctx, accountID)
	if err != nil {
		return nil, fmt.Errorf("load account %d: %w", accountID, err)
	}
	if !isGPTDegradationEligibleAccount(acc) {
		return &GPTDegradationCheckResult{
			AccountID:  accountID,
			Trigger:    trigger,
			Skipped:    true,
			SkipReason: "ineligible_account",
		}, ErrGPTDegradationAccountIneligible
	}

	existing := ParseGPTDegradationRecord(acc.Extra)
	if existing.IsDegraded() {
		return &GPTDegradationCheckResult{
			AccountID:           accountID,
			Trigger:             trigger,
			Skipped:             true,
			SkipReason:          "already_degraded",
			State:               GPTDegradationStateDegraded,
			ConsecutiveFailures: existing.ConsecutiveFailures,
			OriginGroupIDs:      append([]int64(nil), existing.OriginGroupIDs...),
			TargetGroupID:       existing.TargetDegradedGroupID,
		}, ErrGPTDegradationAlreadyDegraded
	}

	curState := GPTDegradationStateNormal
	prevFailures := 0
	if existing != nil {
		curState = existing.State
		prevFailures = existing.ConsecutiveFailures
	}

	if !acc.IsSchedulable() {
		return &GPTDegradationCheckResult{
			AccountID:           accountID,
			Trigger:             trigger,
			Skipped:             true,
			SkipReason:          "account_not_schedulable",
			State:               curState,
			ConsecutiveFailures: prevFailures,
		}, nil
	}

	cfg := s.effectiveConfig(ctx)
	targetGroupID, removeGroupIDs, err := s.resolveAndValidateTargetGroup(ctx, acc, cfg, 0)
	if err != nil {
		return nil, err
	}
	if len(removeGroupIDs) == 0 {
		return &GPTDegradationCheckResult{
			AccountID:           accountID,
			Trigger:             trigger,
			Skipped:             true,
			SkipReason:          "already_in_target_group",
			State:               curState,
			ConsecutiveFailures: prevFailures,
			TargetGroupID:       targetGroupID,
		}, nil
	}

	probeTimeout := time.Duration(cfg.ProbeTimeoutSeconds) * time.Second
	var proxyID int64
	if acc.ProxyID != nil {
		proxyID = *acc.ProxyID
	}

	s.recordProbeAttempt(accountID, s.now())
	primaryRun, probeErr := s.runSingleReasoningProbe(ctx, acc, proxyID, cfg, probeTimeout)
	if probeErr != nil {
		return s.handleTransientProbeError(ctx, acc, existing, cfg, trigger, probeErr), nil
	}

	dubiasActive := cfg.DubiasEnabled && s.dubiasVerifier != nil
	runDubias := func(observedModel string) *GPTDegradationDubiasResult {
		if !dubiasActive {
			return nil
		}
		return s.dubiasVerifier.VerifyModelFingerprint(
			ctx,
			acc,
			cfg,
			observedModel,
			func(pCtx context.Context, pReq GPTDegradationProbeRequest) (*GPTDegradationProbeResponse, error) {
				return s.executeRateLimitedProbe(pCtx, acc, proxyID, pReq)
			},
		)
	}

	persistNormal := func(
		run *singleReasoningProbeRun,
		answerMatched bool,
		dubiasRes *GPTDegradationDubiasResult,
		extraDurationMs int64,
	) (*GPTDegradationCheckResult, error) {
		probeAt := s.now()
		rec := nextRecordBase(existing)
		rec.State = GPTDegradationStateNormal
		rec.ConsecutiveFailures = 0
		rec.Reason = ""
		rec.Evidence = ""
		rec.LastProbeAt = &probeAt
		rec.LastProbeOutcome = string(GPTDegradationProbeOutcomePass)
		rec.LastReasoningTokens = run.resp.ReasoningTokens
		rec.LastAnswerMatched = answerMatched
		rec.LastModel = run.modelUsed
		applyDubiasResultToRecord(rec, dubiasRes)

		if err := s.migrationRepo.UpdateAccountDegradationExtra(ctx, accountID, rec); err != nil {
			return nil, fmt.Errorf("persist passed gpt degradation probe for account %d: %w", accountID, err)
		}
		s.resetPassiveStreak(accountID)

		res := newBaseCheckResult(accountID, trigger, targetGroupID, run, GPTDegradationProbeOutcomePass, answerMatched, extraDurationMs)
		res.State = GPTDegradationStateNormal
		res.ConsecutiveFailures = 0
		applyDubiasResultToCheckResult(res, cfg.DubiasMode, dubiasRes)
		return res, nil
	}

	persistSuspect := func(
		run *singleReasoningProbeRun,
		outcome GPTDegradationProbeOutcome,
		newFailures int,
		evalReason string,
		evidence string,
		dubiasRes *GPTDegradationDubiasResult,
		extraDurationMs int64,
	) (*GPTDegradationCheckResult, error) {
		probeAt := s.now()
		rec := nextRecordBase(existing)
		rec.State = GPTDegradationStateSuspect
		rec.ConsecutiveFailures = newFailures
		rec.Reason = evalReason
		rec.Evidence = evidence
		rec.LastProbeAt = &probeAt
		rec.LastProbeOutcome = string(outcome)
		rec.LastReasoningTokens = run.resp.ReasoningTokens
		rec.LastAnswerMatched = run.answerMatched
		rec.LastModel = run.modelUsed
		applyDubiasResultToRecord(rec, dubiasRes)

		if err := s.migrationRepo.UpdateAccountDegradationExtra(ctx, accountID, rec); err != nil {
			return nil, fmt.Errorf("persist suspect gpt degradation state for account %d: %w", accountID, err)
		}

		res := newBaseCheckResult(accountID, trigger, targetGroupID, run, outcome, run.answerMatched, extraDurationMs)
		res.State = GPTDegradationStateSuspect
		res.ConsecutiveFailures = newFailures
		res.Reason = evalReason
		res.Evidence = evidence
		applyDubiasResultToCheckResult(res, cfg.DubiasMode, dubiasRes)
		return res, nil
	}

	persistDegraded := func(
		run *singleReasoningProbeRun,
		outcome GPTDegradationProbeOutcome,
		newFailures int,
		evalReason string,
		evidence string,
		dubiasRes *GPTDegradationDubiasResult,
		extraDurationMs int64,
	) (*GPTDegradationCheckResult, error) {
		probeAt := s.now()
		originSnapshot := accountGroupIDs(acc)
		rec := nextRecordBase(existing)
		rec.State = GPTDegradationStateDegraded
		rec.OriginGroupIDs = originSnapshot
		rec.TargetDegradedGroupID = targetGroupID
		rec.DegradedAt = &probeAt
		rec.ConsecutiveFailures = newFailures
		rec.Reason = evalReason
		rec.Evidence = evidence
		rec.LastProbeAt = &probeAt
		rec.LastProbeOutcome = string(outcome)
		rec.LastReasoningTokens = run.resp.ReasoningTokens
		rec.LastAnswerMatched = run.answerMatched
		rec.LastModel = run.modelUsed
		applyDubiasResultToRecord(rec, dubiasRes)

		txOriginGroupIDs, migErr := s.migrationRepo.MigrateAccountGroupsAtomic(
			ctx,
			accountID,
			removeGroupIDs,
			[]int64{targetGroupID},
			rec.ToExtraPatch(),
		)
		if migErr != nil {
			return nil, fmt.Errorf("atomic migration to degraded group %d for account %d: %w", targetGroupID, accountID, migErr)
		}

		finalOrigin := originSnapshot
		if len(txOriginGroupIDs) > 0 {
			finalOrigin = dedupePositiveInt64s(txOriginGroupIDs)
			if !slices.Equal(finalOrigin, originSnapshot) {
				rec.OriginGroupIDs = finalOrigin
				if updateErr := s.migrationRepo.UpdateAccountDegradationExtra(ctx, accountID, rec); updateErr != nil {
					logger.L().Warn(
						"failed to reconcile origin_group_ids after atomic degradation migration",
						zap.Int64("account_id", accountID),
						zap.Error(updateErr),
					)
				}
			}
		}

		s.resetPassiveStreak(accountID)
		s.emitMigrationMetric(GPTDegradationDirectionToDegraded, trigger)

		res := newBaseCheckResult(accountID, trigger, targetGroupID, run, outcome, run.answerMatched, extraDurationMs)
		res.State = GPTDegradationStateDegraded
		res.ConsecutiveFailures = newFailures
		res.Migrated = true
		res.OriginGroupIDs = finalOrigin
		res.TargetGroupID = targetGroupID
		res.Reason = evalReason
		res.Evidence = evidence
		applyDubiasResultToCheckResult(res, cfg.DubiasMode, dubiasRes)
		return res, nil
	}

	applyFailure := func(
		run *singleReasoningProbeRun,
		outcome GPTDegradationProbeOutcome,
		newFailures int,
		evalReason string,
		evidence string,
		dubiasRes *GPTDegradationDubiasResult,
		extraDurationMs int64,
	) (*GPTDegradationCheckResult, error) {
		if newFailures < cfg.DegradeThreshold {
			return persistSuspect(run, outcome, newFailures, evalReason, evidence, dubiasRes, extraDurationMs)
		}
		return persistDegraded(run, outcome, newFailures, evalReason, evidence, dubiasRes, extraDurationMs)
	}

	// Primary probe passed.
	if primaryRun.outcome == GPTDegradationProbeOutcomePass {
		if dubiasActive && cfg.DubiasMode == GPTDegradationDubiasModeOr {
			dubiasRes := runDubias(primaryRun.modelUsed)
			dubiasDurationMs := dubiasResultDurationMs(dubiasRes)
			if dubiasRes != nil && dubiasRes.Verdict == GPTDegradationDubiasVerdictMismatch {
				s.emitCheckMetric(string(GPTDegradationProbeOutcomeFailFingerprint))
				evidence := buildReasoningEvidence(primaryRun, cfg, formatDubiasEvidence(dubiasRes))
				return applyFailure(
					primaryRun,
					GPTDegradationProbeOutcomeFailFingerprint,
					prevFailures+1,
					dubiasRes.Reason,
					evidence,
					dubiasRes,
					dubiasDurationMs,
				)
			}
			s.emitCheckMetric(string(GPTDegradationProbeOutcomePass))
			return persistNormal(primaryRun, true, dubiasRes, dubiasDurationMs)
		}

		s.emitCheckMetric(string(GPTDegradationProbeOutcomePass))
		return persistNormal(primaryRun, true, nil, 0)
	}

	// Primary probe failed (fail_answer or fail_reasoning_truncated).
	if !dubiasActive || cfg.DubiasMode == GPTDegradationDubiasModeOr {
		s.emitCheckMetric(string(primaryRun.outcome))
		evidence := buildReasoningEvidence(primaryRun, cfg, "")
		return applyFailure(primaryRun, primaryRun.outcome, prevFailures+1, primaryRun.evalReason, evidence, nil, 0)
	}

	dubiasRes := runDubias(primaryRun.modelUsed)
	dubiasDurationMs := dubiasResultDurationMs(dubiasRes)

	if cfg.DubiasMode == GPTDegradationDubiasModeAnd {
		switch dubiasRes.Verdict {
		case GPTDegradationDubiasVerdictMismatch:
			s.emitCheckMetric(string(primaryRun.outcome))
			reason := combineDegradationReasons(primaryRun.evalReason, dubiasRes.Reason)
			evidence := buildReasoningEvidence(primaryRun, cfg, formatDubiasEvidence(dubiasRes))
			return applyFailure(primaryRun, primaryRun.outcome, prevFailures+1, reason, evidence, dubiasRes, dubiasDurationMs)

		case GPTDegradationDubiasVerdictMatch:
			// Matching fingerprint vetoes the primary failure under AND mode.
			s.emitCheckMetric(string(GPTDegradationProbeOutcomePass))
			return persistNormal(primaryRun, primaryRun.answerMatched, dubiasRes, dubiasDurationMs)

		case GPTDegradationDubiasVerdictSkippedUnenrolled:
			s.emitCheckMetric(string(primaryRun.outcome))
			evidence := buildReasoningEvidence(primaryRun, cfg, formatDubiasEvidence(dubiasRes))
			return applyFailure(primaryRun, primaryRun.outcome, prevFailures+1, primaryRun.evalReason, evidence, dubiasRes, dubiasDurationMs)

		default: // inconclusive or error -> do not increment consecutive_failures or migrate
			s.emitCheckMetric(string(GPTDegradationProbeOutcomeError))
			probeAt := s.now()
			rec := nextRecordBase(existing)
			if rec.State == "" {
				rec.State = GPTDegradationStateNormal
			}
			rec.LastProbeAt = &probeAt
			rec.LastProbeOutcome = string(GPTDegradationProbeOutcomeError)
			rec.LastModel = primaryRun.modelUsed
			rec.LastReasoningTokens = primaryRun.resp.ReasoningTokens
			rec.LastAnswerMatched = primaryRun.answerMatched
			rec.Reason = dubiasRes.Reason
			applyDubiasResultToRecord(rec, dubiasRes)

			if updateErr := s.migrationRepo.UpdateAccountDegradationExtra(ctx, accountID, rec); updateErr != nil {
				logger.L().Warn(
					"failed to persist inconclusive dubias result",
					zap.Int64("account_id", accountID),
					zap.Error(updateErr),
				)
			}

			res := newBaseCheckResult(accountID, trigger, targetGroupID, primaryRun, GPTDegradationProbeOutcomeError, primaryRun.answerMatched, dubiasDurationMs)
			res.State = rec.State
			res.ConsecutiveFailures = rec.ConsecutiveFailures
			res.Reason = dubiasRes.Reason
			applyDubiasResultToCheckResult(res, cfg.DubiasMode, dubiasRes)
			return res, nil
		}
	}

	// Default mode: "cascade"
	switch dubiasRes.Verdict {
	case GPTDegradationDubiasVerdictMismatch:
		// Dual confirmation: reasoning probe failed AND dubias confirmed model replacement.
		s.emitCheckMetric(string(GPTDegradationProbeOutcomeFailFingerprint))
		effectiveFailures := max(prevFailures+1, cfg.DegradeThreshold)
		reason := combineDegradationReasons(primaryRun.evalReason, dubiasRes.Reason)
		evidence := buildReasoningEvidence(primaryRun, cfg, formatDubiasEvidence(dubiasRes))
		return persistDegraded(primaryRun, GPTDegradationProbeOutcomeFailFingerprint, effectiveFailures, reason, evidence, dubiasRes, dubiasDurationMs)

	case GPTDegradationDubiasVerdictMatch:
		// Model identity matches; recheck once immediately to separate random
		// transient mistake from genuine same-model reasoning truncation.
		recheckRun, recheckErr := s.runSingleReasoningProbe(ctx, acc, proxyID, cfg, probeTimeout)
		if recheckErr != nil {
			s.emitCheckMetric(string(primaryRun.outcome))
			reason := fmt.Sprintf("%s (dubias matched; recheck error: %v)", primaryRun.evalReason, recheckErr)
			evidence := buildReasoningEvidence(primaryRun, cfg, "dubias=match recheck=error "+formatDubiasEvidence(dubiasRes))
			return persistSuspect(primaryRun, primaryRun.outcome, prevFailures+1, reason, evidence, dubiasRes, dubiasDurationMs)
		}

		extraMs := dubiasDurationMs + recheckRun.elapsed.Milliseconds()
		if recheckRun.outcome == GPTDegradationProbeOutcomePass {
			s.emitCheckMetric(string(GPTDegradationProbeOutcomePass))
			return persistNormal(recheckRun, true, dubiasRes, extraMs)
		}

		s.emitCheckMetric(string(recheckRun.outcome))
		evidence := buildReasoningEvidence(recheckRun, cfg, "dubias=match recheck=fail "+formatDubiasEvidence(dubiasRes))
		return applyFailure(recheckRun, recheckRun.outcome, prevFailures+2, recheckRun.evalReason, evidence, dubiasRes, extraMs)

	default:
		// skipped_unenrolled, inconclusive, or error -> fall back cleanly to PR-7 primary counting.
		s.emitCheckMetric(string(primaryRun.outcome))
		evidence := buildReasoningEvidence(primaryRun, cfg, formatDubiasEvidence(dubiasRes))
		return applyFailure(primaryRun, primaryRun.outcome, prevFailures+1, primaryRun.evalReason, evidence, dubiasRes, dubiasDurationMs)
	}
}

type singleReasoningProbeRun struct {
	challenge     GPTDegradationChallenge
	resp          *GPTDegradationProbeResponse
	elapsed       time.Duration
	outcome       GPTDegradationProbeOutcome
	answerMatched bool
	evalReason    string
	modelUsed     string
}

func (s *GPTDegradationService) executeRateLimitedProbe(
	ctx context.Context,
	acc *Account,
	proxyID int64,
	req GPTDegradationProbeRequest,
) (*GPTDegradationProbeResponse, error) {
	callCtx := ctx
	var cancel context.CancelFunc
	if req.Timeout > 0 {
		callCtx, cancel = context.WithTimeout(ctx, req.Timeout)
		defer cancel()
	}
	if err := s.proxyLimiter.Wait(callCtx, proxyID); err != nil {
		return nil, err
	}
	return s.probeExecutor.ExecuteReasoningProbe(callCtx, acc, req)
}

func (s *GPTDegradationService) runSingleReasoningProbe(
	ctx context.Context,
	acc *Account,
	proxyID int64,
	cfg *GPTDegradationConfig,
	probeTimeout time.Duration,
) (*singleReasoningProbeRun, error) {
	var challengeSeq int64
	if s.seedFunc != nil {
		challengeSeq = s.seedFunc(acc.ID)
	} else if strings.EqualFold(strings.TrimSpace(cfg.ChallengeMode), GPTDegradationChallengeModeRandomized) {
		challengeSeq = s.nextSeed(acc.ID)
	} else {
		challengeSeq = s.bankSeq.Add(1) - 1
	}
	challenge := SelectGPTDegradationChallenge(cfg, challengeSeq)

	start := s.now()
	resp, probeErr := s.executeRateLimitedProbe(ctx, acc, proxyID, GPTDegradationProbeRequest{
		Model:           cfg.ProbeModel,
		ReasoningEffort: cfg.ProbeReasoningEffort,
		Prompt:          challenge.Prompt,
		SystemPrompt:    challenge.SystemPrompt,
		Timeout:         probeTimeout,
	})
	elapsed := s.now().Sub(start)
	if resp != nil && resp.Duration > 0 {
		elapsed = resp.Duration
	}
	if probeErr != nil {
		return nil, probeErr
	}

	outcome, answerMatched, evalReason := EvaluateGPTDegradationProbe(challenge, resp, cfg.MinReasoningTokens)
	if outcome == GPTDegradationProbeOutcomeError {
		return nil, errors.New(evalReason)
	}

	modelUsed := cfg.ProbeModel
	if strings.TrimSpace(resp.Model) != "" {
		modelUsed = strings.TrimSpace(resp.Model)
	}

	return &singleReasoningProbeRun{
		challenge:     challenge,
		resp:          resp,
		elapsed:       elapsed,
		outcome:       outcome,
		answerMatched: answerMatched,
		evalReason:    evalReason,
		modelUsed:     modelUsed,
	}, nil
}

func newBaseCheckResult(
	accountID int64,
	trigger string,
	targetGroupID int64,
	run *singleReasoningProbeRun,
	outcome GPTDegradationProbeOutcome,
	answerMatched bool,
	extraDurationMs int64,
) *GPTDegradationCheckResult {
	return &GPTDegradationCheckResult{
		AccountID:       accountID,
		Trigger:         trigger,
		Outcome:         outcome,
		AnswerMatched:   answerMatched,
		ReasoningTokens: run.resp.ReasoningTokens,
		ExpectedAnswer:  run.challenge.ExpectedAnswer,
		ChallengeFamily: run.challenge.Family,
		TargetGroupID:   targetGroupID,
		Model:           run.modelUsed,
		DurationMs:      run.elapsed.Milliseconds() + extraDurationMs,
	}
}

func applyDubiasResultToRecord(rec *GPTDegradationRecord, dubiasRes *GPTDegradationDubiasResult) {
	if rec == nil || dubiasRes == nil {
		return
	}
	rec.LastDubiasVerdict = string(dubiasRes.Verdict)
	rec.LastDubiasPredictedModel = dubiasRes.PredictedModel
	rec.LastDubiasProbability = dubiasRes.Probability
}

func applyDubiasResultToCheckResult(res *GPTDegradationCheckResult, mode string, dubiasRes *GPTDegradationDubiasResult) {
	if res == nil || dubiasRes == nil {
		return
	}
	res.DubiasMode = mode
	res.DubiasResult = dubiasRes
}

func dubiasResultDurationMs(dubiasRes *GPTDegradationDubiasResult) int64 {
	if dubiasRes == nil || dubiasRes.DurationMs <= 0 {
		return 0
	}
	return dubiasRes.DurationMs
}

func formatDubiasEvidence(dubiasRes *GPTDegradationDubiasResult) string {
	if dubiasRes == nil {
		return ""
	}
	return fmt.Sprintf(
		"dubias_verdict=%s dubias_pred=%s dubias_prob=%.3f",
		dubiasRes.Verdict,
		dubiasRes.PredictedModel,
		dubiasRes.Probability,
	)
}

func buildReasoningEvidence(run *singleReasoningProbeRun, cfg *GPTDegradationConfig, suffix string) string {
	base := fmt.Sprintf(
		"family=%s id=%s expected=%s reasoning_tokens=%d min_reasoning_tokens=%d answer_matched=%t model=%s effort=%s",
		run.challenge.Family,
		run.challenge.ID,
		run.challenge.ExpectedAnswer,
		run.resp.ReasoningTokens,
		cfg.MinReasoningTokens,
		run.answerMatched,
		run.modelUsed,
		cfg.ProbeReasoningEffort,
	)
	if strings.TrimSpace(suffix) == "" {
		return base
	}
	return base + " " + strings.TrimSpace(suffix)
}

func combineDegradationReasons(primaryReason, secondaryReason string) string {
	p := strings.TrimSpace(primaryReason)
	sec := strings.TrimSpace(secondaryReason)
	switch {
	case p != "" && sec != "":
		return p + "; " + sec
	case p != "":
		return p
	default:
		return sec
	}
}

func (s *GPTDegradationService) handleTransientProbeError(
	ctx context.Context,
	acc *Account,
	existing *GPTDegradationRecord,
	cfg *GPTDegradationConfig,
	trigger string,
	probeErr error,
) *GPTDegradationCheckResult {
	s.emitCheckMetric(string(GPTDegradationProbeOutcomeError))

	now := s.now()
	rec := nextRecordBase(existing)
	if rec.State == "" {
		rec.State = GPTDegradationStateNormal
	}
	// Preserve ConsecutiveFailures and State unchanged on transient errors!
	rec.LastProbeAt = &now
	rec.LastProbeOutcome = string(GPTDegradationProbeOutcomeError)
	rec.LastModel = cfg.ProbeModel
	rec.Reason = probeErr.Error()

	if err := s.migrationRepo.UpdateAccountDegradationExtra(ctx, acc.ID, rec); err != nil {
		logger.L().Warn(
			"failed to persist transient gpt degradation probe error",
			zap.Int64("account_id", acc.ID),
			zap.Error(err),
		)
	}

	return &GPTDegradationCheckResult{
		AccountID:           acc.ID,
		Trigger:             trigger,
		Outcome:             GPTDegradationProbeOutcomeError,
		ConsecutiveFailures: rec.ConsecutiveFailures,
		State:               rec.State,
		Reason:              probeErr.Error(),
		Model:               cfg.ProbeModel,
	}
}

// ManualDegradeAccount immediately performs a one-way migration of an eligible
// ChatGPT OAuth account into the target Ultrafast degraded group.
func (s *GPTDegradationService) ManualDegradeAccount(
	ctx context.Context,
	accountID int64,
	targetGroupID int64,
	operator string,
	reason string,
) (*GPTDegradationCheckResult, error) {
	if s == nil || s.accountReader == nil || s.migrationRepo == nil {
		return nil, ErrGPTDegradationNotConfigured
	}
	if ctx == nil {
		ctx = context.Background()
	}

	mu := s.accountLock(accountID)
	mu.Lock()
	defer mu.Unlock()

	acc, err := s.accountReader.GetByID(ctx, accountID)
	if err != nil {
		return nil, fmt.Errorf("load account %d: %w", accountID, err)
	}
	if !isGPTDegradationEligibleAccount(acc) {
		return nil, ErrGPTDegradationAccountIneligible
	}

	existing := ParseGPTDegradationRecord(acc.Extra)
	if existing.IsDegraded() {
		return nil, ErrGPTDegradationAlreadyDegraded
	}

	cfg := s.effectiveConfig(ctx)
	resolvedTarget, removeGroupIDs, err := s.resolveAndValidateTargetGroup(ctx, acc, cfg, targetGroupID)
	if err != nil {
		return nil, err
	}

	operator = strings.TrimSpace(operator)
	reason = strings.TrimSpace(reason)
	if reason == "" {
		if operator != "" {
			reason = "manual degradation by " + operator
		} else {
			reason = "manual degradation"
		}
	}
	evidence := "trigger=manual"
	if operator != "" {
		evidence = "trigger=manual operator=" + operator
	}

	now := s.now()
	originSnapshot := accountGroupIDs(acc)
	rec := nextRecordBase(existing)
	rec.State = GPTDegradationStateDegraded
	rec.OriginGroupIDs = originSnapshot
	rec.TargetDegradedGroupID = resolvedTarget
	rec.DegradedAt = &now
	rec.Reason = reason
	rec.Evidence = evidence

	txOriginGroupIDs, err := s.migrationRepo.MigrateAccountGroupsAtomic(
		ctx,
		accountID,
		removeGroupIDs,
		[]int64{resolvedTarget},
		rec.ToExtraPatch(),
	)
	if err != nil {
		return nil, fmt.Errorf("manual degrade atomic migration for account %d: %w", accountID, err)
	}

	finalOrigin := originSnapshot
	if len(txOriginGroupIDs) > 0 {
		finalOrigin = dedupePositiveInt64s(txOriginGroupIDs)
		if !slices.Equal(finalOrigin, originSnapshot) {
			rec.OriginGroupIDs = finalOrigin
			_ = s.migrationRepo.UpdateAccountDegradationExtra(ctx, accountID, rec)
		}
	}

	s.resetPassiveStreak(accountID)
	s.emitMigrationMetric(GPTDegradationDirectionToDegraded, GPTDegradationTriggerManual)

	return &GPTDegradationCheckResult{
		AccountID:           accountID,
		Trigger:             GPTDegradationTriggerManual,
		State:               GPTDegradationStateDegraded,
		ConsecutiveFailures: rec.ConsecutiveFailures,
		Migrated:            true,
		OriginGroupIDs:      finalOrigin,
		TargetGroupID:       resolvedTarget,
		Reason:              reason,
		Evidence:            evidence,
	}, nil
}

// ManualRestoreAccount is the ONLY mechanism that returns a degraded account
// back to normal group(s). If restoreGroupIDs is empty, it falls back to the
// saved record.OriginGroupIDs.
func (s *GPTDegradationService) ManualRestoreAccount(
	ctx context.Context,
	accountID int64,
	restoreGroupIDs []int64,
	operator string,
) (*GPTDegradationCheckResult, error) {
	if s == nil || s.accountReader == nil || s.migrationRepo == nil {
		return nil, ErrGPTDegradationNotConfigured
	}
	if ctx == nil {
		ctx = context.Background()
	}

	mu := s.accountLock(accountID)
	mu.Lock()
	defer mu.Unlock()

	acc, err := s.accountReader.GetByID(ctx, accountID)
	if err != nil {
		return nil, fmt.Errorf("load account %d: %w", accountID, err)
	}
	if acc == nil {
		return nil, fmt.Errorf("account %d not found", accountID)
	}

	existing := ParseGPTDegradationRecord(acc.Extra)
	if !existing.IsDegraded() {
		return nil, ErrGPTDegradationNotDegraded
	}

	targets := dedupePositiveInt64s(restoreGroupIDs)
	if len(targets) == 0 {
		targets = dedupePositiveInt64s(existing.OriginGroupIDs)
	}
	if len(targets) == 0 {
		return nil, ErrGPTDegradationRestoreGroupsEmpty
	}

	// Validate every target restore group exists and belongs to OpenAI (when platform is set).
	if s.groupReader != nil {
		for _, gid := range targets {
			grp, grpErr := s.groupReader.GetByIDLite(ctx, gid)
			if grpErr != nil {
				return nil, fmt.Errorf("validate restore group %d: %w", gid, grpErr)
			}
			if grp == nil {
				return nil, fmt.Errorf("restore group %d not found", gid)
			}
			if grp.Platform != "" && grp.Platform != PlatformOpenAI {
				return nil, fmt.Errorf("restore group %d has platform %q, expected %q", gid, grp.Platform, PlatformOpenAI)
			}
		}
	}

	var removeGroupIDs []int64
	if existing.TargetDegradedGroupID > 0 && !slices.Contains(targets, existing.TargetDegradedGroupID) {
		removeGroupIDs = []int64{existing.TargetDegradedGroupID}
	}

	now := s.now()
	operator = strings.TrimSpace(operator)
	rec := nextRecordBase(existing)
	rec.State = GPTDegradationStateNormal
	rec.ConsecutiveFailures = 0
	rec.OriginGroupIDs = nil
	rec.TargetDegradedGroupID = 0
	rec.DegradedAt = nil
	rec.Reason = ""
	rec.Evidence = ""
	rec.RestoredAt = &now
	rec.RestoredBy = operator

	if _, err := s.migrationRepo.MigrateAccountGroupsAtomic(
		ctx,
		accountID,
		removeGroupIDs,
		targets,
		rec.ToExtraPatch(),
	); err != nil {
		return nil, fmt.Errorf("manual restore atomic migration for account %d: %w", accountID, err)
	}

	s.resetPassiveStreak(accountID)
	s.emitMigrationMetric(GPTDegradationDirectionManualRestore, GPTDegradationTriggerManual)

	return &GPTDegradationCheckResult{
		AccountID:           accountID,
		Trigger:             GPTDegradationTriggerManual,
		State:               GPTDegradationStateNormal,
		ConsecutiveFailures: 0,
		Migrated:            true,
		OriginGroupIDs:      targets,
	}, nil
}

// ObservePassiveUsage inspects real production OpenAI OAuth responses on
// high/xhigh reasoning effort for non-degraded accounts. Consecutive low
// reasoning_tokens responses trigger an asynchronous, rate-limited confirmation
// probe via CheckAccount; passive telemetry NEVER migrates an account directly.
func (s *GPTDegradationService) ObservePassiveUsage(
	ctx context.Context,
	account *Account,
	model string,
	reasoningEffort string,
	inputTokens int,
	reasoningTokens int,
) {
	if s == nil || account == nil || account.ID <= 0 {
		return
	}
	if !isGPTDegradationEligibleAccount(account) {
		return
	}
	// STRICT ONE-WAY INVARIANT: ignore already-degraded accounts completely.
	if ParseGPTDegradationRecord(account.Extra).IsDegraded() {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}

	cfg := s.effectiveConfig(ctx)
	if !cfg.Enabled || !cfg.PassiveTriggerEnabled {
		return
	}

	effort := strings.ToLower(strings.TrimSpace(reasoningEffort))
	if effort != "high" && effort != "xhigh" {
		return
	}
	if inputTokens < cfg.PassiveTriggerMinInputTokens {
		return
	}
	minReasoning := cfg.MinReasoningTokens
	if minReasoning <= 0 {
		minReasoning = defaultGPTDegradationPassiveMinReasoningTokens
	}

	now := s.now()
	cooldown := time.Duration(cfg.PerAccountProbeCooldownMinutes) * time.Minute

	shouldTrigger := false
	s.stateMu.Lock()
	if reasoningTokens >= minReasoning {
		delete(s.passiveStreaks, account.ID)
	} else {
		s.passiveStreaks[account.ID]++
		if s.passiveStreaks[account.ID] >= cfg.PassiveTriggerStreak {
			_, inFlight := s.passiveInFlight[account.ID]
			lastAt, hasLast := s.lastProbeAt[account.ID]
			cooldownReady := !hasLast || cooldown <= 0 || now.Sub(lastAt) >= cooldown
			if !inFlight && cooldownReady {
				s.passiveInFlight[account.ID] = struct{}{}
				s.passiveStreaks[account.ID] = 0
				s.lastProbeAt[account.ID] = now
				shouldTrigger = true
			}
		}
	}
	s.stateMu.Unlock()

	if !shouldTrigger {
		return
	}

	accountID := account.ID
	probeCtx := context.WithoutCancel(ctx)
	s.ensureAsyncPool(cfg.ProbeConcurrency).Submit(func() {
		defer s.clearPassiveInFlight(accountID)
		if _, err := s.CheckAccount(probeCtx, accountID, GPTDegradationTriggerPassive); err != nil &&
			!errors.Is(err, ErrGPTDegradationAlreadyDegraded) &&
			!errors.Is(err, ErrGPTDegradationAccountIneligible) &&
			!errors.Is(err, ErrGPTDegradationTargetGroupMissing) {
			logger.L().Warn(
				"passive-triggered gpt degradation confirmation probe failed",
				zap.Int64("account_id", accountID),
				zap.String("observed_model", model),
				zap.Error(err),
			)
		}
	})
}

// ListDegradedAccounts returns all currently degraded OpenAI accounts.
func (s *GPTDegradationService) ListDegradedAccounts(ctx context.Context) ([]*Account, error) {
	if s == nil || s.migrationRepo == nil {
		return nil, ErrGPTDegradationNotConfigured
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return s.migrationRepo.ListDegradedOpenAIAccounts(ctx)
}

// RefreshDegradedAccountsMetric computes low-cardinality per-plan_type degraded
// account counts and publishes them to the registered snapshot hook.
func (s *GPTDegradationService) RefreshDegradedAccountsMetric(ctx context.Context) (map[string]int, error) {
	if s == nil || s.migrationRepo == nil {
		return nil, ErrGPTDegradationNotConfigured
	}
	if ctx == nil {
		ctx = context.Background()
	}
	accounts, err := s.migrationRepo.ListDegradedOpenAIAccounts(ctx)
	if err != nil {
		return nil, err
	}
	counts := map[string]int{
		"plus":    0,
		"team":    0,
		"pro":     0,
		"unknown": 0,
	}
	for _, acc := range accounts {
		if acc == nil {
			continue
		}
		counts[normalizeGPTDegradationPlanType(acc)]++
	}
	s.emitSnapshotMetric(counts)
	return counts, nil
}

func (s *GPTDegradationService) resolveAndValidateTargetGroup(
	ctx context.Context,
	acc *Account,
	cfg *GPTDegradationConfig,
	explicitTargetGroupID int64,
) (targetGroupID int64, removeGroupIDs []int64, err error) {
	if explicitTargetGroupID > 0 {
		targetGroupID = explicitTargetGroupID
		removeGroupIDs = filterOutInt64(accountGroupIDs(acc), targetGroupID)
	} else {
		var ok bool
		targetGroupID, removeGroupIDs, ok = matchTargetDegradedGroup(acc, cfg)
		if !ok || targetGroupID <= 0 {
			return 0, nil, ErrGPTDegradationTargetGroupMissing
		}
	}

	if s.groupReader != nil {
		grp, grpErr := s.groupReader.GetByIDLite(ctx, targetGroupID)
		if grpErr != nil {
			return 0, nil, fmt.Errorf("load target degraded group %d: %w", targetGroupID, grpErr)
		}
		if grp == nil {
			return 0, nil, fmt.Errorf("target degraded group %d not found: %w", targetGroupID, ErrGPTDegradationTargetGroupMissing)
		}
		if grp.Platform != "" && grp.Platform != PlatformOpenAI {
			return 0, nil, fmt.Errorf("target degraded group %d has platform %q, expected %q", targetGroupID, grp.Platform, PlatformOpenAI)
		}
		if cfg.RequireTargetUltrafast && !grp.ForceOpenAIUltrafast && !grp.ForceOpenAIFast {
			return 0, nil, fmt.Errorf("target degraded group %d: %w", targetGroupID, ErrGPTDegradationTargetNotUltrafast)
		}
	}

	return targetGroupID, removeGroupIDs, nil
}

func matchTargetDegradedGroup(acc *Account, cfg *GPTDegradationConfig) (targetGroupID int64, removeGroupIDs []int64, ok bool) {
	if acc == nil || cfg == nil {
		return 0, nil, false
	}
	currentIDs := accountGroupIDs(acc)
	for _, gid := range currentIDs {
		if dst, mapped := cfg.GroupMappings[gid]; mapped && dst > 0 && dst != gid {
			targetGroupID = dst
			break
		}
	}
	if targetGroupID <= 0 && cfg.DefaultDegradedGroupID > 0 {
		targetGroupID = cfg.DefaultDegradedGroupID
	}
	if targetGroupID <= 0 {
		return 0, nil, false
	}
	removeGroupIDs = filterOutInt64(currentIDs, targetGroupID)
	return targetGroupID, removeGroupIDs, true
}

func (s *GPTDegradationService) isInProbeCooldown(accountID int64, now time.Time, cooldown time.Duration) bool {
	if cooldown <= 0 {
		return false
	}
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	lastAt, ok := s.lastProbeAt[accountID]
	return ok && now.Sub(lastAt) < cooldown
}

func (s *GPTDegradationService) recordProbeAttempt(accountID int64, at time.Time) {
	s.stateMu.Lock()
	s.lastProbeAt[accountID] = at
	s.stateMu.Unlock()
}

func (s *GPTDegradationService) resetPassiveStreak(accountID int64) {
	s.stateMu.Lock()
	delete(s.passiveStreaks, accountID)
	s.stateMu.Unlock()
}

func (s *GPTDegradationService) clearPassiveInFlight(accountID int64) {
	s.stateMu.Lock()
	delete(s.passiveInFlight, accountID)
	s.stateMu.Unlock()
}

func isGPTDegradationEligibleAccount(acc *Account) bool {
	return acc != nil && acc.Platform == PlatformOpenAI && acc.IsOpenAIOAuthLike()
}

func normalizeGPTDegradationTrigger(trigger string) string {
	switch strings.ToLower(strings.TrimSpace(trigger)) {
	case GPTDegradationTriggerAutoProbe:
		return GPTDegradationTriggerAutoProbe
	case GPTDegradationTriggerPassive:
		return GPTDegradationTriggerPassive
	case GPTDegradationTriggerManual:
		return GPTDegradationTriggerManual
	default:
		return GPTDegradationTriggerManual
	}
}

func normalizeGPTDegradationPlanType(acc *Account) string {
	if acc == nil {
		return "unknown"
	}
	plan := strings.ToLower(strings.TrimSpace(acc.GetCredential("plan_type")))
	switch plan {
	case "plus", "team", "pro":
		return plan
	default:
		return "unknown"
	}
}

func nextRecordBase(existing *GPTDegradationRecord) *GPTDegradationRecord {
	if existing != nil {
		return existing.Clone()
	}
	return &GPTDegradationRecord{
		State: GPTDegradationStateNormal,
	}
}

func accountGroupIDs(acc *Account) []int64 {
	if acc == nil {
		return nil
	}
	if len(acc.GroupIDs) > 0 {
		return dedupePositiveInt64s(acc.GroupIDs)
	}
	if len(acc.AccountGroups) > 0 {
		ids := make([]int64, 0, len(acc.AccountGroups))
		for _, ag := range acc.AccountGroups {
			if ag.GroupID > 0 {
				ids = append(ids, ag.GroupID)
			}
		}
		return dedupePositiveInt64s(ids)
	}
	if len(acc.Groups) > 0 {
		ids := make([]int64, 0, len(acc.Groups))
		for _, g := range acc.Groups {
			if g != nil && g.ID > 0 {
				ids = append(ids, g.ID)
			}
		}
		return dedupePositiveInt64s(ids)
	}
	return nil
}

func dedupePositiveInt64s(ids []int64) []int64 {
	if len(ids) == 0 {
		return nil
	}
	seen := make(map[int64]struct{}, len(ids))
	out := make([]int64, 0, len(ids))
	for _, id := range ids {
		if id <= 0 {
			continue
		}
		if _, exists := seen[id]; exists {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	return out
}

func filterOutInt64(ids []int64, exclude int64) []int64 {
	if len(ids) == 0 {
		return nil
	}
	out := make([]int64, 0, len(ids))
	for _, id := range ids {
		if id > 0 && id != exclude {
			out = append(out, id)
		}
	}
	return out
}
