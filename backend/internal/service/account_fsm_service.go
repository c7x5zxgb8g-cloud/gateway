package service

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	"go.uber.org/zap"
)

// UpstreamOutcomeKind classifies the outcome of an upstream account call fed
// into AccountFSMService.OnUpstreamOutcome.
type UpstreamOutcomeKind string

const (
	OutcomeSuccess2xx            UpstreamOutcomeKind = "success_2xx"
	OutcomeRateLimit429          UpstreamOutcomeKind = "rate_limit_429"
	OutcomeServerError5xx        UpstreamOutcomeKind = "server_error_5xx"
	OutcomeForbiddenUnclassified UpstreamOutcomeKind = "forbidden_unclassified"
	OutcomeValidationRequired    UpstreamOutcomeKind = "validation_required"
	OutcomeTOSViolation          UpstreamOutcomeKind = "tos_violation"
	OutcomeInvalidGrant          UpstreamOutcomeKind = "invalid_grant"
	OutcomeProxyDown             UpstreamOutcomeKind = "proxy_down"
	OutcomeCooldown              UpstreamOutcomeKind = "cooldown"
)

const (
	// Health score bounds and deltas per PR-3 specification.
	AccountFSMMinHealthScore = 0
	AccountFSMMaxHealthScore = 100

	AccountFSMDeltaSuccess2xx     = 2
	AccountFSMDeltaRateLimit429   = -3
	AccountFSMDeltaServerError5xx = -8
	AccountFSMDeltaHighTTFT       = -5

	// Default threshold above which a 2xx response is treated as high-TTFT.
	AccountFSMHighTTFTThreshold = 10 * time.Second

	// Lifecycle transition thresholds.
	AccountFSMSuspectHealthThreshold    = 60
	AccountFSMWarmupMinSuccesses        = 10
	AccountFSMSuspectRecoveryThreshold  = 3
	AccountFSMSuspectRecoveryFloorScore = 70
	AccountFSMInvalidGrantDeadThreshold = 2

	// Extra map keys used to persist FSM progress counters across restarts.
	AccountFSMExtraWarmupSuccessCount       = "warmup_success_count"
	AccountFSMExtraSuspectRecoverySuccesses = "suspect_recovery_successes"
	AccountFSMExtraInvalidGrantCount        = "fsm_invalid_grant_count"

	accountFSMLockStripes = 256
)

var (
	// ErrAccountFSMRepoNotConfigured is returned when AccountFSMService is called
	// without an AccountRepository.
	ErrAccountFSMRepoNotConfigured = errors.New("account fsm service repository is not configured")

	globalAccountFSMTransitionHook atomic.Pointer[func(platform, fromState, toState, reason string)]
)

// SetAccountFSMTransitionHook registers a process-wide optional metric hook
// invoked whenever an account changes lifecycle state (fromState != toState).
// Passing nil clears the hook.
func SetAccountFSMTransitionHook(fn func(platform, fromState, toState, reason string)) {
	if fn == nil {
		globalAccountFSMTransitionHook.Store(nil)
		return
	}
	globalAccountFSMTransitionHook.Store(&fn)
}

// NotifyAccountFSMTransition invokes the process-wide transition hook if set.
func NotifyAccountFSMTransition(platform, fromState, toState, reason string) {
	if fnPtr := globalAccountFSMTransitionHook.Load(); fnPtr != nil && *fnPtr != nil {
		(*fnPtr)(platform, fromState, toState, reason)
	}
}

// UpstreamOutcome describes an observed upstream execution result for an account.
type UpstreamOutcome struct {
	Kind             UpstreamOutcomeKind
	Reason           string
	ErrorMessage     string
	HighTTFT         bool
	TTFT             time.Duration
	ConsecutiveCount int
	OccurredAt       time.Time
}

func (o UpstreamOutcome) isHighTTFT() bool {
	return o.HighTTFT || o.TTFT > AccountFSMHighTTFTThreshold
}

// AccountFSMTransitionResult summarizes the effect of OnUpstreamOutcome.
type AccountFSMTransitionResult struct {
	AccountID            int64
	Platform             string
	FromState            string
	ToState              string
	Transitioned         bool
	Reason               string
	HealthScore          int
	ConsecutiveFailures  int
	WarmupSuccessCount   int
	SuspectRecoveryCount int
	ClientEvicted        bool
	ASNBreakerResult     *ASNBreakerResult
}

type accountFSMStripe struct {
	mu           sync.Mutex
	warmup       map[int64]int
	suspect      map[int64]int
	invalidGrant map[int64]int
}

// AccountFSMService drives the 6-state account lifecycle state machine
// (warmup / active / cooldown / suspect / quarantined / dead), maintains
// bounded health scores, evicts cached upstream clients on quarantine/death,
// and feeds real upstream ban signals into ProxyASNCircuitBreaker.
//
// Clean-room boundary: AccountFSMService MUST NOT depend on gateway or
// ratelimit services so those layers can call it with zero circular imports.
type AccountFSMService struct {
	accountRepo   AccountRepository
	lifecycleRepo AccountLifecycleRepository
	proxyRepo     ProxyRepository
	asnBreaker    *ProxyASNCircuitBreaker
	evictor       UpstreamClientEvictor

	nowMu sync.RWMutex
	nowFn func() time.Time

	transitionHook atomic.Pointer[func(platform, fromState, toState, reason string)]
	stripes        [accountFSMLockStripes]accountFSMStripe
}

// NewAccountFSMService creates an AccountFSMService with its narrow clean-room
// repository, circuit breaker, and upstream client evictor dependencies.
func NewAccountFSMService(
	accountRepo AccountRepository,
	lifecycleRepo AccountLifecycleRepository,
	proxyRepo ProxyRepository,
	asnBreaker *ProxyASNCircuitBreaker,
	evictor UpstreamClientEvictor,
) *AccountFSMService {
	s := &AccountFSMService{
		accountRepo:   accountRepo,
		lifecycleRepo: lifecycleRepo,
		proxyRepo:     proxyRepo,
		asnBreaker:    asnBreaker,
		evictor:       evictor,
		nowFn:         func() time.Time { return time.Now().UTC() },
	}
	for i := range s.stripes {
		s.stripes[i].warmup = make(map[int64]int)
		s.stripes[i].suspect = make(map[int64]int)
		s.stripes[i].invalidGrant = make(map[int64]int)
	}
	return s
}

// SetTransitionHook registers an optional instance-level transition hook in
// addition to the process-wide hook registered via SetAccountFSMTransitionHook.
func (s *AccountFSMService) SetTransitionHook(fn func(platform, fromState, toState, reason string)) {
	if s == nil {
		return
	}
	if fn == nil {
		s.transitionHook.Store(nil)
		return
	}
	s.transitionHook.Store(&fn)
}

// SetClock injects a deterministic clock function for unit tests.
func (s *AccountFSMService) SetClock(nowFn func() time.Time) {
	if s == nil {
		return
	}
	s.nowMu.Lock()
	if nowFn == nil {
		s.nowFn = func() time.Time { return time.Now().UTC() }
	} else {
		s.nowFn = nowFn
	}
	s.nowMu.Unlock()
}

func (s *AccountFSMService) now() time.Time {
	if s == nil {
		return time.Now().UTC()
	}
	s.nowMu.RLock()
	fn := s.nowFn
	s.nowMu.RUnlock()
	if fn == nil {
		return time.Now().UTC()
	}
	return fn()
}

func (s *AccountFSMService) stripeFor(accountID int64) *accountFSMStripe {
	idx := uint64(accountID) % accountFSMLockStripes
	return &s.stripes[idx]
}

// OnUpstreamOutcome applies an upstream outcome to the account's health score
// and 6-state lifecycle FSM, persists changes, evicts cached upstream clients
// when required, invokes the ASN/subnet blast-radius circuit breaker on real
// upstream bans, and emits transition hooks on state changes.
func (s *AccountFSMService) OnUpstreamOutcome(
	ctx context.Context,
	accountID int64,
	outcome UpstreamOutcome,
) (*AccountFSMTransitionResult, error) {
	if s == nil || s.accountRepo == nil {
		return nil, ErrAccountFSMRepoNotConfigured
	}
	if accountID <= 0 {
		return nil, ErrAccountNotFound
	}

	stripe := s.stripeFor(accountID)
	stripe.mu.Lock()
	defer stripe.mu.Unlock()

	account, err := s.accountRepo.GetByID(ctx, accountID)
	if err != nil {
		return nil, err
	}
	if account == nil {
		return nil, ErrAccountNotFound
	}

	now := outcome.OccurredAt
	if now.IsZero() {
		now = s.now()
	}

	fromState := account.EffectiveLifecycleState()
	score := clampHealthScore(account.HealthScore)
	consecutiveFailures := account.ConsecutiveFailures
	if consecutiveFailures < 0 {
		consecutiveFailures = 0
	}

	result := &AccountFSMTransitionResult{
		AccountID:           account.ID,
		Platform:            account.Platform,
		FromState:           fromState,
		ToState:             fromState,
		HealthScore:         score,
		ConsecutiveFailures: consecutiveFailures,
	}

	// Dead is terminal: late in-flight outcomes never revive a dead account.
	if fromState == AccountLifecycleDead {
		delete(stripe.warmup, accountID)
		delete(stripe.suspect, accountID)
		return result, nil
	}

	// Clear stale per-state counters when the account is no longer in that state.
	if fromState != AccountLifecycleWarmup {
		delete(stripe.warmup, accountID)
	}
	if fromState != AccountLifecycleSuspect {
		delete(stripe.suspect, accountID)
	}

	extraUpdates := make(map[string]any)

	// 1. Apply health score & consecutive failure updates.
	switch outcome.Kind {
	case OutcomeSuccess2xx:
		consecutiveFailures = 0
		if outcome.isHighTTFT() {
			score = clampHealthScore(score + AccountFSMDeltaHighTTFT)
		} else {
			score = clampHealthScore(score + AccountFSMDeltaSuccess2xx)
		}
		if stripe.invalidGrant[accountID] != 0 || readExtraInt(account.Extra, AccountFSMExtraInvalidGrantCount) != 0 {
			delete(stripe.invalidGrant, accountID)
			extraUpdates[AccountFSMExtraInvalidGrantCount] = 0
		}
	case OutcomeRateLimit429:
		score = clampHealthScore(score + AccountFSMDeltaRateLimit429)
		consecutiveFailures++
	case OutcomeServerError5xx:
		score = clampHealthScore(score + AccountFSMDeltaServerError5xx)
		consecutiveFailures++
	case OutcomeForbiddenUnclassified,
		OutcomeValidationRequired,
		OutcomeTOSViolation,
		OutcomeInvalidGrant,
		OutcomeProxyDown:
		consecutiveFailures++
	case OutcomeCooldown:
		// Cooldown does not alter health score or consecutive failures.
	}

	// Resolve effective invalid_grant consecutive count when applicable.
	invalidGrantCount := 0
	if outcome.Kind == OutcomeInvalidGrant {
		if outcome.ConsecutiveCount > 0 {
			invalidGrantCount = outcome.ConsecutiveCount
		} else {
			prev := max(readExtraInt(account.Extra, AccountFSMExtraInvalidGrantCount), stripe.invalidGrant[accountID])
			invalidGrantCount = prev + 1
		}
		stripe.invalidGrant[accountID] = invalidGrantCount
		extraUpdates[AccountFSMExtraInvalidGrantCount] = invalidGrantCount
	}

	// 2. Evaluate state transition rules.
	toState := fromState
	reason := strings.TrimSpace(outcome.Reason)
	needEvict := false
	needSetError := false
	var (
		schedulablePtr        *bool
		quarantineReasonPtr   *string
		clearWarmupUntil      bool
		clearQuarantineReason bool
		asnBanType            string
		errorMsg              string
	)

	markQuarantined := func(defaultReason string) {
		toState = AccountLifecycleQuarantined
		if reason == "" {
			reason = defaultReason
		}
		f := false
		schedulablePtr = &f
		r := reason
		quarantineReasonPtr = &r
		needEvict = true
		delete(stripe.warmup, accountID)
		delete(stripe.suspect, accountID)
		if readExtraInt(account.Extra, AccountFSMExtraSuspectRecoverySuccesses) != 0 {
			extraUpdates[AccountFSMExtraSuspectRecoverySuccesses] = 0
		}
	}

	markDead := func(defaultReason string) {
		toState = AccountLifecycleDead
		if reason == "" {
			reason = defaultReason
		}
		f := false
		schedulablePtr = &f
		r := reason
		quarantineReasonPtr = &r
		errorMsg = strings.TrimSpace(outcome.ErrorMessage)
		if errorMsg == "" {
			errorMsg = reason
		}
		needEvict = true
		needSetError = true
		delete(stripe.warmup, accountID)
		delete(stripe.suspect, accountID)
		if readExtraInt(account.Extra, AccountFSMExtraSuspectRecoverySuccesses) != 0 {
			extraUpdates[AccountFSMExtraSuspectRecoverySuccesses] = 0
		}
	}

	switch {
	case outcome.Kind == OutcomeTOSViolation:
		markDead("tos_violation")
		asnBanType = ASNBanTypeTOSViolation

	case outcome.Kind == OutcomeInvalidGrant && invalidGrantCount >= AccountFSMInvalidGrantDeadThreshold:
		markDead("invalid_grant")

	case outcome.Kind == OutcomeValidationRequired:
		markQuarantined("validation_required")
		asnBanType = ASNBanTypeValidationRequired

	case outcome.Kind == OutcomeProxyDown:
		markQuarantined(ProxyDownUnschedulableReason)

	case fromState == AccountLifecycleQuarantined:
		// Quarantined accounts stay quarantined on all non-terminal outcomes;
		// late in-flight responses must not auto-promote out of quarantine.
		toState = AccountLifecycleQuarantined

	case outcome.Kind == OutcomeCooldown:
		toState = AccountLifecycleCooldown
		if reason == "" {
			reason = "cooldown"
		}

	case fromState == AccountLifecycleSuspect:
		switch outcome.Kind {
		case OutcomeSuccess2xx:
			if outcome.isHighTTFT() {
				// High-TTFT 2xx breaks the consecutive clean-2xx recovery streak.
				delete(stripe.suspect, accountID)
				if readExtraInt(account.Extra, AccountFSMExtraSuspectRecoverySuccesses) != 0 {
					extraUpdates[AccountFSMExtraSuspectRecoverySuccesses] = 0
				}
			} else {
				suspectCount := max(readExtraInt(account.Extra, AccountFSMExtraSuspectRecoverySuccesses), stripe.suspect[accountID]) + 1
				result.SuspectRecoveryCount = suspectCount
				if suspectCount >= AccountFSMSuspectRecoveryThreshold {
					toState = AccountLifecycleActive
					if reason == "" {
						reason = "suspect_recovered"
					}
					if score < AccountFSMSuspectRecoveryFloorScore {
						score = AccountFSMSuspectRecoveryFloorScore
					}
					clearQuarantineReason = true
					delete(stripe.suspect, accountID)
					extraUpdates[AccountFSMExtraSuspectRecoverySuccesses] = 0
				} else {
					stripe.suspect[accountID] = suspectCount
					extraUpdates[AccountFSMExtraSuspectRecoverySuccesses] = suspectCount
				}
			}
		case OutcomeRateLimit429:
			// 429 resets recovery streak without escalating suspect to quarantined.
			delete(stripe.suspect, accountID)
			if readExtraInt(account.Extra, AccountFSMExtraSuspectRecoverySuccesses) != 0 {
				extraUpdates[AccountFSMExtraSuspectRecoverySuccesses] = 0
			}
		case OutcomeServerError5xx, OutcomeForbiddenUnclassified, OutcomeInvalidGrant:
			// Any real error while in Suspect escalates to Quarantined.
			markQuarantined(defaultReasonForOutcome(outcome.Kind))
		}

	case fromState == AccountLifecycleWarmup:
		switch outcome.Kind {
		case OutcomeSuccess2xx:
			if score < AccountFSMSuspectHealthThreshold {
				toState = AccountLifecycleSuspect
				if reason == "" {
					reason = "health_score_below_threshold"
				}
				delete(stripe.warmup, accountID)
			} else {
				warmupCount := max(readExtraInt(account.Extra, AccountFSMExtraWarmupSuccessCount), stripe.warmup[accountID]) + 1
				result.WarmupSuccessCount = warmupCount
				warmupWindowElapsed := account.WarmupUntil == nil || !now.Before(*account.WarmupUntil)
				if warmupWindowElapsed && warmupCount >= AccountFSMWarmupMinSuccesses {
					toState = AccountLifecycleActive
					if reason == "" {
						reason = "warmup_completed"
					}
					clearWarmupUntil = true
					delete(stripe.warmup, accountID)
					extraUpdates[AccountFSMExtraWarmupSuccessCount] = 0
				} else {
					stripe.warmup[accountID] = warmupCount
					extraUpdates[AccountFSMExtraWarmupSuccessCount] = warmupCount
				}
			}
		case OutcomeForbiddenUnclassified:
			toState = AccountLifecycleSuspect
			if reason == "" {
				reason = "forbidden_unclassified"
			}
			delete(stripe.warmup, accountID)
		case OutcomeInvalidGrant:
			toState = AccountLifecycleSuspect
			if reason == "" {
				reason = "invalid_grant"
			}
			delete(stripe.warmup, accountID)
		case OutcomeRateLimit429, OutcomeServerError5xx:
			if score < AccountFSMSuspectHealthThreshold {
				toState = AccountLifecycleSuspect
				if reason == "" {
					reason = "health_score_below_threshold"
				}
				delete(stripe.warmup, accountID)
			}
		}

	default: // Active or Cooldown
		switch outcome.Kind {
		case OutcomeForbiddenUnclassified:
			toState = AccountLifecycleSuspect
			if reason == "" {
				reason = "forbidden_unclassified"
			}
		case OutcomeInvalidGrant:
			toState = AccountLifecycleSuspect
			if reason == "" {
				reason = "invalid_grant"
			}
		case OutcomeSuccess2xx:
			if score < AccountFSMSuspectHealthThreshold {
				toState = AccountLifecycleSuspect
				if reason == "" {
					reason = "health_score_below_threshold"
				}
			} else if fromState == AccountLifecycleCooldown {
				toState = AccountLifecycleActive
				if reason == "" {
					reason = "cooldown_recovered"
				}
			}
		case OutcomeRateLimit429, OutcomeServerError5xx:
			if score < AccountFSMSuspectHealthThreshold {
				toState = AccountLifecycleSuspect
				if reason == "" {
					reason = "health_score_below_threshold"
				}
			}
		}
	}

	transitioned := fromState != toState
	if reason == "" {
		reason = defaultReasonForOutcome(outcome.Kind)
	}

	// 3. Persist lifecycle state and health updates.
	if s.lifecycleRepo != nil {
		scoreCopy := score
		failuresCopy := consecutiveFailures
		update := AccountLifecycleUpdate{
			HealthScore:           &scoreCopy,
			ConsecutiveFailures:   &failuresCopy,
			ClearWarmupUntil:      clearWarmupUntil,
			QuarantineReason:      quarantineReasonPtr,
			ClearQuarantineReason: clearQuarantineReason,
			Schedulable:           schedulablePtr,
		}
		if transitioned {
			update.LifecycleState = toState
			changedAt := now
			update.StateChangedAt = &changedAt
		}
		if err := s.lifecycleRepo.UpdateLifecycleState(ctx, account.ID, update); err != nil {
			return nil, err
		}
	}

	// When moving to Dead, also persist status='error' and error_message via SetError.
	if needSetError {
		if err := s.accountRepo.SetError(ctx, account.ID, errorMsg); err != nil {
			return nil, err
		}
	}

	// Best-effort persist FSM progress counters in account.extra.
	if len(extraUpdates) > 0 {
		if err := s.accountRepo.UpdateExtra(ctx, account.ID, extraUpdates); err != nil {
			logger.L().With(zap.String("component", "service.account_fsm")).Warn(
				"failed to persist account FSM extra counters",
				zap.Int64("account_id", account.ID),
				zap.Error(err),
			)
		}
	}

	// 4. Evict cached upstream HTTP client on quarantine / death.
	if needEvict && s.evictor != nil {
		s.evictor.EvictAccountClient(account.ID)
		result.ClientEvicted = true
	}

	// 5. Feed real upstream bans (VALIDATION_REQUIRED / TOS_VIOLATION) into
	// the ASN/subnet blast-radius circuit breaker when the account has a proxy.
	if asnBanType != "" && s.asnBreaker != nil {
		if p := s.resolveAccountProxy(ctx, account); p != nil {
			breakerRes, breakerErr := s.asnBreaker.RecordUpstreamBan(ctx, ASNBanInput{
				AccountID:  account.ID,
				Platform:   account.Platform,
				BanType:    asnBanType,
				ASN:        p.ASN,
				SubnetCIDR: p.SubnetCIDR,
				ProxyHost:  p.Host,
				ProxyID:    p.ID,
				OccurredAt: now,
			})
			result.ASNBreakerResult = breakerRes
			if breakerErr != nil {
				logger.L().With(zap.String("component", "service.account_fsm")).Warn(
					"failed to record upstream ban in ASN circuit breaker",
					zap.Int64("account_id", account.ID),
					zap.Int64("proxy_id", p.ID),
					zap.String("ban_type", asnBanType),
					zap.Error(breakerErr),
				)
			}
		}
	}

	result.ToState = toState
	result.Transitioned = transitioned
	result.Reason = reason
	result.HealthScore = score
	result.ConsecutiveFailures = consecutiveFailures

	// 6. Emit transition hook whenever lifecycle state actually changed.
	if transitioned {
		s.emitTransition(account.Platform, fromState, toState, reason)
		logger.L().With(zap.String("component", "service.account_fsm")).Info(
			"account lifecycle state transitioned",
			zap.Int64("account_id", account.ID),
			zap.String("platform", account.Platform),
			zap.String("from_state", fromState),
			zap.String("to_state", toState),
			zap.String("reason", reason),
			zap.Int("health_score", score),
			zap.Int("consecutive_failures", consecutiveFailures),
		)
	}

	return result, nil
}

func (s *AccountFSMService) resolveAccountProxy(ctx context.Context, account *Account) *Proxy {
	if account == nil {
		return nil
	}
	if account.Proxy != nil {
		return account.Proxy
	}
	if account.ProxyID == nil || *account.ProxyID <= 0 || s.proxyRepo == nil {
		return nil
	}
	p, err := s.proxyRepo.GetByID(ctx, *account.ProxyID)
	if err != nil {
		logger.L().With(zap.String("component", "service.account_fsm")).Warn(
			"failed to load account proxy for ASN circuit breaker",
			zap.Int64("account_id", account.ID),
			zap.Int64("proxy_id", *account.ProxyID),
			zap.Error(err),
		)
		return nil
	}
	return p
}

func (s *AccountFSMService) emitTransition(platform, fromState, toState, reason string) {
	if fnPtr := s.transitionHook.Load(); fnPtr != nil && *fnPtr != nil {
		(*fnPtr)(platform, fromState, toState, reason)
	}
	NotifyAccountFSMTransition(platform, fromState, toState, reason)
}

func clampHealthScore(score int) int {
	if score < AccountFSMMinHealthScore {
		return AccountFSMMinHealthScore
	}
	if score > AccountFSMMaxHealthScore {
		return AccountFSMMaxHealthScore
	}
	return score
}

func defaultReasonForOutcome(kind UpstreamOutcomeKind) string {
	switch kind {
	case OutcomeSuccess2xx:
		return "success_2xx"
	case OutcomeRateLimit429:
		return "rate_limit_429"
	case OutcomeServerError5xx:
		return "server_error_5xx"
	case OutcomeForbiddenUnclassified:
		return "forbidden_unclassified"
	case OutcomeValidationRequired:
		return "validation_required"
	case OutcomeTOSViolation:
		return "tos_violation"
	case OutcomeInvalidGrant:
		return "invalid_grant"
	case OutcomeProxyDown:
		return ProxyDownUnschedulableReason
	case OutcomeCooldown:
		return "cooldown"
	default:
		return string(kind)
	}
}

func readExtraInt(extra map[string]any, key string) int {
	if extra == nil {
		return 0
	}
	raw, ok := extra[key]
	if !ok || raw == nil {
		return 0
	}
	switch v := raw.(type) {
	case int:
		return v
	case int64:
		return int(v)
	case float64:
		return int(v)
	case json.Number:
		if n, err := v.Int64(); err == nil {
			return int(n)
		}
	case string:
		if n, err := strconv.Atoi(strings.TrimSpace(v)); err == nil {
			return n
		}
	}
	return 0
}
