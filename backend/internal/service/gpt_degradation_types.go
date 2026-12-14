package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"sync/atomic"
	"time"
)

const (
	// SettingKeyGPTDegradationConfig stores the JSON-encoded GPTDegradationConfig
	// in system settings.
	SettingKeyGPTDegradationConfig = "gpt_degradation_config"

	// AccountExtraGPTDegradationKey stores the per-account GPTDegradationRecord
	// under accounts.extra["gpt_degradation"].
	AccountExtraGPTDegradationKey = "gpt_degradation"
)

// GPTDegradationState represents the degradation lifecycle state of a ChatGPT
// OAuth account. Transitions into "degraded" are strictly one-way; only an
// explicit admin manual restore can return an account to "normal".
type GPTDegradationState string

const (
	GPTDegradationStateNormal   GPTDegradationState = "normal"
	GPTDegradationStateSuspect  GPTDegradationState = "suspect"
	GPTDegradationStateDegraded GPTDegradationState = "degraded"
)

// GPTDegradationProbeOutcome classifies the outcome of a single reasoning probe.
type GPTDegradationProbeOutcome string

const (
	GPTDegradationProbeOutcomePass                   GPTDegradationProbeOutcome = "pass"
	GPTDegradationProbeOutcomeFailAnswer             GPTDegradationProbeOutcome = "fail_answer"
	GPTDegradationProbeOutcomeFailReasoningTruncated GPTDegradationProbeOutcome = "fail_reasoning_truncated"
	GPTDegradationProbeOutcomeFailFingerprint      GPTDegradationProbeOutcome = "fail_fingerprint"
	GPTDegradationProbeOutcomeError                  GPTDegradationProbeOutcome = "error"
)

// DubiasModelFingerprint combination modes and verdict classifications.
const (
	GPTDegradationDubiasModeCascade = "cascade"
	GPTDegradationDubiasModeAnd     = "and"
	GPTDegradationDubiasModeOr      = "or"
)

// GPTDegradationDubiasVerdict classifies a dubias model fingerprint round.
type GPTDegradationDubiasVerdict string

const (
	GPTDegradationDubiasVerdictMatch             GPTDegradationDubiasVerdict = "match"
	GPTDegradationDubiasVerdictMismatch          GPTDegradationDubiasVerdict = "mismatch"
	GPTDegradationDubiasVerdictInconclusive      GPTDegradationDubiasVerdict = "inconclusive"
	GPTDegradationDubiasVerdictSkippedUnenrolled GPTDegradationDubiasVerdict = "skipped_unenrolled"
	GPTDegradationDubiasVerdictError             GPTDegradationDubiasVerdict = "error"
)

const (
	// Trigger values for probe and migration telemetry.
	GPTDegradationTriggerAutoProbe = "auto_probe"
	GPTDegradationTriggerPassive   = "passive_trigger"
	GPTDegradationTriggerManual    = "manual"

	// Direction values for migration telemetry.
	GPTDegradationDirectionToDegraded    = "to_degraded"
	GPTDegradationDirectionManualRestore = "manual_restore"
)

const (
	// GPTDegradationChallengeModeBank uses the configured challenge bank (defaulting
	// to the community-proven candy-pairing benchmark).
	GPTDegradationChallengeModeBank = "bank"
	// GPTDegradationChallengeModeRandomized uses the parameterized multi-family
	// random discrete-math challenge generator.
	GPTDegradationChallengeModeRandomized = "randomized"

	// GPTDegradationMatchModeStandaloneInt matches the expected answer as an
	// isolated integer token not immediately preceded or followed by an ASCII digit.
	GPTDegradationMatchModeStandaloneInt = "standalone_int"
	// GPTDegradationMatchModeExact matches the normalized response text exactly.
	GPTDegradationMatchModeExact = "exact"
	// GPTDegradationMatchModeContains matches when the normalized response contains expected_answer.
	GPTDegradationMatchModeContains = "contains"
	// GPTDegradationMatchModeRegex matches expected_answer as a Go regular expression.
	GPTDegradationMatchModeRegex = "regex"

	maxGPTDegradationChallenges = 100
)

const (
	defaultGPTDegradationProbeModel                = "gpt-6.3-astra"
	defaultGPTDegradationReasoningEffort           = "medium"
	defaultGPTDegradationChallengeMode             = GPTDegradationChallengeModeBank
	defaultGPTDegradationIntervalMinutes           = 180
	minGPTDegradationIntervalMinutes               = 15
	defaultGPTDegradationConcurrency               = 8
	minGPTDegradationConcurrency                   = 1
	maxGPTDegradationConcurrency                   = 32
	defaultGPTDegradationTimeoutSeconds            = 60
	minGPTDegradationTimeoutSeconds                = 10
	maxGPTDegradationTimeoutSeconds                = 180
	defaultGPTDegradationMinReasoningTokens        = 0
	defaultGPTDegradationPassiveMinReasoningTokens = 600
	defaultGPTDegradationThreshold                 = 2
	minGPTDegradationThreshold                     = 1
	maxGPTDegradationThreshold                     = 10
	defaultGPTDegradationPassiveMinInput           = 2000
	defaultGPTDegradationPassiveStreak             = 3
	defaultGPTDegradationCooldownMinutes           = 30

	defaultGPTDegradationDubiasEnabled         = true
	defaultGPTDegradationDubiasMode            = GPTDegradationDubiasModeCascade
	defaultGPTDegradationDubiasSampleCount     = 3
	minGPTDegradationDubiasSampleCount         = 1
	maxGPTDegradationDubiasSampleCount         = 3
	defaultGPTDegradationDubiasMinProbability  = 0.60
	defaultGPTDegradationDubiasReasoningEffort = "low"
)

// GPTDegradationChallengeItem defines a single configurable probe challenge in
// GPTDegradationConfig.Challenges.
type GPTDegradationChallengeItem struct {
	ID             string `json:"id"`
	Name           string `json:"name"`
	Prompt         string `json:"prompt"`
	ExpectedAnswer string `json:"expected_answer"`
	MatchMode      string `json:"match_mode"`
	Enabled        bool   `json:"enabled"`
}

var (
	// ErrGPTDegradationNotConfigured indicates required dependencies are missing.
	ErrGPTDegradationNotConfigured = errors.New("gpt degradation service is not properly configured")
	// ErrGPTDegradationAccountIneligible indicates the account is not a ChatGPT OAuth account.
	ErrGPTDegradationAccountIneligible = errors.New("account is not an eligible openai oauth account")
	// ErrGPTDegradationTargetGroupMissing indicates no target degraded group could be resolved.
	ErrGPTDegradationTargetGroupMissing = errors.New("no target degraded group configured for account")
	// ErrGPTDegradationTargetNotUltrafast indicates the target group lacks ultrafast/fast enforcement.
	ErrGPTDegradationTargetNotUltrafast = errors.New("target degraded group does not enforce openai ultrafast or fast tier")
	// ErrGPTDegradationAlreadyDegraded indicates the account is already in degraded state.
	ErrGPTDegradationAlreadyDegraded = errors.New("account is already marked degraded")
	// ErrGPTDegradationNotDegraded indicates manual restore was requested for a non-degraded account.
	ErrGPTDegradationNotDegraded = errors.New("account is not in degraded state")
	// ErrGPTDegradationRestoreGroupsEmpty indicates no restore target groups were supplied or recorded.
	ErrGPTDegradationRestoreGroupsEmpty = errors.New("no restore group ids provided or recorded in origin_group_ids")
)

// GPTDegradationConfig controls periodic probing, passive trigger thresholds,
// and one-way migration target group mappings for ChatGPT OAuth degradation
// detection.
type GPTDegradationConfig struct {
	Enabled                        bool                          `json:"enabled"`
	GroupMappings                  map[int64]int64               `json:"group_mappings"`
	DefaultDegradedGroupID         int64                         `json:"default_degraded_group_id"`
	ProbeModel                     string                        `json:"probe_model"`
	ProbeReasoningEffort           string                        `json:"probe_reasoning_effort"`
	ChallengeMode                  string                        `json:"challenge_mode"`
	Challenges                     []GPTDegradationChallengeItem `json:"challenges,omitempty"`
	ProbeIntervalMinutes           int                           `json:"probe_interval_minutes"`
	ProbeConcurrency               int                           `json:"probe_concurrency"`
	ProbeTimeoutSeconds            int                           `json:"probe_timeout_seconds"`
	MinReasoningTokens             int                           `json:"min_reasoning_tokens"`
	DegradeThreshold               int                           `json:"degrade_threshold"`
	PassiveTriggerEnabled          bool                          `json:"passive_trigger_enabled"`
	PassiveTriggerMinInputTokens   int                           `json:"passive_trigger_min_input_tokens"`
	PassiveTriggerStreak           int                           `json:"passive_trigger_streak"`
	PerAccountProbeCooldownMinutes int                           `json:"per_account_probe_cooldown_minutes"`
	RequireTargetUltrafast         bool                          `json:"require_target_ultrafast"`
	DubiasEnabled                  bool                          `json:"dubias_enabled"`
	DubiasMode                     string                        `json:"dubias_mode"`
	DubiasSampleCount              int                           `json:"dubias_sample_count"`
	DubiasMinProbability           float64                       `json:"dubias_min_probability"`
	DubiasReasoningEffort          string                        `json:"dubias_reasoning_effort"`
	DubiasExpectedModels           []string                      `json:"dubias_expected_models,omitempty"`
	DubiasDataSources              []string                      `json:"dubias_data_sources,omitempty"`
	DubiasCachePath                string                        `json:"dubias_cache_path,omitempty"`
}

// DefaultGPTDegradationConfig returns safe production defaults. Detection starts
// disabled until an operator configures target degraded group mappings.
func DefaultGPTDegradationConfig() *GPTDegradationConfig {
	return &GPTDegradationConfig{
		Enabled:                        false,
		GroupMappings:                  make(map[int64]int64),
		DefaultDegradedGroupID:         0,
		ProbeModel:                     defaultGPTDegradationProbeModel,
		ProbeReasoningEffort:           defaultGPTDegradationReasoningEffort,
		ChallengeMode:                  defaultGPTDegradationChallengeMode,
		Challenges:                     DefaultGPTDegradationChallenges(),
		ProbeIntervalMinutes:           defaultGPTDegradationIntervalMinutes,
		ProbeConcurrency:               defaultGPTDegradationConcurrency,
		ProbeTimeoutSeconds:            defaultGPTDegradationTimeoutSeconds,
		MinReasoningTokens:             defaultGPTDegradationMinReasoningTokens,
		DegradeThreshold:               defaultGPTDegradationThreshold,
		PassiveTriggerEnabled:          true,
		PassiveTriggerMinInputTokens:   defaultGPTDegradationPassiveMinInput,
		PassiveTriggerStreak:           defaultGPTDegradationPassiveStreak,
		PerAccountProbeCooldownMinutes: defaultGPTDegradationCooldownMinutes,
		RequireTargetUltrafast:         true,
		DubiasEnabled:                  defaultGPTDegradationDubiasEnabled,
		DubiasMode:                     defaultGPTDegradationDubiasMode,
		DubiasSampleCount:              defaultGPTDegradationDubiasSampleCount,
		DubiasMinProbability:           defaultGPTDegradationDubiasMinProbability,
		DubiasReasoningEffort:          defaultGPTDegradationDubiasReasoningEffort,
	}
}

// Clone returns a deep copy of GPTDegradationConfig.
func (c *GPTDegradationConfig) Clone() *GPTDegradationConfig {
	if c == nil {
		return DefaultGPTDegradationConfig()
	}
	cp := *c
	cp.GroupMappings = make(map[int64]int64, len(c.GroupMappings))
	for k, v := range c.GroupMappings {
		cp.GroupMappings[k] = v
	}
	if c.Challenges != nil {
		cp.Challenges = make([]GPTDegradationChallengeItem, len(c.Challenges))
		copy(cp.Challenges, c.Challenges)
	}
	if c.DubiasExpectedModels != nil {
		cp.DubiasExpectedModels = append([]string(nil), c.DubiasExpectedModels...)
	}
	if c.DubiasDataSources != nil {
		cp.DubiasDataSources = append([]string(nil), c.DubiasDataSources...)
	}
	return &cp
}

// Normalize fills empty/zero fields with defaults and clamps numeric settings
// into their allowed operational bounds.
func (c *GPTDegradationConfig) Normalize() *GPTDegradationConfig {
	if c == nil {
		return DefaultGPTDegradationConfig()
	}
	if c.GroupMappings == nil {
		c.GroupMappings = make(map[int64]int64)
	}

	c.ProbeModel = strings.TrimSpace(c.ProbeModel)
	if c.ProbeModel == "" {
		c.ProbeModel = defaultGPTDegradationProbeModel
	}

	c.ProbeReasoningEffort = strings.ToLower(strings.TrimSpace(c.ProbeReasoningEffort))
	switch c.ProbeReasoningEffort {
	case "low", "medium", "high", "xhigh", "max", "ultra":
	default:
		c.ProbeReasoningEffort = defaultGPTDegradationReasoningEffort
	}

	c.ChallengeMode = strings.ToLower(strings.TrimSpace(c.ChallengeMode))
	switch c.ChallengeMode {
	case GPTDegradationChallengeModeBank, GPTDegradationChallengeModeRandomized:
	default:
		c.ChallengeMode = defaultGPTDegradationChallengeMode
	}

	for i := range c.Challenges {
		c.Challenges[i].ID = strings.TrimSpace(c.Challenges[i].ID)
		c.Challenges[i].Name = strings.TrimSpace(c.Challenges[i].Name)
		c.Challenges[i].Prompt = strings.TrimSpace(c.Challenges[i].Prompt)
		c.Challenges[i].ExpectedAnswer = strings.TrimSpace(c.Challenges[i].ExpectedAnswer)
		c.Challenges[i].MatchMode = strings.ToLower(strings.TrimSpace(c.Challenges[i].MatchMode))
		if c.Challenges[i].MatchMode == "" {
			c.Challenges[i].MatchMode = GPTDegradationMatchModeStandaloneInt
		}
		if c.Challenges[i].ID == "" {
			c.Challenges[i].ID = fmt.Sprintf("challenge_%d", i+1)
		}
	}
	if c.ChallengeMode == GPTDegradationChallengeModeBank && len(c.Challenges) == 0 {
		c.Challenges = DefaultGPTDegradationChallenges()
	}

	if c.ProbeIntervalMinutes <= 0 {
		c.ProbeIntervalMinutes = defaultGPTDegradationIntervalMinutes
	} else if c.ProbeIntervalMinutes < minGPTDegradationIntervalMinutes {
		c.ProbeIntervalMinutes = minGPTDegradationIntervalMinutes
	}

	if c.ProbeConcurrency <= 0 {
		c.ProbeConcurrency = defaultGPTDegradationConcurrency
	} else if c.ProbeConcurrency < minGPTDegradationConcurrency {
		c.ProbeConcurrency = minGPTDegradationConcurrency
	} else if c.ProbeConcurrency > maxGPTDegradationConcurrency {
		c.ProbeConcurrency = maxGPTDegradationConcurrency
	}

	if c.ProbeTimeoutSeconds <= 0 {
		c.ProbeTimeoutSeconds = defaultGPTDegradationTimeoutSeconds
	} else if c.ProbeTimeoutSeconds < minGPTDegradationTimeoutSeconds {
		c.ProbeTimeoutSeconds = minGPTDegradationTimeoutSeconds
	} else if c.ProbeTimeoutSeconds > maxGPTDegradationTimeoutSeconds {
		c.ProbeTimeoutSeconds = maxGPTDegradationTimeoutSeconds
	}

	if c.MinReasoningTokens < 0 {
		c.MinReasoningTokens = defaultGPTDegradationMinReasoningTokens
	}

	if c.DegradeThreshold <= 0 {
		c.DegradeThreshold = defaultGPTDegradationThreshold
	} else if c.DegradeThreshold < minGPTDegradationThreshold {
		c.DegradeThreshold = minGPTDegradationThreshold
	} else if c.DegradeThreshold > maxGPTDegradationThreshold {
		c.DegradeThreshold = maxGPTDegradationThreshold
	}

	if c.PassiveTriggerMinInputTokens < 0 {
		c.PassiveTriggerMinInputTokens = defaultGPTDegradationPassiveMinInput
	}
	if c.PassiveTriggerStreak <= 0 {
		c.PassiveTriggerStreak = defaultGPTDegradationPassiveStreak
	}
	if c.PerAccountProbeCooldownMinutes < 0 {
		c.PerAccountProbeCooldownMinutes = defaultGPTDegradationCooldownMinutes
	}

	c.DubiasMode = strings.ToLower(strings.TrimSpace(c.DubiasMode))
	switch c.DubiasMode {
	case GPTDegradationDubiasModeCascade, GPTDegradationDubiasModeAnd, GPTDegradationDubiasModeOr:
	default:
		c.DubiasMode = defaultGPTDegradationDubiasMode
	}

	if c.DubiasSampleCount <= 0 {
		c.DubiasSampleCount = defaultGPTDegradationDubiasSampleCount
	} else if c.DubiasSampleCount < minGPTDegradationDubiasSampleCount {
		c.DubiasSampleCount = minGPTDegradationDubiasSampleCount
	} else if c.DubiasSampleCount > maxGPTDegradationDubiasSampleCount {
		c.DubiasSampleCount = maxGPTDegradationDubiasSampleCount
	}

	if c.DubiasMinProbability < 0 || c.DubiasMinProbability > 1 {
		c.DubiasMinProbability = defaultGPTDegradationDubiasMinProbability
	}

	c.DubiasReasoningEffort = strings.ToLower(strings.TrimSpace(c.DubiasReasoningEffort))
	switch c.DubiasReasoningEffort {
	case "default", "none", "minimal", "low", "medium", "high", "xhigh":
	default:
		c.DubiasReasoningEffort = defaultGPTDegradationDubiasReasoningEffort
	}

	c.DubiasExpectedModels = trimNonEmptyStrings(c.DubiasExpectedModels)
	c.DubiasDataSources = trimNonEmptyStrings(c.DubiasDataSources)
	c.DubiasCachePath = strings.TrimSpace(c.DubiasCachePath)

	return c
}

// Validate checks configuration constraints and returns a descriptive error if
// any field is out of range or inconsistent.
func (c *GPTDegradationConfig) Validate() error {
	if c == nil {
		return errors.New("gpt degradation config is nil")
	}
	if strings.TrimSpace(c.ProbeModel) == "" {
		return errors.New("probe_model must not be empty")
	}
	switch strings.ToLower(strings.TrimSpace(c.ProbeReasoningEffort)) {
	case "low", "medium", "high", "xhigh", "max", "ultra":
	default:
		return fmt.Errorf("probe_reasoning_effort %q must be one of low, medium, high, xhigh, max, ultra", c.ProbeReasoningEffort)
	}
	challengeMode := strings.ToLower(strings.TrimSpace(c.ChallengeMode))
	if challengeMode == "" {
		challengeMode = defaultGPTDegradationChallengeMode
	}
	switch challengeMode {
	case GPTDegradationChallengeModeBank, GPTDegradationChallengeModeRandomized:
	default:
		return fmt.Errorf("challenge_mode %q must be one of bank, randomized", c.ChallengeMode)
	}
	if len(c.Challenges) > maxGPTDegradationChallenges {
		return fmt.Errorf("challenges count %d exceeds maximum %d", len(c.Challenges), maxGPTDegradationChallenges)
	}
	enabledChallenges := 0
	for i, item := range c.Challenges {
		matchMode := strings.ToLower(strings.TrimSpace(item.MatchMode))
		if matchMode == "" {
			matchMode = GPTDegradationMatchModeStandaloneInt
		}
		switch matchMode {
		case GPTDegradationMatchModeStandaloneInt, GPTDegradationMatchModeExact, GPTDegradationMatchModeContains, GPTDegradationMatchModeRegex:
		default:
			return fmt.Errorf("challenges[%d].match_mode %q must be one of standalone_int, exact, contains, regex", i, item.MatchMode)
		}
		if matchMode == GPTDegradationMatchModeRegex && strings.TrimSpace(item.ExpectedAnswer) != "" {
			if _, err := regexp.Compile(strings.TrimSpace(item.ExpectedAnswer)); err != nil {
				return fmt.Errorf("challenges[%d].expected_answer invalid regex: %w", i, err)
			}
		}
		if !item.Enabled {
			continue
		}
		enabledChallenges++
		if strings.TrimSpace(item.Prompt) == "" {
			return fmt.Errorf("challenges[%d].prompt must not be empty when enabled", i)
		}
		if strings.TrimSpace(item.ExpectedAnswer) == "" {
			return fmt.Errorf("challenges[%d].expected_answer must not be empty when enabled", i)
		}
	}
	if challengeMode == GPTDegradationChallengeModeBank && enabledChallenges == 0 {
		return errors.New("at least one challenge must be enabled when challenge_mode is bank")
	}
	if c.ProbeIntervalMinutes < minGPTDegradationIntervalMinutes {
		return fmt.Errorf("probe_interval_minutes must be >= %d", minGPTDegradationIntervalMinutes)
	}
	if c.ProbeConcurrency < minGPTDegradationConcurrency || c.ProbeConcurrency > maxGPTDegradationConcurrency {
		return fmt.Errorf("probe_concurrency must be between %d and %d", minGPTDegradationConcurrency, maxGPTDegradationConcurrency)
	}
	if c.ProbeTimeoutSeconds < minGPTDegradationTimeoutSeconds || c.ProbeTimeoutSeconds > maxGPTDegradationTimeoutSeconds {
		return fmt.Errorf("probe_timeout_seconds must be between %d and %d", minGPTDegradationTimeoutSeconds, maxGPTDegradationTimeoutSeconds)
	}
	if c.MinReasoningTokens < 0 {
		return errors.New("min_reasoning_tokens must be >= 0")
	}
	if c.DegradeThreshold < minGPTDegradationThreshold || c.DegradeThreshold > maxGPTDegradationThreshold {
		return fmt.Errorf("degrade_threshold must be between %d and %d", minGPTDegradationThreshold, maxGPTDegradationThreshold)
	}
	if c.PassiveTriggerMinInputTokens < 0 {
		return errors.New("passive_trigger_min_input_tokens must be >= 0")
	}
	if c.PassiveTriggerStreak < 1 {
		return errors.New("passive_trigger_streak must be >= 1")
	}
	if c.PerAccountProbeCooldownMinutes < 0 {
		return errors.New("per_account_probe_cooldown_minutes must be >= 0")
	}
	if c.DefaultDegradedGroupID < 0 {
		return errors.New("default_degraded_group_id must be >= 0")
	}
	for srcID, dstID := range c.GroupMappings {
		if srcID <= 0 || dstID <= 0 {
			return fmt.Errorf("group_mappings contains non-positive group id (%d -> %d)", srcID, dstID)
		}
		if srcID == dstID {
			return fmt.Errorf("group_mappings cannot map group %d to itself", srcID)
		}
	}
	if c.Enabled && len(c.GroupMappings) == 0 && c.DefaultDegradedGroupID <= 0 {
		return errors.New("enabled gpt degradation detection requires at least one group mapping or default_degraded_group_id")
	}

	dubiasMode := strings.ToLower(strings.TrimSpace(c.DubiasMode))
	if dubiasMode != "" {
		switch dubiasMode {
		case GPTDegradationDubiasModeCascade, GPTDegradationDubiasModeAnd, GPTDegradationDubiasModeOr:
		default:
			return fmt.Errorf("dubias_mode %q must be one of cascade, and, or", c.DubiasMode)
		}
	}
	if c.DubiasSampleCount < minGPTDegradationDubiasSampleCount || c.DubiasSampleCount > maxGPTDegradationDubiasSampleCount {
		return fmt.Errorf("dubias_sample_count must be between %d and %d", minGPTDegradationDubiasSampleCount, maxGPTDegradationDubiasSampleCount)
	}
	if c.DubiasMinProbability < 0 || c.DubiasMinProbability > 1 {
		return errors.New("dubias_min_probability must be between 0 and 1")
	}
	dubiasEffort := strings.ToLower(strings.TrimSpace(c.DubiasReasoningEffort))
	if dubiasEffort != "" {
		switch dubiasEffort {
		case "default", "none", "minimal", "low", "medium", "high", "xhigh":
		default:
			return fmt.Errorf("dubias_reasoning_effort %q must be one of default, none, minimal, low, medium, high, xhigh", c.DubiasReasoningEffort)
		}
	}
	return nil
}

// ParseGPTDegradationConfig decodes raw JSON over DefaultGPTDegradationConfig
// so omitted fields preserve production defaults.
func ParseGPTDegradationConfig(raw string) (*GPTDegradationConfig, error) {
	cfg := DefaultGPTDegradationConfig()
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return cfg, nil
	}
	if err := json.Unmarshal([]byte(trimmed), cfg); err != nil {
		return nil, fmt.Errorf("decode gpt_degradation_config: %w", err)
	}
	if cfg.GroupMappings == nil {
		cfg.GroupMappings = make(map[int64]int64)
	}
	cfg.ProbeModel = strings.TrimSpace(cfg.ProbeModel)
	cfg.ProbeReasoningEffort = strings.ToLower(strings.TrimSpace(cfg.ProbeReasoningEffort))
	cfg.ChallengeMode = strings.ToLower(strings.TrimSpace(cfg.ChallengeMode))
	cfg.DubiasMode = strings.ToLower(strings.TrimSpace(cfg.DubiasMode))
	cfg.DubiasReasoningEffort = strings.ToLower(strings.TrimSpace(cfg.DubiasReasoningEffort))
	cfg.DubiasExpectedModels = trimNonEmptyStrings(cfg.DubiasExpectedModels)
	cfg.DubiasDataSources = trimNonEmptyStrings(cfg.DubiasDataSources)
	cfg.DubiasCachePath = strings.TrimSpace(cfg.DubiasCachePath)
	return cfg, nil
}

func trimNonEmptyStrings(values []string) []string {
	if len(values) == 0 {
		return nil
	}
	out := make([]string, 0, len(values))
	for _, v := range values {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// GPTDegradationRecord is persisted under accounts.extra["gpt_degradation"].
type GPTDegradationRecord struct {
	State                 GPTDegradationState `json:"state"`
	OriginGroupIDs        []int64             `json:"origin_group_ids,omitempty"`
	TargetDegradedGroupID int64               `json:"target_degraded_group_id,omitempty"`
	DegradedAt            *time.Time          `json:"degraded_at,omitempty"`
	Reason                string              `json:"reason,omitempty"`
	Evidence              string              `json:"evidence,omitempty"`
	ConsecutiveFailures   int                 `json:"consecutive_failures"`
	LastProbeAt           *time.Time          `json:"last_probe_at,omitempty"`
	LastProbeOutcome      string              `json:"last_probe_outcome,omitempty"`
	LastReasoningTokens      int        `json:"last_reasoning_tokens,omitempty"`
	LastAnswerMatched        bool       `json:"last_answer_matched"`
	LastModel                string     `json:"last_model,omitempty"`
	LastDubiasVerdict        string     `json:"last_dubias_verdict,omitempty"`
	LastDubiasPredictedModel string     `json:"last_dubias_predicted_model,omitempty"`
	LastDubiasProbability    float64    `json:"last_dubias_probability,omitempty"`
	RestoredAt               *time.Time `json:"restored_at,omitempty"`
	RestoredBy               string     `json:"restored_by,omitempty"`
}

// IsDegraded reports whether the record indicates a confirmed degraded account.
func (r *GPTDegradationRecord) IsDegraded() bool {
	return r != nil && r.State == GPTDegradationStateDegraded
}

// Clone returns a deep copy of GPTDegradationRecord.
func (r *GPTDegradationRecord) Clone() *GPTDegradationRecord {
	if r == nil {
		return nil
	}
	cp := *r
	if r.OriginGroupIDs != nil {
		cp.OriginGroupIDs = append([]int64(nil), r.OriginGroupIDs...)
	}
	if r.DegradedAt != nil {
		t := *r.DegradedAt
		cp.DegradedAt = &t
	}
	if r.LastProbeAt != nil {
		t := *r.LastProbeAt
		cp.LastProbeAt = &t
	}
	if r.RestoredAt != nil {
		t := *r.RestoredAt
		cp.RestoredAt = &t
	}
	return &cp
}

// ToExtraPatch encodes the record as an accounts.extra JSONB merge patch under
// AccountExtraGPTDegradationKey.
func (r *GPTDegradationRecord) ToExtraPatch() map[string]any {
	if r == nil {
		return map[string]any{}
	}
	data, err := json.Marshal(r)
	if err != nil {
		return map[string]any{AccountExtraGPTDegradationKey: r}
	}
	var obj map[string]any
	if err := json.Unmarshal(data, &obj); err != nil {
		return map[string]any{AccountExtraGPTDegradationKey: r}
	}
	return map[string]any{
		AccountExtraGPTDegradationKey: obj,
	}
}

// ParseGPTDegradationRecord extracts a GPTDegradationRecord from accounts.extra.
// Returns nil if no degradation record is present or it cannot be decoded.
func ParseGPTDegradationRecord(extra map[string]any) *GPTDegradationRecord {
	if len(extra) == 0 {
		return nil
	}
	raw, ok := extra[AccountExtraGPTDegradationKey]
	if !ok || raw == nil {
		return nil
	}

	var rec GPTDegradationRecord
	switch v := raw.(type) {
	case *GPTDegradationRecord:
		if v == nil {
			return nil
		}
		rec = *v.Clone()
	case GPTDegradationRecord:
		rec = *v.Clone()
	case string:
		trimmed := strings.TrimSpace(v)
		if trimmed == "" {
			return nil
		}
		if err := json.Unmarshal([]byte(trimmed), &rec); err != nil {
			return nil
		}
	case []byte:
		if len(v) == 0 {
			return nil
		}
		if err := json.Unmarshal(v, &rec); err != nil {
			return nil
		}
	default:
		data, err := json.Marshal(v)
		if err != nil {
			return nil
		}
		if err := json.Unmarshal(data, &rec); err != nil {
			return nil
		}
	}

	switch rec.State {
	case GPTDegradationStateNormal, GPTDegradationStateSuspect, GPTDegradationStateDegraded:
	default:
		rec.State = GPTDegradationStateNormal
	}
	return &rec
}

// GPTDegradationProbeRequest describes a single reasoning probe sent to an
// OpenAI OAuth account.
type GPTDegradationProbeRequest struct {
	Model           string
	ReasoningEffort string
	Prompt          string
	SystemPrompt    string
	MaxOutputTokens int
	Timeout         time.Duration
}

// GPTDegradationProbeResponse captures the upstream text output and reasoning
// token telemetry returned by the reasoning probe.
type GPTDegradationProbeResponse struct {
	OutputText      string
	ReasoningTokens int
	InputTokens     int
	OutputTokens    int
	Model           string
	ServiceTier     string
	Duration        time.Duration
}

// GPTDegradationDubiasResult captures the outcome of a Dubias random-number
// model fingerprint verification round executed over the account's own proxy.
type GPTDegradationDubiasResult struct {
	Verdict          GPTDegradationDubiasVerdict `json:"verdict"`
	Decision         string                      `json:"decision,omitempty"`
	PredictedModel   string                      `json:"predicted_model,omitempty"`
	PredictedFamily  string                      `json:"predicted_family,omitempty"`
	Probability      float64                     `json:"probability,omitempty"`
	ExpectedModels   []string                    `json:"expected_models,omitempty"`
	UsedSamples      int                         `json:"used_samples,omitempty"`
	RequestedSamples int                         `json:"requested_samples,omitempty"`
	BankBuiltAt      string                      `json:"bank_built_at,omitempty"`
	Reason           string                      `json:"reason,omitempty"`
	DurationMs       int64                       `json:"duration_ms,omitempty"`
}

// GPTDegradationCheckResult summarizes the outcome of checking a single account.
type GPTDegradationCheckResult struct {
	AccountID           int64                       `json:"account_id"`
	Trigger             string                      `json:"trigger"`
	Skipped             bool                        `json:"skipped"`
	SkipReason          string                      `json:"skip_reason,omitempty"`
	Outcome             GPTDegradationProbeOutcome  `json:"outcome,omitempty"`
	AnswerMatched       bool                        `json:"answer_matched"`
	ReasoningTokens     int                         `json:"reasoning_tokens"`
	ExpectedAnswer      string                      `json:"expected_answer,omitempty"`
	ChallengeFamily     string                      `json:"challenge_family,omitempty"`
	ConsecutiveFailures int                         `json:"consecutive_failures"`
	State               GPTDegradationState         `json:"state"`
	Migrated            bool                        `json:"migrated"`
	OriginGroupIDs      []int64                     `json:"origin_group_ids,omitempty"`
	TargetGroupID       int64                       `json:"target_group_id,omitempty"`
	Reason              string                      `json:"reason,omitempty"`
	Evidence            string                      `json:"evidence,omitempty"`
	Model               string                      `json:"model,omitempty"`
	DurationMs          int64                       `json:"duration_ms,omitempty"`
	DubiasMode          string                      `json:"dubias_mode,omitempty"`
	DubiasResult        *GPTDegradationDubiasResult `json:"dubias_result,omitempty"`
}

// GPTDegradationSweepSummary aggregates the results of a background sweep pass.
type GPTDegradationSweepSummary struct {
	StartedAt  time.Time `json:"started_at"`
	FinishedAt time.Time `json:"finished_at"`
	Candidates int       `json:"candidates"`
	Probed     int       `json:"probed"`
	Passed     int       `json:"passed"`
	Suspect    int       `json:"suspect"`
	Migrated   int       `json:"migrated"`
	Errors     int       `json:"errors"`
	Skipped    int       `json:"skipped"`
}

// GPTDegradationMigrationRepo defines narrow atomic persistence operations for
// degradation tracking and account-group migration without altering existing
// AccountRepository mocks.
type GPTDegradationMigrationRepo interface {
	MigrateAccountGroupsAtomic(ctx context.Context, accountID int64, removeGroupIDs, addGroupIDs []int64, extraPatch map[string]any) ([]int64, error)
	UpdateAccountDegradationExtra(ctx context.Context, accountID int64, record *GPTDegradationRecord) error
	ListOpenAIOAuthDegradationCandidates(ctx context.Context) ([]*Account, error)
	ListDegradedOpenAIAccounts(ctx context.Context) ([]*Account, error)
}

// GPTDegradationAccountReader fetches a single account by ID. Already satisfied
// by AccountRepository.
type GPTDegradationAccountReader interface {
	GetByID(ctx context.Context, id int64) (*Account, error)
}

// GPTDegradationProbeExecutor executes a reasoning probe against a specific
// ChatGPT OAuth account.
type GPTDegradationProbeExecutor interface {
	ExecuteReasoningProbe(ctx context.Context, account *Account, req GPTDegradationProbeRequest) (*GPTDegradationProbeResponse, error)
}

// GPTDegradationDubiasVerifier runs an optional Dubias model fingerprint
// verification round using caller-supplied probe execution (preserving
// account proxy / TLS isolation with zero direct egress).
type GPTDegradationDubiasVerifier interface {
	VerifyModelFingerprint(
		ctx context.Context,
		account *Account,
		cfg *GPTDegradationConfig,
		observedModel string,
		executeProbe func(ctx context.Context, req GPTDegradationProbeRequest) (*GPTDegradationProbeResponse, error),
	) *GPTDegradationDubiasResult
}

// GPTDegradationGroupReader fetches lightweight group metadata. Already
// satisfied by GroupRepository.
type GPTDegradationGroupReader interface {
	GetByIDLite(ctx context.Context, id int64) (*Group, error)
}

// GPTDegradationConfigProvider returns the current effective configuration.
type GPTDegradationConfigProvider func(ctx context.Context) *GPTDegradationConfig

var (
	globalGPTDegradationCheckHook         atomic.Pointer[func(result string)]
	globalGPTDegradedMigrationHook        atomic.Pointer[func(direction, trigger string)]
	globalGPTDegradedAccountsSnapshotHook atomic.Pointer[func(counts map[string]int)]
)

// SetGPTDegradationCheckHook registers an optional process-wide callback invoked
// whenever a reasoning probe completes with a classified result
// ("pass", "fail_answer", "fail_reasoning_truncated", "error").
func SetGPTDegradationCheckHook(fn func(result string)) {
	if fn == nil {
		globalGPTDegradationCheckHook.Store(nil)
		return
	}
	globalGPTDegradationCheckHook.Store(&fn)
}

// NotifyGPTDegradationCheck invokes the process-wide probe result hook if set.
func NotifyGPTDegradationCheck(result string) {
	if fnPtr := globalGPTDegradationCheckHook.Load(); fnPtr != nil && *fnPtr != nil {
		(*fnPtr)(result)
	}
}

// SetGPTDegradedMigrationHook registers an optional process-wide callback
// invoked whenever an account is migrated to a degraded group or manually
// restored ("to_degraded"/"manual_restore", trigger).
func SetGPTDegradedMigrationHook(fn func(direction, trigger string)) {
	if fn == nil {
		globalGPTDegradedMigrationHook.Store(nil)
		return
	}
	globalGPTDegradedMigrationHook.Store(&fn)
}

// NotifyGPTDegradedMigration invokes the process-wide migration hook if set.
func NotifyGPTDegradedMigration(direction, trigger string) {
	if fnPtr := globalGPTDegradedMigrationHook.Load(); fnPtr != nil && *fnPtr != nil {
		(*fnPtr)(direction, trigger)
	}
}

// SetGPTDegradedAccountsSnapshotHook registers an optional process-wide callback
// invoked with per-plan_type degraded account counts.
func SetGPTDegradedAccountsSnapshotHook(fn func(counts map[string]int)) {
	if fn == nil {
		globalGPTDegradedAccountsSnapshotHook.Store(nil)
		return
	}
	globalGPTDegradedAccountsSnapshotHook.Store(&fn)
}

// NotifyGPTDegradedAccountsSnapshot invokes the degraded account snapshot hook if set.
func NotifyGPTDegradedAccountsSnapshot(counts map[string]int) {
	if fnPtr := globalGPTDegradedAccountsSnapshotHook.Load(); fnPtr != nil && *fnPtr != nil {
		(*fnPtr)(counts)
	}
}
