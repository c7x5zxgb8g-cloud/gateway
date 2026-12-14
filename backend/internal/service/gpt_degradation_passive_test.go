//go:build unit

package service

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/apicompat"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

type stubPassiveProbeExecutor struct {
	calls atomic.Int32
}

func (s *stubPassiveProbeExecutor) ExecuteReasoningProbe(
	_ context.Context,
	_ *Account,
	_ GPTDegradationProbeRequest,
) (*GPTDegradationProbeResponse, error) {
	s.calls.Add(1)
	return &GPTDegradationProbeResponse{
		OutputText:      "FINAL_ANSWER: 0",
		ReasoningTokens: 1200,
		InputTokens:     500,
		OutputTokens:    1250,
		Model:           "gpt-5.4",
	}, nil
}

func TestOpenAIUsage_ReasoningTokensParsingAndMerging(t *testing.T) {
	t.Run("openAIUsageFromGJSON parses output_tokens_details.reasoning_tokens", func(t *testing.T) {
		raw := `{"input_tokens":3200,"output_tokens":950,"output_tokens_details":{"reasoning_tokens":780},"input_tokens_details":{"cached_tokens":1000}}`
		usage, ok := openAIUsageFromGJSON(gjson.Parse(raw))
		require.True(t, ok)
		require.Equal(t, 3200, usage.InputTokens)
		require.Equal(t, 950, usage.OutputTokens)
		require.Equal(t, 1000, usage.CacheReadInputTokens)
		require.Equal(t, 780, usage.ReasoningTokens)
	})

	t.Run("openAIUsageFromGJSON parses completion_tokens_details.reasoning_tokens", func(t *testing.T) {
		raw := `{"prompt_tokens":2800,"completion_tokens":640,"completion_tokens_details":{"reasoning_tokens":510}}`
		usage, ok := openAIUsageFromGJSON(gjson.Parse(raw))
		require.True(t, ok)
		require.Equal(t, 2800, usage.InputTokens)
		require.Equal(t, 640, usage.OutputTokens)
		require.Equal(t, 510, usage.ReasoningTokens)
	})

	t.Run("mergeOpenAIUsageNonZero preserves non-zero ReasoningTokens", func(t *testing.T) {
		dst := OpenAIUsage{InputTokens: 2000, OutputTokens: 500, ReasoningTokens: 420}
		mergeOpenAIUsageNonZero(&dst, OpenAIUsage{InputTokens: 2100, OutputTokens: 600, ReasoningTokens: 0})
		require.Equal(t, 2100, dst.InputTokens)
		require.Equal(t, 600, dst.OutputTokens)
		require.Equal(t, 420, dst.ReasoningTokens)

		mergeOpenAIUsageNonZero(&dst, OpenAIUsage{ReasoningTokens: 550})
		require.Equal(t, 550, dst.ReasoningTokens)
	})

	t.Run("copyOpenAIUsageFromResponsesUsage copies OutputTokensDetails.ReasoningTokens", func(t *testing.T) {
		u := copyOpenAIUsageFromResponsesUsage(&apicompat.ResponsesUsage{
			InputTokens:  2500,
			OutputTokens: 900,
			InputTokensDetails: &apicompat.ResponsesInputTokensDetails{
				CachedTokens: 400,
			},
			OutputTokensDetails: &apicompat.ResponsesOutputTokensDetails{
				ReasoningTokens: 760,
			},
		})
		require.Equal(t, 2500, u.InputTokens)
		require.Equal(t, 900, u.OutputTokens)
		require.Equal(t, 400, u.CacheReadInputTokens)
		require.Equal(t, 760, u.ReasoningTokens)
	})
}

func TestOpenAIGatewayService_RecordUsage_TriggersGPTDegradationPassiveObservation(t *testing.T) {
	store := newFakeGPTDegradationStore()
	store.putGroup(&Group{ID: 10, Name: "normal-openai", Platform: PlatformOpenAI})
	store.putGroup(&Group{ID: 20, Name: "ultrafast-degraded", Platform: PlatformOpenAI, ForceOpenAIUltrafast: true, ForceOpenAIFast: true})

	oauthAcc := &Account{
		ID:          101,
		Name:        "chatgpt-oauth-1",
		Platform:    PlatformOpenAI,
		Type:        AccountTypeOAuth,
		Status:      StatusActive,
		Schedulable: true,
		GroupIDs:    []int64{10},
		Credentials: map[string]any{"plan_type": "plus"},
	}
	store.putAccount(oauthAcc)

	cfg := DefaultGPTDegradationConfig()
	cfg.Enabled = true
	cfg.GroupMappings = map[int64]int64{10: 20}
	cfg.PassiveTriggerEnabled = true
	cfg.PassiveTriggerMinInputTokens = 2000
	cfg.PassiveTriggerStreak = 2
	cfg.MinReasoningTokens = 600
	cfg.PerAccountProbeCooldownMinutes = 30

	probeExec := &stubPassiveProbeExecutor{}
	degradationSvc := NewGPTDegradationService(
		store,
		store,
		store,
		probeExec,
		func(context.Context) *GPTDegradationConfig { return cfg.Clone() },
		WithGPTDegradationProxyRateLimit(100, 100),
	)
	t.Cleanup(func() { degradationSvc.Stop() })

	gwCfg := &config.Config{RunMode: config.RunModeSimple}
	pricingSvc := NewPricingService(gwCfg, nil)
	t.Cleanup(func() { pricingSvc.Stop() })
	gw := &OpenAIGatewayService{
		cfg:             gwCfg,
		billingService:  NewBillingService(gwCfg, pricingSvc),
		deferredService: NewDeferredService(nil, nil, 0),
	}
	gw.SetGPTDegradationService(degradationSvc)

	apiKey := &APIKey{ID: 1, UserID: 1}
	user := &User{ID: 1}
	highEffort := "high"

	// CyberBlocked request must NOT increment passive streak
	require.NoError(t, gw.RecordUsage(context.Background(), &OpenAIRecordUsageInput{
		Result: &OpenAIForwardResult{
			Model:           "gpt-5.4",
			ReasoningEffort: &highEffort,
			Usage:           OpenAIUsage{InputTokens: 3000, OutputTokens: 200, ReasoningTokens: 40},
		},
		APIKey:       apiKey,
		User:         user,
		Account:      oauthAcc,
		CyberBlocked: true,
	}))

	// API Key account must NOT increment passive streak
	apiKeyAcc := &Account{
		ID:          102,
		Platform:    PlatformOpenAI,
		Type:        AccountTypeAPIKey,
		Status:      StatusActive,
		Schedulable: true,
		GroupIDs:    []int64{10},
	}
	require.NoError(t, gw.RecordUsage(context.Background(), &OpenAIRecordUsageInput{
		Result: &OpenAIForwardResult{
			Model:           "gpt-5.4",
			ReasoningEffort: &highEffort,
			Usage:           OpenAIUsage{InputTokens: 3000, OutputTokens: 200, ReasoningTokens: 40},
		},
		APIKey:  apiKey,
		User:    user,
		Account: apiKeyAcc,
	}))

	require.Equal(t, int32(0), probeExec.calls.Load())

	// 2 consecutive low-reasoning responses on high effort for the ChatGPT OAuth account
	// (using openAIUsageFromGJSON to test the full parsing -> RecordUsage -> ObservePassiveUsage chain)
	lowUsage, ok := openAIUsageFromGJSON(gjson.Parse(`{"input_tokens":3100,"output_tokens":180,"output_tokens_details":{"reasoning_tokens":50}}`))
	require.True(t, ok)
	require.Equal(t, 50, lowUsage.ReasoningTokens)

	for i := 0; i < 2; i++ {
		require.NoError(t, gw.RecordUsage(context.Background(), &OpenAIRecordUsageInput{
			Result: &OpenAIForwardResult{
				Model:                    "gpt-5.4",
				RequestedReasoningEffort: &highEffort,
				Usage:                    lowUsage,
			},
			APIKey:  apiKey,
			User:    user,
			Account: oauthAcc,
		}))
	}

	require.Eventually(t, func() bool {
		return probeExec.calls.Load() == 1
	}, 2*time.Second, 15*time.Millisecond, "expected passive telemetry streak to trigger async confirmation probe")
}

func TestSettingService_GPTDegradationConfig_HotCacheAndSave(t *testing.T) {
	repo := &protocolSpecSettingRepoStub{values: map[string]string{}}
	svc := NewSettingService(repo, &config.Config{})

	// 1. Missing setting falls back to defaults and populates cache
	cfg1 := svc.GetGPTDegradationConfig(context.Background())
	require.NotNil(t, cfg1)
	require.False(t, cfg1.Enabled)
	require.Equal(t, "gpt-6.3-astra", cfg1.ProbeModel)
	require.Equal(t, int32(1), repo.getValueHits.Load())

	// 2. Second read hits cache (no extra DB read) and returns a clone
	cfg1.ProbeModel = "mutated-by-caller"
	cfg2 := svc.GetGPTDegradationConfig(context.Background())
	require.Equal(t, "gpt-6.3-astra", cfg2.ProbeModel)
	require.Equal(t, int32(1), repo.getValueHits.Load())

	// 3. Invalid config fails validation without persisting
	invalid := DefaultGPTDegradationConfig()
	invalid.Enabled = true // enabled with no group mappings or default group
	_, err := svc.SaveGPTDegradationConfig(context.Background(), invalid)
	require.Error(t, err)
	require.Equal(t, int32(0), repo.setCalls.Load())

	// 4. Valid config persists and invalidates cache immediately
	valid := DefaultGPTDegradationConfig()
	valid.Enabled = true
	valid.GroupMappings = map[int64]int64{10: 20}
	valid.ProbeModel = "gpt-5.4"
	valid.ProbeReasoningEffort = "xhigh"
	valid.MinReasoningTokens = 750

	saved, err := svc.SaveGPTDegradationConfig(context.Background(), valid)
	require.NoError(t, err)
	require.True(t, saved.Enabled)
	require.Equal(t, map[int64]int64{10: 20}, saved.GroupMappings)
	require.Equal(t, "xhigh", saved.ProbeReasoningEffort)
	require.Equal(t, 750, saved.MinReasoningTokens)
	require.Equal(t, int32(1), repo.setCalls.Load())

	// 5. Next GetGPTDegradationConfig reads refreshed value from DB
	cfg3 := svc.GetGPTDegradationConfig(context.Background())
	require.True(t, cfg3.Enabled)
	require.Equal(t, map[int64]int64{10: 20}, cfg3.GroupMappings)
	require.Equal(t, "xhigh", cfg3.ProbeReasoningEffort)
	require.Equal(t, 750, cfg3.MinReasoningTokens)
	require.Equal(t, int32(2), repo.getValueHits.Load())
}
