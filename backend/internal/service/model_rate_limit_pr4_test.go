//go:build unit

package service

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestAntigravityBucketConstants(t *testing.T) {
	require.Equal(t, "ag:gemini-pro", AntigravityBucketGeminiPro)
	require.Equal(t, "ag:gemini-argon", AntigravityBucketGeminiArgon)
	require.Equal(t, "ag:gemini-flash", AntigravityBucketGeminiFlash)
	require.Equal(t, "ag:gemini-image", AntigravityBucketGeminiImage)
	require.Equal(t, "ag:claude", AntigravityBucketClaude)
	require.Equal(t, "AICredits", AICreditsCooldownBucket)
}

func TestAntigravityBucketClassification(t *testing.T) {
	tests := []struct {
		model          string
		expectedBucket string
		expectedKeys   []string
	}{
		// Gemini Pro / flagship family
		{model: "gemini-4-neon", expectedBucket: AntigravityBucketGeminiPro, expectedKeys: []string{"gemini-4-neon", AntigravityBucketGeminiPro}},
		{model: "gemini-4-neon-high", expectedBucket: AntigravityBucketGeminiPro, expectedKeys: []string{"gemini-4-neon-high", AntigravityBucketGeminiPro}},
		{model: "gemini-4-carbon", expectedBucket: AntigravityBucketGeminiPro, expectedKeys: []string{"gemini-4-carbon", AntigravityBucketGeminiPro}},
		{model: "gemini-4-hydrogen", expectedBucket: AntigravityBucketGeminiPro, expectedKeys: []string{"gemini-4-hydrogen", AntigravityBucketGeminiPro}},
		{model: "gemini-3-pro", expectedBucket: AntigravityBucketGeminiPro, expectedKeys: []string{"gemini-3-pro", AntigravityBucketGeminiPro}},
		{model: "gemini-3-pro-high", expectedBucket: AntigravityBucketGeminiPro, expectedKeys: []string{"gemini-3-pro-high", AntigravityBucketGeminiPro}},
		{model: "gemini-3.1-pro-preview", expectedBucket: AntigravityBucketGeminiPro, expectedKeys: []string{"gemini-3.1-pro-preview", AntigravityBucketGeminiPro}},
		{model: "gemini-pro-agent", expectedBucket: AntigravityBucketGeminiPro, expectedKeys: []string{"gemini-pro-agent", AntigravityBucketGeminiPro}},
		{model: "gemini-2.5-pro", expectedBucket: AntigravityBucketGeminiPro, expectedKeys: []string{"gemini-2.5-pro", AntigravityBucketGeminiPro}},
		{model: "models/gemini-4-neon", expectedBucket: AntigravityBucketGeminiPro, expectedKeys: []string{"models/gemini-4-neon", AntigravityBucketGeminiPro}},

		// Gemini Argon family
		{model: "gemini-4-argon", expectedBucket: AntigravityBucketGeminiArgon, expectedKeys: []string{"gemini-4-argon", AntigravityBucketGeminiArgon}},
		{model: "gemini-4-argon-high", expectedBucket: AntigravityBucketGeminiArgon, expectedKeys: []string{"gemini-4-argon-high", AntigravityBucketGeminiArgon}},
		{model: "gemini-4-argon-low", expectedBucket: AntigravityBucketGeminiArgon, expectedKeys: []string{"gemini-4-argon-low", AntigravityBucketGeminiArgon}},
		{model: "gemini-4-argon-cyber-permissive", expectedBucket: AntigravityBucketGeminiArgon, expectedKeys: []string{"gemini-4-argon-cyber-permissive", AntigravityBucketGeminiArgon}},

		// Gemini Flash family (excluding *-image*)
		{model: "gemini-3-flash", expectedBucket: AntigravityBucketGeminiFlash, expectedKeys: []string{"gemini-3-flash", AntigravityBucketGeminiFlash}},
		{model: "gemini-3-flash-preview", expectedBucket: AntigravityBucketGeminiFlash, expectedKeys: []string{"gemini-3-flash-preview", AntigravityBucketGeminiFlash}},
		{model: "gemini-3.8-flash-high", expectedBucket: AntigravityBucketGeminiFlash, expectedKeys: []string{"gemini-3.8-flash-high", AntigravityBucketGeminiFlash}},
		{model: "gemini-2.5-flash-lite", expectedBucket: AntigravityBucketGeminiFlash, expectedKeys: []string{"gemini-2.5-flash-lite", AntigravityBucketGeminiFlash}},
		{model: "tab_flash_lite_preview", expectedBucket: AntigravityBucketGeminiFlash, expectedKeys: []string{"tab_flash_lite_preview", AntigravityBucketGeminiFlash}},

		// Gemini Image family (*-image*)
		{model: "gemini-3.1-flash-image", expectedBucket: AntigravityBucketGeminiImage, expectedKeys: []string{"gemini-3.1-flash-image", AntigravityBucketGeminiImage}},
		{model: "gemini-3.1-flash-image-preview", expectedBucket: AntigravityBucketGeminiImage, expectedKeys: []string{"gemini-3.1-flash-image-preview", AntigravityBucketGeminiImage}},
		{model: "gemini-3-pro-image", expectedBucket: AntigravityBucketGeminiImage, expectedKeys: []string{"gemini-3-pro-image", AntigravityBucketGeminiImage}},
		{model: "gemini-2.5-flash-image", expectedBucket: AntigravityBucketGeminiImage, expectedKeys: []string{"gemini-2.5-flash-image", AntigravityBucketGeminiImage}},

		// Claude family
		{model: "claude-sonnet-4-5", expectedBucket: AntigravityBucketClaude, expectedKeys: []string{"claude-sonnet-4-5", AntigravityBucketClaude}},
		{model: "claude-sonnet-4-5-thinking", expectedBucket: AntigravityBucketClaude, expectedKeys: []string{"claude-sonnet-4-5-thinking", AntigravityBucketClaude}},
		{model: "claude-opus-4-6-thinking", expectedBucket: AntigravityBucketClaude, expectedKeys: []string{"claude-opus-4-6-thinking", AntigravityBucketClaude}},
		{model: "claude-opus-5-5-high", expectedBucket: AntigravityBucketClaude, expectedKeys: []string{"claude-opus-5-5-high", AntigravityBucketClaude}},
		{model: "claude-fable-5", expectedBucket: AntigravityBucketClaude, expectedKeys: []string{"claude-fable-5", AntigravityBucketClaude}},

		// Self-dedup when bucket key is passed directly
		{model: AntigravityBucketGeminiPro, expectedBucket: AntigravityBucketGeminiPro, expectedKeys: []string{AntigravityBucketGeminiPro}},
		{model: AntigravityBucketClaude, expectedBucket: AntigravityBucketClaude, expectedKeys: []string{AntigravityBucketClaude}},

		// Unclassified model keeps only its own exact key
		{model: "gpt-oss-120b-medium", expectedBucket: "", expectedKeys: []string{"gpt-oss-120b-medium"}},
		{model: "", expectedBucket: "", expectedKeys: nil},
	}

	for _, tc := range tests {
		t.Run(tc.model, func(t *testing.T) {
			require.Equal(t, tc.expectedBucket, AntigravityModelFamilyBucket(tc.model))
			require.Equal(t, tc.expectedKeys, AntigravityModelCooldownBuckets(tc.model))
		})
	}
}

func TestAntigravityBucketMutualExclusivityMatrix(t *testing.T) {
	future := time.Now().Add(10 * time.Minute).Format(time.RFC3339)

	families := []struct {
		name      string
		bucket    string
		trigger   string
		sameGroup []string
	}{
		{
			name:      "gemini-pro",
			bucket:    AntigravityBucketGeminiPro,
			trigger:   "gemini-4-neon",
			sameGroup: []string{"gemini-4-neon", "gemini-4-carbon", "gemini-4-hydrogen", "gemini-3-pro-high", "gemini-pro-agent", "gemini-2.5-pro"},
		},
		{
			name:      "gemini-argon",
			bucket:    AntigravityBucketGeminiArgon,
			trigger:   "gemini-4-argon-high",
			sameGroup: []string{"gemini-4-argon-high", "gemini-4-argon-low", "gemini-4-argon-medium"},
		},
		{
			name:      "gemini-flash",
			bucket:    AntigravityBucketGeminiFlash,
			trigger:   "gemini-3-flash",
			sameGroup: []string{"gemini-3-flash", "gemini-3.8-flash-high", "gemini-2.5-flash"},
		},
		{
			name:      "gemini-image",
			bucket:    AntigravityBucketGeminiImage,
			trigger:   "gemini-3.1-flash-image",
			sameGroup: []string{"gemini-3.1-flash-image", "gemini-3-pro-image", "gemini-2.5-flash-image"},
		},
		{
			name:      "claude",
			bucket:    AntigravityBucketClaude,
			trigger:   "claude-sonnet-4-6",
			sameGroup: []string{"claude-sonnet-4-6", "claude-opus-4-6-thinking", "claude-opus-5-5-high"},
		},
	}

	mapping := make(map[string]any)
	for _, f := range families {
		for _, m := range f.sameGroup {
			mapping[m] = m
		}
	}

	for _, cooled := range families {
		t.Run("cooled_"+cooled.name, func(t *testing.T) {
			limits := make(map[string]any)
			for _, k := range AntigravityModelCooldownBuckets(cooled.trigger) {
				limits[k] = map[string]any{"rate_limit_reset_at": future}
			}

			account := &Account{
				ID:          42,
				Platform:    PlatformAntigravity,
				Status:      StatusActive,
				Schedulable: true,
				Credentials: map[string]any{
					"model_mapping": mapping,
				},
				Extra: map[string]any{
					modelRateLimitsKey: limits,
				},
			}

			for _, probe := range families {
				for _, model := range probe.sameGroup {
					got := account.isModelRateLimitedWithContext(context.Background(), model)
					if probe.bucket == cooled.bucket {
						require.True(t, got, "cooling %s (%s) must block %s in same bucket", cooled.trigger, cooled.bucket, model)
					} else {
						require.False(t, got, "cooling %s (%s) must NEVER bleed into %s (%s)", cooled.trigger, cooled.bucket, model, probe.bucket)
					}
				}
			}
		})
	}
}
