//go:build unit

package service

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/antigravity"
	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
)

type protocolSpecSettingRepoStub struct {
	mu           sync.RWMutex
	values       map[string]string
	getValueErr  error
	getValueHits atomic.Int32
	setCalls     atomic.Int32
}

func (r *protocolSpecSettingRepoStub) Get(_ context.Context, key string) (*Setting, error) {
	v, err := r.GetValue(context.Background(), key)
	if err != nil {
		return nil, err
	}
	return &Setting{Key: key, Value: v}, nil
}

func (r *protocolSpecSettingRepoStub) GetValue(_ context.Context, key string) (string, error) {
	r.getValueHits.Add(1)
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.getValueErr != nil {
		return "", r.getValueErr
	}
	v, ok := r.values[key]
	if !ok {
		return "", ErrSettingNotFound
	}
	return v, nil
}

func (r *protocolSpecSettingRepoStub) Set(_ context.Context, key, value string) error {
	r.setCalls.Add(1)
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.values == nil {
		r.values = make(map[string]string)
	}
	r.values[key] = value
	return nil
}

func (r *protocolSpecSettingRepoStub) GetMultiple(_ context.Context, keys []string) (map[string]string, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make(map[string]string, len(keys))
	for _, k := range keys {
		if v, ok := r.values[k]; ok {
			out[k] = v
		}
	}
	return out, nil
}

func (r *protocolSpecSettingRepoStub) SetMultiple(_ context.Context, settings map[string]string) error {
	r.setCalls.Add(1)
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.values == nil {
		r.values = make(map[string]string)
	}
	for k, v := range settings {
		r.values[k] = v
	}
	return nil
}

func (r *protocolSpecSettingRepoStub) GetAll(_ context.Context) (map[string]string, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make(map[string]string, len(r.values))
	for k, v := range r.values {
		out[k] = v
	}
	return out, nil
}

func (r *protocolSpecSettingRepoStub) Delete(_ context.Context, key string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.values, key)
	return nil
}

func TestSettingService_GetAntigravityProtocolSpec_DefaultFallback(t *testing.T) {
	def := antigravity.DefaultProtocolSpec()

	t.Run("nil receiver returns default", func(t *testing.T) {
		var svc *SettingService
		got := svc.GetAntigravityProtocolSpec(context.Background())
		require.Equal(t, def.Endpoints.ProdURL, got.Endpoints.ProdURL)
		require.Equal(t, def.ClientIdentity.HubVersion, got.ClientIdentity.HubVersion)
		require.Equal(t, def.Models.FallbackModel, got.Models.FallbackModel)
	})

	t.Run("missing setting returns default", func(t *testing.T) {
		repo := &protocolSpecSettingRepoStub{values: map[string]string{}}
		svc := NewSettingService(repo, &config.Config{})
		got := svc.GetAntigravityProtocolSpec(context.Background())
		require.Equal(t, def.Endpoints.DefaultMode, got.Endpoints.DefaultMode)
		require.Equal(t, def.Models.FallbackModel, got.Models.FallbackModel)
		require.Equal(t, def.ThinkingWire.SliceToolDeclarations, got.ThinkingWire.SliceToolDeclarations)
	})

	t.Run("empty setting returns default", func(t *testing.T) {
		repo := &protocolSpecSettingRepoStub{values: map[string]string{
			SettingKeyAntigravityProtocolSpec: "   ",
		}}
		svc := NewSettingService(repo, &config.Config{})
		got := svc.GetAntigravityProtocolSpec(context.Background())
		require.Equal(t, def.ClientIdentity.HubVersion, got.ClientIdentity.HubVersion)
	})

	t.Run("invalid stored JSON falls back to default", func(t *testing.T) {
		repo := &protocolSpecSettingRepoStub{values: map[string]string{
			SettingKeyAntigravityProtocolSpec: `{"endpoints":{"default_mode":"bogus"}}`,
		}}
		svc := NewSettingService(repo, &config.Config{})
		got := svc.GetAntigravityProtocolSpec(context.Background())
		require.Equal(t, def.Endpoints.DefaultMode, got.Endpoints.DefaultMode)
		require.Equal(t, def.Endpoints.ProdURL, got.Endpoints.ProdURL)
	})

	t.Run("db error falls back to default", func(t *testing.T) {
		repo := &protocolSpecSettingRepoStub{getValueErr: errors.New("db unavailable")}
		svc := NewSettingService(repo, &config.Config{})
		got := svc.GetAntigravityProtocolSpec(context.Background())
		require.Equal(t, def.ClientIdentity.HubVersion, got.ClientIdentity.HubVersion)
	})
}

func TestSettingService_GetAntigravityProtocolSpec_ValidHotConfigAndNormalization(t *testing.T) {
	raw := `{
		"endpoints": {
			"prod_url": "https://custom-prod.example.com/",
			"default_mode": "daily"
		},
		"client_identity": {
			"hub_version": "2.40.1"
		},
		"models": {
			"fallback_model": "gemini-3.6-flash",
			"placeholder_enum_map": {
				"MODEL_PLACEHOLDER_M99": "gemini-4-carbon"
			}
		},
		"thinking_wire": {
			"slice_tool_declarations": false
		}
	}`
	repo := &protocolSpecSettingRepoStub{values: map[string]string{
		SettingKeyAntigravityProtocolSpec: raw,
	}}
	svc := NewSettingService(repo, &config.Config{})

	got := svc.GetAntigravityProtocolSpec(context.Background())
	require.Equal(t, "https://custom-prod.example.com", got.Endpoints.ProdURL)
	require.Equal(t, antigravity.ProtocolEndpointModeDaily, got.Endpoints.DefaultMode)
	// Unspecified fields stay normalized to defaults
	require.Equal(t, antigravity.DefaultProtocolSpec().Endpoints.DailyURL, got.Endpoints.DailyURL)
	require.Equal(t, "2.40.1", got.ClientIdentity.HubVersion)
	require.Equal(t, "gemini-3.6-flash", got.Models.FallbackModel)
	require.Equal(t, "gemini-4-carbon", got.Models.PlaceholderEnumMap["MODEL_PLACEHOLDER_M99"])
	require.False(t, got.ThinkingWire.SliceToolDeclarations)

	// Returned copy must be isolated from the cached entry
	got.Models.PlaceholderEnumMap["MODEL_PLACEHOLDER_M99"] = "mutated"
	got2 := svc.GetAntigravityProtocolSpec(context.Background())
	require.Equal(t, "gemini-4-carbon", got2.Models.PlaceholderEnumMap["MODEL_PLACEHOLDER_M99"])
}

func TestSettingService_GetAntigravityProtocolSpec_CacheAndInvalidationOnUpdate(t *testing.T) {
	repo := &protocolSpecSettingRepoStub{values: map[string]string{
		SettingKeyAntigravityProtocolSpec: `{"client_identity":{"hub_version":"2.35.0"}}`,
	}}
	svc := NewSettingService(repo, &config.Config{})
	ctx := context.Background()

	// First read loads from repo
	first := svc.GetAntigravityProtocolSpec(ctx)
	require.Equal(t, "2.35.0", first.ClientIdentity.HubVersion)
	require.Equal(t, int32(1), repo.getValueHits.Load())

	// Second read within 60s TTL serves from cache without hitting repo
	second := svc.GetAntigravityProtocolSpec(ctx)
	require.Equal(t, "2.35.0", second.ClientIdentity.HubVersion)
	require.Equal(t, int32(1), repo.getValueHits.Load())

	// Updating settings invalidates cache so next read fetches fresh value
	err := svc.UpdateSettings(ctx, &SystemSettings{
		AntigravityProtocolSpec: `{"client_identity":{"hub_version":"2.36.0"}}`,
	})
	require.NoError(t, err)

	third := svc.GetAntigravityProtocolSpec(ctx)
	require.Equal(t, "2.36.0", third.ClientIdentity.HubVersion)
	require.Equal(t, int32(2), repo.getValueHits.Load())

	// Clearing setting reverts to default after invalidation
	err = svc.UpdateSettings(ctx, &SystemSettings{
		AntigravityProtocolSpec: "",
	})
	require.NoError(t, err)
	fourth := svc.GetAntigravityProtocolSpec(ctx)
	require.Equal(t, antigravity.DefaultProtocolSpec().ClientIdentity.HubVersion, fourth.ClientIdentity.HubVersion)
	require.Equal(t, int32(3), repo.getValueHits.Load())
}

func TestSettingService_UpdateSettings_RejectsInvalidAntigravityProtocolSpec(t *testing.T) {
	cases := []struct {
		name string
		raw  string
	}{
		{name: "malformed json", raw: `{not-json`},
		{name: "invalid endpoint mode", raw: `{"endpoints":{"default_mode":"mars"}}`},
		{name: "invalid prod url", raw: `{"endpoints":{"prod_url":"ftp://bad.example.com"}}`},
		{name: "invalid hub version", raw: `{"client_identity":{"hub_version":"invalid"}}`},
		{name: "invalid thinking level wire", raw: `{"thinking_wire":{"level_wire_map":{"xhigh":{}}}}`},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			repo := &protocolSpecSettingRepoStub{values: map[string]string{}}
			svc := NewSettingService(repo, &config.Config{})

			err := svc.UpdateSettings(context.Background(), &SystemSettings{
				AntigravityProtocolSpec: tc.raw,
			})
			require.Error(t, err)
			require.Equal(t, "INVALID_ANTIGRAVITY_PROTOCOL_SPEC", infraerrors.Reason(err))
			require.Equal(t, int32(0), repo.setCalls.Load(), "invalid spec must not persist")
		})
	}
}

func TestSettingService_ProtocolSpecResolverWiring(t *testing.T) {
	t.Cleanup(func() {
		antigravity.SetProtocolSpecResolver(nil)
		antigravity.SetUserAgentVersionResolver(nil)
	})

	repo := &protocolSpecSettingRepoStub{values: map[string]string{
		SettingKeyAntigravityProtocolSpec: `{"client_identity":{"hub_version":"2.42.0"},"models":{"fallback_model":"gemini-3.7-flash"}}`,
	}}
	svc := ProvideSettingService(nil, repo, nil, nil, &config.Config{})
	require.NotNil(t, svc)

	resolved := antigravity.ResolveProtocolSpec(context.Background())
	require.Equal(t, "2.42.0", resolved.ClientIdentity.HubVersion)
	require.Equal(t, "gemini-3.7-flash", resolved.Models.FallbackModel)

	// Hot update reflects immediately through ResolveProtocolSpec
	err := svc.UpdateSettings(context.Background(), &SystemSettings{
		AntigravityProtocolSpec: `{"client_identity":{"hub_version":"2.43.0"},"models":{"fallback_model":"gemini-3.8-flash"}}`,
	})
	require.NoError(t, err)

	updated := antigravity.ResolveProtocolSpec(context.Background())
	require.Equal(t, "2.43.0", updated.ClientIdentity.HubVersion)
	require.Equal(t, "gemini-3.8-flash", updated.Models.FallbackModel)
}

func TestSettingService_AntigravityFallbackModelDefaultsMatchProtocolSpec(t *testing.T) {
	t.Cleanup(func() {
		antigravity.SetProtocolSpecResolver(nil)
	})
	antigravity.SetProtocolSpecResolver(nil)

	repo := &protocolSpecSettingRepoStub{values: map[string]string{}}
	svc := NewSettingService(repo, &config.Config{})
	ctx := context.Background()

	expectedDefault := antigravity.DefaultProtocolSpec().Models.FallbackModel
	require.Equal(t, "gemini-3-flash", expectedDefault)

	// InitializeDefaultSettings writes non-retired Antigravity fallback default
	require.NoError(t, svc.InitializeDefaultSettings(ctx))
	require.Equal(t, expectedDefault, repo.values[SettingKeyFallbackModelAntigravity])

	// GetAllSettings falls back to ProtocolSpec default when key is absent
	emptySvc := NewSettingService(&protocolSpecSettingRepoStub{values: map[string]string{}}, &config.Config{})
	parsed, err := emptySvc.GetAllSettings(ctx)
	require.NoError(t, err)
	require.Equal(t, expectedDefault, parsed.FallbackModelAntigravity)
	require.Equal(t, expectedDefault, emptySvc.GetFallbackModel(ctx, PlatformAntigravity))
}

func TestAntigravityQuotaFetcher_BuildUsageInfoUsesProtocolSpecAndPreservesLegacy(t *testing.T) {
	t.Cleanup(func() {
		antigravity.SetProtocolSpecResolver(nil)
	})

	fetcher := &AntigravityQuotaFetcher{}

	t.Run("prefers active ProtocolSpec model over retired gemini-2.5-pro", func(t *testing.T) {
		antigravity.SetProtocolSpecResolver(nil)
		modelsResp := &antigravity.FetchAvailableModelsResponse{
			Models: map[string]antigravity.ModelInfo{
				"gemini-pro-agent": {
					QuotaInfo: &antigravity.ModelQuotaInfo{
						RemainingFraction: aqfFloat64Ptr(0.80),
						ResetTime:         "2026-12-12T12:00:00Z",
					},
				},
				"gemini-2.5-pro": {
					QuotaInfo: &antigravity.ModelQuotaInfo{
						RemainingFraction: aqfFloat64Ptr(0.20),
						ResetTime:         "2026-12-12T15:00:00Z",
					},
				},
			},
		}

		info := fetcher.buildUsageInfoWithContext(context.Background(), modelsResp, "g1-pro-tier", "PRO", nil)
		require.NotNil(t, info.FiveHour)
		require.InDelta(t, 20.0, info.FiveHour.Utilization, 0.01)
		// Legacy quota entry is still preserved in AntigravityQuota map
		require.Contains(t, info.AntigravityQuota, "gemini-2.5-pro")
		require.InDelta(t, 80.0, info.AntigravityQuota["gemini-2.5-pro"].Utilization, 0.01)
	})

	t.Run("honors custom ProtocolSpec fallback model", func(t *testing.T) {
		antigravity.SetProtocolSpecResolver(func(context.Context) *antigravity.ProtocolSpec {
			spec := antigravity.DefaultProtocolSpec()
			spec.Models.FallbackModel = "gemini-4-carbon"
			return spec
		})
		modelsResp := &antigravity.FetchAvailableModelsResponse{
			Models: map[string]antigravity.ModelInfo{
				"gemini-4-carbon": {
					QuotaInfo: &antigravity.ModelQuotaInfo{
						RemainingFraction: aqfFloat64Ptr(0.65),
					},
				},
				"gemini-2.5-pro": {
					QuotaInfo: &antigravity.ModelQuotaInfo{
						RemainingFraction: aqfFloat64Ptr(0.10),
					},
				},
			},
		}

		info := fetcher.buildUsageInfoWithContext(context.Background(), modelsResp, "", "", nil)
		require.NotNil(t, info.FiveHour)
		require.InDelta(t, 35.0, info.FiveHour.Utilization, 0.01)
	})

	t.Run("falls back to legacy gemini-2.5-pro when only legacy model is present", func(t *testing.T) {
		antigravity.SetProtocolSpecResolver(nil)
		modelsResp := &antigravity.FetchAvailableModelsResponse{
			Models: map[string]antigravity.ModelInfo{
				"gemini-2.5-pro": {
					QuotaInfo: &antigravity.ModelQuotaInfo{
						RemainingFraction: aqfFloat64Ptr(0.30),
					},
				},
			},
		}

		info := fetcher.buildUsageInfoWithContext(context.Background(), modelsResp, "", "", nil)
		require.NotNil(t, info.FiveHour)
		require.InDelta(t, 70.0, info.FiveHour.Utilization, 0.01)
	})
}
