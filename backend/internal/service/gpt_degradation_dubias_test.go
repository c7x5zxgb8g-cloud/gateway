//go:build unit

package service

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	lmfpd "github.com/Ikaleio/dubias/sdk/go"
	"github.com/stretchr/testify/require"
)

type fakeDubiasDetector struct {
	builtAt string
	analyze func(outputs []lmfpd.Output, strict bool) (*lmfpd.Analysis, error)
}

func (f *fakeDubiasDetector) BuiltAt() string {
	return f.builtAt
}

func (f *fakeDubiasDetector) Analyze(outputs []lmfpd.Output, strict bool) (*lmfpd.Analysis, error) {
	return f.analyze(outputs, strict)
}

func newTestDubiasVerifier(det dubiasDetector, loadErr error) (*DubiasFingerprintVerifier, *atomic.Int32) {
	var loadCalls atomic.Int32
	v := NewDubiasFingerprintVerifier()
	v.loadDetector = func(_ context.Context, _ lmfpd.LoadOptions) (dubiasDetector, error) {
		loadCalls.Add(1)
		if loadErr != nil {
			return nil, loadErr
		}
		return det, nil
	}
	return v, &loadCalls
}

func probPtr(v float64) *float64 {
	return &v
}

func TestDubiasFingerprintVerifier_MatchAndDatedSnapshotAndCaching(t *testing.T) {
	bankResults := []lmfpd.AnalysisResult{
		{Model: "gpt-5.4", DisplayName: "GPT-5.4", Family: "gpt-5", Score: 0.91, Probability: probPtr(0.91)},
		{Model: "gpt-6-astra", DisplayName: "GPT-6 Astra", Family: "gpt-6", Score: 0.09, Probability: probPtr(0.09)},
	}

	var mu sync.Mutex
	var capturedAnalyzeOutputs []lmfpd.Output
	det := &fakeDubiasDetector{
		builtAt: "2026-12-11T00:00:00Z",
		analyze: func(outputs []lmfpd.Output, strict bool) (*lmfpd.Analysis, error) {
			require.False(t, strict)
			mu.Lock()
			capturedAnalyzeOutputs = append([]lmfpd.Output(nil), outputs...)
			mu.Unlock()
			return &lmfpd.Analysis{
				Decision:         "scored",
				Prediction:       "gpt-5.4",
				FamilyPrediction: "gpt-5",
				Probability:      probPtr(0.91),
				UsedOutputs:      len(outputs),
				Results:          bankResults,
			}, nil
		},
	}

	v, loadCalls := newTestDubiasVerifier(det, nil)

	cfg := DefaultGPTDegradationConfig()
	cfg.ProbeModel = "gpt-5.4-2026-03-01"
	cfg.DubiasReasoningEffort = "low"
	cfg.DubiasSampleCount = 3

	var reqs []GPTDegradationProbeRequest
	res := v.VerifyModelFingerprint(
		context.Background(),
		makeOpenAIOAuthAccount(1, []int64{10}, "plus"),
		cfg,
		"gpt-5.4-2026-03-01",
		func(_ context.Context, req GPTDegradationProbeRequest) (*GPTDegradationProbeResponse, error) {
			reqs = append(reqs, req)
			return &GPTDegradationProbeResponse{
				OutputText: "12, 45, 99, 201",
				Model:      req.Model,
			}, nil
		},
	)

	require.Equal(t, GPTDegradationDubiasVerdictMatch, res.Verdict)
	require.Equal(t, "scored", res.Decision)
	require.Equal(t, "gpt-5.4", res.PredictedModel)
	require.InDelta(t, 0.91, res.Probability, 1e-6)
	require.Equal(t, 3, res.UsedSamples)
	require.Equal(t, 3, res.RequestedSamples)
	require.Equal(t, "2026-12-11T00:00:00Z", res.BankBuiltAt)
	require.Contains(t, res.ExpectedModels, "gpt-5.4-2026-03-01")
	require.Contains(t, res.ExpectedModels, "gpt-5.4")
	require.Len(t, reqs, 3)
	require.Len(t, capturedAnalyzeOutputs, 3)
	for i, r := range reqs {
		require.Equal(t, "gpt-5.4-2026-03-01", r.Model)
		require.Equal(t, "low", r.ReasoningEffort)
		require.NotEmpty(t, strings.TrimSpace(r.Prompt))
		require.GreaterOrEqual(t, capturedAnalyzeOutputs[i].ExpectedCount, 292)
	}

	// Second call reuses the cached detector (loadCalls remains 1).
	res2 := v.VerifyModelFingerprint(
		context.Background(),
		makeOpenAIOAuthAccount(2, []int64{10}, "plus"),
		cfg,
		"gpt-5.4",
		func(_ context.Context, req GPTDegradationProbeRequest) (*GPTDegradationProbeResponse, error) {
			return &GPTDegradationProbeResponse{OutputText: "1 2 3", Model: req.Model}, nil
		},
	)
	require.Equal(t, GPTDegradationDubiasVerdictMatch, res2.Verdict)
	require.Equal(t, int32(1), loadCalls.Load())
}

func TestDubiasFingerprintVerifier_CompactDateSuffixAndMergedAliasNormalization(t *testing.T) {
	bankResults := []lmfpd.AnalysisResult{
		{Model: "gpt-6.3-astra", DisplayName: "GPT-6.3 Astra", Family: "gpt-6", Score: 0.92, Probability: probPtr(0.92)},
		{Model: "gpt-6-astra", DisplayName: "GPT-6 Astra", Family: "gpt-6", Score: 0.08, Probability: probPtr(0.08)},
	}

	t.Run("compact YYYYMMDD suffix gpt-6.3-astra-20261211 matches gpt-6.3-astra", func(t *testing.T) {
		det := &fakeDubiasDetector{
			builtAt: "2026-12-12T00:00:00Z",
			analyze: func(outputs []lmfpd.Output, _ bool) (*lmfpd.Analysis, error) {
				return &lmfpd.Analysis{
					Decision:    "scored",
					Prediction:  "gpt-6.3-astra",
					Probability: probPtr(0.95),
					UsedOutputs: len(outputs),
					Results:     bankResults,
				}, nil
			},
		}
		v, _ := newTestDubiasVerifier(det, nil)
		cfg := DefaultGPTDegradationConfig()
		cfg.ProbeModel = "gpt-6.3-astra"

		res := v.VerifyModelFingerprint(context.Background(), nil, cfg, "gpt-6.3-astra-20261211", func(_ context.Context, _ GPTDegradationProbeRequest) (*GPTDegradationProbeResponse, error) {
			return &GPTDegradationProbeResponse{OutputText: "10 20 30"}, nil
		})
		require.Equal(t, GPTDegradationDubiasVerdictMatch, res.Verdict)
		require.Contains(t, res.ExpectedModels, "gpt-6.3-astra")
		require.Contains(t, res.ExpectedModels, "gpt-6.3-astra-20261211")
	})

	t.Run("merged gpt-6.1-sol resolves to enrolled gpt-6-astra alias", func(t *testing.T) {
		det := &fakeDubiasDetector{
			builtAt: "2026-12-12T00:00:00Z",
			analyze: func(outputs []lmfpd.Output, _ bool) (*lmfpd.Analysis, error) {
				return &lmfpd.Analysis{
					Decision:    "scored",
					Prediction:  "gpt-6-astra",
					Probability: probPtr(0.89),
					UsedOutputs: len(outputs),
					Results:     bankResults,
				}, nil
			},
		}
		v, _ := newTestDubiasVerifier(det, nil)
		cfg := DefaultGPTDegradationConfig()
		cfg.ProbeModel = "gpt-6.1-sol"

		res := v.VerifyModelFingerprint(context.Background(), nil, cfg, "gpt-6.1-sol", func(_ context.Context, _ GPTDegradationProbeRequest) (*GPTDegradationProbeResponse, error) {
			return &GPTDegradationProbeResponse{OutputText: "10 20 30"}, nil
		})
		require.Equal(t, GPTDegradationDubiasVerdictMatch, res.Verdict)
		require.Contains(t, res.ExpectedModels, "gpt-6.1-sol")
		require.Contains(t, res.ExpectedModels, "gpt-6-astra")
	})
}

func TestDubiasFingerprintVerifier_MismatchAndInconclusive(t *testing.T) {
	bankResults := []lmfpd.AnalysisResult{
		{Model: "gpt-5.4", Family: "gpt-5", Score: 0.85, Probability: probPtr(0.85)},
		{Model: "gpt-6-astra", Family: "gpt-6", Score: 0.15, Probability: probPtr(0.15)},
	}

	t.Run("high probability mismatch", func(t *testing.T) {
		det := &fakeDubiasDetector{
			builtAt: "build-mismatch",
			analyze: func(outputs []lmfpd.Output, _ bool) (*lmfpd.Analysis, error) {
				return &lmfpd.Analysis{
					Decision:         "scored",
					Prediction:       "gpt-5.4",
					FamilyPrediction: "gpt-5",
					Probability:      probPtr(0.85),
					UsedOutputs:      len(outputs),
					Results:          bankResults,
				}, nil
			},
		}
		v, _ := newTestDubiasVerifier(det, nil)
		cfg := DefaultGPTDegradationConfig()
		cfg.ProbeModel = "gpt-6-astra"
		cfg.DubiasMinProbability = 0.60

		res := v.VerifyModelFingerprint(context.Background(), nil, cfg, "gpt-6-astra", func(_ context.Context, _ GPTDegradationProbeRequest) (*GPTDegradationProbeResponse, error) {
			return &GPTDegradationProbeResponse{OutputText: "10 20 30"}, nil
		})
		require.Equal(t, GPTDegradationDubiasVerdictMismatch, res.Verdict)
		require.Equal(t, "gpt-5.4", res.PredictedModel)
		require.Contains(t, res.Reason, "fingerprint mismatch")
	})

	t.Run("low probability below threshold yields inconclusive", func(t *testing.T) {
		det := &fakeDubiasDetector{
			builtAt: "build-low-prob",
			analyze: func(outputs []lmfpd.Output, _ bool) (*lmfpd.Analysis, error) {
				return &lmfpd.Analysis{
					Decision:         "scored",
					Prediction:       "gpt-5.4",
					FamilyPrediction: "gpt-5",
					Probability:      probPtr(0.42),
					UsedOutputs:      len(outputs),
					Results:          bankResults,
				}, nil
			},
		}
		v, _ := newTestDubiasVerifier(det, nil)
		cfg := DefaultGPTDegradationConfig()
		cfg.ProbeModel = "gpt-6-astra"
		cfg.DubiasMinProbability = 0.60

		res := v.VerifyModelFingerprint(context.Background(), nil, cfg, "gpt-6-astra", func(_ context.Context, _ GPTDegradationProbeRequest) (*GPTDegradationProbeResponse, error) {
			return &GPTDegradationProbeResponse{OutputText: "10 20 30"}, nil
		})
		require.Equal(t, GPTDegradationDubiasVerdictInconclusive, res.Verdict)
		require.Contains(t, res.Reason, "below min threshold")
	})

	t.Run("unscorable or partial decision yields inconclusive", func(t *testing.T) {
		det := &fakeDubiasDetector{
			builtAt: "build-partial",
			analyze: func(outputs []lmfpd.Output, _ bool) (*lmfpd.Analysis, error) {
				return &lmfpd.Analysis{
					Decision:    "partial",
					Prediction:  "gpt-5.4",
					UsedOutputs: 2,
					Results:     bankResults,
					Evidence:    lmfpd.Evidence{Reason: "Ranked 2 valid samples. Confidence requires three valid samples."},
				}, nil
			},
		}
		v, _ := newTestDubiasVerifier(det, nil)
		cfg := DefaultGPTDegradationConfig()
		cfg.ProbeModel = "gpt-6-astra"

		res := v.VerifyModelFingerprint(context.Background(), nil, cfg, "gpt-6-astra", func(_ context.Context, _ GPTDegradationProbeRequest) (*GPTDegradationProbeResponse, error) {
			return &GPTDegradationProbeResponse{OutputText: "10 20"}, nil
		})
		require.Equal(t, GPTDegradationDubiasVerdictInconclusive, res.Verdict)
		require.Contains(t, res.Reason, "Confidence requires three valid samples")
	})
}

func TestDubiasFingerprintVerifier_ClosedSetGuardSkipsUnenrolledModels(t *testing.T) {
	bankResults := []lmfpd.AnalysisResult{
		{Model: "gpt-5.4", Family: "gpt-5", Score: 0.70, Probability: probPtr(0.70)},
		{Model: "gpt-6-astra", Family: "gpt-6", Score: 0.20, Probability: probPtr(0.20)},
		{Model: "gpt-6.2-sol", Family: "gpt-6", Score: 0.10, Probability: probPtr(0.10)},
	}
	det := &fakeDubiasDetector{
		builtAt: "build-closed-set",
		analyze: func(outputs []lmfpd.Output, _ bool) (*lmfpd.Analysis, error) {
			return &lmfpd.Analysis{
				Decision:    "scored",
				Prediction:  "gpt-5.4",
				Probability: probPtr(0.70),
				UsedOutputs: len(outputs),
				Results:     bankResults,
			}, nil
		},
	}

	v, _ := newTestDubiasVerifier(det, nil)
	cfg := DefaultGPTDegradationConfig()
	cfg.ProbeModel = "gpt-6.9-unreleased" // NOT in bankResults

	var probeCalls int
	res1 := v.VerifyModelFingerprint(context.Background(), nil, cfg, "gpt-6.9-unreleased", func(_ context.Context, _ GPTDegradationProbeRequest) (*GPTDegradationProbeResponse, error) {
		probeCalls++
		return &GPTDegradationProbeResponse{OutputText: "1 2 3"}, nil
	})
	require.Equal(t, GPTDegradationDubiasVerdictSkippedUnenrolled, res1.Verdict)
	require.Equal(t, 3, probeCalls)
	require.Contains(t, res1.Reason, "closed-set guard")

	// Second check on the same bank build must short-circuit with 0 upstream probes!
	probeCalls = 0
	res2 := v.VerifyModelFingerprint(context.Background(), nil, cfg, "gpt-6.9-unreleased", func(_ context.Context, _ GPTDegradationProbeRequest) (*GPTDegradationProbeResponse, error) {
		probeCalls++
		return &GPTDegradationProbeResponse{OutputText: "1 2 3"}, nil
	})
	require.Equal(t, GPTDegradationDubiasVerdictSkippedUnenrolled, res2.Verdict)
	require.Equal(t, 0, probeCalls)
}

func TestDubiasFingerprintVerifier_ErrorsReturnErrorVerdict(t *testing.T) {
	t.Run("bank load error", func(t *testing.T) {
		v, _ := newTestDubiasVerifier(nil, errors.New("network unreachable"))
		cfg := DefaultGPTDegradationConfig()
		cfg.ProbeModel = "gpt-5.4"

		res := v.VerifyModelFingerprint(context.Background(), nil, cfg, "gpt-5.4", func(_ context.Context, _ GPTDegradationProbeRequest) (*GPTDegradationProbeResponse, error) {
			t.Fatal("probe should not execute when bank fails to load")
			return nil, nil
		})
		require.Equal(t, GPTDegradationDubiasVerdictError, res.Verdict)
		require.Contains(t, res.Reason, "load dubias reference bank")
	})

	t.Run("sample probe error returns error verdict", func(t *testing.T) {
		det := &fakeDubiasDetector{
			builtAt: "build-err",
			analyze: func(_ []lmfpd.Output, _ bool) (*lmfpd.Analysis, error) {
				t.Fatal("analyze should not be called when sample fails in 3-sample mode")
				return nil, nil
			},
		}
		v, _ := newTestDubiasVerifier(det, nil)
		cfg := DefaultGPTDegradationConfig()
		cfg.ProbeModel = "gpt-5.4"

		calls := 0
		res := v.VerifyModelFingerprint(context.Background(), nil, cfg, "gpt-5.4", func(_ context.Context, req GPTDegradationProbeRequest) (*GPTDegradationProbeResponse, error) {
			calls++
			require.Equal(t, 60*time.Second, req.Timeout)
			if calls == 2 {
				return nil, errors.New("429 rate limited")
			}
			return &GPTDegradationProbeResponse{OutputText: "1 2 3"}, nil
		})
		require.Equal(t, GPTDegradationDubiasVerdictError, res.Verdict)
		require.Contains(t, res.Reason, "429 rate limited")
	})
}
