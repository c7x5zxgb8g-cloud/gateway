package service

import (
	"context"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"time"

	lmfpd "github.com/Ikaleio/dubias/sdk/go"
	"golang.org/x/sync/singleflight"
)

const (
	dubiasDetectorCacheTTL   = 24 * time.Hour
	dubiasBankLoadTimeout    = 30 * time.Second
)

var trailingDateSuffixRE = regexp.MustCompile(`-(?:\d{4}-\d{2}-\d{2}|\d{8})$`)

var dubiasMergedModelAliases = map[string]string{
	"gpt-6.1-sol": "gpt-6-astra",
}

type dubiasDetector interface {
	BuiltAt() string
	Analyze(outputs []lmfpd.Output, strict bool) (*lmfpd.Analysis, error)
}

type cachedDubiasDetector struct {
	detector  dubiasDetector
	loadedAt  time.Time
}

// DubiasFingerprintVerifier runs model-identity fingerprint verification via
// github.com/Ikaleio/dubias/sdk/go while delegating every upstream prompt call
// to a caller-provided executor (ensuring per-account proxy/TLS isolation and
// zero direct egress).
type DubiasFingerprintVerifier struct {
	mu              sync.RWMutex
	detectorCache   map[string]*cachedDubiasDetector
	enrolledByBuild map[string]map[string]struct{}
	loadSF          singleflight.Group

	loadDetector       func(ctx context.Context, opts lmfpd.LoadOptions) (dubiasDetector, error)
	generateChallenges func(count int) ([]lmfpd.Challenge, error)
	nowFunc            func() time.Time
}

// NewDubiasFingerprintVerifier constructs a production DubiasFingerprintVerifier.
func NewDubiasFingerprintVerifier() *DubiasFingerprintVerifier {
	return &DubiasFingerprintVerifier{
		detectorCache:   make(map[string]*cachedDubiasDetector),
		enrolledByBuild: make(map[string]map[string]struct{}),
		loadDetector: func(ctx context.Context, opts lmfpd.LoadOptions) (dubiasDetector, error) {
			return lmfpd.Load(ctx, opts)
		},
		generateChallenges: lmfpd.GenerateChallenges,
		nowFunc:            time.Now,
	}
}

func (v *DubiasFingerprintVerifier) now() time.Time {
	if v != nil && v.nowFunc != nil {
		return v.nowFunc()
	}
	return time.Now()
}

// VerifyModelFingerprint generates random-number challenges, executes them
// strictly through executeProbe, and scores the responses locally against the
// Dubias reference bank. Models missing from the reference bank are safely
// skipped as "skipped_unenrolled" to avoid closed-set false positives.
func (v *DubiasFingerprintVerifier) VerifyModelFingerprint(
	ctx context.Context,
	_ *Account,
	cfg *GPTDegradationConfig,
	observedModel string,
	executeProbe func(ctx context.Context, req GPTDegradationProbeRequest) (*GPTDegradationProbeResponse, error),
) *GPTDegradationDubiasResult {
	start := v.now()
	elapsedMs := func() int64 {
		d := v.now().Sub(start)
		if d < 0 {
			return 0
		}
		return d.Milliseconds()
	}

	if v == nil || executeProbe == nil {
		return &GPTDegradationDubiasResult{
			Verdict:    GPTDegradationDubiasVerdictError,
			Reason:     "dubias verifier is not configured",
			DurationMs: elapsedMs(),
		}
	}
	if ctx == nil {
		ctx = context.Background()
	}

	normCfg := cfg.Clone().Normalize()
	sampleCount := normCfg.DubiasSampleCount
	if sampleCount < minGPTDegradationDubiasSampleCount {
		sampleCount = minGPTDegradationDubiasSampleCount
	} else if sampleCount > maxGPTDegradationDubiasSampleCount {
		sampleCount = maxGPTDegradationDubiasSampleCount
	}

	expectedModels := resolveDubiasExpectedModels(normCfg, observedModel)

	det, err := v.getDetector(ctx, normCfg)
	if err != nil {
		return &GPTDegradationDubiasResult{
			Verdict:          GPTDegradationDubiasVerdictError,
			ExpectedModels:   expectedModels,
			RequestedSamples: sampleCount,
			Reason:           fmt.Sprintf("load dubias reference bank: %v", err),
			DurationMs:       elapsedMs(),
		}
	}
	builtAt := strings.TrimSpace(det.BuiltAt())

	// Fast closed-set pre-check: once we have observed this bank build's
	// enrolled model list, skip immediately with 0 upstream requests when none
	// of the expected models are enrolled.
	if builtAt != "" && len(expectedModels) > 0 {
		if enrolled, known := v.getEnrolledModels(builtAt); known && !hasAnyEnrolledDubiasModel(enrolled, expectedModels) {
			return &GPTDegradationDubiasResult{
				Verdict:          GPTDegradationDubiasVerdictSkippedUnenrolled,
				ExpectedModels:   expectedModels,
				RequestedSamples: sampleCount,
				BankBuiltAt:      builtAt,
				Reason:           "expected model(s) not enrolled in dubias reference bank (closed-set guard)",
				DurationMs:       elapsedMs(),
			}
		}
	}

	challenges, err := v.generateChallenges(sampleCount)
	if err != nil {
		return &GPTDegradationDubiasResult{
			Verdict:          GPTDegradationDubiasVerdictError,
			ExpectedModels:   expectedModels,
			RequestedSamples: sampleCount,
			BankBuiltAt:      builtAt,
			Reason:           fmt.Sprintf("generate dubias challenges: %v", err),
			DurationMs:       elapsedMs(),
		}
	}

	probeTimeout := time.Duration(normCfg.ProbeTimeoutSeconds) * time.Second
	outputs := make([]lmfpd.Output, 0, len(challenges))
	for _, ch := range challenges {
		if ctx.Err() != nil {
			return &GPTDegradationDubiasResult{
				Verdict:          GPTDegradationDubiasVerdictError,
				ExpectedModels:   expectedModels,
				RequestedSamples: sampleCount,
				BankBuiltAt:      builtAt,
				Reason:           fmt.Sprintf("dubias probe cancelled: %v", ctx.Err()),
				DurationMs:       elapsedMs(),
			}
		}
		resp, probeErr := executeProbe(ctx, GPTDegradationProbeRequest{
			Model:           normCfg.ProbeModel,
			ReasoningEffort: normCfg.DubiasReasoningEffort,
			Prompt:          ch.Prompt,
			Timeout:         probeTimeout,
		})
		if probeErr != nil {
			if sampleCount == maxGPTDegradationDubiasSampleCount || len(outputs) == 0 {
				return &GPTDegradationDubiasResult{
					Verdict:          GPTDegradationDubiasVerdictError,
					ExpectedModels:   expectedModels,
					RequestedSamples: sampleCount,
					BankBuiltAt:      builtAt,
					Reason:           fmt.Sprintf("dubias sample probe failed: %v", probeErr),
					DurationMs:       elapsedMs(),
				}
			}
			continue
		}
		if resp == nil || strings.TrimSpace(resp.OutputText) == "" {
			if sampleCount == maxGPTDegradationDubiasSampleCount {
				return &GPTDegradationDubiasResult{
					Verdict:          GPTDegradationDubiasVerdictError,
					ExpectedModels:   expectedModels,
					RequestedSamples: sampleCount,
					BankBuiltAt:      builtAt,
					Reason:           "dubias sample probe returned empty response",
					DurationMs:       elapsedMs(),
				}
			}
			continue
		}
		outputs = append(outputs, lmfpd.Output{
			Text:          resp.OutputText,
			ExpectedCount: ch.ExpectedCount,
		})
	}

	if len(outputs) == 0 || (sampleCount == maxGPTDegradationDubiasSampleCount && len(outputs) < maxGPTDegradationDubiasSampleCount) {
		return &GPTDegradationDubiasResult{
			Verdict:          GPTDegradationDubiasVerdictError,
			ExpectedModels:   expectedModels,
			RequestedSamples: sampleCount,
			BankBuiltAt:      builtAt,
			Reason:           fmt.Sprintf("insufficient dubias samples collected (%d/%d)", len(outputs), sampleCount),
			DurationMs:       elapsedMs(),
		}
	}

	analysis, err := det.Analyze(outputs, false)
	if err != nil || analysis == nil {
		reason := "dubias analysis failed"
		if err != nil {
			reason = fmt.Sprintf("dubias analysis failed: %v", err)
		}
		return &GPTDegradationDubiasResult{
			Verdict:          GPTDegradationDubiasVerdictError,
			ExpectedModels:   expectedModels,
			RequestedSamples: sampleCount,
			BankBuiltAt:      builtAt,
			Reason:           reason,
			DurationMs:       elapsedMs(),
		}
	}

	prob := 0.0
	if analysis.Probability != nil {
		prob = *analysis.Probability
	}

	res := &GPTDegradationDubiasResult{
		Decision:         strings.TrimSpace(analysis.Decision),
		PredictedModel:   strings.TrimSpace(analysis.Prediction),
		PredictedFamily:  strings.TrimSpace(analysis.FamilyPrediction),
		Probability:      prob,
		ExpectedModels:   expectedModels,
		UsedSamples:      analysis.UsedOutputs,
		RequestedSamples: sampleCount,
		BankBuiltAt:      builtAt,
		DurationMs:       elapsedMs(),
	}

	// Cache enrolled model IDs exposed in analysis.Results for this bank build.
	if builtAt != "" && len(analysis.Results) > 0 {
		bankModels := make(map[string]struct{}, len(analysis.Results))
		for _, item := range analysis.Results {
			if norm := normalizeDubiasModelID(item.Model); norm != "" {
				bankModels[norm] = struct{}{}
			}
		}
		if len(bankModels) > 0 {
			v.setEnrolledModels(builtAt, bankModels)
			if len(expectedModels) > 0 && !hasAnyEnrolledDubiasModel(bankModels, expectedModels) {
				res.Verdict = GPTDegradationDubiasVerdictSkippedUnenrolled
				res.Reason = "expected model(s) not enrolled in dubias reference bank (closed-set guard)"
				return res
			}
		}
	}

	if res.Decision != "scored" {
		reason := strings.TrimSpace(analysis.Evidence.Reason)
		if reason == "" {
			reason = fmt.Sprintf("dubias decision %q is not calibrated-scored", res.Decision)
		}
		res.Verdict = GPTDegradationDubiasVerdictInconclusive
		res.Reason = reason
		return res
	}

	if matchesExpectedDubiasModel(res.PredictedModel, expectedModels) {
		res.Verdict = GPTDegradationDubiasVerdictMatch
		return res
	}

	if prob >= normCfg.DubiasMinProbability {
		res.Verdict = GPTDegradationDubiasVerdictMismatch
		res.Reason = fmt.Sprintf(
			"dubias fingerprint mismatch: predicted %s (p=%.3f), expected [%s]",
			res.PredictedModel,
			prob,
			strings.Join(expectedModels, ","),
		)
		return res
	}

	res.Verdict = GPTDegradationDubiasVerdictInconclusive
	res.Reason = fmt.Sprintf(
		"dubias prediction %s probability %.3f below min threshold %.3f",
		res.PredictedModel,
		prob,
		normCfg.DubiasMinProbability,
	)
	return res
}

func (v *DubiasFingerprintVerifier) getDetector(ctx context.Context, cfg *GPTDegradationConfig) (dubiasDetector, error) {
	key := strings.Join(cfg.DubiasDataSources, "|") + "::" + cfg.DubiasCachePath
	now := v.now()

	v.mu.RLock()
	cached := v.detectorCache[key]
	if cached != nil && cached.detector != nil && now.Sub(cached.loadedAt) < dubiasDetectorCacheTTL {
		det := cached.detector
		v.mu.RUnlock()
		return det, nil
	}
	v.mu.RUnlock()

	res, err, _ := v.loadSF.Do(key, func() (any, error) {
		v.mu.RLock()
		if entry := v.detectorCache[key]; entry != nil && entry.detector != nil && v.now().Sub(entry.loadedAt) < dubiasDetectorCacheTTL {
			det := entry.detector
			v.mu.RUnlock()
			return det, nil
		}
		v.mu.RUnlock()

		loadCtx, cancel := context.WithTimeout(ctx, dubiasBankLoadTimeout)
		defer cancel()

		opts := lmfpd.LoadOptions{
			Sources: append([]string(nil), cfg.DubiasDataSources...),
			Cache:   cfg.DubiasCachePath,
			TTL:     dubiasDetectorCacheTTL,
		}
		det, loadErr := v.loadDetector(loadCtx, opts)
		if loadErr != nil {
			return nil, loadErr
		}
		if det == nil {
			return nil, fmt.Errorf("dubias loader returned nil detector")
		}

		v.mu.Lock()
		v.detectorCache[key] = &cachedDubiasDetector{
			detector: det,
			loadedAt: v.now(),
		}
		v.mu.Unlock()
		return det, nil
	})
	if err != nil {
		return nil, err
	}
	det, _ := res.(dubiasDetector)
	if det == nil {
		return nil, fmt.Errorf("dubias loader returned invalid detector")
	}
	return det, nil
}

func (v *DubiasFingerprintVerifier) getEnrolledModels(builtAt string) (map[string]struct{}, bool) {
	v.mu.RLock()
	defer v.mu.RUnlock()
	m, ok := v.enrolledByBuild[builtAt]
	return m, ok
}

func (v *DubiasFingerprintVerifier) setEnrolledModels(builtAt string, models map[string]struct{}) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.enrolledByBuild[builtAt] = models
}

func resolveDubiasExpectedModels(cfg *GPTDegradationConfig, observedModel string) []string {
	var raw []string
	if cfg != nil && len(cfg.DubiasExpectedModels) > 0 {
		raw = cfg.DubiasExpectedModels
	} else {
		if cfg != nil && strings.TrimSpace(cfg.ProbeModel) != "" {
			raw = append(raw, cfg.ProbeModel)
		}
		if strings.TrimSpace(observedModel) != "" {
			raw = append(raw, observedModel)
		}
	}

	seen := make(map[string]struct{}, len(raw)*2)
	out := make([]string, 0, len(raw)*2)
	add := func(id string) {
		norm := normalizeDubiasModelID(id)
		if norm == "" {
			return
		}
		if _, exists := seen[norm]; !exists {
			seen[norm] = struct{}{}
			out = append(out, norm)
		}
		base := trailingDateSuffixRE.ReplaceAllString(norm, "")
		if base != "" && base != norm {
			if _, exists := seen[base]; !exists {
				seen[base] = struct{}{}
				out = append(out, base)
			}
		}
		lookup := base
		if lookup == "" {
			lookup = norm
		}
		if alias, ok := dubiasMergedModelAliases[lookup]; ok {
			if _, exists := seen[alias]; !exists {
				seen[alias] = struct{}{}
				out = append(out, alias)
			}
		}
	}
	for _, m := range raw {
		add(m)
	}
	return out
}

func normalizeDubiasModelID(model string) string {
	norm := strings.ToLower(strings.TrimSpace(model))
	norm = strings.TrimPrefix(norm, "openai/")
	return strings.TrimSpace(norm)
}

func hasAnyEnrolledDubiasModel(enrolled map[string]struct{}, expected []string) bool {
	if len(enrolled) == 0 || len(expected) == 0 {
		return false
	}
	for _, exp := range expected {
		if _, ok := enrolled[exp]; ok {
			return true
		}
	}
	return false
}

func matchesExpectedDubiasModel(predicted string, expected []string) bool {
	if len(expected) == 0 {
		return false
	}
	normPred := normalizeDubiasModelID(predicted)
	if normPred == "" {
		return false
	}
	basePred := trailingDateSuffixRE.ReplaceAllString(normPred, "")
	for _, exp := range expected {
		if normPred == exp || (basePred != "" && basePred == exp) {
			return true
		}
	}
	return false
}
