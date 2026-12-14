package metrics

import (
	"math"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func populateAllMetrics(m *PoolMetrics) {
	m.SetPoolAccountsSnapshot(map[PoolAccountKey]int{
		{Platform: "antigravity", Tier: "pro", LifecycleState: "active"}:      6,
		{Platform: "antigravity", Tier: "pro", LifecycleState: "warmup"}:      2,
		{Platform: "antigravity", Tier: "pro", LifecycleState: "suspect"}:     1,
		{Platform: "antigravity", Tier: "pro", LifecycleState: "quarantined"}: 1,
	})
	m.IncEgressBlockedDirect("antigravity", "token_refresh")
	m.SetEgressClientPoolSize("per_account", 12)
	m.IncEgressClientEvictions("idle_ttl", 3)
	m.IncAccountFSMTransition("antigravity", "active", "suspect", "http_401")
	m.IncAccountBanEvent("antigravity", "AS13335", "soft_ban")
	m.SetProxyASNBreakerOpen("AS13335", "104.16.0.0/24", true)
	m.IncCredentialCryptoError("decrypt", "v1")
	m.ObserveUpstreamRequestDuration("antigravity", "claude-sonnet", 200, 350*time.Millisecond)
	m.IncGPTDegradationCheck("pass")
	m.IncGPTDegradedMigration("to_degraded", "auto_probe")
	m.SetGPTDegradedAccountsSnapshot(map[string]int{
		"plus": 2,
		"team": 1,
	})
}

func gatherMap(t *testing.T, g prometheus.Gatherer) map[string]*dto.MetricFamily {
	t.Helper()
	families, err := g.Gather()
	require.NoError(t, err)
	out := make(map[string]*dto.MetricFamily, len(families))
	for _, f := range families {
		out[f.GetName()] = f
	}
	return out
}

func labelMap(m *dto.Metric) map[string]string {
	out := make(map[string]string, len(m.GetLabel()))
	for _, lp := range m.GetLabel() {
		out[lp.GetName()] = lp.GetValue()
	}
	return out
}

func findMetricByLabels(t *testing.T, mf *dto.MetricFamily, want map[string]string) *dto.Metric {
	t.Helper()
	require.NotNil(t, mf)
	for _, m := range mf.GetMetric() {
		got := labelMap(m)
		if len(got) != len(want) {
			continue
		}
		match := true
		for k, v := range want {
			if got[k] != v {
				match = false
				break
			}
		}
		if match {
			return m
		}
	}
	return nil
}

func TestNewPoolMetrics_ExactThirteenMetricsAndLowCardinalityLabels(t *testing.T) {
	reg := prometheus.NewRegistry()
	m, err := NewPoolMetrics(reg)
	require.NoError(t, err)
	require.Equal(t, reg, m.Gatherer())

	populateAllMetrics(m)

	families := gatherMap(t, reg)
	expectedSpec := map[string]struct {
		metricType dto.MetricType
		labels     []string
	}{
		MetricPoolAccountsTotal:           {dto.MetricType_GAUGE, []string{"lifecycle_state", "platform", "tier"}},
		MetricPoolHealthyRatio:            {dto.MetricType_GAUGE, []string{"platform", "tier"}},
		MetricEgressBlockedDirectTotal:    {dto.MetricType_COUNTER, []string{"caller", "platform"}},
		MetricEgressClientPoolSize:        {dto.MetricType_GAUGE, []string{"isolation_mode"}},
		MetricEgressClientEvictionsTotal:  {dto.MetricType_COUNTER, []string{"reason"}},
		MetricAccountFSMTransitionsTotal:  {dto.MetricType_COUNTER, []string{"from_state", "platform", "reason", "to_state"}},
		MetricAccountBanEventsTotal:       {dto.MetricType_COUNTER, []string{"asn", "ban_type", "platform"}},
		MetricProxyASNBreakerOpen:         {dto.MetricType_GAUGE, []string{"asn", "subnet_cidr"}},
		MetricCredentialCryptoErrorsTotal: {dto.MetricType_COUNTER, []string{"key_version", "op"}},
		MetricUpstreamRequestDurationSecs: {dto.MetricType_HISTOGRAM, []string{"model_bucket", "platform", "status_class"}},
		MetricGPTDegradationChecksTotal:   {dto.MetricType_COUNTER, []string{"result"}},
		MetricGPTDegradedMigrationsTotal:  {dto.MetricType_COUNTER, []string{"direction", "trigger"}},
		MetricGPTDegradedAccountsTotal:    {dto.MetricType_GAUGE, []string{"plan_type"}},
	}

	require.Len(t, families, 13, "must register and expose exact 13 metric families")

	for name, spec := range expectedSpec {
		mf, ok := families[name]
		require.True(t, ok, "missing metric family %q", name)
		assert.Equal(t, spec.metricType, mf.GetType(), "wrong type for %q", name)
		require.NotEmpty(t, mf.GetMetric(), "no samples for %q", name)

		for _, sample := range mf.GetMetric() {
			gotLabels := make([]string, 0, len(sample.GetLabel()))
			for _, lp := range sample.GetLabel() {
				gotLabels = append(gotLabels, lp.GetName())
			}
			sort.Strings(gotLabels)
			assert.Equal(t, spec.labels, gotLabels, "unexpected label set for %q", name)
		}
	}

	// Verify histogram buckets match UpstreamRequestDurationBuckets.
	histSample := families[MetricUpstreamRequestDurationSecs].GetMetric()[0].GetHistogram()
	require.NotNil(t, histSample)
	gotBuckets := make([]float64, 0, len(histSample.GetBucket()))
	for _, b := range histSample.GetBucket() {
		gotBuckets = append(gotBuckets, b.GetUpperBound())
	}
	assert.Equal(t, UpstreamRequestDurationBuckets, gotBuckets)
}

func TestForbiddenHighCardinalityLabels(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := MustNewPoolMetrics(reg)
	populateAllMetrics(m)

	// 1. Check all gathered metric families have zero forbidden labels.
	require.NoError(t, CheckForbiddenLabels(reg))

	// 2. Also inspect raw collector descriptors directly via Describe().
	descCh := make(chan *prometheus.Desc, 32)
	for _, c := range m.collectors() {
		c.Describe(descCh)
	}
	close(descCh)

	descCount := 0
	for desc := range descCh {
		descCount++
		descStr := strings.ToLower(desc.String())
		for _, forbidden := range ForbiddenHighCardinalityLabels {
			assert.NotContains(t, descStr, forbidden, "descriptor %q contains forbidden label %q", descStr, forbidden)
		}
	}
	assert.Equal(t, 13, descCount, "must describe exact 13 collectors")

	// 3. Verify CheckForbiddenLabels detects a bad metric exposing a forbidden label.
	for _, forbidden := range ForbiddenHighCardinalityLabels {
		badReg := prometheus.NewRegistry()
		badCounter := prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "sub2api_bad_test_metric",
			Help: "test forbidden label detection",
		}, []string{"platform", forbidden})
		require.NoError(t, badReg.Register(badCounter))
		badCounter.WithLabelValues("antigravity", "bad-val").Inc()

		err := CheckForbiddenLabels(badReg)
		require.Error(t, err, "expected error for forbidden label %q", forbidden)
		assert.Contains(t, err.Error(), forbidden)
	}
}

func TestSetPoolAccountsSnapshot_HealthyRatioAndStaleReset(t *testing.T) {
	m, err := NewPoolMetrics(nil)
	require.NoError(t, err)
	require.NotNil(t, m.Gatherer())

	// Snapshot 1: multiple tiers, deleted accounts excluded from denominator, empty labels normalized.
	m.SetPoolAccountsSnapshot(map[PoolAccountKey]int{
		{Platform: "antigravity", Tier: "pro", LifecycleState: "active"}:       6,
		{Platform: "antigravity", Tier: "pro", LifecycleState: "warmup"}:       2,
		{Platform: "antigravity", Tier: "pro", LifecycleState: "suspect"}:      1,
		{Platform: "antigravity", Tier: "pro", LifecycleState: "dead"}:         1,
		{Platform: "antigravity", Tier: "pro", LifecycleState: "deleted"}:      5,
		{Platform: "antigravity", Tier: "free", LifecycleState: "quarantined"}: 4,
		{Platform: "openai", Tier: "plus", LifecycleState: "deleted"}:          3, // only deleted -> no ratio emitted
		{Platform: "", Tier: "  ", LifecycleState: "ACTIVE"}:                   2, // normalized to unknown/unknown/active
		{Platform: " ", Tier: "", LifecycleState: "active"}:                    1, // merges with above -> 3
	})

	families := gatherMap(t, m.Gatherer())

	// Check accounts_total
	accMF := families[MetricPoolAccountsTotal]
	require.NotNil(t, accMF)
	assert.Equal(t, 6.0, findMetricByLabels(t, accMF, map[string]string{
		"platform": "antigravity", "tier": "pro", "lifecycle_state": "active",
	}).GetGauge().GetValue())
	assert.Equal(t, 5.0, findMetricByLabels(t, accMF, map[string]string{
		"platform": "antigravity", "tier": "pro", "lifecycle_state": "deleted",
	}).GetGauge().GetValue())
	assert.Equal(t, 3.0, findMetricByLabels(t, accMF, map[string]string{
		"platform": "unknown", "tier": "unknown", "lifecycle_state": "active",
	}).GetGauge().GetValue())

	// Check healthy_ratio
	ratioMF := families[MetricPoolHealthyRatio]
	require.NotNil(t, ratioMF)
	// antigravity/pro: (6 + 2) / (6 + 2 + 1 + 1) = 0.8 (deleted=5 excluded)
	proRatio := findMetricByLabels(t, ratioMF, map[string]string{"platform": "antigravity", "tier": "pro"})
	require.NotNil(t, proRatio)
	assert.InDelta(t, 0.8, proRatio.GetGauge().GetValue(), 1e-9)

	// antigravity/free: 0 / 4 = 0.0
	freeRatio := findMetricByLabels(t, ratioMF, map[string]string{"platform": "antigravity", "tier": "free"})
	require.NotNil(t, freeRatio)
	assert.InDelta(t, 0.0, freeRatio.GetGauge().GetValue(), 1e-9)

	// unknown/unknown: 3 / 3 = 1.0
	unkRatio := findMetricByLabels(t, ratioMF, map[string]string{"platform": "unknown", "tier": "unknown"})
	require.NotNil(t, unkRatio)
	assert.InDelta(t, 1.0, unkRatio.GetGauge().GetValue(), 1e-9)

	// openai/plus had only deleted -> no healthy_ratio series (never NaN)
	openaiRatio := findMetricByLabels(t, ratioMF, map[string]string{"platform": "openai", "tier": "plus"})
	assert.Nil(t, openaiRatio)
	for _, sample := range ratioMF.GetMetric() {
		assert.False(t, math.IsNaN(sample.GetGauge().GetValue()), "ratio must never be NaN")
	}

	// Snapshot 2: remove stale buckets & ignore zero/negative counts.
	m.SetPoolAccountsSnapshot(map[PoolAccountKey]int{
		{Platform: "antigravity", Tier: "pro", LifecycleState: "active"}:      10,
		{Platform: "antigravity", Tier: "pro", LifecycleState: "quarantined"}: 0,
		{Platform: "antigravity", Tier: "pro", LifecycleState: "dead"}:        -2,
	})

	families = gatherMap(t, m.Gatherer())
	accMF = families[MetricPoolAccountsTotal]
	require.NotNil(t, accMF)
	assert.Len(t, accMF.GetMetric(), 1, "stale buckets must be removed")
	assert.Equal(t, 10.0, findMetricByLabels(t, accMF, map[string]string{
		"platform": "antigravity", "tier": "pro", "lifecycle_state": "active",
	}).GetGauge().GetValue())

	ratioMF = families[MetricPoolHealthyRatio]
	require.NotNil(t, ratioMF)
	assert.Len(t, ratioMF.GetMetric(), 1, "stale ratio buckets must be removed")
	assert.InDelta(t, 1.0, findMetricByLabels(t, ratioMF, map[string]string{
		"platform": "antigravity", "tier": "pro",
	}).GetGauge().GetValue(), 1e-9)

	// Snapshot 3: empty snapshot removes everything cleanly.
	m.SetPoolAccountsSnapshot(nil)
	families = gatherMap(t, m.Gatherer())
	assert.Nil(t, families[MetricPoolAccountsTotal])
	assert.Nil(t, families[MetricPoolHealthyRatio])
}

func TestPoolMetrics_HelperMethodsAndNormalization(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := MustNewPoolMetrics(reg)

	m.IncEgressBlockedDirect("", "  ")
	m.IncEgressBlockedDirect("anthropic", "gateway")
	m.IncEgressBlockedDirect("anthropic", "gateway")

	m.SetEgressClientPoolSize("per_proxy", 7)
	m.SetEgressClientPoolSize("per_account", -5) // clamped to 0

	m.IncEgressClientEvictions("lru", 4)
	m.IncEgressClientEvictions("lru", 0)  // ignored
	m.IncEgressClientEvictions("lru", -3) // ignored

	m.IncAccountFSMTransition("antigravity", "warmup", "active", "warmup_complete")
	m.IncAccountBanEvent("openai", "", "hard_ban")

	m.SetProxyASNBreakerOpen("AS15169", "8.8.8.0/24", true)
	m.SetProxyASNBreakerOpen("AS13335", "", false)

	m.IncCredentialCryptoError("encrypt", "")

	m.ObserveUpstreamRequestDuration("claude", "sonnet", 200, 120*time.Millisecond)
	m.ObserveUpstreamRequestDuration("claude", "sonnet", 429, 250*time.Millisecond)
	m.ObserveUpstreamRequestDuration("claude", "sonnet", 502, 1500*time.Millisecond)
	m.ObserveUpstreamRequestDuration("claude", "sonnet", 0, 50*time.Millisecond)
	m.ObserveUpstreamRequestDuration("", "", -1, -5*time.Second) // negative duration clamped to 0

	m.IncGPTDegradationCheck("pass")
	m.IncGPTDegradationCheck("fail_reasoning_truncated")
	m.IncGPTDegradationCheck("  ")
	m.IncGPTDegradedMigration("to_degraded", "auto_probe")
	m.IncGPTDegradedMigration("manual_restore", "")
	m.SetGPTDegradedAccountsSnapshot(map[string]int{
		"Plus": 2,
		"plus": 1,
		"team": 4,
		"":     3,
		"pro":  0,
		"bad":  -1,
	})

	families := gatherMap(t, reg)

	assert.Equal(t, 1.0, findMetricByLabels(t, families[MetricEgressBlockedDirectTotal], map[string]string{
		"platform": "unknown", "caller": "unknown",
	}).GetCounter().GetValue())
	assert.Equal(t, 2.0, findMetricByLabels(t, families[MetricEgressBlockedDirectTotal], map[string]string{
		"platform": "anthropic", "caller": "gateway",
	}).GetCounter().GetValue())

	assert.Equal(t, 7.0, findMetricByLabels(t, families[MetricEgressClientPoolSize], map[string]string{
		"isolation_mode": "per_proxy",
	}).GetGauge().GetValue())
	assert.Equal(t, 0.0, findMetricByLabels(t, families[MetricEgressClientPoolSize], map[string]string{
		"isolation_mode": "per_account",
	}).GetGauge().GetValue())

	assert.Equal(t, 4.0, findMetricByLabels(t, families[MetricEgressClientEvictionsTotal], map[string]string{
		"reason": "lru",
	}).GetCounter().GetValue())

	assert.Equal(t, 1.0, findMetricByLabels(t, families[MetricAccountFSMTransitionsTotal], map[string]string{
		"platform": "antigravity", "from_state": "warmup", "to_state": "active", "reason": "warmup_complete",
	}).GetCounter().GetValue())

	assert.Equal(t, 1.0, findMetricByLabels(t, families[MetricAccountBanEventsTotal], map[string]string{
		"platform": "openai", "asn": "unknown", "ban_type": "hard_ban",
	}).GetCounter().GetValue())

	assert.Equal(t, 1.0, findMetricByLabels(t, families[MetricProxyASNBreakerOpen], map[string]string{
		"asn": "AS15169", "subnet_cidr": "8.8.8.0/24",
	}).GetGauge().GetValue())
	assert.Equal(t, 0.0, findMetricByLabels(t, families[MetricProxyASNBreakerOpen], map[string]string{
		"asn": "AS13335", "subnet_cidr": "unknown",
	}).GetGauge().GetValue())

	assert.Equal(t, 1.0, findMetricByLabels(t, families[MetricCredentialCryptoErrorsTotal], map[string]string{
		"op": "encrypt", "key_version": "unknown",
	}).GetCounter().GetValue())

	histMF := families[MetricUpstreamRequestDurationSecs]
	for _, sc := range []string{"2xx", "4xx", "5xx", "network_error"} {
		sample := findMetricByLabels(t, histMF, map[string]string{
			"platform": "claude", "model_bucket": "sonnet", "status_class": sc,
		})
		require.NotNil(t, sample, "missing histogram series for status_class=%s", sc)
		assert.Equal(t, uint64(1), sample.GetHistogram().GetSampleCount())
	}
	clamped := findMetricByLabels(t, histMF, map[string]string{
		"platform": "unknown", "model_bucket": "unknown", "status_class": "network_error",
	})
	require.NotNil(t, clamped)
	assert.Equal(t, 0.0, clamped.GetHistogram().GetSampleSum())

	assert.Equal(t, 1.0, findMetricByLabels(t, families[MetricGPTDegradationChecksTotal], map[string]string{
		"result": "pass",
	}).GetCounter().GetValue())
	assert.Equal(t, 1.0, findMetricByLabels(t, families[MetricGPTDegradationChecksTotal], map[string]string{
		"result": "fail_reasoning_truncated",
	}).GetCounter().GetValue())
	assert.Equal(t, 1.0, findMetricByLabels(t, families[MetricGPTDegradationChecksTotal], map[string]string{
		"result": "unknown",
	}).GetCounter().GetValue())

	assert.Equal(t, 1.0, findMetricByLabels(t, families[MetricGPTDegradedMigrationsTotal], map[string]string{
		"direction": "to_degraded", "trigger": "auto_probe",
	}).GetCounter().GetValue())
	assert.Equal(t, 1.0, findMetricByLabels(t, families[MetricGPTDegradedMigrationsTotal], map[string]string{
		"direction": "manual_restore", "trigger": "unknown",
	}).GetCounter().GetValue())

	degradedMF := families[MetricGPTDegradedAccountsTotal]
	require.NotNil(t, degradedMF)
	assert.Len(t, degradedMF.GetMetric(), 3)
	assert.Equal(t, 3.0, findMetricByLabels(t, degradedMF, map[string]string{"plan_type": "plus"}).GetGauge().GetValue())
	assert.Equal(t, 4.0, findMetricByLabels(t, degradedMF, map[string]string{"plan_type": "team"}).GetGauge().GetValue())
	assert.Equal(t, 3.0, findMetricByLabels(t, degradedMF, map[string]string{"plan_type": "unknown"}).GetGauge().GetValue())

	// Subsequent snapshot removes stale plan_type series cleanly.
	m.SetGPTDegradedAccountsSnapshot(map[string]int{"pro": 2})
	families = gatherMap(t, reg)
	degradedMF = families[MetricGPTDegradedAccountsTotal]
	require.NotNil(t, degradedMF)
	assert.Len(t, degradedMF.GetMetric(), 1)
	assert.Equal(t, 2.0, findMetricByLabels(t, degradedMF, map[string]string{"plan_type": "pro"}).GetGauge().GetValue())

	m.SetGPTDegradedAccountsSnapshot(nil)
	families = gatherMap(t, reg)
	assert.Nil(t, families[MetricGPTDegradedAccountsTotal])
}

func TestStatusClass(t *testing.T) {
	tests := []struct {
		code int
		want string
	}{
		{-1, "network_error"},
		{0, "network_error"},
		{100, "1xx"},
		{200, "2xx"},
		{204, "2xx"},
		{302, "3xx"},
		{401, "4xx"},
		{429, "4xx"},
		{500, "5xx"},
		{503, "5xx"},
		{99, "unknown"},
		{600, "unknown"},
	}
	for _, tc := range tests {
		assert.Equal(t, tc.want, StatusClass(tc.code), "status code %d", tc.code)
	}
}

func TestPoolMetrics_NilSafe(t *testing.T) {
	var m *PoolMetrics

	assert.Nil(t, m.Gatherer())
	assert.NotPanics(t, func() {
		m.SetPoolAccountsSnapshot(map[PoolAccountKey]int{
			{Platform: "antigravity", Tier: "pro", LifecycleState: "active"}: 1,
		})
		m.IncEgressBlockedDirect("antigravity", "caller")
		m.SetEgressClientPoolSize("per_account", 5)
		m.IncEgressClientEvictions("idle", 1)
		m.IncAccountFSMTransition("antigravity", "active", "dead", "ban")
		m.IncAccountBanEvent("antigravity", "AS13335", "hard")
		m.SetProxyASNBreakerOpen("AS13335", "1.2.3.0/24", true)
		m.IncCredentialCryptoError("decrypt", "v1")
		m.ObserveUpstreamRequestDuration("antigravity", "gemini", 200, time.Second)
		m.IncGPTDegradationCheck("pass")
		m.IncGPTDegradedMigration("to_degraded", "auto_probe")
		m.SetGPTDegradedAccountsSnapshot(map[string]int{"plus": 1})
	})
}

func TestPoolMetrics_DuplicateRegistrationError(t *testing.T) {
	reg := prometheus.NewRegistry()
	_, err := NewPoolMetrics(reg)
	require.NoError(t, err)

	_, err = NewPoolMetrics(reg)
	require.Error(t, err)
}

func TestDefaultPoolMetrics_SingletonAndIsolation(t *testing.T) {
	m1 := DefaultPoolMetrics()
	m2 := DefaultPoolMetrics()
	require.NotNil(t, m1)
	assert.Same(t, m1, m2)
	assert.Same(t, DefaultRegistry(), m1.Gatherer())
}

func TestPoolMetrics_ConcurrentUpdatesAndScrape(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := MustNewPoolMetrics(reg)

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				if j%2 == 0 {
					m.SetPoolAccountsSnapshot(map[PoolAccountKey]int{
						{Platform: "antigravity", Tier: "pro", LifecycleState: "active"}: id + 1,
						{Platform: "antigravity", Tier: "pro", LifecycleState: "dead"}:   1,
					})
				} else {
					m.SetPoolAccountsSnapshot(map[PoolAccountKey]int{
						{Platform: "openai", Tier: "plus", LifecycleState: "warmup"}: 2,
					})
				}
				m.IncEgressBlockedDirect("antigravity", "proxy")
				m.SetEgressClientPoolSize("per_account", j)
				m.IncEgressClientEvictions("ttl", 1)
				m.IncAccountFSMTransition("antigravity", "active", "cooldown", "429")
				m.IncAccountBanEvent("antigravity", "AS13335", "soft")
				m.SetProxyASNBreakerOpen("AS13335", "10.0.0.0/24", j%2 == 0)
				m.IncCredentialCryptoError("decrypt", "v2")
				m.ObserveUpstreamRequestDuration("antigravity", "pro", 200, 100*time.Millisecond)
				m.IncGPTDegradationCheck("pass")
				m.IncGPTDegradedMigration("to_degraded", "auto_probe")
				if j%2 == 0 {
					m.SetGPTDegradedAccountsSnapshot(map[string]int{"plus": id + 1, "team": 1})
				} else {
					m.SetGPTDegradedAccountsSnapshot(map[string]int{"pro": 2})
				}
			}
		}(i)
	}

	// Concurrent scrapes while writers mutate gauges/counters/histograms.
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				_, err := reg.Gather()
				assert.NoError(t, err)
			}
		}()
	}

	wg.Wait()
	require.NoError(t, CheckForbiddenLabels(reg))
}

func TestNewMetricsHandler_AuthAndExposition(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := MustNewPoolMetrics(reg)
	populateAllMetrics(m)

	t.Run("no token allows unauthenticated scrape", func(t *testing.T) {
		h := NewMetricsHandler(reg, "   ")
		req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		assert.Equal(t, http.StatusOK, rec.Code)
		body := rec.Body.String()
		assert.Contains(t, body, MetricPoolAccountsTotal)
		assert.Contains(t, body, MetricPoolHealthyRatio)
		assert.Contains(t, body, MetricUpstreamRequestDurationSecs)
	})

	t.Run("token enforces Bearer or X-Metrics-Token", func(t *testing.T) {
		const secret = "super-secret-metrics-token"
		h := NewMetricsHandler(reg, " "+secret+" ")

		cases := []struct {
			name       string
			headers    map[string]string
			wantStatus int
		}{
			{
				name:       "missing credentials",
				wantStatus: http.StatusUnauthorized,
			},
			{
				name:       "wrong bearer token",
				headers:    map[string]string{"Authorization": "Bearer wrong-token"},
				wantStatus: http.StatusUnauthorized,
			},
			{
				name:       "non-bearer auth scheme",
				headers:    map[string]string{"Authorization": "Basic " + secret},
				wantStatus: http.StatusUnauthorized,
			},
			{
				name:       "empty bearer token",
				headers:    map[string]string{"Authorization": "Bearer   "},
				wantStatus: http.StatusUnauthorized,
			},
			{
				name:       "wrong X-Metrics-Token",
				headers:    map[string]string{MetricsHeaderToken: "wrong-token"},
				wantStatus: http.StatusUnauthorized,
			},
			{
				name:       "valid Authorization Bearer",
				headers:    map[string]string{"Authorization": "Bearer " + secret},
				wantStatus: http.StatusOK,
			},
			{
				name:       "valid Authorization lowercase bearer",
				headers:    map[string]string{"Authorization": "bearer   " + secret},
				wantStatus: http.StatusOK,
			},
			{
				name:       "valid X-Metrics-Token",
				headers:    map[string]string{MetricsHeaderToken: secret},
				wantStatus: http.StatusOK,
			},
			{
				name: "invalid Bearer falls back to valid X-Metrics-Token",
				headers: map[string]string{
					"Authorization":    "Bearer nope",
					MetricsHeaderToken: secret,
				},
				wantStatus: http.StatusOK,
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
				for k, v := range tc.headers {
					req.Header.Set(k, v)
				}
				rec := httptest.NewRecorder()
				h.ServeHTTP(rec, req)

				assert.Equal(t, tc.wantStatus, rec.Code)
				if tc.wantStatus == http.StatusUnauthorized {
					assert.NotEmpty(t, rec.Header().Get("WWW-Authenticate"))
					assert.NotContains(t, rec.Body.String(), MetricPoolAccountsTotal)
				} else {
					assert.Contains(t, rec.Body.String(), MetricPoolAccountsTotal)
				}
			})
		}
	})

	t.Run("nil gatherer falls back to DefaultRegistry", func(t *testing.T) {
		DefaultPoolMetrics().IncEgressBlockedDirect("antigravity", "fallback_test")
		h := NewMetricsHandler(nil, "")
		req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		assert.Equal(t, http.StatusOK, rec.Code)
		assert.Contains(t, rec.Body.String(), MetricEgressBlockedDirectTotal)
	})
}

func TestNewInternalMetricsServer(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := MustNewPoolMetrics(reg)
	populateAllMetrics(m)

	srv := NewInternalMetricsServer("127.0.0.1:9095", reg, "tok123")
	require.NotNil(t, srv)
	assert.Equal(t, "127.0.0.1:9095", srv.Addr)
	assert.Equal(t, 5*time.Second, srv.ReadHeaderTimeout)
	assert.Greater(t, srv.ReadTimeout, time.Duration(0))
	assert.Greater(t, srv.WriteTimeout, time.Duration(0))
	assert.Greater(t, srv.IdleTimeout, time.Duration(0))

	// Unauthorized /metrics -> 401
	rec := httptest.NewRecorder()
	srv.Handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	assert.Equal(t, http.StatusUnauthorized, rec.Code)

	// Authorized /metrics -> 200
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	req.Header.Set("Authorization", "Bearer tok123")
	rec = httptest.NewRecorder()
	srv.Handler.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Contains(t, rec.Body.String(), MetricPoolAccountsTotal)

	// Other routes -> 404
	rec = httptest.NewRecorder()
	srv.Handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/health", nil))
	assert.Equal(t, http.StatusNotFound, rec.Code)
}
