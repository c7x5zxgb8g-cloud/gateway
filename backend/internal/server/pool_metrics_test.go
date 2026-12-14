//go:build unit

package server

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/crypto"
	"github.com/Wei-Shaw/sub2api/internal/pkg/metrics"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
)

func TestRegisterPoolMetricsHooks_All10MetricsAndZeroHighCardinalityLabels(t *testing.T) {
	pm, err := metrics.NewPoolMetrics(nil)
	require.NoError(t, err)

	RegisterPoolMetricsHooks(pm)
	t.Cleanup(func() { RegisterPoolMetricsHooks(nil) })

	// 1 & 2: sub2api_pool_accounts_total & sub2api_pool_healthy_ratio via collector
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	rows := sqlmock.NewRows([]string{"platform", "tier", "lifecycle_state", "count"}).
		AddRow("antigravity", "pro", "active", 3).
		AddRow("antigravity", "pro", "warmup", 1).
		AddRow("antigravity", "pro", "quarantined", 1)
	mock.ExpectQuery(regexp.QuoteMeta(poolAccountsSnapshotQuery)).WillReturnRows(rows)
	degradedRows := sqlmock.NewRows([]string{"plan_type", "count"}).
		AddRow("plus", 2).
		AddRow("team", 1)
	mock.ExpectQuery(regexp.QuoteMeta(gptDegradedAccountsSnapshotQuery)).WillReturnRows(degradedRows)

	collector := NewPoolMetricsCollector(db, pm, time.Minute)
	require.NoError(t, collector.CollectOnce(context.Background()))
	require.NoError(t, mock.ExpectationsWereMet())

	// 3: sub2api_egress_blocked_direct_total
	egressCtx := service.WithEgressCaller(context.Background(), "antigravity", "gateway_forward")
	service.NotifyDirectEgressBlocked(egressCtx)

	// 4: sub2api_egress_client_pool_size
	service.NotifyUpstreamClientPoolSize("account_proxy", 12)

	// 5: sub2api_egress_client_evictions_total (limit_reached, idle_evicted, account_evicted)
	service.NotifyUpstreamClientEvictionReason(service.UpstreamClientEvictionReasonLimitReached, 2)
	service.NotifyUpstreamClientEvictionReason(service.UpstreamClientEvictionReasonIdleEvicted, 3)
	service.NotifyUpstreamClientEvicted(42, 1)

	// 6: sub2api_account_fsm_transitions_total
	service.NotifyAccountFSMTransition("antigravity", "active", "quarantined", "tos_violation")

	// 7: sub2api_account_ban_events_total
	service.NotifyAccountBanEvent("antigravity", "AS15169", "tos_violation")

	// 8: sub2api_proxy_asn_breaker_open
	service.NotifyASNBreakerOpen("AS15169", "203.0.113.0/24", true)

	// 9: sub2api_credential_crypto_errors_total (triggered via real EnvelopeEncryptor error)
	rawKey := make([]byte, crypto.KEKSize)
	_, err = rand.Read(rawKey)
	require.NoError(t, err)
	kekProvider, err := crypto.NewLocalKEKProvider("kek-v1", map[string][]byte{"kek-v1": rawKey})
	require.NoError(t, err)
	enc, err := crypto.NewEnvelopeEncryptor(kekProvider, crypto.EnvelopeOptions{
		RejectPlaintextOnRead: true,
	})
	require.NoError(t, err)
	defer func() { _ = enc.Close() }()
	_, decErr := enc.Decrypt(context.Background(), "plaintext-not-encrypted", crypto.AccountCredentialAAD(1, "access_token"))
	require.ErrorIs(t, decErr, crypto.ErrPlaintextRejected)

	// 10: sub2api_upstream_request_duration_seconds
	service.NotifyUpstreamRequestDuration("antigravity", service.AntigravityBucketClaude, http.StatusOK, 250*time.Millisecond)
	service.NotifyUpstreamRequestDuration("antigravity", service.AntigravityBucketGeminiPro, 0, 120*time.Millisecond)

	// 11, 12, 13: GPT degradation metrics (checks, migrations, degraded accounts gauge)
	service.NotifyGPTDegradationCheck(string(service.GPTDegradationProbeOutcomePass))
	service.NotifyGPTDegradationCheck(string(service.GPTDegradationProbeOutcomeFailReasoningTruncated))
	service.NotifyGPTDegradedMigration(service.GPTDegradationDirectionToDegraded, service.GPTDegradationTriggerAutoProbe)
	service.NotifyGPTDegradedMigration(service.GPTDegradationDirectionManualRestore, service.GPTDegradationTriggerManual)

	// Verify exposition contains all 13 metric families and zero forbidden labels
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	metrics.NewMetricsHandler(pm.Gatherer(), "").ServeHTTP(rec, req)
	require.Equal(t, http.StatusOK, rec.Code)

	body := rec.Body.String()
	expectedMetrics := []string{
		metrics.MetricPoolAccountsTotal,
		metrics.MetricPoolHealthyRatio,
		metrics.MetricEgressBlockedDirectTotal,
		metrics.MetricEgressClientPoolSize,
		metrics.MetricEgressClientEvictionsTotal,
		metrics.MetricAccountFSMTransitionsTotal,
		metrics.MetricAccountBanEventsTotal,
		metrics.MetricProxyASNBreakerOpen,
		metrics.MetricCredentialCryptoErrorsTotal,
		metrics.MetricUpstreamRequestDurationSecs,
		metrics.MetricGPTDegradationChecksTotal,
		metrics.MetricGPTDegradedMigrationsTotal,
		metrics.MetricGPTDegradedAccountsTotal,
	}
	for _, metricName := range expectedMetrics {
		require.Contains(t, body, metricName, "expected Prometheus exposition to contain %s", metricName)
	}

	require.Contains(t, body, `reason="limit_reached"`)
	require.Contains(t, body, `reason="idle_evicted"`)
	require.Contains(t, body, `reason="account_evicted"`)
	require.Contains(t, body, `status_class="2xx"`)
	require.Contains(t, body, `status_class="network_error"`)
	require.Contains(t, body, `sub2api_gpt_degraded_accounts_total{plan_type="plus"} 2`)
	require.Contains(t, body, `sub2api_gpt_degraded_accounts_total{plan_type="team"} 1`)
	require.Contains(t, body, `direction="to_degraded",trigger="auto_probe"`)
	require.Contains(t, body, `direction="manual_restore",trigger="manual"`)

	require.NoError(t, metrics.CheckForbiddenLabels(pm.Gatherer()))
	for _, forbidden := range metrics.ForbiddenHighCardinalityLabels {
		require.NotContains(t, body, forbidden+"=", "high-cardinality label %q must never appear in metrics", forbidden)
	}
}

func TestPoolMetricsCollector_CollectOnce_ComputesTotalsAndHealthyRatio(t *testing.T) {
	pm, err := metrics.NewPoolMetrics(nil)
	require.NoError(t, err)

	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	// Snapshot 1: antigravity/pro has 3 active + 1 warmup + 1 quarantined + 1 suspended = 6 total (4 healthy -> 4/6)
	//             openai/unknown has 0 active + 2 warmup + 2 quarantined = 4 total (2 healthy -> 0.5)
	rows1 := sqlmock.NewRows([]string{"platform", "tier", "lifecycle_state", "count"}).
		AddRow("antigravity", "pro", "active", 3).
		AddRow("antigravity", "pro", "warmup", 1).
		AddRow("antigravity", "pro", "quarantined", 1).
		AddRow("antigravity", "pro", "suspended", 1).
		AddRow("openai", sql.NullString{Valid: false}, "warmup", 2).
		AddRow("openai", "", "quarantined", 2)
	mock.ExpectQuery(regexp.QuoteMeta(poolAccountsSnapshotQuery)).WillReturnRows(rows1)
	mock.ExpectQuery(regexp.QuoteMeta(gptDegradedAccountsSnapshotQuery)).WillReturnRows(
		sqlmock.NewRows([]string{"plan_type", "count"}).AddRow("plus", 1),
	)

	collector := NewPoolMetricsCollector(db, pm, 50*time.Millisecond)
	require.NoError(t, collector.CollectOnce(context.Background()))

	families, err := pm.Gatherer().Gather()
	require.NoError(t, err)
	byName := make(map[string]*dto.MetricFamily, len(families))
	for _, f := range families {
		byName[f.GetName()] = f
	}

	require.InDelta(t, 3.0, findGaugeValue(t, byName[metrics.MetricPoolAccountsTotal], map[string]string{
		"platform": "antigravity", "tier": "pro", "lifecycle_state": "active",
	}), 1e-9)
	require.InDelta(t, 4.0/6.0, findGaugeValue(t, byName[metrics.MetricPoolHealthyRatio], map[string]string{
		"platform": "antigravity", "tier": "pro",
	}), 1e-9)
	require.InDelta(t, 0.5, findGaugeValue(t, byName[metrics.MetricPoolHealthyRatio], map[string]string{
		"platform": "openai", "tier": "unknown",
	}), 1e-9)

	// Snapshot 2: verify Start/Stop background lifecycle runs cleanly and replaces stale buckets
	rows2 := sqlmock.NewRows([]string{"platform", "tier", "lifecycle_state", "count"}).
		AddRow("antigravity", "pro", "active", 5)
	mock.ExpectQuery(regexp.QuoteMeta(poolAccountsSnapshotQuery)).WillReturnRows(rows2)
	mock.ExpectQuery(regexp.QuoteMeta(gptDegradedAccountsSnapshotQuery)).WillReturnRows(
		sqlmock.NewRows([]string{"plan_type", "count"}),
	)

	collector.Start(context.Background())
	require.Eventually(t, func() bool {
		fams, gErr := pm.Gatherer().Gather()
		if gErr != nil {
			return false
		}
		for _, f := range fams {
			if f.GetName() == metrics.MetricPoolHealthyRatio {
				for _, m := range f.GetMetric() {
					if m.GetGauge().GetValue() == 1.0 {
						return true
					}
				}
			}
		}
		return false
	}, 2*time.Second, 20*time.Millisecond)

	collector.Stop()
	collector.Stop() // idempotent
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestMetricsRoute_AuthAndListenAddrBehavior(t *testing.T) {
	gin.SetMode(gin.TestMode)

	pm, err := metrics.NewPoolMetrics(nil)
	require.NoError(t, err)
	pm.SetEgressClientPoolSize("account_proxy", 7)

	secretToken := "metrics-secret-" + hex.EncodeToString([]byte("token123"))

	t.Run("mounted on Gin router with METRICS_TOKEN enforces 401/200", func(t *testing.T) {
		r := gin.New()
		cfg := &config.Config{
			Metrics: config.MetricsConfig{
				Enabled:    true,
				ListenAddr: "",
				Token:      secretToken,
			},
		}
		RegisterMetricsRoute(r, cfg, pm)

		// Without token -> 401
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		require.Equal(t, http.StatusUnauthorized, rec.Code)

		// Wrong Bearer token -> 401
		rec = httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
		req.Header.Set("Authorization", "Bearer wrong-token")
		r.ServeHTTP(rec, req)
		require.Equal(t, http.StatusUnauthorized, rec.Code)

		// Valid Bearer token -> 200
		rec = httptest.NewRecorder()
		req = httptest.NewRequest(http.MethodGet, "/metrics", nil)
		req.Header.Set("Authorization", "Bearer "+secretToken)
		r.ServeHTTP(rec, req)
		require.Equal(t, http.StatusOK, rec.Code)
		require.Contains(t, rec.Body.String(), `sub2api_egress_client_pool_size{isolation_mode="account_proxy"} 7`)

		// Valid X-Metrics-Token -> 200
		rec = httptest.NewRecorder()
		req = httptest.NewRequest(http.MethodGet, "/metrics", nil)
		req.Header.Set(metrics.MetricsHeaderToken, secretToken)
		r.ServeHTTP(rec, req)
		require.Equal(t, http.StatusOK, rec.Code)
	})

	t.Run("separate listen_addr skips Gin route and uses internal server with token auth", func(t *testing.T) {
		r := gin.New()
		cfg := &config.Config{
			Metrics: config.MetricsConfig{
				Enabled:    true,
				ListenAddr: "127.0.0.1:9095",
				Token:      secretToken,
			},
		}
		RegisterMetricsRoute(r, cfg, pm)

		// Public router should not expose /metrics
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		require.Equal(t, http.StatusNotFound, rec.Code)

		// Internal server exposes /metrics with token enforcement
		internalSrv := ProvideInternalMetricsServer(cfg, pm)
		require.NotNil(t, internalSrv)
		require.Equal(t, "127.0.0.1:9095", internalSrv.Addr())

		rec = httptest.NewRecorder()
		internalSrv.Server.Handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		require.Equal(t, http.StatusUnauthorized, rec.Code)

		rec = httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
		req.Header.Set("Authorization", "Bearer "+secretToken)
		internalSrv.Server.Handler.ServeHTTP(rec, req)
		require.Equal(t, http.StatusOK, rec.Code)
		require.True(t, strings.Contains(rec.Body.String(), metrics.MetricEgressClientPoolSize))
	})

	t.Run("disabled metrics mounts neither route nor internal server", func(t *testing.T) {
		r := gin.New()
		cfg := &config.Config{
			Metrics: config.MetricsConfig{
				Enabled:    false,
				ListenAddr: "127.0.0.1:9095",
				Token:      secretToken,
			},
		}
		RegisterMetricsRoute(r, cfg, pm)
		require.Nil(t, ProvideInternalMetricsServer(cfg, pm))
		require.Nil(t, ProvidePoolMetricsCollector(nil, pm, cfg))

		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		require.Equal(t, http.StatusNotFound, rec.Code)
	})
}

func findGaugeValue(t *testing.T, mf *dto.MetricFamily, wantLabels map[string]string) float64 {
	t.Helper()
	require.NotNil(t, mf)
	for _, m := range mf.GetMetric() {
		matched := true
		labels := make(map[string]string, len(m.GetLabel()))
		for _, lp := range m.GetLabel() {
			labels[lp.GetName()] = lp.GetValue()
		}
		for k, v := range wantLabels {
			if labels[k] != v {
				matched = false
				break
			}
		}
		if matched {
			return m.GetGauge().GetValue()
		}
	}
	t.Fatalf("gauge %s with labels %v not found", mf.GetName(), wantLabels)
	return 0
}
