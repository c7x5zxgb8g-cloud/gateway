package metrics

import (
	"crypto/subtle"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Metric name constants (exact low-cardinality Prometheus metric names).
const (
	MetricPoolAccountsTotal           = "sub2api_pool_accounts_total"
	MetricPoolHealthyRatio            = "sub2api_pool_healthy_ratio"
	MetricEgressBlockedDirectTotal    = "sub2api_egress_blocked_direct_total"
	MetricEgressClientPoolSize        = "sub2api_egress_client_pool_size"
	MetricEgressClientEvictionsTotal  = "sub2api_egress_client_evictions_total"
	MetricAccountFSMTransitionsTotal  = "sub2api_account_fsm_transitions_total"
	MetricAccountBanEventsTotal       = "sub2api_account_ban_events_total"
	MetricProxyASNBreakerOpen         = "sub2api_proxy_asn_breaker_open"
	MetricCredentialCryptoErrorsTotal = "sub2api_credential_crypto_errors_total"
	MetricUpstreamRequestDurationSecs = "sub2api_upstream_request_duration_seconds"
	MetricGPTDegradationChecksTotal   = "sub2api_gpt_degradation_checks_total"
	MetricGPTDegradedMigrationsTotal  = "sub2api_gpt_degraded_migrations_total"
	MetricGPTDegradedAccountsTotal    = "sub2api_gpt_degraded_accounts_total"
	UnknownLabelValue                 = "unknown"
	MetricsHeaderToken                = "X-Metrics-Token"
	defaultMetricsReadHeaderTimeout   = 5 * time.Second
	defaultMetricsReadTimeout         = 10 * time.Second
	defaultMetricsWriteTimeout        = 15 * time.Second
	defaultMetricsIdleTimeout         = 60 * time.Second
)

// ForbiddenHighCardinalityLabels enumerates label names that MUST NEVER be
// attached to any Prometheus metric in this package.
var ForbiddenHighCardinalityLabels = []string{
	"account_id",
	"email",
	"proxy_id",
	"request_id",
	"user_id",
}

// UpstreamRequestDurationBuckets defines histogram buckets (in seconds)
// suitable for LLM gateway upstream requests (fast metadata calls through long streaming completions).
var UpstreamRequestDurationBuckets = []float64{
	0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120,
}

// PoolAccountKey identifies a low-cardinality account pool bucket.
type PoolAccountKey struct {
	Platform       string
	Tier           string
	LifecycleState string
}

type poolTierKey struct {
	platform string
	tier     string
}

type poolTierTotals struct {
	healthy         int
	totalNonDeleted int
}

// PoolMetrics holds all low-cardinality Prometheus collectors for the account
// pool, egress isolation, FSM lifecycle, proxy ASN breaker, credential crypto,
// and upstream request latency.
//
// All recording methods are nil-safe and normalize empty labels to "unknown".
type PoolMetrics struct {
	gatherer prometheus.Gatherer

	poolAccountsTotal           *prometheus.GaugeVec
	poolHealthyRatio            *prometheus.GaugeVec
	egressBlockedDirectTotal    *prometheus.CounterVec
	egressClientPoolSize        *prometheus.GaugeVec
	egressClientEvictionsTotal  *prometheus.CounterVec
	accountFSMTransitionsTotal  *prometheus.CounterVec
	accountBanEventsTotal       *prometheus.CounterVec
	proxyASNBreakerOpen         *prometheus.GaugeVec
	credentialCryptoErrorsTotal *prometheus.CounterVec
	upstreamRequestDuration     *prometheus.HistogramVec
	gptDegradationChecksTotal   *prometheus.CounterVec
	gptDegradedMigrationsTotal  *prometheus.CounterVec
	gptDegradedAccountsTotal    *prometheus.GaugeVec

	snapshotMu           sync.Mutex
	prevAccountKeys      map[PoolAccountKey]struct{}
	prevRatioKeys        map[poolTierKey]struct{}
	prevDegradedPlanKeys map[string]struct{}
}

var (
	defaultOnce     sync.Once
	defaultRegistry *prometheus.Registry
	defaultMetrics  *PoolMetrics
)

func initDefault() {
	defaultOnce.Do(func() {
		defaultRegistry = prometheus.NewRegistry()
		m, err := NewPoolMetrics(defaultRegistry)
		if err != nil {
			// Fresh dedicated registry cannot collide; panic only on impossible bug.
			panic(fmt.Sprintf("metrics: register default pool metrics: %v", err))
		}
		defaultMetrics = m
	})
}

// DefaultPoolMetrics returns the package-level PoolMetrics singleton registered
// on DefaultRegistry().
func DefaultPoolMetrics() *PoolMetrics {
	initDefault()
	return defaultMetrics
}

// DefaultRegistry returns the dedicated Prometheus registry backing
// DefaultPoolMetrics().
func DefaultRegistry() *prometheus.Registry {
	initDefault()
	return defaultRegistry
}

// NewPoolMetrics constructs and registers all 13 low-cardinality pool metrics
// on reg. If reg is nil, a dedicated prometheus.NewRegistry() is created and
// exposed via (*PoolMetrics).Gatherer().
func NewPoolMetrics(reg prometheus.Registerer) (*PoolMetrics, error) {
	var gatherer prometheus.Gatherer
	if reg == nil {
		dedicated := prometheus.NewRegistry()
		reg = dedicated
		gatherer = dedicated
	} else if g, ok := reg.(prometheus.Gatherer); ok {
		gatherer = g
	}

	buckets := append([]float64(nil), UpstreamRequestDurationBuckets...)

	m := &PoolMetrics{
		gatherer: gatherer,
		poolAccountsTotal: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: MetricPoolAccountsTotal,
			Help: "Current number of pool accounts grouped by platform, tier, and lifecycle state.",
		}, []string{"platform", "tier", "lifecycle_state"}),
		poolHealthyRatio: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: MetricPoolHealthyRatio,
			Help: "Ratio of healthy (active + warmup) accounts to total non-deleted accounts per platform and tier.",
		}, []string{"platform", "tier"}),
		egressBlockedDirectTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: MetricEgressBlockedDirectTotal,
			Help: "Total number of outbound upstream requests blocked from bypassing egress proxy.",
		}, []string{"platform", "caller"}),
		egressClientPoolSize: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: MetricEgressClientPoolSize,
			Help: "Current number of active HTTP clients in the egress client pool by isolation mode.",
		}, []string{"isolation_mode"}),
		egressClientEvictionsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: MetricEgressClientEvictionsTotal,
			Help: "Total number of egress HTTP client evictions by reason.",
		}, []string{"reason"}),
		accountFSMTransitionsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: MetricAccountFSMTransitionsTotal,
			Help: "Total number of account lifecycle FSM transitions by platform, from_state, to_state, and reason.",
		}, []string{"platform", "from_state", "to_state", "reason"}),
		accountBanEventsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: MetricAccountBanEventsTotal,
			Help: "Total number of account ban or suspension events by platform, ASN, and ban type.",
		}, []string{"platform", "asn", "ban_type"}),
		proxyASNBreakerOpen: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: MetricProxyASNBreakerOpen,
			Help: "Whether the proxy ASN/subnet circuit breaker is currently open (1) or closed (0).",
		}, []string{"asn", "subnet_cidr"}),
		credentialCryptoErrorsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: MetricCredentialCryptoErrorsTotal,
			Help: "Total number of credential encryption/decryption errors by operation and key version.",
		}, []string{"op", "key_version"}),
		upstreamRequestDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    MetricUpstreamRequestDurationSecs,
			Help:    "Upstream LLM request duration in seconds by platform, model bucket, and HTTP status class.",
			Buckets: buckets,
		}, []string{"platform", "model_bucket", "status_class"}),
		gptDegradationChecksTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: MetricGPTDegradationChecksTotal,
			Help: "Total number of GPT OAuth degradation probe checks by result (pass, fail_answer, fail_reasoning_truncated, error).",
		}, []string{"result"}),
		gptDegradedMigrationsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: MetricGPTDegradedMigrationsTotal,
			Help: "Total number of GPT OAuth degradation group migrations by direction and trigger.",
		}, []string{"direction", "trigger"}),
		gptDegradedAccountsTotal: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: MetricGPTDegradedAccountsTotal,
			Help: "Current number of degraded GPT OAuth accounts grouped by plan_type.",
		}, []string{"plan_type"}),
		prevAccountKeys:      make(map[PoolAccountKey]struct{}),
		prevRatioKeys:        make(map[poolTierKey]struct{}),
		prevDegradedPlanKeys: make(map[string]struct{}),
	}

	collectors := m.collectors()
	for _, c := range collectors {
		if err := reg.Register(c); err != nil {
			return nil, fmt.Errorf("metrics: register collector: %w", err)
		}
	}

	return m, nil
}

// MustNewPoolMetrics is like NewPoolMetrics but panics if registration fails.
func MustNewPoolMetrics(reg prometheus.Registerer) *PoolMetrics {
	m, err := NewPoolMetrics(reg)
	if err != nil {
		panic(err)
	}
	return m
}

func (m *PoolMetrics) collectors() []prometheus.Collector {
	return []prometheus.Collector{
		m.poolAccountsTotal,
		m.poolHealthyRatio,
		m.egressBlockedDirectTotal,
		m.egressClientPoolSize,
		m.egressClientEvictionsTotal,
		m.accountFSMTransitionsTotal,
		m.accountBanEventsTotal,
		m.proxyASNBreakerOpen,
		m.credentialCryptoErrorsTotal,
		m.upstreamRequestDuration,
		m.gptDegradationChecksTotal,
		m.gptDegradedMigrationsTotal,
		m.gptDegradedAccountsTotal,
	}
}

// Gatherer returns the prometheus.Gatherer associated with this PoolMetrics
// instance, or nil if m is nil or was constructed with a non-Gatherer Registerer.
func (m *PoolMetrics) Gatherer() prometheus.Gatherer {
	if m == nil {
		return nil
	}
	return m.gatherer
}

// SetPoolAccountsSnapshot replaces the account pool gauges with counts and
// recomputes sub2api_pool_healthy_ratio = (active + warmup) / total_non_deleted
// per {platform, tier}. Stale buckets from previous snapshots (or buckets with
// non-positive counts) are deleted so metrics never retain stale values.
func (m *PoolMetrics) SetPoolAccountsSnapshot(counts map[PoolAccountKey]int) {
	if m == nil {
		return
	}

	// Normalize and aggregate counts before acquiring lock.
	aggregated := make(map[PoolAccountKey]int, len(counts))
	tierTotals := make(map[poolTierKey]poolTierTotals)

	for rawKey, count := range counts {
		if count <= 0 {
			continue
		}
		normKey := PoolAccountKey{
			Platform:       normalizeLabel(rawKey.Platform),
			Tier:           normalizeLabel(rawKey.Tier),
			LifecycleState: strings.ToLower(normalizeLabel(rawKey.LifecycleState)),
		}
		aggregated[normKey] += count

		tk := poolTierKey{
			platform: normKey.Platform,
			tier:     normKey.Tier,
		}
		totals := tierTotals[tk]
		if normKey.LifecycleState != "deleted" {
			totals.totalNonDeleted += count
		}
		if normKey.LifecycleState == "active" || normKey.LifecycleState == "warmup" {
			totals.healthy += count
		}
		tierTotals[tk] = totals
	}

	m.snapshotMu.Lock()
	defer m.snapshotMu.Unlock()

	newAccountKeys := make(map[PoolAccountKey]struct{}, len(aggregated))
	for k, count := range aggregated {
		m.poolAccountsTotal.WithLabelValues(k.Platform, k.Tier, k.LifecycleState).Set(float64(count))
		newAccountKeys[k] = struct{}{}
	}
	for oldKey := range m.prevAccountKeys {
		if _, ok := newAccountKeys[oldKey]; !ok {
			m.poolAccountsTotal.DeleteLabelValues(oldKey.Platform, oldKey.Tier, oldKey.LifecycleState)
		}
	}
	m.prevAccountKeys = newAccountKeys

	newRatioKeys := make(map[poolTierKey]struct{}, len(tierTotals))
	for tk, totals := range tierTotals {
		if totals.totalNonDeleted <= 0 {
			continue
		}
		ratio := float64(totals.healthy) / float64(totals.totalNonDeleted)
		m.poolHealthyRatio.WithLabelValues(tk.platform, tk.tier).Set(ratio)
		newRatioKeys[tk] = struct{}{}
	}
	for oldKey := range m.prevRatioKeys {
		if _, ok := newRatioKeys[oldKey]; !ok {
			m.poolHealthyRatio.DeleteLabelValues(oldKey.platform, oldKey.tier)
		}
	}
	m.prevRatioKeys = newRatioKeys
}

// IncEgressBlockedDirect increments sub2api_egress_blocked_direct_total.
func (m *PoolMetrics) IncEgressBlockedDirect(platform, caller string) {
	if m == nil {
		return
	}
	m.egressBlockedDirectTotal.WithLabelValues(
		normalizeLabel(platform),
		normalizeLabel(caller),
	).Inc()
}

// SetEgressClientPoolSize sets sub2api_egress_client_pool_size for isolationMode.
func (m *PoolMetrics) SetEgressClientPoolSize(isolationMode string, size int) {
	if m == nil {
		return
	}
	if size < 0 {
		size = 0
	}
	m.egressClientPoolSize.WithLabelValues(normalizeLabel(isolationMode)).Set(float64(size))
}

// IncEgressClientEvictions adds delta to sub2api_egress_client_evictions_total.
// Non-positive delta values are ignored.
func (m *PoolMetrics) IncEgressClientEvictions(reason string, delta int) {
	if m == nil || delta <= 0 {
		return
	}
	m.egressClientEvictionsTotal.WithLabelValues(normalizeLabel(reason)).Add(float64(delta))
}

// IncAccountFSMTransition increments sub2api_account_fsm_transitions_total.
func (m *PoolMetrics) IncAccountFSMTransition(platform, fromState, toState, reason string) {
	if m == nil {
		return
	}
	m.accountFSMTransitionsTotal.WithLabelValues(
		normalizeLabel(platform),
		normalizeLabel(fromState),
		normalizeLabel(toState),
		normalizeLabel(reason),
	).Inc()
}

// IncAccountBanEvent increments sub2api_account_ban_events_total.
func (m *PoolMetrics) IncAccountBanEvent(platform, asn, banType string) {
	if m == nil {
		return
	}
	m.accountBanEventsTotal.WithLabelValues(
		normalizeLabel(platform),
		normalizeLabel(asn),
		normalizeLabel(banType),
	).Inc()
}

// SetProxyASNBreakerOpen sets sub2api_proxy_asn_breaker_open to 1 when open is
// true and 0 otherwise.
func (m *PoolMetrics) SetProxyASNBreakerOpen(asn, subnetCIDR string, open bool) {
	if m == nil {
		return
	}
	val := 0.0
	if open {
		val = 1.0
	}
	m.proxyASNBreakerOpen.WithLabelValues(
		normalizeLabel(asn),
		normalizeLabel(subnetCIDR),
	).Set(val)
}

// IncCredentialCryptoError increments sub2api_credential_crypto_errors_total.
func (m *PoolMetrics) IncCredentialCryptoError(op, keyVersion string) {
	if m == nil {
		return
	}
	m.credentialCryptoErrorsTotal.WithLabelValues(
		normalizeLabel(op),
		normalizeLabel(keyVersion),
	).Inc()
}

// ObserveUpstreamRequestDuration records an upstream request duration sample in
// sub2api_upstream_request_duration_seconds. HTTP statusCode is converted into
// a low-cardinality status_class ("2xx", "4xx", "5xx", "network_error", etc.).
func (m *PoolMetrics) ObserveUpstreamRequestDuration(platform, modelBucket string, statusCode int, d time.Duration) {
	if m == nil {
		return
	}
	secs := d.Seconds()
	if secs < 0 {
		secs = 0
	}
	m.upstreamRequestDuration.WithLabelValues(
		normalizeLabel(platform),
		normalizeLabel(modelBucket),
		StatusClass(statusCode),
	).Observe(secs)
}

// IncGPTDegradationCheck increments sub2api_gpt_degradation_checks_total.
func (m *PoolMetrics) IncGPTDegradationCheck(result string) {
	if m == nil {
		return
	}
	m.gptDegradationChecksTotal.WithLabelValues(normalizeLabel(result)).Inc()
}

// IncGPTDegradedMigration increments sub2api_gpt_degraded_migrations_total.
func (m *PoolMetrics) IncGPTDegradedMigration(direction, trigger string) {
	if m == nil {
		return
	}
	m.gptDegradedMigrationsTotal.WithLabelValues(
		normalizeLabel(direction),
		normalizeLabel(trigger),
	).Inc()
}

// SetGPTDegradedAccountsSnapshot replaces the sub2api_gpt_degraded_accounts_total
// gauge values per plan_type. Stale plan_type buckets from previous snapshots
// (or buckets with non-positive counts) are deleted so metrics never retain
// stale values.
func (m *PoolMetrics) SetGPTDegradedAccountsSnapshot(counts map[string]int) {
	if m == nil {
		return
	}

	aggregated := make(map[string]int, len(counts))
	for rawPlanType, count := range counts {
		if count <= 0 {
			continue
		}
		planType := strings.ToLower(normalizeLabel(rawPlanType))
		aggregated[planType] += count
	}

	m.snapshotMu.Lock()
	defer m.snapshotMu.Unlock()

	newKeys := make(map[string]struct{}, len(aggregated))
	for planType, count := range aggregated {
		m.gptDegradedAccountsTotal.WithLabelValues(planType).Set(float64(count))
		newKeys[planType] = struct{}{}
	}
	for oldKey := range m.prevDegradedPlanKeys {
		if _, ok := newKeys[oldKey]; !ok {
			m.gptDegradedAccountsTotal.DeleteLabelValues(oldKey)
		}
	}
	m.prevDegradedPlanKeys = newKeys
}

// StatusClass normalizes an HTTP status code into a low-cardinality class label.
// Non-positive status codes (e.g. 0 when no HTTP response was received) map to
// "network_error".
func StatusClass(statusCode int) string {
	switch {
	case statusCode <= 0:
		return "network_error"
	case statusCode >= 100 && statusCode < 200:
		return "1xx"
	case statusCode >= 200 && statusCode < 300:
		return "2xx"
	case statusCode >= 300 && statusCode < 400:
		return "3xx"
	case statusCode >= 400 && statusCode < 500:
		return "4xx"
	case statusCode >= 500 && statusCode < 600:
		return "5xx"
	default:
		return UnknownLabelValue
	}
}

func normalizeLabel(v string) string {
	v = strings.TrimSpace(v)
	if v == "" {
		return UnknownLabelValue
	}
	return v
}

// NewMetricsHandler returns an http.Handler serving Prometheus metrics from
// gatherer (defaulting to DefaultRegistry() when gatherer is nil).
//
// When strings.TrimSpace(token) is non-empty, requests must present a matching
// token via either "Authorization: Bearer <token>" or "X-Metrics-Token: <token>",
// verified using subtle.ConstantTimeCompare; unauthorized requests receive 401.
func NewMetricsHandler(gatherer prometheus.Gatherer, token string) http.Handler {
	if gatherer == nil {
		gatherer = DefaultRegistry()
	}
	promHandler := promhttp.HandlerFor(gatherer, promhttp.HandlerOpts{})
	expected := strings.TrimSpace(token)
	if expected == "" {
		return promHandler
	}
	expectedBytes := []byte(expected)

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !matchesMetricsToken(r, expectedBytes) {
			w.Header().Set("WWW-Authenticate", `Bearer realm="metrics"`)
			http.Error(w, http.StatusText(http.StatusUnauthorized), http.StatusUnauthorized)
			return
		}
		promHandler.ServeHTTP(w, r)
	})
}

func matchesMetricsToken(r *http.Request, expected []byte) bool {
	if r == nil {
		return false
	}
	if bearer, ok := extractBearerToken(r.Header.Get("Authorization")); ok {
		if subtle.ConstantTimeCompare([]byte(bearer), expected) == 1 {
			return true
		}
	}
	if headerToken := strings.TrimSpace(r.Header.Get(MetricsHeaderToken)); headerToken != "" {
		if subtle.ConstantTimeCompare([]byte(headerToken), expected) == 1 {
			return true
		}
	}
	return false
}

func extractBearerToken(authHeader string) (string, bool) {
	authHeader = strings.TrimSpace(authHeader)
	if authHeader == "" {
		return "", false
	}
	scheme, rest, ok := strings.Cut(authHeader, " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") {
		return "", false
	}
	tok := strings.TrimSpace(rest)
	if tok == "" {
		return "", false
	}
	return tok, true
}

// NewInternalMetricsServer builds an *http.Server bound to listenAddr that
// serves only /metrics using NewMetricsHandler(gatherer, token) with sensible
// HTTP server timeouts.
func NewInternalMetricsServer(listenAddr string, gatherer prometheus.Gatherer, token string) *http.Server {
	mux := http.NewServeMux()
	mux.Handle("/metrics", NewMetricsHandler(gatherer, token))

	return &http.Server{
		Addr:              listenAddr,
		Handler:           mux,
		ReadHeaderTimeout: defaultMetricsReadHeaderTimeout,
		ReadTimeout:       defaultMetricsReadTimeout,
		WriteTimeout:      defaultMetricsWriteTimeout,
		IdleTimeout:       defaultMetricsIdleTimeout,
	}
}

// CheckForbiddenLabels gathers all metric families from gatherer and returns an
// error if any metric exposes one of ForbiddenHighCardinalityLabels.
func CheckForbiddenLabels(gatherer prometheus.Gatherer) error {
	if gatherer == nil {
		return fmt.Errorf("metrics: nil gatherer")
	}
	forbidden := make(map[string]struct{}, len(ForbiddenHighCardinalityLabels))
	for _, lbl := range ForbiddenHighCardinalityLabels {
		forbidden[strings.ToLower(strings.TrimSpace(lbl))] = struct{}{}
	}

	families, err := gatherer.Gather()
	if err != nil {
		return fmt.Errorf("metrics: gather families: %w", err)
	}
	for _, mf := range families {
		for _, m := range mf.GetMetric() {
			for _, lp := range m.GetLabel() {
				name := strings.ToLower(strings.TrimSpace(lp.GetName()))
				if _, bad := forbidden[name]; bad {
					return fmt.Errorf("metrics: metric %q exposes forbidden high-cardinality label %q", mf.GetName(), lp.GetName())
				}
			}
		}
	}
	return nil
}
