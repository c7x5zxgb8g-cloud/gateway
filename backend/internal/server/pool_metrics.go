package server

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/crypto"
	"github.com/Wei-Shaw/sub2api/internal/pkg/metrics"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
)

const (
	defaultPoolMetricsCollectInterval = 30 * time.Second
	defaultPoolMetricsQueryTimeout    = 5 * time.Second

	poolAccountsSnapshotQuery = `SELECT platform, COALESCE(NULLIF(extra->>'tier',''), NULLIF(extra->>'plan_type',''), 'unknown') AS tier, lifecycle_state, COUNT(*) FROM accounts WHERE deleted_at IS NULL GROUP BY 1, 2, 3`

	gptDegradedAccountsSnapshotQuery = `SELECT COALESCE(NULLIF(credentials->>'plan_type',''), 'unknown') AS plan_type, COUNT(*) FROM accounts WHERE deleted_at IS NULL AND platform = 'openai' AND extra->'gpt_degradation'->>'state' = 'degraded' GROUP BY 1`
)

// RegisterPoolMetricsHooks wires all process-wide low-cardinality observability
// hooks to pm. Passing nil clears all registered hooks.
func RegisterPoolMetricsHooks(pm *metrics.PoolMetrics) {
	if pm == nil {
		service.SetDirectEgressBlockedHook(nil)
		service.SetUpstreamClientPoolSizeHook(nil)
		service.SetUpstreamClientEvictionReasonHook(nil)
		service.SetUpstreamClientEvictedHook(nil)
		service.SetAccountFSMTransitionHook(nil)
		service.SetAccountBanEventHook(nil)
		service.SetASNBreakerOpenHook(nil)
		crypto.SetCredentialCryptoErrorHook(nil)
		service.SetUpstreamRequestDurationHook(nil)
		service.SetGPTDegradationCheckHook(nil)
		service.SetGPTDegradedMigrationHook(nil)
		service.SetGPTDegradedAccountsSnapshotHook(nil)
		return
	}

	service.SetDirectEgressBlockedHook(pm.IncEgressBlockedDirect)
	service.SetUpstreamClientPoolSizeHook(pm.SetEgressClientPoolSize)
	service.SetUpstreamClientEvictionReasonHook(pm.IncEgressClientEvictions)
	service.SetUpstreamClientEvictedHook(func(_ int64, evicted int) {
		pm.IncEgressClientEvictions(service.UpstreamClientEvictionReasonAccountEvicted, evicted)
	})
	service.SetAccountFSMTransitionHook(pm.IncAccountFSMTransition)
	service.SetAccountBanEventHook(pm.IncAccountBanEvent)
	service.SetASNBreakerOpenHook(pm.SetProxyASNBreakerOpen)
	crypto.SetCredentialCryptoErrorHook(pm.IncCredentialCryptoError)
	service.SetUpstreamRequestDurationHook(pm.ObserveUpstreamRequestDuration)
	service.SetGPTDegradationCheckHook(pm.IncGPTDegradationCheck)
	service.SetGPTDegradedMigrationHook(pm.IncGPTDegradedMigration)
	service.SetGPTDegradedAccountsSnapshotHook(pm.SetGPTDegradedAccountsSnapshot)
}

// PoolMetricsCollector periodically aggregates non-deleted account counts by
// (platform, tier, lifecycle_state) and updates low-cardinality Prometheus
// pool account gauges.
type PoolMetricsCollector struct {
	db           *sql.DB
	metrics      *metrics.PoolMetrics
	interval     time.Duration
	queryTimeout time.Duration

	mu      sync.Mutex
	cancel  context.CancelFunc
	done    chan struct{}
	started bool
}

// NewPoolMetricsCollector constructs a periodic account pool metrics collector.
func NewPoolMetricsCollector(db *sql.DB, pm *metrics.PoolMetrics, interval time.Duration) *PoolMetricsCollector {
	if pm == nil {
		pm = metrics.DefaultPoolMetrics()
	}
	if interval <= 0 {
		interval = defaultPoolMetricsCollectInterval
	}
	return &PoolMetricsCollector{
		db:           db,
		metrics:      pm,
		interval:     interval,
		queryTimeout: defaultPoolMetricsQueryTimeout,
	}
}

// CollectOnce runs a single lightweight aggregate query against accounts and
// refreshes sub2api_pool_accounts_total and sub2api_pool_healthy_ratio.
func (c *PoolMetricsCollector) CollectOnce(ctx context.Context) error {
	if c == nil || c.metrics == nil {
		return nil
	}
	if c.db == nil {
		return errors.New("pool metrics collector: nil db")
	}
	if ctx == nil {
		ctx = context.Background()
	}

	rows, err := c.db.QueryContext(ctx, poolAccountsSnapshotQuery)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()

	counts := make(map[metrics.PoolAccountKey]int)
	for rows.Next() {
		var (
			platform       sql.NullString
			tier           sql.NullString
			lifecycleState sql.NullString
			count          int
		)
		if scanErr := rows.Scan(&platform, &tier, &lifecycleState, &count); scanErr != nil {
			return scanErr
		}
		key := metrics.PoolAccountKey{
			Platform:       platform.String,
			Tier:           tier.String,
			LifecycleState: lifecycleState.String,
		}
		counts[key] += count
	}
	if err := rows.Err(); err != nil {
		return err
	}

	c.metrics.SetPoolAccountsSnapshot(counts)
	c.collectGPTDegradedAccounts(ctx)
	return nil
}

func (c *PoolMetricsCollector) collectGPTDegradedAccounts(ctx context.Context) {
	rows, err := c.db.QueryContext(ctx, gptDegradedAccountsSnapshotQuery)
	if err != nil {
		slog.Debug("gpt degraded accounts metrics snapshot skipped", "error", err)
		return
	}
	defer func() { _ = rows.Close() }()

	counts := make(map[string]int)
	for rows.Next() {
		var (
			planType sql.NullString
			count    int
		)
		if scanErr := rows.Scan(&planType, &count); scanErr != nil {
			slog.Warn("gpt degraded accounts metrics scan failed", "error", scanErr)
			return
		}
		counts[planType.String] += count
	}
	if err := rows.Err(); err != nil {
		slog.Warn("gpt degraded accounts metrics rows error", "error", err)
		return
	}

	c.metrics.SetGPTDegradedAccountsSnapshot(counts)
}

// Start begins periodic background collection. Safe to call multiple times.
func (c *PoolMetricsCollector) Start(ctx context.Context) {
	if c == nil || c.db == nil || c.metrics == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}

	c.mu.Lock()
	if c.started {
		c.mu.Unlock()
		return
	}
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	c.cancel = cancel
	c.done = done
	c.started = true
	c.mu.Unlock()

	go func() {
		defer close(done)

		c.collectWithTimeout(runCtx)

		ticker := time.NewTicker(c.interval)
		defer ticker.Stop()

		for {
			select {
			case <-runCtx.Done():
				return
			case <-ticker.C:
				c.collectWithTimeout(runCtx)
			}
		}
	}()
}

func (c *PoolMetricsCollector) collectWithTimeout(parent context.Context) {
	timeout := c.queryTimeout
	if timeout <= 0 {
		timeout = defaultPoolMetricsQueryTimeout
	}
	qCtx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()

	if err := c.CollectOnce(qCtx); err != nil && !errors.Is(err, context.Canceled) && parent.Err() == nil {
		slog.Warn("pool metrics collection failed", "error", err)
	}
}

// Stop halts background collection and waits for the collector goroutine to exit.
// Safe to call multiple times or on a nil/unstarted collector.
func (c *PoolMetricsCollector) Stop() {
	if c == nil {
		return
	}
	c.mu.Lock()
	if !c.started {
		c.mu.Unlock()
		return
	}
	cancel := c.cancel
	done := c.done
	c.cancel = nil
	c.done = nil
	c.started = false
	c.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if done != nil {
		<-done
	}
}

// InternalMetricsServer wraps the dedicated internal HTTP server exposing
// /metrics when metrics.listen_addr is configured, keeping its Wire type
// distinct from the main API *http.Server.
type InternalMetricsServer struct {
	Server *http.Server
}

// Addr returns the listen address of the internal metrics server.
func (s *InternalMetricsServer) Addr() string {
	if s == nil || s.Server == nil {
		return ""
	}
	return s.Server.Addr
}

// ListenAndServe starts serving /metrics on the configured listen address.
func (s *InternalMetricsServer) ListenAndServe() error {
	if s == nil || s.Server == nil {
		return nil
	}
	return s.Server.ListenAndServe()
}

// Shutdown gracefully stops the internal metrics server.
func (s *InternalMetricsServer) Shutdown(ctx context.Context) error {
	if s == nil || s.Server == nil {
		return nil
	}
	return s.Server.Shutdown(ctx)
}

// RegisterMetricsRoute mounts GET /metrics directly on the Gin router when
// metrics are enabled and no separate internal listen_addr is configured.
func RegisterMetricsRoute(r *gin.Engine, cfg *config.Config, pm *metrics.PoolMetrics) {
	if r == nil || cfg == nil || !cfg.Metrics.Enabled {
		return
	}
	if strings.TrimSpace(cfg.Metrics.ListenAddr) != "" {
		return
	}
	if pm == nil {
		pm = metrics.DefaultPoolMetrics()
	}
	r.GET("/metrics", gin.WrapH(metrics.NewMetricsHandler(pm.Gatherer(), cfg.Metrics.Token)))
}

// ProvidePoolMetrics provides the process-wide PoolMetrics registry and wires
// all observability hooks when metrics are enabled.
func ProvidePoolMetrics(cfg *config.Config) *metrics.PoolMetrics {
	pm := metrics.DefaultPoolMetrics()
	if cfg != nil && !cfg.Metrics.Enabled {
		RegisterPoolMetricsHooks(nil)
		return pm
	}
	RegisterPoolMetricsHooks(pm)
	return pm
}

// ProvidePoolMetricsCollector provides the periodic DB account pool collector
// when metrics are enabled.
func ProvidePoolMetricsCollector(db *sql.DB, pm *metrics.PoolMetrics, cfg *config.Config) *PoolMetricsCollector {
	if cfg != nil && !cfg.Metrics.Enabled {
		return nil
	}
	return NewPoolMetricsCollector(db, pm, defaultPoolMetricsCollectInterval)
}

// ProvideInternalMetricsServer provides a dedicated internal /metrics HTTP
// server when metrics.enabled is true and metrics.listen_addr is non-empty.
func ProvideInternalMetricsServer(cfg *config.Config, pm *metrics.PoolMetrics) *InternalMetricsServer {
	if cfg == nil || !cfg.Metrics.Enabled {
		return nil
	}
	listenAddr := strings.TrimSpace(cfg.Metrics.ListenAddr)
	if listenAddr == "" {
		return nil
	}
	if pm == nil {
		pm = metrics.DefaultPoolMetrics()
	}
	return &InternalMetricsServer{
		Server: metrics.NewInternalMetricsServer(listenAddr, pm.Gatherer(), cfg.Metrics.Token),
	}
}
