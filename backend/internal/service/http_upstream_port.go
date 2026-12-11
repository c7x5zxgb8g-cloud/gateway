package service

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/tlsfingerprint"
)

const (
	// UpstreamClientEvictionReasonLimitReached indicates a client was evicted
	// (or creation rejected) because the pool reached max_upstream_clients.
	UpstreamClientEvictionReasonLimitReached = "limit_reached"
	// UpstreamClientEvictionReasonIdleEvicted indicates a client was evicted
	// after exceeding client_idle_ttl_seconds without in-flight requests.
	UpstreamClientEvictionReasonIdleEvicted = "idle_evicted"
	// UpstreamClientEvictionReasonAccountEvicted indicates a client was
	// explicitly evicted for an account (e.g. proxy change or account cleanup).
	UpstreamClientEvictionReasonAccountEvicted = "account_evicted"
)

// ErrDirectEgressBlocked is returned when a request marked with
// WithStrictProxyRequired attempts to egress without a configured proxy URL.
var ErrDirectEgressBlocked = errors.New("direct egress blocked: strict proxy required for this platform")

type strictProxyRequiredContextKey struct{}
type egressCallerContextKey struct{}

type egressCallerInfo struct {
	platform string
	caller   string
}

var (
	directEgressBlockedHook          atomic.Pointer[func(platform, caller string)]
	upstreamClientEvictedHook        atomic.Pointer[func(accountID int64, evicted int)]
	upstreamClientPoolSizeHook       atomic.Pointer[func(isolationMode string, size int)]
	upstreamClientEvictionReasonHook atomic.Pointer[func(reason string, delta int)]
	upstreamRequestDurationHook      atomic.Pointer[func(platform, modelBucket string, statusCode int, d time.Duration)]
)

// WithStrictProxyRequired marks ctx so that HTTPUpstream.Do and DoWithTLS
// fail closed with ErrDirectEgressBlocked if proxyURL is empty, and force
// account_proxy connection pool isolation.
func WithStrictProxyRequired(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, strictProxyRequiredContextKey{}, true)
}

// IsStrictProxyRequired reports whether ctx requires strict proxy egress.
func IsStrictProxyRequired(ctx context.Context) bool {
	return ctx != nil && ctx.Value(strictProxyRequiredContextKey{}) == true
}

// WithEgressCaller attaches platform and caller metadata to ctx for egress
// observability (e.g. direct-egress-blocked counters).
func WithEgressCaller(ctx context.Context, platform, caller string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, egressCallerContextKey{}, egressCallerInfo{
		platform: platform,
		caller:   caller,
	})
}

// EgressCallerFromContext returns the platform and caller metadata stored in ctx,
// defaulting to ("unknown", "unknown") when unset.
func EgressCallerFromContext(ctx context.Context) (platform, caller string) {
	if ctx != nil {
		if info, ok := ctx.Value(egressCallerContextKey{}).(egressCallerInfo); ok {
			platform = info.platform
			caller = info.caller
		}
	}
	if platform == "" {
		platform = "unknown"
	}
	if caller == "" {
		caller = "unknown"
	}
	return platform, caller
}

// SetDirectEgressBlockedHook registers an optional callback invoked whenever
// direct egress is blocked by strict proxy enforcement. Passing nil clears it.
func SetDirectEgressBlockedHook(fn func(platform, caller string)) {
	if fn == nil {
		directEgressBlockedHook.Store(nil)
		return
	}
	directEgressBlockedHook.Store(&fn)
}

// NotifyDirectEgressBlocked invokes the registered direct-egress-blocked hook if any.
func NotifyDirectEgressBlocked(ctx context.Context) {
	if fnPtr := directEgressBlockedHook.Load(); fnPtr != nil && *fnPtr != nil {
		platform, caller := EgressCallerFromContext(ctx)
		(*fnPtr)(platform, caller)
	}
}

// SetUpstreamClientEvictedHook registers an optional callback invoked whenever
// EvictAccountClient removes cached upstream clients for an account. Passing nil clears it.
func SetUpstreamClientEvictedHook(fn func(accountID int64, evicted int)) {
	if fn == nil {
		upstreamClientEvictedHook.Store(nil)
		return
	}
	upstreamClientEvictedHook.Store(&fn)
}

// NotifyUpstreamClientEvicted invokes the registered client-eviction hook if any.
func NotifyUpstreamClientEvicted(accountID int64, evicted int) {
	if fnPtr := upstreamClientEvictedHook.Load(); fnPtr != nil && *fnPtr != nil {
		(*fnPtr)(accountID, evicted)
	}
}

// SetUpstreamClientPoolSizeHook registers an optional callback invoked whenever
// the cached egress HTTP client pool size changes for an isolation mode.
// Passing nil clears it.
func SetUpstreamClientPoolSizeHook(fn func(isolationMode string, size int)) {
	if fn == nil {
		upstreamClientPoolSizeHook.Store(nil)
		return
	}
	f := fn
	upstreamClientPoolSizeHook.Store(&f)
}

// NotifyUpstreamClientPoolSize invokes the registered pool-size hook if any.
func NotifyUpstreamClientPoolSize(isolationMode string, size int) {
	if fnPtr := upstreamClientPoolSizeHook.Load(); fnPtr != nil && *fnPtr != nil {
		(*fnPtr)(isolationMode, size)
	}
}

// SetUpstreamClientEvictionReasonHook registers an optional callback invoked
// whenever egress HTTP clients are evicted or rejected due to pool limits/idle TTL.
// Passing nil clears it.
func SetUpstreamClientEvictionReasonHook(fn func(reason string, delta int)) {
	if fn == nil {
		upstreamClientEvictionReasonHook.Store(nil)
		return
	}
	f := fn
	upstreamClientEvictionReasonHook.Store(&f)
}

// NotifyUpstreamClientEvictionReason invokes the registered eviction-reason hook if any.
func NotifyUpstreamClientEvictionReason(reason string, delta int) {
	if delta <= 0 {
		return
	}
	if fnPtr := upstreamClientEvictionReasonHook.Load(); fnPtr != nil && *fnPtr != nil {
		(*fnPtr)(reason, delta)
	}
}

// SetUpstreamRequestDurationHook registers an optional callback invoked after
// each upstream gateway attempt to observe request latency with low-cardinality
// labels (platform, model_bucket, status_class). Passing nil clears it.
func SetUpstreamRequestDurationHook(fn func(platform, modelBucket string, statusCode int, d time.Duration)) {
	if fn == nil {
		upstreamRequestDurationHook.Store(nil)
		return
	}
	f := fn
	upstreamRequestDurationHook.Store(&f)
}

// NotifyUpstreamRequestDuration invokes the registered upstream-request-duration hook if any.
func NotifyUpstreamRequestDuration(platform, modelBucket string, statusCode int, d time.Duration) {
	if fnPtr := upstreamRequestDurationHook.Load(); fnPtr != nil && *fnPtr != nil {
		(*fnPtr)(platform, modelBucket, statusCode, d)
	}
}

// UpstreamClientEvictor is an optional narrow interface implemented by HTTPUpstream
// implementations that support evicting cached account connection pools (e.g. on proxy change).
type UpstreamClientEvictor interface {
	EvictAccountClient(accountID int64)
}

// HTTPUpstream 上游 HTTP 请求接口
// 用于向上游 API（Claude、OpenAI、Gemini 等）发送请求
type HTTPUpstream interface {
	// Do 执行 HTTP 请求（不启用 TLS 指纹）
	Do(req *http.Request, proxyURL string, accountID int64, accountConcurrency int) (*http.Response, error)

	// DoWithTLS 执行带 TLS 指纹伪装的 HTTP 请求
	//
	// profile 参数:
	//   - nil: 不启用 TLS 指纹，行为与 Do 方法相同
	//   - non-nil: 使用指定的 Profile 进行 TLS 指纹伪装
	//
	// Profile 由调用方通过 TLSFingerprintProfileService 解析后传入，
	// 支持按账号绑定的数据库 profile 或内置默认 profile。
	DoWithTLS(req *http.Request, proxyURL string, accountID int64, accountConcurrency int, profile *tlsfingerprint.Profile) (*http.Response, error)
}
