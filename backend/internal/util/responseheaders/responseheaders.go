package responseheaders

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
)

// defaultAllowed 定义允许透传的响应头白名单
// 注意：以下头部由 Go HTTP 包自动处理，不应手动设置：
//   - content-length: 由 ResponseWriter 根据实际写入数据自动设置
//   - transfer-encoding: 由 HTTP 库根据需要自动添加/移除
//   - connection: 由 HTTP 库管理连接复用
var defaultAllowed = map[string]struct{}{
	"content-type":                   {},
	"content-encoding":               {},
	"content-language":               {},
	"cache-control":                  {},
	"etag":                           {},
	"last-modified":                  {},
	"expires":                        {},
	"vary":                           {},
	"date":                           {},
	"x-request-id":                   {},
	"x-ratelimit-limit-requests":     {},
	"x-ratelimit-limit-tokens":       {},
	"x-ratelimit-remaining-requests": {},
	"x-ratelimit-remaining-tokens":   {},
	"x-ratelimit-reset-requests":     {},
	"x-ratelimit-reset-tokens":       {},
	"retry-after":                    {},
	"location":                       {},
	"www-authenticate":               {},
	// Codex uses this response header to avoid estimating reasoning tokens a
	// second time when upstream usage already includes them.
	"x-reasoning-included": {},
}

// hopByHopHeaders 是跳过的 hop-by-hop 头部，这些头部由 HTTP 库自动处理
var hopByHopHeaders = map[string]struct{}{
	"content-length":    {},
	"transfer-encoding": {},
	"connection":        {},
}

// antigravityAlwaysStripExact 是 Antigravity 出口默认强制剥离的敏感/泄露响应头（精确匹配，小写）。
// 其中包含可能暴露上游 Google/代理拓扑的头部以及上游原始 x-request-id。
var antigravityAlwaysStripExact = map[string]struct{}{
	"alt-svc":          {},
	"server":           {},
	"via":              {},
	"set-cookie":       {},
	"www-authenticate": {},
	"location":         {},
	"x-request-id":     {},
}

// antigravityAlwaysStripPrefixes 是 Antigravity 出口默认强制剥离的响应头前缀（小写）。
var antigravityAlwaysStripPrefixes = []string{
	"x-goog-",
	"x-guploader-",
	"x-debug-",
}

type CompiledHeaderFilter struct {
	allowed             map[string]struct{}
	forceRemove         map[string]struct{}
	forceRemovePrefixes []string
	antigravityHardened bool
}

var (
	defaultCompiledHeaderFilter    = CompileHeaderFilter(config.ResponseHeaderConfig{})
	defaultAntigravityHeaderFilter = buildAntigravityHeaderFilter(defaultCompiledHeaderFilter)
)

func buildAntigravityHeaderFilter(base *CompiledHeaderFilter) *CompiledHeaderFilter {
	if base == nil {
		base = defaultCompiledHeaderFilter
	}
	allowed := make(map[string]struct{}, len(base.allowed))
	for k := range base.allowed {
		if _, strip := antigravityAlwaysStripExact[k]; strip {
			continue
		}
		if hasAnyPrefix(k, antigravityAlwaysStripPrefixes) {
			continue
		}
		allowed[k] = struct{}{}
	}

	forceRemove := make(map[string]struct{}, len(base.forceRemove)+len(antigravityAlwaysStripExact))
	for k := range base.forceRemove {
		forceRemove[k] = struct{}{}
	}
	for k := range antigravityAlwaysStripExact {
		forceRemove[k] = struct{}{}
	}

	prefixes := make([]string, 0, len(base.forceRemovePrefixes)+len(antigravityAlwaysStripPrefixes))
	prefixes = append(prefixes, base.forceRemovePrefixes...)
	for _, p := range antigravityAlwaysStripPrefixes {
		if !containsString(prefixes, p) {
			prefixes = append(prefixes, p)
		}
	}

	return &CompiledHeaderFilter{
		allowed:             allowed,
		forceRemove:         forceRemove,
		forceRemovePrefixes: prefixes,
		antigravityHardened: true,
	}
}

func hasAnyPrefix(s string, prefixes []string) bool {
	for _, p := range prefixes {
		if strings.HasPrefix(s, p) {
			return true
		}
	}
	return false
}

func containsString(slice []string, target string) bool {
	for _, item := range slice {
		if item == target {
			return true
		}
	}
	return false
}

// DefaultAntigravityHeaderFilter 返回 Antigravity 专用的默认响应头过滤器：
// 剥离 x-goog-* / x-guploader-* / x-debug-* / alt-svc / server / via /
// set-cookie / www-authenticate / location 以及上游原始 x-request-id。
func DefaultAntigravityHeaderFilter() *CompiledHeaderFilter {
	return defaultAntigravityHeaderFilter
}

// WrapAntigravityHeaderFilter 在任意过滤器（允许为 nil）上叠加 Antigravity 强制剥离规则。
// 若过滤器已加固则直接复用，零额外分配。
func WrapAntigravityHeaderFilter(base *CompiledHeaderFilter) *CompiledHeaderFilter {
	if base == nil {
		return defaultAntigravityHeaderFilter
	}
	if base.antigravityHardened {
		return base
	}
	return buildAntigravityHeaderFilter(base)
}

// GenerateGatewayTraceID 生成网关侧唯一 Trace ID（格式：req_<32位十六进制>）。
func GenerateGatewayTraceID() string {
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err == nil {
		return "req_" + hex.EncodeToString(buf[:])
	}
	return fmt.Sprintf("req_%x", time.Now().UnixNano())
}

func CompileHeaderFilter(cfg config.ResponseHeaderConfig) *CompiledHeaderFilter {
	allowed := make(map[string]struct{}, len(defaultAllowed)+len(cfg.AdditionalAllowed))
	for key := range defaultAllowed {
		allowed[key] = struct{}{}
	}
	// 关闭时只使用默认白名单，additional/force_remove 不生效
	if cfg.Enabled {
		for _, key := range cfg.AdditionalAllowed {
			normalized := strings.ToLower(strings.TrimSpace(key))
			if normalized == "" {
				continue
			}
			allowed[normalized] = struct{}{}
		}
	}

	forceRemove := map[string]struct{}{}
	if cfg.Enabled {
		forceRemove = make(map[string]struct{}, len(cfg.ForceRemove))
		for _, key := range cfg.ForceRemove {
			normalized := strings.ToLower(strings.TrimSpace(key))
			if normalized == "" {
				continue
			}
			forceRemove[normalized] = struct{}{}
		}
	}

	return &CompiledHeaderFilter{
		allowed:     allowed,
		forceRemove: forceRemove,
	}
}

func FilterHeaders(src http.Header, filter *CompiledHeaderFilter) http.Header {
	if filter == nil {
		filter = defaultCompiledHeaderFilter
	}

	filtered := make(http.Header, len(src))
	for key, values := range src {
		lower := strings.ToLower(key)
		if _, blocked := filter.forceRemove[lower]; blocked {
			continue
		}
		if hasAnyPrefix(lower, filter.forceRemovePrefixes) {
			continue
		}
		if _, ok := filter.allowed[lower]; !ok {
			continue
		}
		// 跳过 hop-by-hop 头部，这些由 HTTP 库自动处理
		if _, isHopByHop := hopByHopHeaders[lower]; isHopByHop {
			continue
		}
		for _, value := range values {
			filtered.Add(key, value)
		}
	}
	return filtered
}

func WriteFilteredHeaders(dst http.Header, src http.Header, filter *CompiledHeaderFilter) {
	if dst == nil {
		return
	}
	filtered := FilterHeaders(src, filter)
	for key, values := range filtered {
		for _, value := range values {
			dst.Add(key, value)
		}
	}
}

// WriteFilteredHeadersWithTraceID 将经 Antigravity 规则过滤后的上游响应头写入 dst，
// 并使用网关侧 Trace ID 覆盖出站 X-Request-Id（绝不透传上游原始 x-request-id）。
// 若 traceID 为空，会优先复用 dst 中已由网关设置的 X-Request-Id（且不等于上游原始值），
// 否则自动生成新的网关 Trace ID。返回最终写入的 Trace ID。
func WriteFilteredHeadersWithTraceID(dst http.Header, src http.Header, filter *CompiledHeaderFilter, traceID string) string {
	if dst == nil {
		return ""
	}
	upstreamReqID := ""
	if src != nil {
		upstreamReqID = strings.TrimSpace(src.Get("X-Request-Id"))
	}

	WriteFilteredHeaders(dst, src, WrapAntigravityHeaderFilter(filter))

	resolved := strings.TrimSpace(traceID)
	if resolved == "" {
		existing := strings.TrimSpace(dst.Get("X-Request-Id"))
		if existing != "" && (upstreamReqID == "" || existing != upstreamReqID) {
			resolved = existing
		}
	}
	if resolved == "" || (upstreamReqID != "" && resolved == upstreamReqID) {
		resolved = GenerateGatewayTraceID()
	}
	dst.Set("X-Request-Id", resolved)
	return resolved
}
