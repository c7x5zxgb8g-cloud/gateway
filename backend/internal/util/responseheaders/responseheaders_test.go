package responseheaders

import (
	"net/http"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/config"
)

func TestFilterHeadersDisabledUsesDefaultAllowlist(t *testing.T) {
	src := http.Header{}
	src.Add("Content-Type", "application/json")
	src.Add("X-Request-Id", "req-123")
	src.Add("X-Test", "ok")
	src.Add("Connection", "keep-alive")
	src.Add("Content-Length", "123")

	cfg := config.ResponseHeaderConfig{
		Enabled:     false,
		ForceRemove: []string{"x-request-id"},
	}

	filtered := FilterHeaders(src, CompileHeaderFilter(cfg))
	if filtered.Get("Content-Type") != "application/json" {
		t.Fatalf("expected Content-Type passthrough, got %q", filtered.Get("Content-Type"))
	}
	if filtered.Get("X-Request-Id") != "req-123" {
		t.Fatalf("expected X-Request-Id allowed, got %q", filtered.Get("X-Request-Id"))
	}
	if filtered.Get("X-Test") != "" {
		t.Fatalf("expected X-Test removed, got %q", filtered.Get("X-Test"))
	}
	if filtered.Get("Connection") != "" {
		t.Fatalf("expected Connection to be removed, got %q", filtered.Get("Connection"))
	}
	if filtered.Get("Content-Length") != "" {
		t.Fatalf("expected Content-Length to be removed, got %q", filtered.Get("Content-Length"))
	}
}

func TestFilterHeadersAllowsReasoningIncludedByDefault(t *testing.T) {
	src := http.Header{}
	src.Set("X-Reasoning-Included", "1")

	filtered := FilterHeaders(src, CompileHeaderFilter(config.ResponseHeaderConfig{}))
	if got := filtered.Get("X-Reasoning-Included"); got != "1" {
		t.Fatalf("expected X-Reasoning-Included passthrough, got %q", got)
	}
}

func TestFilterHeadersForceRemoveOverridesReasoningIncluded(t *testing.T) {
	src := http.Header{}
	src.Set("X-Reasoning-Included", "1")

	filtered := FilterHeaders(src, CompileHeaderFilter(config.ResponseHeaderConfig{
		Enabled:     true,
		ForceRemove: []string{"x-reasoning-included"},
	}))
	if got := filtered.Get("X-Reasoning-Included"); got != "" {
		t.Fatalf("expected X-Reasoning-Included removal, got %q", got)
	}
}

func TestFilterHeadersEnabledUsesAllowlist(t *testing.T) {
	src := http.Header{}
	src.Add("Content-Type", "application/json")
	src.Add("X-Extra", "ok")
	src.Add("X-Remove", "nope")
	src.Add("X-Blocked", "nope")

	cfg := config.ResponseHeaderConfig{
		Enabled:           true,
		AdditionalAllowed: []string{"x-extra"},
		ForceRemove:       []string{"x-remove"},
	}

	filtered := FilterHeaders(src, CompileHeaderFilter(cfg))
	if filtered.Get("Content-Type") != "application/json" {
		t.Fatalf("expected Content-Type allowed, got %q", filtered.Get("Content-Type"))
	}
	if filtered.Get("X-Extra") != "ok" {
		t.Fatalf("expected X-Extra allowed, got %q", filtered.Get("X-Extra"))
	}
	if filtered.Get("X-Remove") != "" {
		t.Fatalf("expected X-Remove removed, got %q", filtered.Get("X-Remove"))
	}
	if filtered.Get("X-Blocked") != "" {
		t.Fatalf("expected X-Blocked removed, got %q", filtered.Get("X-Blocked"))
	}
}

func TestDefaultAntigravityHeaderFilterStripsLeakingHeaders(t *testing.T) {
	src := http.Header{}
	// Must be stripped
	src.Add("X-Goog-Api-Client", "gl-go/1.23")
	src.Add("X-Goog-Safety-Rating", "low")
	src.Add("X-Guploader-Uploadid", "AB2345")
	src.Add("X-Debug-Tracking-Id", "dbg-999")
	src.Add("Alt-Svc", `h3=":443"; ma=2592000`)
	src.Add("Server", "ESF")
	src.Add("Via", "1.1 google")
	src.Add("Set-Cookie", "SID=secret; HttpOnly")
	src.Add("Www-Authenticate", `Bearer realm="google"`)
	src.Add("Location", "https://cloudcode-pa.googleapis.com/v1internal")
	src.Add("X-Request-Id", "google-upstream-req-123")
	// Safe headers allowed
	src.Add("Content-Type", "application/json")
	src.Add("Cache-Control", "no-store")
	src.Add("X-Ratelimit-Remaining-Requests", "42")
	src.Add("Retry-After", "5")

	filtered := FilterHeaders(src, DefaultAntigravityHeaderFilter())
	stripped := []string{
		"X-Goog-Api-Client",
		"X-Goog-Safety-Rating",
		"X-Guploader-Uploadid",
		"X-Debug-Tracking-Id",
		"Alt-Svc",
		"Server",
		"Via",
		"Set-Cookie",
		"Www-Authenticate",
		"Location",
		"X-Request-Id",
	}
	for _, h := range stripped {
		if got := filtered.Get(h); got != "" {
			t.Fatalf("expected %s to be stripped, got %q", h, got)
		}
	}

	if got := filtered.Get("Content-Type"); got != "application/json" {
		t.Fatalf("expected Content-Type preserved, got %q", got)
	}
	if got := filtered.Get("Cache-Control"); got != "no-store" {
		t.Fatalf("expected Cache-Control preserved, got %q", got)
	}
	if got := filtered.Get("X-Ratelimit-Remaining-Requests"); got != "42" {
		t.Fatalf("expected X-Ratelimit-Remaining-Requests preserved, got %q", got)
	}
	if got := filtered.Get("Retry-After"); got != "5" {
		t.Fatalf("expected Retry-After preserved, got %q", got)
	}
}

func TestWrapAntigravityHeaderFilterOverridesPermissiveConfig(t *testing.T) {
	base := CompileHeaderFilter(config.ResponseHeaderConfig{
		Enabled: true,
		AdditionalAllowed: []string{
			"x-goog-leak",
			"x-guploader-custom",
			"x-debug-info",
			"server",
			"alt-svc",
			"via",
			"set-cookie",
			"www-authenticate",
			"location",
			"x-request-id",
			"x-custom-safe",
		},
		ForceRemove: []string{"etag"},
	})
	wrapped := WrapAntigravityHeaderFilter(base)

	src := http.Header{}
	src.Set("X-Goog-Leak", "secret")
	src.Set("X-Guploader-Custom", "secret")
	src.Set("X-Debug-Info", "secret")
	src.Set("Server", "ESF")
	src.Set("Alt-Svc", "h3")
	src.Set("Via", "1.1 google")
	src.Set("Set-Cookie", "a=b")
	src.Set("Www-Authenticate", "Bearer")
	src.Set("Location", "https://example.com")
	src.Set("X-Request-Id", "upstream-id")
	src.Set("Etag", "v1")
	src.Set("X-Custom-Safe", "ok")

	filtered := FilterHeaders(src, wrapped)
	for _, h := range []string{
		"X-Goog-Leak", "X-Guploader-Custom", "X-Debug-Info",
		"Server", "Alt-Svc", "Via", "Set-Cookie",
		"Www-Authenticate", "Location", "X-Request-Id", "Etag",
	} {
		if got := filtered.Get(h); got != "" {
			t.Fatalf("expected %s to be stripped, got %q", h, got)
		}
	}
	if got := filtered.Get("X-Custom-Safe"); got != "ok" {
		t.Fatalf("expected safe AdditionalAllowed header preserved, got %q", got)
	}
}

func TestWriteFilteredHeadersWithTraceID(t *testing.T) {
	t.Run("generates gateway trace id when none exists and filter is nil", func(t *testing.T) {
		dst := http.Header{}
		src := http.Header{
			"Content-Type":      []string{"application/json"},
			"X-Request-Id":      []string{"google-raw-req-1"},
			"X-Goog-Api-Client": []string{"gl-go/1.23"},
			"Server":            []string{"ESF"},
		}
		traceID := WriteFilteredHeadersWithTraceID(dst, src, nil, "")
		if !strings.HasPrefix(traceID, "req_") || len(traceID) < 16 {
			t.Fatalf("expected generated req_ trace ID, got %q", traceID)
		}
		if got := dst.Get("X-Request-Id"); got != traceID || got == "google-raw-req-1" {
			t.Fatalf("expected outbound X-Request-Id=%q, got %q", traceID, got)
		}
		if dst.Get("X-Goog-Api-Client") != "" || dst.Get("Server") != "" {
			t.Fatalf("expected leaking headers stripped, dst=%v", dst)
		}
		if dst.Get("Content-Type") != "application/json" {
			t.Fatalf("expected Content-Type preserved, got %q", dst.Get("Content-Type"))
		}
	})

	t.Run("uses explicit gateway trace id", func(t *testing.T) {
		dst := http.Header{}
		src := http.Header{
			"X-Request-Id": []string{"google-raw-req-2"},
		}
		traceID := WriteFilteredHeadersWithTraceID(dst, src, nil, "gw-trace-abc")
		if traceID != "gw-trace-abc" || dst.Get("X-Request-Id") != "gw-trace-abc" {
			t.Fatalf("expected gw-trace-abc, got traceID=%q header=%q", traceID, dst.Get("X-Request-Id"))
		}
	})

	t.Run("preserves existing middleware header when distinct from upstream", func(t *testing.T) {
		dst := http.Header{"X-Request-Id": []string{"mw-trace-777"}}
		src := http.Header{"X-Request-Id": []string{"google-raw-req-3"}}
		traceID := WriteFilteredHeadersWithTraceID(dst, src, nil, "")
		if traceID != "mw-trace-777" || dst.Get("X-Request-Id") != "mw-trace-777" {
			t.Fatalf("expected mw-trace-777 preserved, got traceID=%q header=%q", traceID, dst.Get("X-Request-Id"))
		}
	})

	t.Run("replaces trace id if it collides with upstream request id", func(t *testing.T) {
		dst := http.Header{"X-Request-Id": []string{"google-raw-req-4"}}
		src := http.Header{"X-Request-Id": []string{"google-raw-req-4"}}
		traceID := WriteFilteredHeadersWithTraceID(dst, src, nil, "google-raw-req-4")
		if traceID == "google-raw-req-4" || !strings.HasPrefix(traceID, "req_") {
			t.Fatalf("expected fresh generated trace ID on collision, got %q", traceID)
		}
		if dst.Get("X-Request-Id") != traceID {
			t.Fatalf("expected header %q, got %q", traceID, dst.Get("X-Request-Id"))
		}
	})
}
