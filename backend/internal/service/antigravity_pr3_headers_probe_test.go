//go:build unit

package service

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/Wei-Shaw/sub2api/internal/util/responseheaders"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func pr3LeakingUpstreamHeaders(contentType string) http.Header {
	h := http.Header{}
	if contentType != "" {
		h.Set("Content-Type", contentType)
	}
	// Leaking upstream headers that must ALWAYS be stripped
	h.Set("X-Goog-Api-Client", "gl-go/1.23 gdcl/1.0")
	h.Set("X-Goog-Safety-Rating", "negligible")
	h.Set("X-Guploader-Uploadid", "AEnB2Uq-secret-upload")
	h.Set("X-Debug-Tracking-Id", "google-debug-789")
	h.Set("Alt-Svc", `h3=":443"; ma=2592000`)
	h.Set("Server", "ESF")
	h.Set("Via", "1.1 google")
	h.Set("Set-Cookie", "SID=google-secret-cookie; HttpOnly")
	h.Set("Www-Authenticate", `Bearer realm="https://accounts.google.com"`)
	h.Set("Location", "https://cloudcode-pa.googleapis.com/v1internal:streamGenerateContent")
	h.Set("X-Request-Id", "google-raw-upstream-req-999")
	// Safe headers that should pass through
	h.Set("X-Ratelimit-Remaining-Requests", "77")
	h.Set("Retry-After", "12")
	h.Set("X-Custom-Safe", "allowed-when-configured")
	return h
}

func assertPR3LeakingHeadersStripped(t *testing.T, got http.Header, expectedTraceID string) {
	t.Helper()
	forbidden := []string{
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
	}
	for _, key := range forbidden {
		require.Empty(t, got.Get(key), "header %s must be stripped from client response", key)
	}

	outReqID := got.Get("X-Request-Id")
	require.NotEmpty(t, outReqID, "outbound X-Request-Id must be present")
	require.NotEqual(t, "google-raw-upstream-req-999", outReqID, "must never forward raw upstream X-Request-Id")
	if expectedTraceID != "" {
		require.Equal(t, expectedTraceID, outReqID)
	} else {
		require.True(t, strings.HasPrefix(outReqID, "req_"), "expected gateway-generated req_ trace ID, got %q", outReqID)
	}
	require.Equal(t, "77", got.Get("X-Ratelimit-Remaining-Requests"))
	require.Equal(t, "12", got.Get("Retry-After"))
}

func newPR3TestOAuthAccount(id int64) *Account {
	return &Account{
		ID:          id,
		Name:        "ag-pr3-test",
		Platform:    PlatformAntigravity,
		Type:        AccountTypeOAuth,
		Status:      StatusActive,
		Concurrency: 2,
		Credentials: map[string]any{
			"access_token": "valid-oauth-token",
			"project_id":   "proj-pr3-test",
			"expires_at":   time.Now().Add(time.Hour).Format(time.RFC3339),
		},
	}
}

func newPR3GatewayService(upstream HTTPUpstream) *AntigravityGatewayService {
	cfg := &config.Config{
		Gateway: config.GatewayConfig{
			MaxLineSize: defaultMaxLineSize,
		},
	}
	return &AntigravityGatewayService{
		settingService: NewSettingService(&antigravitySettingRepoStub{}, cfg),
		tokenProvider:  &AntigravityTokenProvider{},
		httpUpstream:   upstream,
	}
}

func newPR3GinContext(method, path string, body []byte, ctxTraceID string) (*gin.Context, *httptest.ResponseRecorder) {
	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	req := httptest.NewRequest(method, path, bytes.NewReader(body))
	if ctxTraceID != "" {
		req = req.WithContext(context.WithValue(req.Context(), ctxkey.RequestID, ctxTraceID))
	}
	c.Request = req
	return c, recorder
}

func TestAntigravityPR3_WriteFilteredResponseHeadersHelper(t *testing.T) {
	svc := &AntigravityGatewayService{} // nil responseHeaderFilter -> fail-safe default
	dst := http.Header{}
	src := pr3LeakingUpstreamHeaders("application/json")

	svc.writeFilteredResponseHeaders(dst, src)
	assertPR3LeakingHeadersStripped(t, dst, "")
	require.Equal(t, "application/json", dst.Get("Content-Type"))
	require.Empty(t, dst.Get("X-Custom-Safe"))

	// Permissive custom filter via SetResponseHeaderFilter must still strip all leaking headers
	permissive := responseheaders.CompileHeaderFilter(config.ResponseHeaderConfig{
		Enabled: true,
		AdditionalAllowed: []string{
			"x-goog-api-client",
			"x-guploader-uploadid",
			"x-debug-tracking-id",
			"server",
			"alt-svc",
			"via",
			"set-cookie",
			"www-authenticate",
			"location",
			"x-request-id",
			"x-custom-safe",
		},
	})
	svc.SetResponseHeaderFilter(permissive)
	dst2 := http.Header{}
	svc.writeFilteredResponseHeaders(dst2, src)
	assertPR3LeakingHeadersStripped(t, dst2, "")
	require.Equal(t, "allowed-when-configured", dst2.Get("X-Custom-Safe"))
}

func TestAntigravityPR3_GeminiResponseHeaderFiltering(t *testing.T) {
	gin.SetMode(gin.TestMode)
	sseBody := "data: {\"response\":{\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"hello gemini\"}]},\"finishReason\":\"STOP\"}],\"usageMetadata\":{\"promptTokenCount\":5,\"candidatesTokenCount\":2}}}\n\n"
	reqBody := []byte(`{"contents":[{"role":"user","parts":[{"text":"hi"}]}]}`)

	tests := []struct {
		name              string
		stream            bool
		statusCode        int
		upstreamBody      string
		ctxTraceID        string
		expectContentType string
		expectErr         bool
	}{
		{
			name:              "streaming success",
			stream:            true,
			statusCode:        http.StatusOK,
			upstreamBody:      sseBody,
			ctxTraceID:        "gw-gemini-stream-1",
			expectContentType: "text/event-stream",
		},
		{
			name:              "non-streaming success preserves application/json",
			stream:            false,
			statusCode:        http.StatusOK,
			upstreamBody:      sseBody,
			ctxTraceID:        "",
			expectContentType: "application/json",
		},
		{
			name:              "error 400 exit strips headers and sets gateway trace id",
			stream:            false,
			statusCode:        http.StatusBadRequest,
			upstreamBody:      `{"error":{"code":400,"message":"Invalid argument","status":"INVALID_ARGUMENT"}}`,
			ctxTraceID:        "gw-gemini-err-1",
			expectContentType: "application/json",
			expectErr:         true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			upstream := &httpUpstreamStub{
				resp: &http.Response{
					StatusCode: tt.statusCode,
					Header:     pr3LeakingUpstreamHeaders("text/event-stream"),
					Body:       io.NopCloser(strings.NewReader(tt.upstreamBody)),
				},
			}
			svc := newPR3GatewayService(upstream)
			c, recorder := newPR3GinContext(http.MethodPost, "/v1beta/models/gemini-2.5-flash:generateContent", reqBody, tt.ctxTraceID)
			action := "generateContent"
			if tt.stream {
				action = "streamGenerateContent"
			}

			_, err := svc.ForwardGemini(c.Request.Context(), c, newPR3TestOAuthAccount(10), "gemini-2.5-flash", action, tt.stream, reqBody, false)
			if tt.expectErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			assertPR3LeakingHeadersStripped(t, recorder.Header(), tt.ctxTraceID)
			require.Contains(t, recorder.Header().Get("Content-Type"), tt.expectContentType)
		})
	}
}

func TestAntigravityPR3_ClaudeResponseHeaderFiltering(t *testing.T) {
	gin.SetMode(gin.TestMode)
	sseBody := "data: {\"response\":{\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"hello claude\"}]},\"finishReason\":\"STOP\"}],\"usageMetadata\":{\"promptTokenCount\":6,\"candidatesTokenCount\":3}}}\n\n"

	tests := []struct {
		name              string
		stream            bool
		statusCode        int
		upstreamBody      string
		ctxTraceID        string
		expectContentType string
		expectErr         bool
	}{
		{
			name:              "streaming success",
			stream:            true,
			statusCode:        http.StatusOK,
			upstreamBody:      sseBody,
			ctxTraceID:        "gw-claude-stream-1",
			expectContentType: "text/event-stream",
		},
		{
			name:              "non-streaming success preserves application/json",
			stream:            false,
			statusCode:        http.StatusOK,
			upstreamBody:      sseBody,
			ctxTraceID:        "",
			expectContentType: "application/json",
		},
		{
			name:              "error 400 exit strips headers and sets gateway trace id",
			stream:            false,
			statusCode:        http.StatusBadRequest,
			upstreamBody:      `{"error":{"message":"invalid parameter"}}`,
			ctxTraceID:        "gw-claude-err-1",
			expectContentType: "application/json",
			expectErr:         true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reqBody, err := json.Marshal(map[string]any{
				"model":      "claude-sonnet-4-5",
				"max_tokens": 64,
				"stream":     tt.stream,
				"messages":   []map[string]any{{"role": "user", "content": "hi"}},
			})
			require.NoError(t, err)

			upstream := &httpUpstreamStub{
				resp: &http.Response{
					StatusCode: tt.statusCode,
					Header:     pr3LeakingUpstreamHeaders("text/event-stream"),
					Body:       io.NopCloser(strings.NewReader(tt.upstreamBody)),
				},
			}
			svc := newPR3GatewayService(upstream)
			c, recorder := newPR3GinContext(http.MethodPost, "/v1/messages", reqBody, tt.ctxTraceID)

			_, err = svc.Forward(c.Request.Context(), c, newPR3TestOAuthAccount(11), reqBody, false)
			if tt.expectErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			assertPR3LeakingHeadersStripped(t, recorder.Header(), tt.ctxTraceID)
			require.Contains(t, recorder.Header().Get("Content-Type"), tt.expectContentType)
		})
	}
}

func TestAntigravityPR3_CompatResponseHeaderFiltering(t *testing.T) {
	gin.SetMode(gin.TestMode)
	sseBody := "data: {\"response\":{\"responseId\":\"resp_pr3\",\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"hello compat\"}]},\"finishReason\":\"STOP\"}],\"usageMetadata\":{\"promptTokenCount\":7,\"candidatesTokenCount\":4}}}\n\n"

	tests := []struct {
		name              string
		path              string
		body              string
		statusCode        int
		upstreamBody      string
		ctxTraceID        string
		expectContentType string
		expectErr         bool
		call              func(*AntigravityGatewayService, context.Context, *gin.Context, *Account, []byte) (*ForwardResult, error)
	}{
		{
			name:              "chat completions streaming",
			path:              "/v1/chat/completions",
			body:              `{"model":"claude-sonnet-4-5","stream":true,"messages":[{"role":"user","content":"hi"}]}`,
			statusCode:        http.StatusOK,
			upstreamBody:      sseBody,
			ctxTraceID:        "gw-compat-cc-stream",
			expectContentType: "text/event-stream",
			call: func(s *AntigravityGatewayService, ctx context.Context, c *gin.Context, a *Account, b []byte) (*ForwardResult, error) {
				return s.ForwardAsChatCompletions(ctx, c, a, b, nil)
			},
		},
		{
			name:              "chat completions non-streaming",
			path:              "/v1/chat/completions",
			body:              `{"model":"claude-sonnet-4-5","stream":false,"messages":[{"role":"user","content":"hi"}]}`,
			statusCode:        http.StatusOK,
			upstreamBody:      sseBody,
			ctxTraceID:        "",
			expectContentType: "application/json",
			call: func(s *AntigravityGatewayService, ctx context.Context, c *gin.Context, a *Account, b []byte) (*ForwardResult, error) {
				return s.ForwardAsChatCompletions(ctx, c, a, b, nil)
			},
		},
		{
			name:              "responses non-streaming",
			path:              "/v1/responses",
			body:              `{"model":"claude-sonnet-4-5","stream":false,"input":"hi"}`,
			statusCode:        http.StatusOK,
			upstreamBody:      sseBody,
			ctxTraceID:        "gw-compat-resp-nonstream",
			expectContentType: "application/json",
			call: func(s *AntigravityGatewayService, ctx context.Context, c *gin.Context, a *Account, b []byte) (*ForwardResult, error) {
				return s.ForwardAsResponses(ctx, c, a, b, nil)
			},
		},
		{
			name:              "compat error 400",
			path:              "/v1/chat/completions",
			body:              `{"model":"claude-sonnet-4-5","messages":[{"role":"user","content":"hi"}]}`,
			statusCode:        http.StatusBadRequest,
			upstreamBody:      `{"error":{"message":"bad input"}}`,
			ctxTraceID:        "gw-compat-err",
			expectContentType: "application/json",
			expectErr:         true,
			call: func(s *AntigravityGatewayService, ctx context.Context, c *gin.Context, a *Account, b []byte) (*ForwardResult, error) {
				return s.ForwardAsChatCompletions(ctx, c, a, b, nil)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			upstream := &httpUpstreamStub{
				resp: &http.Response{
					StatusCode: tt.statusCode,
					Header:     pr3LeakingUpstreamHeaders("text/event-stream"),
					Body:       io.NopCloser(strings.NewReader(tt.upstreamBody)),
				},
			}
			svc := newPR3GatewayService(upstream)
			c, recorder := newPR3GinContext(http.MethodPost, tt.path, []byte(tt.body), tt.ctxTraceID)

			_, err := tt.call(svc, c.Request.Context(), c, newPR3TestOAuthAccount(12), []byte(tt.body))
			if tt.expectErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			assertPR3LeakingHeadersStripped(t, recorder.Header(), tt.ctxTraceID)
			require.Contains(t, recorder.Header().Get("Content-Type"), tt.expectContentType)
		})
	}
}

func TestAntigravityPR3_UpstreamResponseHeaderFiltering(t *testing.T) {
	gin.SetMode(gin.TestMode)

	upstreamAccount := &Account{
		ID:          13,
		Name:        "ag-upstream-pr3",
		Platform:    PlatformAntigravity,
		Type:        AccountTypeUpstream,
		Status:      StatusActive,
		Concurrency: 2,
		Credentials: map[string]any{
			"base_url": "https://upstream.example.com",
			"api_key":  "sk-upstream-test",
		},
	}

	tests := []struct {
		name              string
		stream            bool
		statusCode        int
		respContentType   string
		upstreamBody      string
		ctxTraceID        string
		expectContentType string
	}{
		{
			name:              "streaming success",
			stream:            true,
			statusCode:        http.StatusOK,
			respContentType:   "text/event-stream",
			upstreamBody:      "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":4}}}\n\nevent: message_delta\ndata: {\"type\":\"message_delta\",\"usage\":{\"output_tokens\":2}}\n\n",
			ctxTraceID:        "gw-upstream-stream",
			expectContentType: "text/event-stream",
		},
		{
			name:              "non-streaming success",
			stream:            false,
			statusCode:        http.StatusOK,
			respContentType:   "application/json",
			upstreamBody:      `{"id":"msg_1","type":"message","content":[{"type":"text","text":"ok"}],"usage":{"input_tokens":4,"output_tokens":2}}`,
			ctxTraceID:        "",
			expectContentType: "application/json",
		},
		{
			name:              "upstream error 400",
			stream:            false,
			statusCode:        http.StatusBadRequest,
			respContentType:   "application/json",
			upstreamBody:      `{"type":"error","error":{"type":"invalid_request_error","message":"bad"}}`,
			ctxTraceID:        "gw-upstream-err",
			expectContentType: "application/json",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reqBody, err := json.Marshal(map[string]any{
				"model":      "claude-sonnet-4-5",
				"max_tokens": 64,
				"stream":     tt.stream,
				"messages":   []map[string]any{{"role": "user", "content": "hi"}},
			})
			require.NoError(t, err)

			upstream := &httpUpstreamStub{
				resp: &http.Response{
					StatusCode: tt.statusCode,
					Header:     pr3LeakingUpstreamHeaders(tt.respContentType),
					Body:       io.NopCloser(strings.NewReader(tt.upstreamBody)),
				},
			}
			svc := newPR3GatewayService(upstream)
			c, recorder := newPR3GinContext(http.MethodPost, "/v1/messages", reqBody, tt.ctxTraceID)

			res, err := svc.ForwardUpstream(c.Request.Context(), c, upstreamAccount, reqBody)
			require.NoError(t, err)
			require.NotNil(t, res)
			assertPR3LeakingHeadersStripped(t, recorder.Header(), tt.ctxTraceID)
			require.Contains(t, recorder.Header().Get("Content-Type"), tt.expectContentType)
		})
	}
}

func TestAntigravityPR3_TestConnectionWithPromptThrottleAndNoBanProbe(t *testing.T) {
	var upstreamCalls atomic.Int32
	var bodyMu sync.Mutex
	var capturedBodies []string

	sseOK := func() *http.Response {
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
			Body: io.NopCloser(strings.NewReader(
				`data: {"response":{"candidates":[{"content":{"parts":[{"text":"pong"}]},"finishReason":"STOP"}]}}` + "\n\n",
			)),
		}
	}

	upstream := &pr2CapturingUpstream{
		handler: func(req *http.Request) (*http.Response, error) {
			upstreamCalls.Add(1)
			raw, _ := io.ReadAll(req.Body)
			bodyMu.Lock()
			capturedBodies = append(capturedBodies, string(raw))
			bodyMu.Unlock()
			return sseOK(), nil
		},
	}

	var clockMu sync.Mutex
	currentTime := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)

	svc := newPR3GatewayService(upstream)
	svc.nowFunc = func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return currentTime
	}

	acc1 := newPR3TestOAuthAccount(101)
	acc2 := newPR3TestOAuthAccount(202)

	// Invalid model fails locally and must NOT consume the throttle slot
	_, err := svc.TestConnectionWithPrompt(context.Background(), acc1, "unsupported-model-xyz", "hi")
	require.Error(t, err)
	require.NotErrorIs(t, err, ErrAntigravityTestConnectionThrottled)
	require.Equal(t, int32(0), upstreamCalls.Load())

	// 1st call for acc1 (Gemini model) succeeds
	res1, err := svc.TestConnectionWithPrompt(context.Background(), acc1, "gemini-2.5-flash", "hi")
	require.NoError(t, err)
	require.Equal(t, "pong", res1.Text)
	require.Equal(t, int32(1), upstreamCalls.Load())

	// 2nd call for acc1 within 5 minutes (+1m) is throttled without hitting upstream
	clockMu.Lock()
	currentTime = currentTime.Add(1 * time.Minute)
	clockMu.Unlock()
	_, err = svc.TestConnectionWithPrompt(context.Background(), acc1, "gemini-2.5-flash", "hi")
	require.ErrorIs(t, err, ErrAntigravityTestConnectionThrottled)
	require.Equal(t, int32(1), upstreamCalls.Load())

	// Call at +4m59s is still throttled
	clockMu.Lock()
	currentTime = currentTime.Add(3*time.Minute + 59*time.Second)
	clockMu.Unlock()
	_, err = svc.TestConnectionWithPrompt(context.Background(), acc1, "claude-sonnet-4-5", "hi")
	require.ErrorIs(t, err, ErrAntigravityTestConnectionThrottled)
	require.Equal(t, int32(1), upstreamCalls.Load())

	// Different account (acc2) within same 5m window IS allowed (Claude model)
	res2, err := svc.TestConnectionWithPrompt(context.Background(), acc2, "claude-sonnet-4-5", "hi")
	require.NoError(t, err)
	require.Equal(t, "pong", res2.Text)
	require.Equal(t, int32(2), upstreamCalls.Load())

	// After 5m elapsed for acc1 (+1s -> total +5m0s), acc1 is allowed again
	clockMu.Lock()
	currentTime = currentTime.Add(1 * time.Second)
	clockMu.Unlock()
	res3, err := svc.TestConnectionWithPrompt(context.Background(), acc1, "claude-sonnet-4-5", "hi")
	require.NoError(t, err)
	require.Equal(t, "pong", res3.Text)
	require.Equal(t, int32(3), upstreamCalls.Load())

	// Concurrent burst on a fresh account ID (each request loads its own *Account for ID 303):
	// exactly 1 hits upstream, rest throttled.
	const workers = 8
	var wg sync.WaitGroup
	var okCount atomic.Int32
	var throttledCount atomic.Int32
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, callErr := svc.TestConnectionWithPrompt(context.Background(), newPR3TestOAuthAccount(303), "gemini-2.5-flash", "hi")
			if callErr == nil {
				okCount.Add(1)
			} else if strings.Contains(callErr.Error(), ErrAntigravityTestConnectionThrottled.Error()) {
				throttledCount.Add(1)
			}
		}()
	}
	wg.Wait()
	require.Equal(t, int32(1), okCount.Load())
	require.Equal(t, int32(workers-1), throttledCount.Load())
	require.Equal(t, int32(4), upstreamCalls.Load())

	// Assert ZERO ban_probe_ fingerprint prefix in any captured request body (Gemini & Claude)
	bodyMu.Lock()
	defer bodyMu.Unlock()
	require.Len(t, capturedBodies, 4)
	for i, body := range capturedBodies {
		lower := strings.ToLower(body)
		require.NotContains(t, lower, "ban_probe", "request body %d must not contain ban_probe prefix", i)
		require.NotContains(t, lower, "ban-probe", "request body %d must not contain ban-probe prefix", i)
	}
}

func TestChannelMonitorValidate_AntigravityForbidsActiveProbe(t *testing.T) {
	require.NoError(t, validateProvider(MonitorProviderAntigravity))
	require.False(t, providerSupportsProbe(MonitorProviderAntigravity), "antigravity must never support active probing")

	require.ErrorIs(t, validateCheckMode(MonitorProviderAntigravity, MonitorCheckModeProbe), ErrChannelMonitorInvalidCheckMode)
	require.ErrorIs(t, validateCheckMode(MonitorProviderAntigravity, MonitorCheckModeQuotaProbe), ErrChannelMonitorInvalidCheckMode)
	require.ErrorIs(t, validateCheckMode(MonitorProviderAntigravity, ""), ErrChannelMonitorInvalidCheckMode)
	require.NoError(t, validateCheckMode(MonitorProviderAntigravity, MonitorCheckModeQuota))
}
