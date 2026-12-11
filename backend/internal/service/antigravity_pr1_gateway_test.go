//go:build unit

package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/antigravity"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

// extractTopLevelJSONKeys returns the exact ordered list of top-level keys in a JSON object.
func extractTopLevelJSONKeys(t *testing.T, raw []byte) []string {
	t.Helper()
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	tok, err := dec.Token()
	require.NoError(t, err)
	require.Equal(t, json.Delim('{'), tok)

	var keys []string
	for dec.More() {
		keyTok, err := dec.Token()
		require.NoError(t, err)
		key, ok := keyTok.(string)
		require.True(t, ok)
		keys = append(keys, key)
		var discard json.RawMessage
		require.NoError(t, dec.Decode(&discard))
	}
	return keys
}

func TestAntigravityPR1_OrderedEnvelopesAndExtraPreservation(t *testing.T) {
	// Deliberately scrambled input key order + unknown extra fields.
	scrambled := []byte(`{
		"zCustomTail": 42,
		"sessionId": "sess-1",
		"generationConfig": {"temperature": 0.2},
		"labels": {"env": "prod"},
		"toolConfig": {"functionCallingConfig": {"mode": "AUTO"}},
		"aCustomExtra": "keep-me",
		"tools": [{"functionDeclarations": [{"name": "ping", "parameters": {"type": "object", "additionalProperties": false}}]}],
		"contents": [{"role": "user", "parts": [{"text": "hello"}]}]
	}`)

	t.Run("injectIdentityPatchToGeminiRequest preserves canonical order and Extra", func(t *testing.T) {
		injected, err := injectIdentityPatchToGeminiRequest(scrambled)
		require.NoError(t, err)

		keys := extractTopLevelJSONKeys(t, injected)
		require.Equal(t, []string{
			"contents",
			"systemInstruction",
			"tools",
			"toolConfig",
			"labels",
			"generationConfig",
			"sessionId",
			"zCustomTail",
			"aCustomExtra",
		}, keys)
		require.Equal(t, int64(42), gjson.GetBytes(injected, "zCustomTail").Int())
		require.Equal(t, "keep-me", gjson.GetBytes(injected, "aCustomExtra").String())
		require.Contains(t, gjson.GetBytes(injected, "systemInstruction.parts.0.text").String(), "You are Antigravity")

		// Idempotent on second pass and preserves exact key order.
		again, err := injectIdentityPatchToGeminiRequest(injected)
		require.NoError(t, err)
		require.Equal(t, string(injected), string(again))
	})

	t.Run("cleanGeminiRequest preserves canonical order and Extra", func(t *testing.T) {
		cleaned, err := cleanGeminiRequestWithContext(context.Background(), scrambled)
		require.NoError(t, err)

		keys := extractTopLevelJSONKeys(t, cleaned)
		require.Equal(t, []string{
			"contents",
			"tools",
			"toolConfig",
			"labels",
			"generationConfig",
			"sessionId",
			"zCustomTail",
			"aCustomExtra",
		}, keys)
		require.False(t, gjson.GetBytes(cleaned, "tools.0.functionDeclarations.0.parameters.additionalProperties").Exists())
		require.Equal(t, int64(42), gjson.GetBytes(cleaned, "zCustomTail").Int())
		require.Equal(t, "keep-me", gjson.GetBytes(cleaned, "aCustomExtra").String())
	})

	t.Run("wrapV1InternalRequest uses OrderedV1InternalEnvelope and ProtocolSpec requestType", func(t *testing.T) {
		svc := &AntigravityGatewayService{}

		wrapped, err := svc.wrapV1InternalRequestWithContext(context.Background(), "proj-123", "gemini-3-flash", scrambled)
		require.NoError(t, err)

		outerKeys := extractTopLevelJSONKeys(t, wrapped)
		require.Equal(t, []string{
			"project",
			"requestId",
			"model",
			"userAgent",
			"requestType",
			"request",
		}, outerKeys)
		require.Equal(t, "proj-123", gjson.GetBytes(wrapped, "project").String())
		require.Equal(t, "gemini-3-flash", gjson.GetBytes(wrapped, "model").String())
		require.Equal(t, "antigravity", gjson.GetBytes(wrapped, "userAgent").String())
		require.Equal(t, "agent", gjson.GetBytes(wrapped, "requestType").String())

		innerRaw := []byte(gjson.GetBytes(wrapped, "request").Raw)
		innerKeys := extractTopLevelJSONKeys(t, innerRaw)
		require.Equal(t, []string{
			"contents",
			"tools",
			"toolConfig",
			"labels",
			"generationConfig",
			"sessionId",
			"zCustomTail",
			"aCustomExtra",
		}, innerKeys)

		// Override DefaultRequestType via ProtocolSpec resolver.
		antigravity.SetProtocolSpecResolver(func(context.Context) *antigravity.ProtocolSpec {
			spec := antigravity.DefaultProtocolSpec()
			spec.ClientIdentity.DefaultRequestType = "cli_agent"
			return spec
		})
		defer antigravity.SetProtocolSpecResolver(nil)

		customWrapped, err := svc.wrapV1InternalRequestWithContext(context.Background(), "proj-123", "gemini-3-flash", scrambled)
		require.NoError(t, err)
		require.Equal(t, "cli_agent", gjson.GetBytes(customWrapped, "requestType").String())
	})
}

func TestAntigravityPR1_ToolSlicingToggleInCleanGeminiRequest(t *testing.T) {
	defer antigravity.SetProtocolSpecResolver(nil)

	body := []byte(`{
		"contents": [{"role": "user", "parts": [{"text": "call tools"}]}],
		"tools": [{
			"functionDeclarations": [
				{"name": "read_file", "parameters": {"type": "object", "additionalProperties": false, "properties": {"path": {"type": "string"}}}},
				{"name": "write_file", "parameters": {"type": "object", "additionalProperties": false, "properties": {"path": {"type": "string"}}}}
			]
		}]
	}`)

	t.Run("enabled by default splits multi-function declarations into single-function tool elements", func(t *testing.T) {
		antigravity.SetProtocolSpecResolver(nil)

		out, err := cleanGeminiRequestWithContext(context.Background(), body)
		require.NoError(t, err)

		tools := gjson.GetBytes(out, "tools").Array()
		require.Len(t, tools, 2)
		require.Len(t, tools[0].Get("functionDeclarations").Array(), 1)
		require.Equal(t, "read_file", tools[0].Get("functionDeclarations.0.name").String())
		require.False(t, tools[0].Get("functionDeclarations.0.parameters.additionalProperties").Exists())
		require.Len(t, tools[1].Get("functionDeclarations").Array(), 1)
		require.Equal(t, "write_file", tools[1].Get("functionDeclarations.0.name").String())
		require.False(t, tools[1].Get("functionDeclarations.0.parameters.additionalProperties").Exists())
	})

	t.Run("disabled via ProtocolSpec keeps single multi-function tool element", func(t *testing.T) {
		antigravity.SetProtocolSpecResolver(func(context.Context) *antigravity.ProtocolSpec {
			spec := antigravity.DefaultProtocolSpec()
			spec.ThinkingWire.SliceToolDeclarations = false
			return spec
		})

		out, err := cleanGeminiRequestWithContext(context.Background(), body)
		require.NoError(t, err)

		tools := gjson.GetBytes(out, "tools").Array()
		require.Len(t, tools, 1)
		require.Len(t, tools[0].Get("functionDeclarations").Array(), 2)
		require.Equal(t, "read_file", tools[0].Get("functionDeclarations.0.name").String())
		require.Equal(t, "write_file", tools[0].Get("functionDeclarations.1.name").String())
	})
}

func TestAntigravityPR1_ThinkingVariantAndXHighWire100(t *testing.T) {
	defer antigravity.SetProtocolSpecResolver(nil)

	t.Run("VariantSuffixes recognizes -xhigh and -minimal", func(t *testing.T) {
		require.True(t, hasGeminiThinkingVariantSuffix("gemini-3.8-flash-xhigh"))
		require.True(t, hasGeminiThinkingVariantSuffix("gemini-3.8-flash-minimal"))
		require.False(t, hasGeminiThinkingVariantSuffix("gemini-3.8-flash"))
	})

	t.Run("geminiThinkingLevelFromBody decodes string xhigh and integer 100", func(t *testing.T) {
		require.Equal(t, "xhigh", geminiThinkingLevelFromBody([]byte(`{"generationConfig":{"thinkingConfig":{"thinkingLevel":"xhigh"}}}`)))
		require.Equal(t, "xhigh", geminiThinkingLevelFromBody([]byte(`{"generationConfig":{"thinkingConfig":{"thinkingLevel":"XHIGH"}}}`)))
		require.Equal(t, "xhigh", geminiThinkingLevelFromBody([]byte(`{"generationConfig":{"thinkingConfig":{"thinkingLevel":100}}}`)))
		require.Equal(t, "minimal", geminiThinkingLevelFromBody([]byte(`{"generationConfig":{"thinkingConfig":{"thinkingLevel":"minimal"}}}`)))
	})

	t.Run("resolveGeminiThinkingVariant picks -xhigh when available and degrades to -high otherwise", func(t *testing.T) {
		withXHigh := newAntigravityAccountWithMapping(map[string]string{
			"gemini-3.8-flash-xhigh": "gemini-3.8-flash-xhigh",
			"gemini-3.8-flash-high":  "gemini-3.8-flash-high",
		})
		got, matched := resolveGeminiThinkingVariant(withXHigh, "gemini-3.8-flash", []byte(`{"generationConfig":{"thinkingConfig":{"thinkingLevel":100}}}`))
		require.True(t, matched)
		require.Equal(t, "gemini-3.8-flash-xhigh", got)

		withoutXHigh := newAntigravityAccountWithMapping(map[string]string{
			"gemini-3.8-flash-high": "gemini-3.8-flash-high",
		})
		got, matched = resolveGeminiThinkingVariant(withoutXHigh, "gemini-3.8-flash", []byte(`{"generationConfig":{"thinkingConfig":{"thinkingLevel":"xhigh"}}}`))
		require.True(t, matched)
		require.Equal(t, "gemini-3.8-flash-high", got)
	})

	t.Run("explicit xhigh thinkingLevel serializes as JSON integer 100", func(t *testing.T) {
		body := []byte(`{"contents":[{"role":"user","parts":[{"text":"hi"}]}],"generationConfig":{"thinkingConfig":{"includeThoughts":true,"thinkingLevel":"xhigh"}}}`)
		out, err := cleanGeminiRequestWithContext(context.Background(), body)
		require.NoError(t, err)

		level := gjson.GetBytes(out, "generationConfig.thinkingConfig.thinkingLevel")
		require.Equal(t, gjson.Number, level.Type, "expected JSON number 100, got raw=%s", level.Raw)
		require.Equal(t, "100", level.Raw)
		require.NotContains(t, string(out), `"xhigh"`)
	})

	t.Run("-xhigh variant suffix injects wire JSON integer 100 when thinkingLevel unset", func(t *testing.T) {
		body := []byte(`{"contents":[{"role":"user","parts":[{"text":"hi"}]}]}`)
		out, err := applyGeminiThinkingVariantWire(context.Background(), body, "gemini-4-carbon-xhigh")
		require.NoError(t, err)

		level := gjson.GetBytes(out, "generationConfig.thinkingConfig.thinkingLevel")
		require.Equal(t, gjson.Number, level.Type, "expected JSON number 100, got raw=%s", level.Raw)
		require.Equal(t, "100", level.Raw)
	})
}

func TestAntigravityPR1_ProtocolSpecEndpointResolution(t *testing.T) {
	defer antigravity.SetProtocolSpecResolver(nil)

	t.Setenv(antigravityForwardBaseURLEnv, "")
	t.Setenv(antigravityForwardBaseURLCompatEnv, "")
	t.Setenv(antigravityBaseURLCompatEnv, "")

	freeAccount := &Account{Credentials: map[string]any{"plan_type": "free"}}
	paidAccount := &Account{Credentials: map[string]any{"plan_type": "pro"}}

	antigravity.SetProtocolSpecResolver(func(context.Context) *antigravity.ProtocolSpec {
		spec := antigravity.DefaultProtocolSpec()
		spec.Endpoints.ProdURL = "https://spec-prod.example.com"
		spec.Endpoints.DailyURL = "https://spec-daily.example.com"
		spec.Endpoints.SandboxURL = "https://spec-sandbox.example.com"
		spec.Endpoints.DefaultMode = antigravity.ProtocolEndpointModeAutoByTier
		spec.Endpoints.FallbackOrder = []string{"daily", "prod", "sandbox"}
		return spec
	})

	t.Run("auto_by_tier routes free to spec ProdURL and paid to spec DailyURL with FallbackOrder", func(t *testing.T) {
		require.Equal(t, "https://spec-prod.example.com", resolveAntigravityForwardBaseURLWithContext(context.Background(), freeAccount))
		require.Equal(t, "https://spec-daily.example.com", resolveAntigravityForwardBaseURLWithContext(context.Background(), paidAccount))
		require.Equal(t, []string{
			"https://spec-prod.example.com",
			"https://spec-daily.example.com",
			"https://spec-sandbox.example.com",
		}, resolveAntigravityForwardBaseURLsWithContext(context.Background(), freeAccount))
	})

	t.Run("ProtocolSpec DefaultMode daily overrides auto_by_tier for free account", func(t *testing.T) {
		antigravity.SetProtocolSpecResolver(func(context.Context) *antigravity.ProtocolSpec {
			spec := antigravity.DefaultProtocolSpec()
			spec.Endpoints.ProdURL = "https://spec-prod.example.com"
			spec.Endpoints.DailyURL = "https://spec-daily.example.com"
			spec.Endpoints.SandboxURL = "https://spec-sandbox.example.com"
			spec.Endpoints.DefaultMode = antigravity.ProtocolEndpointModeDaily
			return spec
		})
		require.Equal(t, "https://spec-daily.example.com", resolveAntigravityForwardBaseURLWithContext(context.Background(), freeAccount))
	})

	t.Run("env overrides beat ProtocolSpec", func(t *testing.T) {
		t.Run("ANTIGRAVITY_FORWARD_BASE_URL direct URL", func(t *testing.T) {
			t.Setenv(antigravityForwardBaseURLCompatEnv, "https://env-forward.example.com/")
			require.Equal(t, "https://env-forward.example.com", resolveAntigravityForwardBaseURLWithContext(context.Background(), paidAccount))
		})
		t.Run("ANTIGRAVITY_BASE_URL direct URL", func(t *testing.T) {
			t.Setenv(antigravityBaseURLCompatEnv, "https://env-base.example.com/")
			require.Equal(t, "https://env-base.example.com", resolveAntigravityForwardBaseURLWithContext(context.Background(), paidAccount))
		})
		t.Run("ANTIGRAVITY_FORWARD_BASE_URL sandbox mode uses spec SandboxURL", func(t *testing.T) {
			t.Setenv(antigravityForwardBaseURLCompatEnv, "sandbox")
			require.Equal(t, "https://spec-sandbox.example.com", resolveAntigravityForwardBaseURLWithContext(context.Background(), freeAccount))
		})
	})
}

func TestAntigravityPR1_GeminiStreamingDelayedCommitEmptyStop(t *testing.T) {
	gin.SetMode(gin.TestMode)

	t.Run("pre-commit empty STOP returns retryable UpstreamFailoverError without writing 200", func(t *testing.T) {
		svc := newAntigravityTestService(&config.Config{
			Gateway: config.GatewayConfig{MaxLineSize: defaultMaxLineSize},
		})
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		c.Request = httptest.NewRequest(http.MethodPost, "/v1beta/models/gemini-3-flash:streamGenerateContent", nil)

		// Thinking-only frame followed by STOP with no visible text/tool/inlineData.
		stream := strings.Join([]string{
			`data: {"response":{"candidates":[{"content":{"role":"model","parts":[{"text":"hmm","thought":true}]}}]}}`,
			``,
			`data: {"response":{"candidates":[{"content":{"role":"model","parts":[{"text":""}]},"finishReason":"STOP"}]}}`,
			``,
		}, "\n")
		resp := &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(stream))}

		res, err := svc.handleGeminiStreamingResponse(c, resp, time.Now())
		require.Nil(t, res)
		require.Error(t, err)

		var failoverErr *UpstreamFailoverError
		require.ErrorAs(t, err, &failoverErr)
		require.Equal(t, http.StatusBadGateway, failoverErr.StatusCode)
		require.True(t, failoverErr.RetryableOnSameAccount)
		require.False(t, IsResponseCommitted(c), "response must not be marked committed before visible content")
		require.False(t, c.Writer.Written(), "no HTTP status/body should be written on pre-commit empty STOP")
		require.Empty(t, rec.Body.String())
	})

	t.Run("pre-commit MALFORMED_FUNCTION_CALL without visible content returns retryable UpstreamFailoverError", func(t *testing.T) {
		svc := newAntigravityTestService(&config.Config{
			Gateway: config.GatewayConfig{MaxLineSize: defaultMaxLineSize},
		})
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		c.Request = httptest.NewRequest(http.MethodPost, "/v1beta/models/gemini-3-flash:streamGenerateContent", nil)

		stream := `data: {"response":{"candidates":[{"finishReason":"MALFORMED_FUNCTION_CALL"}]}}` + "\n\n"
		resp := &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(stream))}

		res, err := svc.handleGeminiStreamingResponse(c, resp, time.Now())
		require.Nil(t, res)
		var failoverErr *UpstreamFailoverError
		require.ErrorAs(t, err, &failoverErr)
		require.True(t, failoverErr.RetryableOnSameAccount)
		require.False(t, c.Writer.Written())
	})

	t.Run("post-commit empty STOP writes SSE error event and marks sticky unbind", func(t *testing.T) {
		svc := newAntigravityTestService(&config.Config{
			Gateway: config.GatewayConfig{MaxLineSize: defaultMaxLineSize},
		})
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		c.Request = httptest.NewRequest(http.MethodPost, "/v1beta/models/gemini-3-flash:streamGenerateContent", nil)

		// Simulate headers/keepalive already committed prior to empty STOP.
		MarkResponseCommitted(c)
		c.Header("Content-Type", "text/event-stream; charset=utf-8")
		c.Status(http.StatusOK)
		_, _ = c.Writer.Write([]byte(":\n\n"))

		stream := `data: {"response":{"candidates":[{"finishReason":"STOP"}]}}` + "\n\n"
		resp := &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(stream))}

		res, err := svc.handleGeminiStreamingResponse(c, resp, time.Now())
		require.NotNil(t, res)
		require.Error(t, err)
		require.True(t, IsAntigravityCompatCommittedNoContent(err), "must trigger sticky-session unbind path")
		require.True(t, errors.Is(err, antigravity.ErrEmptyStopWithoutContent))
		require.Contains(t, rec.Body.String(), "event: error")
	})

	t.Run("promptBlocked is not flagged as empty STOP", func(t *testing.T) {
		svc := newAntigravityTestService(&config.Config{
			Gateway: config.GatewayConfig{MaxLineSize: defaultMaxLineSize},
		})
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		c.Request = httptest.NewRequest(http.MethodPost, "/v1beta/models/gemini-3-flash:streamGenerateContent", nil)

		stream := `data: {"response":{"promptFeedback":{"blockReason":"SAFETY"},"candidates":[{"finishReason":"STOP"}]}}` + "\n\n"
		resp := &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(stream))}

		res, err := svc.handleGeminiStreamingResponse(c, resp, time.Now())
		require.NoError(t, err)
		require.NotNil(t, res)
		require.Equal(t, http.StatusOK, rec.Code)
		require.Contains(t, rec.Body.String(), `"blockReason":"SAFETY"`)
		require.NotContains(t, rec.Body.String(), "event: error")
	})

	t.Run("normal streams with text, functionCall, and inlineData commit 200 and stream normally", func(t *testing.T) {
		cases := []struct {
			name    string
			frames  string
			wantSub string
		}{
			{
				name: "thinking then text flushes buffered frames in order",
				frames: strings.Join([]string{
					`data: {"response":{"candidates":[{"content":{"role":"model","parts":[{"text":"plan","thought":true}]}}]}}`,
					``,
					`data: {"response":{"candidates":[{"content":{"role":"model","parts":[{"text":"final answer"}]},"finishReason":"STOP"}]}}`,
					``,
				}, "\n"),
				wantSub: `"text":"final answer"`,
			},
			{
				name:    "functionCall",
				frames:  `data: {"response":{"candidates":[{"content":{"role":"model","parts":[{"functionCall":{"name":"get_weather","args":{"city":"NYC"}}}]},"finishReason":"STOP"}]}}` + "\n\n",
				wantSub: `"functionCall"`,
			},
			{
				name:    "inlineData",
				frames:  `data: {"response":{"candidates":[{"content":{"role":"model","parts":[{"inlineData":{"mimeType":"image/png","data":"iVBORw0KGgo="}}]},"finishReason":"STOP"}]}}` + "\n\n",
				wantSub: `"inlineData"`,
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				svc := newAntigravityTestService(&config.Config{
					Gateway: config.GatewayConfig{MaxLineSize: defaultMaxLineSize},
				})
				rec := httptest.NewRecorder()
				c, _ := gin.CreateTestContext(rec)
				c.Request = httptest.NewRequest(http.MethodPost, "/v1beta/models/gemini-3-flash:streamGenerateContent", nil)
				resp := &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(tc.frames))}

				res, err := svc.handleGeminiStreamingResponse(c, resp, time.Now())
				require.NoError(t, err)
				require.NotNil(t, res)
				require.True(t, IsResponseCommitted(c))
				require.Equal(t, http.StatusOK, rec.Code)
				require.Contains(t, rec.Body.String(), tc.wantSub)
				require.NotContains(t, rec.Body.String(), "event: error")
			})
		}
	})

	t.Run("Claude streaming empty STOP pre-commit returns retryable UpstreamFailoverError", func(t *testing.T) {
		svc := newAntigravityTestService(&config.Config{
			Gateway: config.GatewayConfig{MaxLineSize: defaultMaxLineSize},
		})
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)

		stream := fmt.Sprintf("data: %s\n\n", `{"response":{"candidates":[{"content":{"role":"model","parts":[{"text":"internal thought","thought":true}]},"finishReason":"STOP"}]}}`)
		resp := &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(stream))}

		res, err := svc.handleClaudeStreamingResponse(c, resp, time.Now(), "claude-sonnet-4-6")
		require.Nil(t, res)
		var failoverErr *UpstreamFailoverError
		require.ErrorAs(t, err, &failoverErr)
		require.Equal(t, http.StatusBadGateway, failoverErr.StatusCode)
		require.True(t, failoverErr.RetryableOnSameAccount)
		require.False(t, c.Writer.Written())
	})

	t.Run("Claude non-streaming empty STOP returns retryable UpstreamFailoverError", func(t *testing.T) {
		svc := newAntigravityTestService(&config.Config{
			Gateway: config.GatewayConfig{MaxLineSize: defaultMaxLineSize},
		})
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)

		stream := `data: {"response":{"candidates":[{"content":{"role":"model","parts":[{"text":"only thought","thought":true}]},"finishReason":"STOP"}]}}` + "\n\n"
		resp := &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(stream))}

		res, err := svc.handleClaudeStreamToNonStreaming(c, resp, time.Now(), "claude-sonnet-4-6")
		require.Nil(t, res)
		var failoverErr *UpstreamFailoverError
		require.ErrorAs(t, err, &failoverErr)
		require.Equal(t, http.StatusBadGateway, failoverErr.StatusCode)
		require.True(t, failoverErr.RetryableOnSameAccount)
	})
}
