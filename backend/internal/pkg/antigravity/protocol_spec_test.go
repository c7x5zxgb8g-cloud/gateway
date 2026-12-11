//go:build unit

package antigravity

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDefaultProtocolSpecReturnsSafeCopy(t *testing.T) {
	spec1 := DefaultProtocolSpec()
	require.NotNil(t, spec1)
	require.NoError(t, ValidateProtocolSpec(spec1))

	require.Equal(t, "2.34.0", spec1.ClientIdentity.HubVersion)
	require.Equal(t, "1026637980", spec1.ClientIdentity.HubCL)
	require.Equal(t, "agent", spec1.ClientIdentity.DefaultRequestType)
	require.Equal(t, ProtocolEndpointModeAutoByTier, spec1.Endpoints.DefaultMode)
	require.Equal(t, "gemini-3-flash", spec1.Models.WebSearchFallbackModel)
	require.Equal(t, "gemini-3-flash", spec1.Models.FallbackModel)
	require.True(t, spec1.ThinkingWire.SliceToolDeclarations)

	// Mutate copy and ensure subsequent DefaultProtocolSpec is unaffected.
	spec1.Endpoints.ProdURL = "https://mutated.example"
	spec1.Endpoints.FallbackOrder[0] = "mutated"
	spec1.Models.DefaultMapping["gemini-2.5-flash"] = "mutated"
	spec1.Models.RetiredPatterns[0] = "mutated"
	spec1.ThinkingWire.LevelWireMap["high"] = json.RawMessage(`"MUTATED"`)
	spec1.ThinkingWire.SliceToolDeclarations = false

	spec2 := DefaultProtocolSpec()
	require.Equal(t, defaultProtocolProdURL, spec2.Endpoints.ProdURL)
	require.Equal(t, ProtocolEndpointModeDaily, spec2.Endpoints.FallbackOrder[0])
	require.Equal(t, "gemini-3-flash", spec2.Models.DefaultMapping["gemini-2.5-flash"])
	require.Equal(t, "gemini-2.5-pro*", spec2.Models.RetiredPatterns[0])
	require.Equal(t, `"HIGH"`, string(spec2.ThinkingWire.LevelWireMap["high"]))
	require.True(t, spec2.ThinkingWire.SliceToolDeclarations)
}

func TestNormalizeAndParseProtocolSpecJSON(t *testing.T) {
	t.Run("nil normalizes to default", func(t *testing.T) {
		spec := NormalizeProtocolSpec(nil)
		require.NoError(t, ValidateProtocolSpec(spec))
		require.Equal(t, "2.34.0", spec.ClientIdentity.HubVersion)
		require.True(t, spec.ThinkingWire.SliceToolDeclarations)
	})

	t.Run("partial json preserves slice_tool_declarations default true", func(t *testing.T) {
		spec, err := ParseProtocolSpecJSON([]byte(`{
			"endpoints": {"default_mode": "prod"},
			"client_identity": {"hub_version": "2.40.1"}
		}`))
		require.NoError(t, err)
		require.Equal(t, "prod", spec.Endpoints.DefaultMode)
		require.Equal(t, "2.40.1", spec.ClientIdentity.HubVersion)
		require.Equal(t, defaultProtocolProdURL, spec.Endpoints.ProdURL)
		require.True(t, spec.ThinkingWire.SliceToolDeclarations)
	})

	t.Run("explicit slice_tool_declarations false is preserved", func(t *testing.T) {
		spec, err := ParseProtocolSpecJSON([]byte(`{
			"thinking_wire": {"slice_tool_declarations": false}
		}`))
		require.NoError(t, err)
		require.False(t, spec.ThinkingWire.SliceToolDeclarations)
		// Default wire levels remain merged.
		v, ok := spec.ResolveThinkingWire("xhigh")
		require.True(t, ok)
		n, isInt := v.Int()
		require.True(t, isInt)
		require.Equal(t, 100, n)
	})

	t.Run("validation errors", func(t *testing.T) {
		require.Error(t, ValidateProtocolSpec(nil))

		badMode := DefaultProtocolSpec()
		badMode.Endpoints.DefaultMode = "invalid_mode"
		require.Error(t, ValidateProtocolSpec(badMode))

		badURL := DefaultProtocolSpec()
		badURL.Endpoints.ProdURL = "not-a-url"
		require.Error(t, ValidateProtocolSpec(badURL))

		badVersion := DefaultProtocolSpec()
		badVersion.ClientIdentity.HubVersion = "2.34"
		require.Error(t, ValidateProtocolSpec(badVersion))

		badUA := DefaultProtocolSpec()
		badUA.ClientIdentity.UATemplate = "antigravity/{version}\r\nX-Injected: 1"
		require.Error(t, ValidateProtocolSpec(badUA))

		badWire := DefaultProtocolSpec()
		badWire.ThinkingWire.LevelWireMap["xhigh"] = json.RawMessage(`{"nested":true}`)
		require.Error(t, ValidateProtocolSpec(badWire))
	})
}

func TestProtocolSpecHelpers(t *testing.T) {
	spec := DefaultProtocolSpec()

	t.Run("IsRetiredModel exempts image-gen models", func(t *testing.T) {
		require.True(t, spec.IsRetiredModel("gemini-2.5-pro"))
		require.True(t, spec.IsRetiredModel("gemini-2.5-pro-preview-06-05"))
		require.True(t, spec.IsRetiredModel("models/gemini-2.5-flash"))
		require.True(t, spec.IsRetiredModel("gemini-2.5-flash-lite"))
		require.True(t, spec.IsRetiredModel("gemini-2.5-flash-thinking"))

		require.False(t, spec.IsRetiredModel("gemini-2.5-flash-image"))
		require.False(t, spec.IsRetiredModel("gemini-2.5-flash-image-preview"))
		require.False(t, spec.IsRetiredModel("gemini-3.1-flash-image"))
		require.False(t, spec.IsRetiredModel("gemini-3-flash"))
		require.False(t, spec.IsRetiredModel("claude-sonnet-4-6"))
	})

	t.Run("ResolveThinkingWire string and int", func(t *testing.T) {
		for level, wantStr := range map[string]string{
			"minimal": "MINIMAL",
			"LOW":     "LOW",
			"medium":  "MEDIUM",
			"high":    "HIGH",
		} {
			val, ok := spec.ResolveThinkingWire(level)
			require.True(t, ok, "level %s", level)
			require.Equal(t, wantStr, val.String())
			_, isInt := val.Int()
			require.False(t, isInt)
		}

		xhigh, ok := spec.ResolveThinkingWire("xhigh")
		require.True(t, ok)
		require.Equal(t, "100", xhigh.String())
		require.Equal(t, json.RawMessage("100"), xhigh.Raw())
		n, isInt := xhigh.Int()
		require.True(t, isInt)
		require.Equal(t, 100, n)

		_, ok = spec.ResolveThinkingWire("unknown")
		require.False(t, ok)
	})

	t.Run("ResolveBaseURLs respects modes and fallback order", func(t *testing.T) {
		require.Equal(t, []string{defaultProtocolDailyURL, defaultProtocolProdURL}, spec.ResolveBaseURLs("daily"))
		require.Equal(t, []string{defaultProtocolProdURL, defaultProtocolDailyURL}, spec.ResolveBaseURLs("prod"))
		require.Equal(t, []string{defaultProtocolSandboxURL, defaultProtocolDailyURL, defaultProtocolProdURL}, spec.ResolveBaseURLs("sandbox"))
		require.Equal(t, []string{defaultProtocolDailyURL, defaultProtocolProdURL}, spec.ResolveBaseURLs("auto_by_tier"))
	})

	t.Run("ResolveUserAgent formats template", func(t *testing.T) {
		require.Equal(t, "antigravity/hub/2.34.0 windows/amd64", spec.ResolveUserAgent(""))
		require.Equal(t, "antigravity/hub/2.50.0 windows/amd64", spec.ResolveUserAgent("2.50.0"))

		custom := DefaultProtocolSpec()
		custom.ClientIdentity.HubVersion = "2.41.0"
		custom.ClientIdentity.HubCL = "9999999"
		custom.ClientIdentity.UATemplate = "antigravity/hub/{version} cl/{cl}"
		require.Equal(t, "antigravity/hub/2.41.0 cl/9999999", custom.ResolveUserAgent(""))
		require.Equal(t, "antigravity/hub/2.42.0 cl/9999999", custom.ResolveUserAgent("2.42.0"))
	})
}

func TestProtocolSpecResolverThreadSafetyAndEnvPrecedence(t *testing.T) {
	t.Cleanup(func() { SetProtocolSpecResolver(nil) })

	custom := DefaultProtocolSpec()
	custom.ClientIdentity.HubVersion = "2.45.0"
	custom.ClientIdentity.UATemplate = "antigravity/hub/{version} linux/amd64"
	custom.Endpoints.DailyURL = "https://custom-daily.example.com"
	custom.Endpoints.ProdURL = "https://custom-prod.example.com"
	custom.Endpoints.FallbackOrder = []string{"daily", "prod"}

	SetProtocolSpecResolver(func(ctx context.Context) *ProtocolSpec {
		return custom
	})

	require.Equal(t, "2.45.0", GetUserAgentVersionForContext(context.Background()))
	require.Equal(t, "antigravity/hub/2.45.0 linux/amd64", GetUserAgentForContext(context.Background()))
	require.Equal(t, []string{"https://custom-daily.example.com", "https://custom-prod.example.com"}, ForwardBaseURLs())

	// ANTIGRAVITY_USER_AGENT_VERSION env var MUST remain highest priority over ProtocolSpec and version resolver.
	t.Setenv(AntigravityUserAgentVersionEnv, "2.99.0")
	require.Equal(t, "2.99.0", GetUserAgentVersionForContext(context.Background()))
	require.Equal(t, "antigravity/hub/2.99.0 linux/amd64", GetUserAgentForContext(context.Background()))

	// Concurrent reads/writes under -race.
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			SetProtocolSpecResolver(func(ctx context.Context) *ProtocolSpec { return custom })
		}()
		go func() {
			defer wg.Done()
			s := ResolveProtocolSpec(context.Background())
			_ = s.ResolveUserAgent("")
			_ = s.ResolveBaseURLs("daily")
		}()
	}
	wg.Wait()
}

func TestThinkingLevelValueJSONRoundTrip(t *testing.T) {
	t.Run("string value", func(t *testing.T) {
		cfg := GeminiThinkingConfig{
			IncludeThoughts: true,
			ThinkingLevel:   NewThinkingLevelString("HIGH"),
		}
		data, err := json.Marshal(cfg)
		require.NoError(t, err)
		require.JSONEq(t, `{"includeThoughts":true,"thinkingLevel":"HIGH"}`, string(data))

		var decoded GeminiThinkingConfig
		require.NoError(t, json.Unmarshal(data, &decoded))
		require.Equal(t, "HIGH", decoded.ThinkingLevel.String())
		require.False(t, decoded.ThinkingLevel.IsEmpty())
	})

	t.Run("integer value", func(t *testing.T) {
		cfg := GeminiThinkingConfig{
			IncludeThoughts: true,
			ThinkingLevel:   NewThinkingLevelInt(100),
		}
		data, err := json.Marshal(cfg)
		require.NoError(t, err)
		require.JSONEq(t, `{"includeThoughts":true,"thinkingLevel":100}`, string(data))

		var decoded GeminiThinkingConfig
		require.NoError(t, json.Unmarshal(data, &decoded))
		require.Equal(t, "100", decoded.ThinkingLevel.String())
		n, ok := decoded.ThinkingLevel.Int()
		require.True(t, ok)
		require.Equal(t, 100, n)
	})

	t.Run("empty value omitted with omitzero", func(t *testing.T) {
		cfg := GeminiThinkingConfig{IncludeThoughts: true}
		data, err := json.Marshal(cfg)
		require.NoError(t, err)
		require.Equal(t, `{"includeThoughts":true}`, string(data))
		require.NotContains(t, string(data), "thinkingLevel")
		require.True(t, cfg.ThinkingLevel.IsEmpty())
		require.Nil(t, cfg.ThinkingLevel.Raw())
	})

	t.Run("invalid JSON rejected", func(t *testing.T) {
		var v ThinkingLevelValue
		require.Error(t, json.Unmarshal([]byte(`{"bad":true}`), &v))
		require.Error(t, json.Unmarshal([]byte(`12.5`), &v))
		require.Error(t, json.Unmarshal([]byte(`true`), &v))
	})
}

func TestOrderedV1InternalEnvelopeStrictFieldOrder(t *testing.T) {
	env := OrderedV1InternalEnvelope{
		Project:     "proj-1",
		RequestID:   "agent-123",
		Model:       "gemini-3-flash",
		UserAgent:   "antigravity",
		RequestType: "agent",
		Request:     json.RawMessage(`{"contents":[]}`),
	}
	data, err := json.Marshal(env)
	require.NoError(t, err)

	raw := string(data)
	expectedOrder := []string{`"project":`, `"requestId":`, `"model":`, `"userAgent":`, `"requestType":`, `"request":`}
	prev := -1
	for _, marker := range expectedOrder {
		idx := strings.Index(raw, marker)
		require.Greater(t, idx, prev, "field %s out of order in %s", marker, raw)
		prev = idx
	}
}

func TestOrderedGeminiEnvelopeStrictOrderAndExtraTail(t *testing.T) {
	// Deliberately pass keys in scrambled order with multiple unknown fields.
	input := `{
		"zUnknown": 1,
		"sessionId": "sess-42",
		"generationConfig": {"temperature": 0.2},
		"aUnknown": {"keep": true},
		"labels": {"env": "prod"},
		"toolConfig": {"functionCallingConfig": {"mode": "AUTO"}},
		"tools": [{"functionDeclarations": [{"name": "ping"}]}],
		"systemInstruction": {"parts": [{"text": "sys"}]},
		"contents": [{"role": "user", "parts": [{"text": "hi"}]}],
		"mUnknown": "middle"
	}`

	var env OrderedGeminiEnvelope
	require.NoError(t, json.Unmarshal([]byte(input), &env))
	require.Equal(t, "sess-42", env.SessionID)
	require.Len(t, env.Extra, 3)
	require.Equal(t, "zUnknown", env.Extra[0].Key)
	require.Equal(t, "aUnknown", env.Extra[1].Key)
	require.Equal(t, "mUnknown", env.Extra[2].Key)

	out, err := json.Marshal(env)
	require.NoError(t, err)
	raw := string(out)

	// Canonical keys must appear in strict TPU-cache order, followed by unknown
	// Extra keys in their exact original order (NOT alphabetized!).
	expectedOrder := []string{
		`"contents":`,
		`"systemInstruction":`,
		`"tools":`,
		`"toolConfig":`,
		`"labels":`,
		`"generationConfig":`,
		`"sessionId":`,
		`"zUnknown":`,
		`"aUnknown":`,
		`"mUnknown":`,
	}
	prev := -1
	for _, marker := range expectedOrder {
		idx := strings.Index(raw, marker)
		require.Greater(t, idx, prev, "key %s out of order in %s", marker, raw)
		prev = idx
	}
}

func TestSliceFunctionDeclarationsAndTransformToggle(t *testing.T) {
	tools := []GeminiTool{
		{
			FunctionDeclarations: []GeminiFunctionDecl{
				{Name: "f1", Description: "first"},
				{Name: "f2", Description: "second"},
				{Name: "f3", Description: "third"},
			},
		},
	}

	sliced := SliceFunctionDeclarations(tools)
	require.Len(t, sliced, 3)
	require.Len(t, sliced[0].FunctionDeclarations, 1)
	require.Equal(t, "f1", sliced[0].FunctionDeclarations[0].Name)
	require.Len(t, sliced[1].FunctionDeclarations, 1)
	require.Equal(t, "f2", sliced[1].FunctionDeclarations[0].Name)
	require.Len(t, sliced[2].FunctionDeclarations, 1)
	require.Equal(t, "f3", sliced[2].FunctionDeclarations[0].Name)

	// Verify wire JSON shape: [{"functionDeclarations":[f1]},{"functionDeclarations":[f2]},...]
	rawTools, err := json.Marshal(sliced)
	require.NoError(t, err)
	require.JSONEq(t, `[
		{"functionDeclarations":[{"name":"f1","description":"first"}]},
		{"functionDeclarations":[{"name":"f2","description":"second"}]},
		{"functionDeclarations":[{"name":"f3","description":"third"}]}
	]`, string(rawTools))

	// Verify Raw helper slices multi-function maps too.
	rawInput := []any{
		map[string]any{
			"functionDeclarations": []any{
				map[string]any{"name": "a"},
				map[string]any{"name": "b"},
			},
		},
	}
	rawSliced, changed := SliceRawFunctionDeclarations(rawInput)
	require.True(t, changed)
	require.Len(t, rawSliced, 2)

	// Verify ProtocolSpec SliceToolDeclarations=false disables slicing in TransformClaudeToGeminiWithContext.
	t.Cleanup(func() { SetProtocolSpecResolver(nil) })
	noSliceSpec := DefaultProtocolSpec()
	noSliceSpec.ThinkingWire.SliceToolDeclarations = false
	SetProtocolSpecResolver(func(ctx context.Context) *ProtocolSpec { return noSliceSpec })

	claudeReq := &ClaudeRequest{
		Model: "claude-sonnet-4-6",
		Messages: []ClaudeMessage{
			{Role: "user", Content: json.RawMessage(`"hello"`)},
		},
		Tools: []ClaudeTool{
			{Name: "t1", InputSchema: map[string]any{"type": "object"}},
			{Name: "t2", InputSchema: map[string]any{"type": "object"}},
		},
	}
	body, err := TransformClaudeToGeminiWithContext(context.Background(), claudeReq, "proj-1", "claude-sonnet-4-6", DefaultTransformOptions())
	require.NoError(t, err)
	var v1 V1InternalRequest
	require.NoError(t, json.Unmarshal(body, &v1))
	require.Len(t, v1.Request.Tools, 1)
	require.Len(t, v1.Request.Tools[0].FunctionDeclarations, 2)
}

func TestTransformClaudeToGeminiWithContext_RetiredModelRemapping(t *testing.T) {
	req := &ClaudeRequest{
		Model: "gemini-2.5-pro",
		Messages: []ClaudeMessage{
			{Role: "user", Content: json.RawMessage(`"hello"`)},
		},
	}

	t.Run("retired gemini-2.5-pro remaps via ProtocolSpec", func(t *testing.T) {
		body, err := TransformClaudeToGeminiWithContext(context.Background(), req, "proj-1", "gemini-2.5-pro", DefaultTransformOptions())
		require.NoError(t, err)
		var v1 V1InternalRequest
		require.NoError(t, json.Unmarshal(body, &v1))
		require.Equal(t, "gemini-pro-agent", v1.Model)
	})

	t.Run("image-gen gemini-2.5-flash-image stays exempt", func(t *testing.T) {
		body, err := TransformClaudeToGeminiWithContext(context.Background(), req, "proj-1", "gemini-2.5-flash-image", DefaultTransformOptions())
		require.NoError(t, err)
		var v1 V1InternalRequest
		require.NoError(t, json.Unmarshal(body, &v1))
		require.Equal(t, "gemini-2.5-flash-image", v1.Model)
	})
}

func TestCleanJSONSchema_NullableTypeArraysAndScalarUnions(t *testing.T) {
	input := map[string]any{
		"type": "object",
		"properties": map[string]any{
			"name_t_null": map[string]any{
				"type":        []any{"string", "null"},
				"description": "User name",
			},
			"age_null_t": map[string]any{
				"type": []any{"null", "integer"},
			},
			"flag_go_slice": map[string]any{
				"type": []string{"null", "boolean"},
			},
			"anyof_nullable_string": map[string]any{
				"anyOf": []any{
					map[string]any{"type": "string", "minLength": 2},
					map[string]any{"type": "null"},
				},
				"description": "Optional tag",
			},
			"oneof_null_first_integer": map[string]any{
				"oneOf": []any{
					map[string]any{"type": "null"},
					map[string]any{"type": "integer"},
				},
			},
			"anyof_numeric_union": map[string]any{
				"anyOf": []any{
					map[string]any{"type": "integer"},
					map[string]any{"type": "number"},
				},
			},
			"oneof_const_union": map[string]any{
				"oneOf": []any{
					map[string]any{"const": "fast"},
					map[string]any{"const": "accurate"},
				},
			},
			"anyof_mixed_scalar": map[string]any{
				"anyOf": []any{
					map[string]any{"type": "string"},
					map[string]any{"type": "integer"},
				},
			},
		},
	}

	cleaned := CleanJSONSchema(input)
	require.NotNil(t, cleaned)
	props, ok := cleaned["properties"].(map[string]any)
	require.True(t, ok)

	nameField := props["name_t_null"].(map[string]any)
	assert.Equal(t, "string", nameField["type"])
	assert.Contains(t, nameField["description"], "(nullable)")

	ageField := props["age_null_t"].(map[string]any)
	assert.Equal(t, "integer", ageField["type"])
	assert.Contains(t, ageField["description"], "(nullable)")

	flagField := props["flag_go_slice"].(map[string]any)
	assert.Equal(t, "boolean", flagField["type"])
	assert.Contains(t, flagField["description"], "(nullable)")

	anyOfStr := props["anyof_nullable_string"].(map[string]any)
	assert.Equal(t, "string", anyOfStr["type"])
	assert.Nil(t, anyOfStr["anyOf"])
	assert.Contains(t, anyOfStr["description"], "minLen: 2")
	assert.Contains(t, anyOfStr["description"], "(nullable)")

	oneOfInt := props["oneof_null_first_integer"].(map[string]any)
	assert.Equal(t, "integer", oneOfInt["type"])
	assert.Nil(t, oneOfInt["oneOf"])
	assert.Contains(t, oneOfInt["description"], "(nullable)")

	numUnion := props["anyof_numeric_union"].(map[string]any)
	assert.Equal(t, "number", numUnion["type"])
	assert.Nil(t, numUnion["anyOf"])

	constUnion := props["oneof_const_union"].(map[string]any)
	assert.Equal(t, "string", constUnion["type"])
	assert.Equal(t, []any{"fast", "accurate"}, constUnion["enum"])
	assert.Nil(t, constUnion["oneOf"])

	mixedScalar := props["anyof_mixed_scalar"].(map[string]any)
	assert.Equal(t, "string", mixedScalar["type"])
	assert.Nil(t, mixedScalar["anyOf"])
}

func TestErrEmptyStopWithoutContent(t *testing.T) {
	t.Run("non-stream STOP without visible content triggers ErrEmptyStopWithoutContent", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			body string
		}{
			{
				name: "empty parts",
				body: `{"candidates":[{"content":{"role":"model","parts":[]},"finishReason":"STOP"}]}`,
			},
			{
				name: "thought only",
				body: `{"candidates":[{"content":{"role":"model","parts":[{"text":"internal thought","thought":true}]},"finishReason":"STOP"}]}`,
			},
			{
				name: "signature only",
				body: `{"candidates":[{"content":{"role":"model","parts":[{"thoughtSignature":"SIG"}]},"finishReason":"STOP"}]}`,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				resp, _, err := TransformGeminiToClaude([]byte(tc.body), "gemini-3-flash")
				require.ErrorIs(t, err, ErrEmptyStopWithoutContent)
				require.Nil(t, resp)
			})
		}
	})

	t.Run("stream STOP without visible content emits error and sets Err", func(t *testing.T) {
		p := NewStreamingProcessor("gemini-3-flash")
		out := string(p.ProcessLine(`data: {"candidates":[{"content":{"role":"model","parts":[{"text":"thinking...","thought":true}]},"finishReason":"STOP"}]}`))
		final, _ := p.Finish()
		out += string(final)

		require.True(t, errors.Is(p.Err(), ErrEmptyStopWithoutContent))
		require.False(t, p.VisibleContent())
		require.Contains(t, out, "event: error")
		require.NotContains(t, out, "event: message_stop")
	})

	t.Run("tool call with STOP is NOT flagged", func(t *testing.T) {
		chunk := `{"candidates":[{"content":{"role":"model","parts":[{"functionCall":{"name":"Read","args":{"path":"a.go"}}}]},"finishReason":"STOP"}]}`
		resp, _, err := TransformGeminiToClaude([]byte(chunk), "gemini-3-flash")
		require.NoError(t, err)
		require.NotNil(t, resp)

		p := NewStreamingProcessor("gemini-3-flash")
		out := string(p.ProcessLine("data: " + chunk))
		final, _ := p.Finish()
		out += string(final)
		require.NoError(t, p.Err())
		require.True(t, p.VisibleContent())
		require.Contains(t, out, "event: message_stop")
	})

	t.Run("promptBlocked is NOT flagged as ErrEmptyStopWithoutContent", func(t *testing.T) {
		chunk := `{"promptFeedback":{"blockReason":"PROHIBITED_CONTENT"}}`
		resp, _, err := TransformGeminiToClaude([]byte(chunk), "gemini-3-flash")
		require.NoError(t, err)
		require.Contains(t, string(resp), `"stop_reason":"refusal"`)

		p := NewStreamingProcessor("gemini-3-flash")
		out := string(p.ProcessLine("data: " + chunk))
		final, _ := p.Finish()
		out += string(final)
		require.NoError(t, p.Err())
		require.Contains(t, out, `"stop_reason":"refusal"`)
	})
}
