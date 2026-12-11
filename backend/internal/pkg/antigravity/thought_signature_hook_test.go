//go:build unit

package antigravity

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

const (
	hookTestRealToolSig    = "real_tool_thought_sig_0123456789abcdef_tool"
	hookTestRealSessionSig = "real_sess_thought_sig_fedcba9876543210_sess"
	hookTestExistingSig    = "real_existing_thought_sig_112233445566778899"
)

type capturedSigEvent struct {
	toolID string
	sig    string
}

func TestStreamingProcessor_OnSignatureCaptured(t *testing.T) {
	t.Run("captures thinking, functionCall (explicit and generated id), and text signatures", func(t *testing.T) {
		var captured []capturedSigEvent
		p := NewStreamingProcessor("gemini-3-pro")
		p.SetThinkingSignaturePrefix("vertex-thought-v1:")
		p.SetDropTextSignatures(true)
		p.SetOnSignatureCaptured(func(toolID, sig string) {
			captured = append(captured, capturedSigEvent{toolID: toolID, sig: sig})
		})

		chunk := `data: {"candidates":[{"content":{"role":"model","parts":[` +
			`{"text":"planning...","thought":true,"thoughtSignature":"` + hookTestRealSessionSig + `"},` +
			`{"functionCall":{"id":"call_explicit_1","name":"Read","args":{"path":"a.go"}},"thoughtSignature":"` + hookTestRealToolSig + `"},` +
			`{"functionCall":{"name":"Bash","args":{"cmd":"ls"}},"thoughtSignature":"` + hookTestExistingSig + `"},` +
			`{"text":"Done.","thoughtSignature":"` + hookTestRealSessionSig + `"},` +
			`{"text":"no sig part"}` +
			`]},"finishReason":"STOP"}]}`

		sse := string(p.ProcessLine(chunk))
		final, _ := p.Finish()
		sse += string(final)

		require.Len(t, captured, 4)
		// 1. Thinking part -> toolID == "", raw unprefixed signature
		require.Equal(t, capturedSigEvent{toolID: "", sig: hookTestRealSessionSig}, captured[0])
		// 2. FunctionCall with explicit ID
		require.Equal(t, capturedSigEvent{toolID: "call_explicit_1", sig: hookTestRealToolSig}, captured[1])
		// 3. FunctionCall with generated ID matching emitted tool_use block ID
		require.True(t, strings.HasPrefix(captured[2].toolID, "Bash-"), "expected generated toolID, got %q", captured[2].toolID)
		require.Equal(t, hookTestExistingSig, captured[2].sig)
		require.Contains(t, sse, `"id":"`+captured[2].toolID+`"`)
		// 4. Text part signature still captured even when DropTextSignatures is true
		require.Equal(t, capturedSigEvent{toolID: "", sig: hookTestRealSessionSig}, captured[3])
	})

	t.Run("captures signature-only trailing part and stays nil-safe", func(t *testing.T) {
		// Nil callback must not panic.
		nilProc := NewStreamingProcessor("gemini-3-pro")
		_ = nilProc.ProcessLine(`data: {"candidates":[{"content":{"role":"model","parts":[{"thoughtSignature":"` + hookTestRealSessionSig + `"}]},"finishReason":"STOP"}]}`)

		var captured []capturedSigEvent
		p := NewStreamingProcessor("gemini-3-pro")
		p.OnSignatureCaptured = func(toolID, sig string) {
			captured = append(captured, capturedSigEvent{toolID: toolID, sig: sig})
		}
		_ = p.ProcessLine(`data: {"candidates":[{"content":{"role":"model","parts":[{"thoughtSignature":"` + hookTestRealSessionSig + `"},{"text":"hi","thoughtSignature":"   "}]},"finishReason":"STOP"}]}`)

		require.Equal(t, []capturedSigEvent{{toolID: "", sig: hookTestRealSessionSig}}, captured)
	})
}

func TestTransformClaudeToGemini_SignatureResolverBackfill(t *testing.T) {
	t.Run("Gemini backfills real tool and thinking signatures before dummy fallback", func(t *testing.T) {
		var queriedIDs []string
		opts := DefaultTransformOptions()
		opts.SignatureResolver = func(toolID string) (string, bool) {
			queriedIDs = append(queriedIDs, toolID)
			switch toolID {
			case "toolu_hit":
				return hookTestRealToolSig, true
			case "toolu_short":
				return "too_short_sig", true
			case "toolu_dummy":
				return DummyThoughtSignature, true
			case "":
				return hookTestRealSessionSig, true
			default:
				return "", false
			}
		}

		req := &ClaudeRequest{
			Model:    "gemini-3-pro",
			Thinking: &ThinkingConfig{Type: "enabled", BudgetTokens: 2048},
			Messages: []ClaudeMessage{
				{Role: "user", Content: json.RawMessage(`"Run tools"`)},
				{Role: "assistant", Content: json.RawMessage(`[
					{"type":"thinking","thinking":"analyzing","signature":""},
					{"type":"tool_use","id":"toolu_hit","name":"Read","input":{"p":"a"}},
					{"type":"tool_use","id":"toolu_short","name":"Read","input":{"p":"b"}},
					{"type":"tool_use","id":"toolu_dummy","name":"Read","input":{"p":"c"}},
					{"type":"tool_use","id":"toolu_miss","name":"Read","input":{"p":"d"}}
				]`)},
				{Role: "user", Content: json.RawMessage(`[
					{"type":"tool_result","tool_use_id":"toolu_hit","content":"ok"},
					{"type":"tool_result","tool_use_id":"toolu_short","content":"ok"},
					{"type":"tool_result","tool_use_id":"toolu_dummy","content":"ok"},
					{"type":"tool_result","tool_use_id":"toolu_miss","content":"ok"}
				]`)},
			},
		}

		body, err := TransformClaudeToGeminiWithOptions(req, "proj-1", "gemini-3-pro", opts)
		require.NoError(t, err)

		var v1 V1InternalRequest
		require.NoError(t, json.Unmarshal(body, &v1))
		require.Len(t, v1.Request.Contents, 3)

		modelParts := v1.Request.Contents[1].Parts
		require.Len(t, modelParts, 5)

		// Thinking block backfilled from session resolver ("") instead of dummy
		require.True(t, modelParts[0].Thought)
		require.Equal(t, hookTestRealSessionSig, modelParts[0].ThoughtSignature)

		// toolu_hit backfilled with real signature
		require.Equal(t, hookTestRealToolSig, modelParts[1].ThoughtSignature)

		// toolu_short, toolu_dummy, toolu_miss rejected/missed -> fall back to DummyThoughtSignature
		require.Equal(t, DummyThoughtSignature, modelParts[2].ThoughtSignature)
		require.Equal(t, DummyThoughtSignature, modelParts[3].ThoughtSignature)
		require.Equal(t, DummyThoughtSignature, modelParts[4].ThoughtSignature)

		require.Equal(t, []string{"", "toolu_hit", "toolu_short", "toolu_dummy", "toolu_miss"}, queriedIDs)
	})

	t.Run("Gemini upgrades dummy tool_use signature and preserves existing real thinking signature", func(t *testing.T) {
		opts := DefaultTransformOptions()
		opts.SignatureResolver = func(toolID string) (string, bool) {
			if toolID == "toolu_upgrade" {
				return hookTestRealToolSig, true
			}
			return hookTestRealSessionSig, true
		}

		req := &ClaudeRequest{
			Model:    "gemini-3-pro",
			Thinking: &ThinkingConfig{Type: "enabled", BudgetTokens: 2048},
			Messages: []ClaudeMessage{
				{Role: "user", Content: json.RawMessage(`"hi"`)},
				{Role: "assistant", Content: json.RawMessage(`[
					{"type":"thinking","thinking":"turn 1 thought","signature":"` + hookTestExistingSig + `"},
					{"type":"tool_use","id":"toolu_upgrade","name":"Bash","input":{"cmd":"ls"},"signature":"` + DummyThoughtSignature + `"}
				]`)},
			},
		}

		body, err := TransformClaudeToGeminiWithOptions(req, "proj-1", "gemini-3-pro", opts)
		require.NoError(t, err)

		var v1 V1InternalRequest
		require.NoError(t, json.Unmarshal(body, &v1))
		modelParts := v1.Request.Contents[1].Parts
		require.Len(t, modelParts, 2)
		require.Equal(t, hookTestExistingSig, modelParts[0].ThoughtSignature, "existing real thinking signature must not be overwritten")
		require.Equal(t, hookTestRealToolSig, modelParts[1].ThoughtSignature, "dummy tool_use signature should be upgraded to cached real signature")
	})

	t.Run("Claude recovers real thinking and tool signatures via SignatureResolver without stripping thinking", func(t *testing.T) {
		opts := DefaultTransformOptions()
		opts.SignatureResolver = func(toolID string) (string, bool) {
			if toolID == "toolu_claude" {
				return hookTestRealToolSig, true
			}
			return hookTestRealSessionSig, true
		}

		req := &ClaudeRequest{
			Model:    "claude-sonnet-4-6",
			Thinking: &ThinkingConfig{Type: "enabled", BudgetTokens: 2048},
			Messages: []ClaudeMessage{
				{Role: "user", Content: json.RawMessage(`"hello"`)},
				{Role: "assistant", Content: json.RawMessage(`[
					{"type":"thinking","thinking":"deep thought","signature":""},
					{"type":"tool_use","id":"toolu_claude","name":"Read","input":{}}
				]`)},
				{Role: "user", Content: json.RawMessage(`[{"type":"tool_result","tool_use_id":"toolu_claude","content":"done"}]`)},
			},
		}

		body, err := TransformClaudeToGeminiWithOptions(req, "proj-1", "claude-sonnet-4-6", opts)
		require.NoError(t, err)

		var v1 V1InternalRequest
		require.NoError(t, json.Unmarshal(body, &v1))
		require.NotNil(t, v1.Request.GenerationConfig.ThinkingConfig, "thinking mode should remain enabled when signature is recovered")
		require.True(t, v1.Request.GenerationConfig.ThinkingConfig.IncludeThoughts)

		modelParts := v1.Request.Contents[1].Parts
		require.Len(t, modelParts, 2)
		require.True(t, modelParts[0].Thought)
		require.Equal(t, hookTestRealSessionSig, modelParts[0].ThoughtSignature)
		require.Equal(t, hookTestRealToolSig, modelParts[1].ThoughtSignature)
	})

	t.Run("Gemini pre-fill thinking block uses SignatureResolver before dummy fallback", func(t *testing.T) {
		opts := DefaultTransformOptions()
		opts.SignatureResolver = func(toolID string) (string, bool) {
			if toolID == "" {
				return hookTestRealSessionSig, true
			}
			return "", false
		}

		req := &ClaudeRequest{
			Model:    "gemini-3-pro",
			Thinking: &ThinkingConfig{Type: "enabled", BudgetTokens: 2048},
			Messages: []ClaudeMessage{
				{Role: "user", Content: json.RawMessage(`"hello"`)},
				{Role: "assistant", Content: json.RawMessage(`[{"type":"text","text":"prefill"}]`)},
			},
		}

		body, err := TransformClaudeToGeminiWithOptions(req, "proj-1", "gemini-3-pro", opts)
		require.NoError(t, err)

		var v1 V1InternalRequest
		require.NoError(t, json.Unmarshal(body, &v1))
		modelParts := v1.Request.Contents[1].Parts
		require.Len(t, modelParts, 2)
		require.True(t, modelParts[0].Thought)
		require.Equal(t, hookTestRealSessionSig, modelParts[0].ThoughtSignature)
	})
}

func TestStripThinkingCacheControl(t *testing.T) {
	raw := json.RawMessage(`[
		{"type":"thinking","thinking":"plan","signature":"` + hookTestRealSessionSig + `","cache_control":{"type":"ephemeral"}},
		{"type":"redacted_thinking","data":"abc","cache_control":{"type":"ephemeral"}},
		{"type":"text","text":"answer","cache_control":{"type":"ephemeral"}}
	]`)

	sanitized := StripThinkingCacheControl(raw)
	var blocks []map[string]any
	require.NoError(t, json.Unmarshal(sanitized, &blocks))
	require.Len(t, blocks, 3)

	_, hasThinkingCC := blocks[0]["cache_control"]
	require.False(t, hasThinkingCC, "thinking block cache_control must be stripped")
	_, hasRedactedCC := blocks[1]["cache_control"]
	require.False(t, hasRedactedCC, "redacted_thinking block cache_control must be stripped")
	_, hasTextCC := blocks[2]["cache_control"]
	require.True(t, hasTextCC, "text block cache_control must be preserved")

	// End-to-end transformation with thinking.cache_control succeeds and emits no cache_control.
	req := &ClaudeRequest{
		Model:    "claude-sonnet-4-6",
		Thinking: &ThinkingConfig{Type: "enabled", BudgetTokens: 2048},
		Messages: []ClaudeMessage{
			{Role: "user", Content: json.RawMessage(`"hi"`)},
			{Role: "assistant", Content: raw},
			{Role: "user", Content: json.RawMessage(`"next"`)},
		},
	}

	body, err := TransformClaudeToGeminiWithOptions(req, "proj-1", "claude-sonnet-4-6", DefaultTransformOptions())
	require.NoError(t, err)
	require.NotContains(t, string(body), "cache_control")

	var v1 V1InternalRequest
	require.NoError(t, json.Unmarshal(body, &v1))
	require.True(t, v1.Request.Contents[1].Parts[0].Thought)
	require.Equal(t, hookTestRealSessionSig, v1.Request.Contents[1].Parts[0].ThoughtSignature)
}
