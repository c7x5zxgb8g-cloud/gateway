package antigravity

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
)

// Gemini v1internal 请求/响应类型定义

// V1InternalRequest v1internal 请求包装
type V1InternalRequest struct {
	Project     string        `json:"project"`
	RequestID   string        `json:"requestId"`
	Model       string        `json:"model"`
	UserAgent   string        `json:"userAgent"`
	RequestType string        `json:"requestType,omitempty"`
	Request     GeminiRequest `json:"request"`
}

// OrderedV1InternalEnvelope serializes the v1internal request wrapper with
// deterministic JSON field order to preserve upstream prefix cache hits.
type OrderedV1InternalEnvelope struct {
	Project     string          `json:"project"`
	RequestID   string          `json:"requestId"`
	Model       string          `json:"model"`
	UserAgent   string          `json:"userAgent"`
	RequestType string          `json:"requestType,omitempty"`
	Request     json.RawMessage `json:"request"`
}

// OrderedJSONField represents a single key-value entry in deterministic JSON order.
type OrderedJSONField struct {
	Key   string
	Value json.RawMessage
}

// OrderedGeminiEnvelope preserves strict canonical field order for Gemini
// request bodies while deterministically retaining unknown fields at the tail.
type OrderedGeminiEnvelope struct {
	Contents          json.RawMessage
	SystemInstruction json.RawMessage
	Tools             json.RawMessage
	ToolConfig        json.RawMessage
	Labels            json.RawMessage
	GenerationConfig  json.RawMessage
	SessionID         string
	Extra             []OrderedJSONField
}

// SetExtra sets or updates an extra field while preserving existing key order.
func (e *OrderedGeminiEnvelope) SetExtra(key string, value json.RawMessage) {
	if key == "" {
		return
	}
	copied := append(json.RawMessage(nil), value...)
	for i := range e.Extra {
		if e.Extra[i].Key == key {
			e.Extra[i].Value = copied
			return
		}
	}
	e.Extra = append(e.Extra, OrderedJSONField{Key: key, Value: copied})
}

// GetExtra looks up an extra field by key.
func (e *OrderedGeminiEnvelope) GetExtra(key string) (json.RawMessage, bool) {
	for _, f := range e.Extra {
		if f.Key == key {
			return append(json.RawMessage(nil), f.Value...), true
		}
	}
	return nil, false
}

// DeleteExtra removes an extra field by key if present.
func (e *OrderedGeminiEnvelope) DeleteExtra(key string) bool {
	for i := range e.Extra {
		if e.Extra[i].Key == key {
			e.Extra = append(e.Extra[:i], e.Extra[i+1:]...)
			return true
		}
	}
	return false
}

// UnmarshalJSON parses a Gemini request JSON object into canonical fields and
// preserves all unknown keys in their original order inside Extra.
func (e *OrderedGeminiEnvelope) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		*e = OrderedGeminiEnvelope{}
		return nil
	}

	dec := json.NewDecoder(bytes.NewReader(trimmed))
	tok, err := dec.Token()
	if err != nil {
		return fmt.Errorf("decode gemini envelope start: %w", err)
	}
	delim, ok := tok.(json.Delim)
	if !ok || delim != '{' {
		return errors.New("decode gemini envelope: expected JSON object")
	}

	var parsed OrderedGeminiEnvelope
	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return fmt.Errorf("decode gemini envelope key: %w", err)
		}
		key, ok := keyTok.(string)
		if !ok {
			return errors.New("decode gemini envelope: expected string key")
		}
		var raw json.RawMessage
		if err := dec.Decode(&raw); err != nil {
			return fmt.Errorf("decode gemini envelope value for %q: %w", key, err)
		}

		switch key {
		case "contents":
			parsed.Contents = raw
		case "systemInstruction":
			parsed.SystemInstruction = raw
		case "tools":
			parsed.Tools = raw
		case "toolConfig":
			parsed.ToolConfig = raw
		case "labels":
			parsed.Labels = raw
		case "generationConfig":
			parsed.GenerationConfig = raw
		case "sessionId":
			if !bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
				var sid string
				if err := json.Unmarshal(raw, &sid); err != nil {
					return fmt.Errorf("decode gemini envelope sessionId: %w", err)
				}
				parsed.SessionID = sid
			}
		default:
			parsed.SetExtra(key, raw)
		}
	}

	endTok, err := dec.Token()
	if err != nil {
		return fmt.Errorf("decode gemini envelope end: %w", err)
	}
	if endDelim, ok := endTok.(json.Delim); !ok || endDelim != '}' {
		return errors.New("decode gemini envelope: expected closing brace")
	}
	if extraTok, err := dec.Token(); err != io.EOF {
		return fmt.Errorf("decode gemini envelope: unexpected trailing token %v", extraTok)
	}

	*e = parsed
	return nil
}

// MarshalJSON serializes the Gemini request with strict canonical key order:
// contents -> systemInstruction -> tools -> toolConfig -> labels -> generationConfig -> sessionId -> Extra.
func (e OrderedGeminiEnvelope) MarshalJSON() ([]byte, error) {
	var buf bytes.Buffer
	buf.WriteByte('{')
	first := true

	writeRawField := func(key string, raw json.RawMessage) error {
		trimmed := bytes.TrimSpace(raw)
		if len(trimmed) == 0 {
			return nil
		}
		if !first {
			buf.WriteByte(',')
		}
		first = false
		keyBytes, err := json.Marshal(key)
		if err != nil {
			return err
		}
		buf.Write(keyBytes)
		buf.WriteByte(':')
		if err := json.Compact(&buf, trimmed); err != nil {
			return fmt.Errorf("invalid JSON for field %q: %w", key, err)
		}
		return nil
	}

	canonicalFields := []struct {
		key string
		val json.RawMessage
	}{
		{key: "contents", val: e.Contents},
		{key: "systemInstruction", val: e.SystemInstruction},
		{key: "tools", val: e.Tools},
		{key: "toolConfig", val: e.ToolConfig},
		{key: "labels", val: e.Labels},
		{key: "generationConfig", val: e.GenerationConfig},
	}

	for _, f := range canonicalFields {
		if err := writeRawField(f.key, f.val); err != nil {
			return nil, err
		}
	}

	if e.SessionID != "" {
		sidBytes, err := json.Marshal(e.SessionID)
		if err != nil {
			return nil, err
		}
		if err := writeRawField("sessionId", sidBytes); err != nil {
			return nil, err
		}
	}

	seen := map[string]bool{
		"contents":          true,
		"systemInstruction": true,
		"tools":             true,
		"toolConfig":        true,
		"labels":            true,
		"generationConfig":  true,
		"sessionId":         true,
	}
	for _, field := range e.Extra {
		if field.Key == "" || seen[field.Key] {
			continue
		}
		seen[field.Key] = true
		if err := writeRawField(field.Key, field.Value); err != nil {
			return nil, err
		}
	}

	buf.WriteByte('}')
	return buf.Bytes(), nil
}

// GeminiRequest Gemini 请求内容
type GeminiRequest struct {
	Contents          []GeminiContent         `json:"contents"`
	SystemInstruction *GeminiContent          `json:"systemInstruction,omitempty"`
	Tools             []GeminiToolDeclaration `json:"tools,omitempty"`
	ToolConfig        *GeminiToolConfig       `json:"toolConfig,omitempty"`
	Labels            map[string]string       `json:"labels,omitempty"`
	GenerationConfig  *GeminiGenerationConfig `json:"generationConfig,omitempty"`
	SessionID         string                  `json:"sessionId,omitempty"`
	SafetySettings    []GeminiSafetySetting   `json:"safetySettings,omitempty"`
}

// GeminiContent Gemini 内容
type GeminiContent struct {
	Role  string       `json:"role"` // user, model
	Parts []GeminiPart `json:"parts"`
}

// GeminiPart Gemini 内容部分
type GeminiPart struct {
	Text             string                  `json:"text,omitempty"`
	Thought          bool                    `json:"thought,omitempty"`
	ThoughtSignature string                  `json:"thoughtSignature,omitempty"`
	InlineData       *GeminiInlineData       `json:"inlineData,omitempty"`
	FunctionCall     *GeminiFunctionCall     `json:"functionCall,omitempty"`
	FunctionResponse *GeminiFunctionResponse `json:"functionResponse,omitempty"`
}

// GeminiInlineData Gemini 内联数据（图片等）
type GeminiInlineData struct {
	MimeType string `json:"mimeType"`
	Data     string `json:"data"`
}

// GeminiFunctionCall Gemini 函数调用
type GeminiFunctionCall struct {
	Name string `json:"name"`
	Args any    `json:"args,omitempty"`
	ID   string `json:"id,omitempty"`
}

// GeminiFunctionResponse Gemini 函数响应
type GeminiFunctionResponse struct {
	Parts    []GeminiFunctionResponsePart `json:"parts,omitempty"`
	Name     string                       `json:"name"`
	Response map[string]any               `json:"response"`
	ID       string                       `json:"id,omitempty"`
}

// GeminiFunctionResponsePart contains inline tool media, not message text.
type GeminiFunctionResponsePart struct {
	InlineData *GeminiInlineData `json:"inlineData,omitempty"`
}

// GeminiGenerationConfig Gemini 生成配置
type GeminiGenerationConfig struct {
	MaxOutputTokens int                   `json:"maxOutputTokens,omitempty"`
	Temperature     *float64              `json:"temperature,omitempty"`
	TopP            *float64              `json:"topP,omitempty"`
	TopK            *int                  `json:"topK,omitempty"`
	ThinkingConfig  *GeminiThinkingConfig `json:"thinkingConfig,omitempty"`
	StopSequences   []string              `json:"stopSequences,omitempty"`
	ImageConfig     *GeminiImageConfig    `json:"imageConfig,omitempty"`
}

// GeminiImageConfig Gemini 图片生成配置（gemini-3-pro-image / gemini-3.1-flash-image 等图片模型支持）
type GeminiImageConfig struct {
	AspectRatio string `json:"aspectRatio,omitempty"` // "1:1", "16:9", "9:16", "4:3", "3:4"
	ImageSize   string `json:"imageSize,omitempty"`   // "1K", "2K", "4K"
}

// ThinkingLevelValue represents a Gemini thinkingLevel wire value that may be
// serialized as either a JSON string (e.g. "HIGH", "MINIMAL") or a JSON integer
// (e.g. 100 for xhigh).
type ThinkingLevelValue struct {
	raw json.RawMessage
}

// NewThinkingLevelString constructs a string-encoded ThinkingLevelValue.
func NewThinkingLevelString(s string) ThinkingLevelValue {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" {
		return ThinkingLevelValue{}
	}
	encoded, _ := json.Marshal(trimmed)
	return ThinkingLevelValue{raw: encoded}
}

// NewThinkingLevelInt constructs an integer-encoded ThinkingLevelValue.
func NewThinkingLevelInt(n int) ThinkingLevelValue {
	return ThinkingLevelValue{raw: json.RawMessage(strconv.Itoa(n))}
}

// ParseThinkingLevelRaw parses a raw JSON token (string or integer) into a ThinkingLevelValue.
func ParseThinkingLevelRaw(raw json.RawMessage) (ThinkingLevelValue, error) {
	var v ThinkingLevelValue
	if err := v.UnmarshalJSON(raw); err != nil {
		return ThinkingLevelValue{}, err
	}
	return v, nil
}

// IsEmpty reports whether the thinking level is unset.
func (v ThinkingLevelValue) IsEmpty() bool {
	trimmed := bytes.TrimSpace(v.raw)
	return len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null"))
}

// IsZero implements encoding/json's omitzero interface so empty values are
// omitted when marshaling structs tagged with omitzero.
func (v ThinkingLevelValue) IsZero() bool {
	return v.IsEmpty()
}

// Raw returns a copy of the underlying raw JSON representation, or nil when empty.
func (v ThinkingLevelValue) Raw() json.RawMessage {
	if v.IsEmpty() {
		return nil
	}
	return append(json.RawMessage(nil), bytes.TrimSpace(v.raw)...)
}

// String returns the unquoted string value or decimal integer string, or "" when empty.
func (v ThinkingLevelValue) String() string {
	trimmed := bytes.TrimSpace(v.raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return ""
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err == nil {
			return s
		}
	}
	return string(trimmed)
}

// Int returns the integer value when this ThinkingLevelValue holds a JSON integer.
func (v ThinkingLevelValue) Int() (int, bool) {
	trimmed := bytes.TrimSpace(v.raw)
	if len(trimmed) == 0 || trimmed[0] == '"' || bytes.Equal(trimmed, []byte("null")) {
		return 0, false
	}
	n, err := strconv.Atoi(string(trimmed))
	if err != nil {
		return 0, false
	}
	return n, true
}

// MarshalJSON encodes the thinking level as a JSON string, integer, or null.
func (v ThinkingLevelValue) MarshalJSON() ([]byte, error) {
	if v.IsEmpty() {
		return []byte("null"), nil
	}
	return append([]byte(nil), bytes.TrimSpace(v.raw)...), nil
}

// UnmarshalJSON decodes a JSON string, integer, or null into ThinkingLevelValue.
func (v *ThinkingLevelValue) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		v.raw = nil
		return nil
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return fmt.Errorf("invalid thinkingLevel string: %w", err)
		}
		*v = NewThinkingLevelString(s)
		return nil
	}
	if n, err := strconv.ParseInt(string(trimmed), 10, 64); err == nil {
		v.raw = json.RawMessage(strconv.FormatInt(n, 10))
		return nil
	}
	return fmt.Errorf("invalid thinkingLevel value %s: expected JSON string or integer", string(trimmed))
}

// GeminiThinkingConfig Gemini thinking 配置
type GeminiThinkingConfig struct {
	IncludeThoughts bool               `json:"includeThoughts"`
	ThinkingBudget  int                `json:"thinkingBudget,omitempty"`
	ThinkingLevel   ThinkingLevelValue `json:"thinkingLevel,omitempty,omitzero"`
}

// GeminiTool is an alias for GeminiToolDeclaration for callers using the concise name.
type GeminiTool = GeminiToolDeclaration

// GeminiToolDeclaration Gemini 工具声明
type GeminiToolDeclaration struct {
	FunctionDeclarations []GeminiFunctionDecl `json:"functionDeclarations,omitempty"`
	GoogleSearch         *GeminiGoogleSearch  `json:"googleSearch,omitempty"`
	CodeExecution        *GeminiCodeExecution `json:"codeExecution,omitempty"`
}

// GeminiCodeExecution enables Gemini's built-in code execution tool.
type GeminiCodeExecution struct{}

// GeminiFunctionDecl Gemini 函数声明
type GeminiFunctionDecl struct {
	Name        string         `json:"name"`
	Description string         `json:"description,omitempty"`
	Parameters  map[string]any `json:"parameters,omitempty"`
}

// GeminiGoogleSearch Gemini Google 搜索工具
type GeminiGoogleSearch struct {
	EnhancedContent *GeminiEnhancedContent `json:"enhancedContent,omitempty"`
}

// GeminiEnhancedContent 增强内容配置
type GeminiEnhancedContent struct {
	ImageSearch *GeminiImageSearch `json:"imageSearch,omitempty"`
}

// GeminiImageSearch 图片搜索配置
type GeminiImageSearch struct {
	MaxResultCount int `json:"maxResultCount,omitempty"`
}

// GeminiToolConfig Gemini 工具配置
type GeminiToolConfig struct {
	FunctionCallingConfig            *GeminiFunctionCallingConfig `json:"functionCallingConfig,omitempty"`
	IncludeServerSideToolInvocations *bool                        `json:"includeServerSideToolInvocations,omitempty"`
}

// GeminiFunctionCallingConfig 函数调用配置
type GeminiFunctionCallingConfig struct {
	Mode string `json:"mode,omitempty"` // VALIDATED, AUTO, NONE
}

// GeminiSafetySetting Gemini 安全设置
type GeminiSafetySetting struct {
	Category  string `json:"category"`
	Threshold string `json:"threshold"`
}

// V1InternalResponse v1internal 响应包装
type V1InternalResponse struct {
	Response     GeminiResponse `json:"response"`
	ResponseID   string         `json:"responseId,omitempty"`
	ModelVersion string         `json:"modelVersion,omitempty"`
}

// GeminiResponse Gemini 响应
type GeminiResponse struct {
	Candidates     []GeminiCandidate     `json:"candidates,omitempty"`
	PromptFeedback *GeminiPromptFeedback `json:"promptFeedback,omitempty"`
	UsageMetadata  *GeminiUsageMetadata  `json:"usageMetadata,omitempty"`
	ResponseID     string                `json:"responseId,omitempty"`
	ModelVersion   string                `json:"modelVersion,omitempty"`
}

// GeminiPromptFeedback 是 prompt 被拦截时上游返回的原因，此时没有 candidates。
type GeminiPromptFeedback struct {
	BlockReason string `json:"blockReason,omitempty"`
}

// promptBlocked 判断 prompt 是否被拦截：没有 candidates 且带 blockReason。
func (r *GeminiResponse) promptBlocked() bool {
	return len(r.Candidates) == 0 && r.PromptFeedback != nil && r.PromptFeedback.BlockReason != ""
}

// GeminiCandidate Gemini 候选响应
type GeminiCandidate struct {
	Content           *GeminiContent           `json:"content,omitempty"`
	FinishReason      string                   `json:"finishReason,omitempty"`
	Index             int                      `json:"index,omitempty"`
	GroundingMetadata *GeminiGroundingMetadata `json:"groundingMetadata,omitempty"`
}

// GeminiTokenDetail Gemini token 详情（按模态分类）
type GeminiTokenDetail struct {
	Modality   string `json:"modality"`
	TokenCount int    `json:"tokenCount"`
}

// GeminiUsageMetadata Gemini 用量元数据
type GeminiUsageMetadata struct {
	PromptTokenCount        int                 `json:"promptTokenCount,omitempty"`
	CandidatesTokenCount    int                 `json:"candidatesTokenCount,omitempty"`
	CachedContentTokenCount int                 `json:"cachedContentTokenCount,omitempty"`
	TotalTokenCount         int                 `json:"totalTokenCount,omitempty"`
	ThoughtsTokenCount      int                 `json:"thoughtsTokenCount,omitempty"` // thinking tokens（按输出价格计费）
	CandidatesTokensDetails []GeminiTokenDetail `json:"candidatesTokensDetails,omitempty"`
	PromptTokensDetails     []GeminiTokenDetail `json:"promptTokensDetails,omitempty"`
}

// ImageOutputTokens 从 CandidatesTokensDetails 中提取 IMAGE 模态的 token 数
func (m *GeminiUsageMetadata) ImageOutputTokens() int {
	for _, d := range m.CandidatesTokensDetails {
		if d.Modality == "IMAGE" {
			return d.TokenCount
		}
	}
	return 0
}

// GeminiGroundingMetadata Gemini grounding 元数据（Web Search）
type GeminiGroundingMetadata struct {
	WebSearchQueries []string               `json:"webSearchQueries,omitempty"`
	GroundingChunks  []GeminiGroundingChunk `json:"groundingChunks,omitempty"`
}

// GeminiGroundingChunk Gemini grounding chunk
type GeminiGroundingChunk struct {
	Web *GeminiGroundingWeb `json:"web,omitempty"`
}

// GeminiGroundingWeb Gemini grounding web 信息
type GeminiGroundingWeb struct {
	Title string `json:"title,omitempty"`
	URI   string `json:"uri,omitempty"`
}

// DefaultSafetySettings 默认安全设置（关闭所有过滤）
var DefaultSafetySettings = []GeminiSafetySetting{
	{Category: "HARM_CATEGORY_HARASSMENT", Threshold: "OFF"},
	{Category: "HARM_CATEGORY_HATE_SPEECH", Threshold: "OFF"},
	{Category: "HARM_CATEGORY_SEXUALLY_EXPLICIT", Threshold: "OFF"},
	{Category: "HARM_CATEGORY_DANGEROUS_CONTENT", Threshold: "OFF"},
	{Category: "HARM_CATEGORY_CIVIC_INTEGRITY", Threshold: "OFF"},
}

// DefaultStopSequences 默认停止序列
var DefaultStopSequences = []string{
	"<|user|>",
	"<|endoftext|>",
	"<|end_of_turn|>",
	"\n\nHuman:",
}
