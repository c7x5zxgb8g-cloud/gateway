package antigravity

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"path"
	"strings"
	"sync"
)

const (
	// ProtocolEndpointModeAutoByTier selects daily for paid-tier accounts and prod otherwise.
	ProtocolEndpointModeAutoByTier = "auto_by_tier"
	// ProtocolEndpointModeDaily prefers the daily Cloud Code endpoint.
	ProtocolEndpointModeDaily = "daily"
	// ProtocolEndpointModeProd prefers the production Cloud Code endpoint.
	ProtocolEndpointModeProd = "prod"

	defaultProtocolProdURL                = "https://cloudcode-pa.googleapis.com"
	defaultProtocolDailyURL               = "https://daily-cloudcode-pa.googleapis.com"
	defaultProtocolSandboxURL             = "https://daily-cloudcode-pa.sandbox.googleapis.com"
	defaultProtocolHubVersion             = "2.34.0"
	defaultProtocolHubCL                  = "1026637980"
	defaultProtocolUATemplate             = "antigravity/hub/{version} windows/amd64"
	defaultProtocolRequestType            = "agent"
	defaultProtocolWebSearchFallbackModel = "gemini-3-flash"
	defaultProtocolFallbackModel          = "gemini-3-flash"
	defaultGemini31ProAgentModel          = "gemini-pro-agent"
)

// ProtocolSpec defines the hot-configurable Antigravity upstream wire protocol
// parameters. It lives in pkg/antigravity so lower layers stay free of service
// or repository imports; runtime settings inject updates via SetProtocolSpecResolver.
type ProtocolSpec struct {
	Endpoints      ProtocolEndpoints      `json:"endpoints"`
	ClientIdentity ProtocolClientIdentity `json:"client_identity"`
	Models         ProtocolModels         `json:"models"`
	ThinkingWire   ProtocolThinkingWire   `json:"thinking_wire"`
}

// ProtocolEndpoints holds upstream endpoint URLs and routing preferences.
type ProtocolEndpoints struct {
	ProdURL       string   `json:"prod_url"`
	DailyURL      string   `json:"daily_url"`
	SandboxURL    string   `json:"sandbox_url"`
	DefaultMode   string   `json:"default_mode"`
	FallbackOrder []string `json:"fallback_order"`
}

// ProtocolClientIdentity holds upstream client version and User-Agent metadata.
type ProtocolClientIdentity struct {
	HubVersion         string `json:"hub_version"`
	HubCL              string `json:"hub_cl"`
	UATemplate         string `json:"ua_template"`
	DefaultRequestType string `json:"default_request_type"`
}

// ProtocolModels holds default model mappings, retirement patterns, and fallbacks.
type ProtocolModels struct {
	DefaultMapping         map[string]string `json:"default_mapping"`
	RetiredPatterns        []string          `json:"retired_patterns"`
	WebSearchFallbackModel string            `json:"web_search_fallback_model"`
	FallbackModel          string            `json:"fallback_model"`
	PlaceholderEnumMap     map[string]string `json:"placeholder_enum_map"`
}

// ProtocolThinkingWire holds thinking level wire encodings and tool slicing flags.
type ProtocolThinkingWire struct {
	LevelWireMap          map[string]json.RawMessage `json:"level_wire_map"`
	VariantSuffixes       []string                   `json:"variant_suffixes"`
	SliceToolDeclarations bool                       `json:"slice_tool_declarations"`
}

var (
	protocolSpecMu       sync.RWMutex
	protocolSpecResolver func(context.Context) *ProtocolSpec
)

// defaultProtocolModelMapping mirrors domain.DefaultAntigravityModelMapping without
// introducing a cross-package dependency on internal/domain.
var defaultProtocolModelMapping = map[string]string{
	// Claude models
	"claude-fable-5-1":           "claude-fable-5-1",
	"claude-fable-5":             "claude-fable-5",
	"claude-opus-5-5":            "claude-opus-5-5-high",
	"claude-opus-5-5-high":       "claude-opus-5-5-high",
	"claude-opus-5-5-medium":     "claude-opus-5-5-medium",
	"claude-opus-5-5-low":        "claude-opus-5-5-low",
	"claude-sonnet-5-5":          "claude-sonnet-5-5-high",
	"claude-sonnet-5-5-high":     "claude-sonnet-5-5-high",
	"claude-sonnet-5-5-medium":   "claude-sonnet-5-5-medium",
	"claude-sonnet-5-5-low":      "claude-sonnet-5-5-low",
	"claude-opus-4-8":            "claude-opus-4-8",
	"claude-opus-4-7":            "claude-opus-4-7",
	"claude-opus-4-6-thinking":   "claude-opus-4-6-thinking",
	"claude-opus-4-6":            "claude-opus-4-6-thinking",
	"claude-opus-4-5-thinking":   "claude-opus-4-6-thinking",
	"claude-sonnet-4-6":          "claude-sonnet-4-6",
	"claude-sonnet-4-5":          "claude-sonnet-4-5",
	"claude-sonnet-4-5-thinking": "claude-sonnet-4-6",
	"claude-opus-4-5-20251101":   "claude-opus-4-6-thinking",
	"claude-sonnet-4-5-20250929": "claude-sonnet-4-6",
	"claude-haiku-4-5":           "claude-sonnet-4-6",
	"claude-haiku-4-5-20251001":  "claude-sonnet-4-6",
	// Gemini 2.5 retired models remapped; image-gen models remain exempt.
	"gemini-2.5-flash":               defaultProtocolFallbackModel,
	"gemini-2.5-flash-image":         "gemini-2.5-flash-image",
	"gemini-2.5-flash-image-preview": "gemini-2.5-flash-image",
	"gemini-2.5-flash-lite":          defaultProtocolFallbackModel,
	"gemini-2.5-flash-thinking":      defaultProtocolFallbackModel,
	"gemini-2.5-pro":                 defaultGemini31ProAgentModel,
	// Gemini 3
	"gemini-3-flash":         "gemini-3-flash",
	"gemini-3-pro-high":      "gemini-3-pro-high",
	"gemini-3-pro-low":       "gemini-3-pro-low",
	"gemini-3-flash-preview": "gemini-3-flash",
	"gemini-3-pro-preview":   "gemini-3-pro-high",
	// Gemini 3.1
	defaultGemini31ProAgentModel:     defaultGemini31ProAgentModel,
	"gemini-3.1-pro":                 defaultGemini31ProAgentModel,
	"gemini-3.1-pro-high":            defaultGemini31ProAgentModel,
	"gemini-3.1-pro-low":             "gemini-3.1-pro-low",
	"gemini-3.1-pro-preview":         defaultGemini31ProAgentModel,
	"gemini-3.1-flash-image":         "gemini-3.1-flash-image",
	"gemini-3.1-flash-image-preview": "gemini-3.1-flash-image",
	// Gemini 3.6 / 3.7 / 3.8 Flash tiered
	"gemini-3.6-flash":        "gemini-3.6-flash",
	"gemini-3.6-flash-high":   "gemini-3.6-flash-high",
	"gemini-3.6-flash-low":    "gemini-3.6-flash-low",
	"gemini-3.6-flash-medium": "gemini-3.6-flash-medium",
	"gemini-3.6-flash-tiered": "gemini-3.6-flash-tiered",
	"gemini-3.7-flash":        "gemini-3.7-flash",
	"gemini-3.7-flash-high":   "gemini-3.7-flash-high",
	"gemini-3.7-flash-low":    "gemini-3.7-flash-low",
	"gemini-3.7-flash-medium": "gemini-3.7-flash-medium",
	"gemini-3.7-flash-tiered": "gemini-3.7-flash-tiered",
	"gemini-3.8-flash":        "gemini-3.8-flash",
	"gemini-3.8-flash-high":   "gemini-3.8-flash-high",
	"gemini-3.8-flash-low":    "gemini-3.8-flash-low",
	"gemini-3.8-flash-medium": "gemini-3.8-flash-medium",
	"gemini-3.8-flash-tiered": "gemini-3.8-flash-tiered",
	// Gemini 4
	"gemini-4-carbon":       "gemini-4-carbon",
	"gemini-4-argon":        "gemini-4-argon-high",
	"gemini-4-argon-high":   "gemini-4-argon-high",
	"gemini-4-argon-low":    "gemini-4-argon-low",
	"gemini-4-argon-medium": "gemini-4-argon-medium",
	// Gemini 3 image compatibility aliases
	"gemini-3-pro-image":         "gemini-3.1-flash-image",
	"gemini-3-pro-image-preview": "gemini-3.1-flash-image",
	// Other official models
	"gpt-oss-120b-medium":    "gpt-oss-120b-medium",
	"tab_flash_lite_preview": "tab_flash_lite_preview",
}

// DefaultProtocolSpec returns a fresh deep copy of the built-in default ProtocolSpec.
func DefaultProtocolSpec() *ProtocolSpec {
	mapping := make(map[string]string, len(defaultProtocolModelMapping))
	for k, v := range defaultProtocolModelMapping {
		mapping[k] = v
	}

	return &ProtocolSpec{
		Endpoints: ProtocolEndpoints{
			ProdURL:       defaultProtocolProdURL,
			DailyURL:      defaultProtocolDailyURL,
			SandboxURL:    defaultProtocolSandboxURL,
			DefaultMode:   ProtocolEndpointModeAutoByTier,
			FallbackOrder: []string{ProtocolEndpointModeDaily, ProtocolEndpointModeProd},
		},
		ClientIdentity: ProtocolClientIdentity{
			HubVersion:         defaultProtocolHubVersion,
			HubCL:              defaultProtocolHubCL,
			UATemplate:         defaultProtocolUATemplate,
			DefaultRequestType: defaultProtocolRequestType,
		},
		Models: ProtocolModels{
			DefaultMapping:         mapping,
			RetiredPatterns:        []string{"gemini-2.5-pro*", "gemini-2.5-flash*"},
			WebSearchFallbackModel: defaultProtocolWebSearchFallbackModel,
			FallbackModel:          defaultProtocolFallbackModel,
			PlaceholderEnumMap:     map[string]string{},
		},
		ThinkingWire: ProtocolThinkingWire{
			LevelWireMap: map[string]json.RawMessage{
				"minimal": json.RawMessage(`"MINIMAL"`),
				"low":     json.RawMessage(`"LOW"`),
				"medium":  json.RawMessage(`"MEDIUM"`),
				"high":    json.RawMessage(`"HIGH"`),
				"xhigh":   json.RawMessage(`100`),
			},
			VariantSuffixes:       []string{"-low", "-medium", "-high", "-tiered", "-minimal", "-xhigh", "-max"},
			SliceToolDeclarations: true,
		},
	}
}

// NormalizeProtocolSpec returns a deep-copied ProtocolSpec with any missing or
// empty fields filled from DefaultProtocolSpec.
func NormalizeProtocolSpec(in *ProtocolSpec) *ProtocolSpec {
	def := DefaultProtocolSpec()
	if in == nil {
		return def
	}

	out := DefaultProtocolSpec()

	// Endpoints
	if v := strings.TrimRight(strings.TrimSpace(in.Endpoints.ProdURL), "/"); v != "" {
		out.Endpoints.ProdURL = v
	}
	if v := strings.TrimRight(strings.TrimSpace(in.Endpoints.DailyURL), "/"); v != "" {
		out.Endpoints.DailyURL = v
	}
	if v := strings.TrimRight(strings.TrimSpace(in.Endpoints.SandboxURL), "/"); v != "" {
		out.Endpoints.SandboxURL = v
	}
	if v := strings.ToLower(strings.TrimSpace(in.Endpoints.DefaultMode)); v != "" {
		out.Endpoints.DefaultMode = v
	}
	if len(in.Endpoints.FallbackOrder) > 0 {
		order := make([]string, 0, len(in.Endpoints.FallbackOrder))
		for _, item := range in.Endpoints.FallbackOrder {
			if trimmed := strings.TrimSpace(item); trimmed != "" {
				order = append(order, trimmed)
			}
		}
		if len(order) > 0 {
			out.Endpoints.FallbackOrder = order
		}
	}

	// ClientIdentity
	if v := strings.TrimSpace(in.ClientIdentity.HubVersion); v != "" {
		out.ClientIdentity.HubVersion = v
	}
	if v := strings.TrimSpace(in.ClientIdentity.HubCL); v != "" {
		out.ClientIdentity.HubCL = v
	}
	if v := strings.TrimSpace(in.ClientIdentity.UATemplate); v != "" {
		out.ClientIdentity.UATemplate = v
	}
	if v := strings.TrimSpace(in.ClientIdentity.DefaultRequestType); v != "" {
		out.ClientIdentity.DefaultRequestType = v
	}

	// Models
	if len(in.Models.DefaultMapping) > 0 {
		m := make(map[string]string, len(in.Models.DefaultMapping))
		for k, v := range in.Models.DefaultMapping {
			kTrim := strings.TrimSpace(k)
			vTrim := strings.TrimSpace(v)
			if kTrim != "" && vTrim != "" {
				m[kTrim] = vTrim
			}
		}
		if len(m) > 0 {
			out.Models.DefaultMapping = m
		}
	}
	if in.Models.RetiredPatterns != nil {
		patterns := make([]string, 0, len(in.Models.RetiredPatterns))
		for _, p := range in.Models.RetiredPatterns {
			if trimmed := strings.TrimSpace(p); trimmed != "" {
				patterns = append(patterns, trimmed)
			}
		}
		out.Models.RetiredPatterns = patterns
	}
	if v := strings.TrimSpace(in.Models.WebSearchFallbackModel); v != "" {
		out.Models.WebSearchFallbackModel = v
	}
	if v := strings.TrimSpace(in.Models.FallbackModel); v != "" {
		out.Models.FallbackModel = v
	}
	if in.Models.PlaceholderEnumMap != nil {
		pm := make(map[string]string, len(in.Models.PlaceholderEnumMap))
		for k, v := range in.Models.PlaceholderEnumMap {
			kTrim := strings.TrimSpace(k)
			vTrim := strings.TrimSpace(v)
			if kTrim != "" && vTrim != "" {
				pm[kTrim] = vTrim
			}
		}
		out.Models.PlaceholderEnumMap = pm
	}

	// ThinkingWire
	thinkingTouched := len(in.ThinkingWire.LevelWireMap) > 0 || len(in.ThinkingWire.VariantSuffixes) > 0 || in.ThinkingWire.SliceToolDeclarations
	if len(in.ThinkingWire.LevelWireMap) > 0 {
		wireMap := make(map[string]json.RawMessage, len(def.ThinkingWire.LevelWireMap)+len(in.ThinkingWire.LevelWireMap))
		for k, v := range def.ThinkingWire.LevelWireMap {
			wireMap[k] = append(json.RawMessage(nil), v...)
		}
		for k, v := range in.ThinkingWire.LevelWireMap {
			key := strings.ToLower(strings.TrimSpace(k))
			if key != "" && len(v) > 0 {
				wireMap[key] = append(json.RawMessage(nil), v...)
			}
		}
		out.ThinkingWire.LevelWireMap = wireMap
	}
	if len(in.ThinkingWire.VariantSuffixes) > 0 {
		suffixes := make([]string, 0, len(in.ThinkingWire.VariantSuffixes))
		for _, s := range in.ThinkingWire.VariantSuffixes {
			if trimmed := strings.TrimSpace(s); trimmed != "" {
				suffixes = append(suffixes, trimmed)
			}
		}
		if len(suffixes) > 0 {
			out.ThinkingWire.VariantSuffixes = suffixes
		}
	}
	if thinkingTouched {
		out.ThinkingWire.SliceToolDeclarations = in.ThinkingWire.SliceToolDeclarations
	}

	return out
}

// ParseProtocolSpecJSON parses a full or partial ProtocolSpec JSON payload on
// top of DefaultProtocolSpec, normalizes it, and validates the result.
func ParseProtocolSpecJSON(raw []byte) (*ProtocolSpec, error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return DefaultProtocolSpec(), nil
	}
	spec := DefaultProtocolSpec()
	if err := json.Unmarshal([]byte(trimmed), spec); err != nil {
		return nil, fmt.Errorf("parse protocol spec json: %w", err)
	}
	normalized := NormalizeProtocolSpec(spec)
	if err := ValidateProtocolSpec(normalized); err != nil {
		return nil, err
	}
	return normalized, nil
}

// ValidateProtocolSpec verifies that all fields in spec are well-formed and safe.
func ValidateProtocolSpec(spec *ProtocolSpec) error {
	if spec == nil {
		return errors.New("protocol spec is nil")
	}

	if err := validateEndpointURL("endpoints.prod_url", spec.Endpoints.ProdURL, true); err != nil {
		return err
	}
	if err := validateEndpointURL("endpoints.daily_url", spec.Endpoints.DailyURL, true); err != nil {
		return err
	}
	if err := validateEndpointURL("endpoints.sandbox_url", spec.Endpoints.SandboxURL, false); err != nil {
		return err
	}

	switch strings.ToLower(strings.TrimSpace(spec.Endpoints.DefaultMode)) {
	case ProtocolEndpointModeAutoByTier, ProtocolEndpointModeDaily, ProtocolEndpointModeProd:
	default:
		return fmt.Errorf("invalid endpoints.default_mode %q: must be one of %q, %q, %q",
			spec.Endpoints.DefaultMode, ProtocolEndpointModeAutoByTier, ProtocolEndpointModeDaily, ProtocolEndpointModeProd)
	}

	if len(spec.Endpoints.FallbackOrder) == 0 {
		return errors.New("endpoints.fallback_order must not be empty")
	}
	for i, entry := range spec.Endpoints.FallbackOrder {
		lower := strings.ToLower(strings.TrimSpace(entry))
		switch lower {
		case ProtocolEndpointModeDaily, ProtocolEndpointModeProd, "sandbox":
		default:
			if err := validateEndpointURL(fmt.Sprintf("endpoints.fallback_order[%d]", i), entry, true); err != nil {
				return err
			}
		}
	}

	if NormalizeUserAgentVersion(spec.ClientIdentity.HubVersion) == "" {
		return fmt.Errorf("invalid client_identity.hub_version %q: must match major.minor.patch", spec.ClientIdentity.HubVersion)
	}
	if strings.TrimSpace(spec.ClientIdentity.UATemplate) == "" {
		return errors.New("client_identity.ua_template must not be empty")
	}
	if strings.ContainsAny(spec.ClientIdentity.UATemplate, "\r\n") {
		return errors.New("client_identity.ua_template must not contain CR/LF")
	}
	reqType := strings.TrimSpace(spec.ClientIdentity.DefaultRequestType)
	if reqType == "" || strings.ContainsAny(reqType, " \t\r\n") {
		return fmt.Errorf("invalid client_identity.default_request_type %q", spec.ClientIdentity.DefaultRequestType)
	}

	if strings.TrimSpace(spec.Models.WebSearchFallbackModel) == "" {
		return errors.New("models.web_search_fallback_model must not be empty")
	}
	if strings.TrimSpace(spec.Models.FallbackModel) == "" {
		return errors.New("models.fallback_model must not be empty")
	}

	for level, raw := range spec.ThinkingWire.LevelWireMap {
		if strings.TrimSpace(level) == "" {
			return errors.New("thinking_wire.level_wire_map contains empty key")
		}
		v, err := ParseThinkingLevelRaw(raw)
		if err != nil || v.IsEmpty() {
			return fmt.Errorf("invalid thinking_wire.level_wire_map[%q]: %w", level, err)
		}
	}

	return nil
}

func validateEndpointURL(field, raw string, required bool) error {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		if required {
			return fmt.Errorf("%s is required", field)
		}
		return nil
	}
	if strings.ContainsAny(trimmed, "\r\n") {
		return fmt.Errorf("%s must not contain CR/LF", field)
	}
	u, err := url.Parse(trimmed)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("invalid %s %q: must be an http(s) URL with host", field, raw)
	}
	return nil
}

// SetProtocolSpecResolver registers a thread-safe callback that provides the
// active ProtocolSpec for a given context (typically backed by SettingService).
// Passing nil restores the built-in defaults.
func SetProtocolSpecResolver(fn func(context.Context) *ProtocolSpec) {
	protocolSpecMu.Lock()
	defer protocolSpecMu.Unlock()
	protocolSpecResolver = fn
}

func hasProtocolSpecResolver() bool {
	protocolSpecMu.RLock()
	defer protocolSpecMu.RUnlock()
	return protocolSpecResolver != nil
}

// ResolveProtocolSpec resolves the active ProtocolSpec for ctx, guaranteeing a
// normalized, safe-to-mutate copy even if no resolver is registered or it returns nil.
func ResolveProtocolSpec(ctx context.Context) *ProtocolSpec {
	if ctx == nil {
		ctx = context.Background()
	}
	protocolSpecMu.RLock()
	resolver := protocolSpecResolver
	protocolSpecMu.RUnlock()
	if resolver != nil {
		if resolved := resolver(ctx); resolved != nil {
			return NormalizeProtocolSpec(resolved)
		}
	}
	return DefaultProtocolSpec()
}

// isImageGenModelFamily returns true for image-generation model IDs that are
// exempt from retired text-model remapping (e.g. gemini-2.5-flash-image).
func isImageGenModelFamily(model string) bool {
	lower := strings.ToLower(strings.TrimPrefix(strings.TrimSpace(model), "models/"))
	return strings.Contains(lower, "-image") || strings.HasSuffix(lower, "_image")
}

// matchModelPattern matches model against a case-insensitive glob pattern (* wildcard).
func matchModelPattern(pattern, model string) bool {
	p := strings.ToLower(strings.TrimSpace(pattern))
	m := strings.ToLower(strings.TrimSpace(model))
	if p == "" || m == "" {
		return false
	}
	if !strings.ContainsAny(p, "*?[") {
		return p == m
	}
	matched, err := path.Match(p, m)
	if err != nil {
		return false
	}
	return matched
}

// IsRetiredModel reports whether model matches any retired pattern in the spec,
// exempting image-generation families (e.g. *-image*).
func (s *ProtocolSpec) IsRetiredModel(model string) bool {
	if s == nil {
		s = DefaultProtocolSpec()
	}
	trimmed := strings.TrimPrefix(strings.TrimSpace(model), "models/")
	if trimmed == "" || isImageGenModelFamily(trimmed) {
		return false
	}
	for _, pattern := range s.Models.RetiredPatterns {
		if matchModelPattern(pattern, trimmed) {
			return true
		}
	}
	return false
}

// IsRetiredModel checks whether model is retired under the active ProtocolSpec.
func IsRetiredModel(model string) bool {
	return ResolveProtocolSpec(context.Background()).IsRetiredModel(model)
}

// ResolveThinkingWire resolves a logical thinking level (e.g. "minimal", "low",
// "medium", "high", "xhigh") into its wire ThinkingLevelValue.
func (s *ProtocolSpec) ResolveThinkingWire(level string) (ThinkingLevelValue, bool) {
	if s == nil {
		s = DefaultProtocolSpec()
	}
	key := strings.ToLower(strings.TrimSpace(level))
	if key == "" {
		return ThinkingLevelValue{}, false
	}
	raw, ok := s.ThinkingWire.LevelWireMap[key]
	if !ok || len(raw) == 0 {
		return ThinkingLevelValue{}, false
	}
	val, err := ParseThinkingLevelRaw(raw)
	if err != nil || val.IsEmpty() {
		return ThinkingLevelValue{}, false
	}
	return val, true
}

// ResolveThinkingWire resolves a logical thinking level under the active ProtocolSpec.
func ResolveThinkingWire(level string) (ThinkingLevelValue, bool) {
	return ResolveProtocolSpec(context.Background()).ResolveThinkingWire(level)
}

// ResolveBaseURLs returns an ordered, deduplicated list of upstream base URLs
// for the requested mode ("prod", "daily", "sandbox", or "auto_by_tier"/"").
func (s *ProtocolSpec) ResolveBaseURLs(mode string) []string {
	if s == nil {
		s = DefaultProtocolSpec()
	}

	resolveToken := func(token string) string {
		switch strings.ToLower(strings.TrimSpace(token)) {
		case ProtocolEndpointModeProd:
			return strings.TrimRight(strings.TrimSpace(s.Endpoints.ProdURL), "/")
		case ProtocolEndpointModeDaily:
			return strings.TrimRight(strings.TrimSpace(s.Endpoints.DailyURL), "/")
		case "sandbox":
			return strings.TrimRight(strings.TrimSpace(s.Endpoints.SandboxURL), "/")
		default:
			trimmed := strings.TrimRight(strings.TrimSpace(token), "/")
			if strings.HasPrefix(trimmed, "http://") || strings.HasPrefix(trimmed, "https://") {
				return trimmed
			}
			return ""
		}
	}

	effectiveMode := strings.ToLower(strings.TrimSpace(mode))
	if effectiveMode == "" {
		effectiveMode = strings.ToLower(strings.TrimSpace(s.Endpoints.DefaultMode))
	}

	seen := make(map[string]bool, 4)
	result := make([]string, 0, 4)
	appendUnique := func(u string) {
		if u == "" || seen[u] {
			return
		}
		seen[u] = true
		result = append(result, u)
	}

	switch effectiveMode {
	case ProtocolEndpointModeProd:
		appendUnique(resolveToken(ProtocolEndpointModeProd))
	case ProtocolEndpointModeDaily:
		appendUnique(resolveToken(ProtocolEndpointModeDaily))
	case "sandbox":
		appendUnique(resolveToken("sandbox"))
	}

	for _, token := range s.Endpoints.FallbackOrder {
		appendUnique(resolveToken(token))
	}

	// Ensure prod and daily are present if fallback_order omitted them.
	if len(result) == 0 {
		appendUnique(resolveToken(ProtocolEndpointModeDaily))
		appendUnique(resolveToken(ProtocolEndpointModeProd))
	}

	return result
}

// ResolveBaseURLs returns ordered base URLs for mode under the active ProtocolSpec.
func ResolveBaseURLs(mode string) []string {
	return ResolveProtocolSpec(context.Background()).ResolveBaseURLs(mode)
}

// ResolveUserAgent formats the Antigravity User-Agent header using overrideVersion
// (when valid) or the spec's HubVersion and UATemplate.
func (s *ProtocolSpec) ResolveUserAgent(overrideVersion string) string {
	if s == nil {
		s = DefaultProtocolSpec()
	}
	version := NormalizeUserAgentVersion(overrideVersion)
	if version == "" {
		version = NormalizeUserAgentVersion(s.ClientIdentity.HubVersion)
	}
	if version == "" {
		version = defaultProtocolHubVersion
	}

	tmpl := strings.TrimSpace(s.ClientIdentity.UATemplate)
	if tmpl == "" {
		tmpl = defaultProtocolUATemplate
	}

	switch {
	case strings.Contains(tmpl, "{version}"):
		out := strings.ReplaceAll(tmpl, "{version}", version)
		out = strings.ReplaceAll(out, "{cl}", strings.TrimSpace(s.ClientIdentity.HubCL))
		return out
	case strings.Contains(tmpl, "%s"):
		return fmt.Sprintf(tmpl, version)
	default:
		return tmpl
	}
}

// ResolveUserAgent formats the User-Agent header under the active ProtocolSpec.
func ResolveUserAgent(overrideVersion string) string {
	return ResolveProtocolSpec(context.Background()).ResolveUserAgent(overrideVersion)
}

// ResolvePlaceholderModel resolves an upstream placeholder enum identifier
// (e.g. MODEL_PLACEHOLDER_M*) to its canonical model ID if configured.
func (s *ProtocolSpec) ResolvePlaceholderModel(model string) (string, bool) {
	if s == nil || len(s.Models.PlaceholderEnumMap) == 0 {
		return "", false
	}
	trimmed := strings.TrimSpace(model)
	if mapped, ok := s.Models.PlaceholderEnumMap[trimmed]; ok && strings.TrimSpace(mapped) != "" {
		return strings.TrimSpace(mapped), true
	}
	return "", false
}

// ResolveModelMapping looks up a model in the spec's DefaultMapping.
func (s *ProtocolSpec) ResolveModelMapping(model string) (string, bool) {
	if s == nil {
		s = DefaultProtocolSpec()
	}
	trimmed := strings.TrimPrefix(strings.TrimSpace(model), "models/")
	if mapped, ok := s.Models.DefaultMapping[trimmed]; ok && strings.TrimSpace(mapped) != "" {
		return strings.TrimSpace(mapped), true
	}
	return "", false
}

// ResolveTargetModel applies placeholder resolution and retired-model remapping
// to a target model ID. When preMapped is false, it also consults DefaultMapping.
func (s *ProtocolSpec) ResolveTargetModel(model string, preMapped bool) string {
	if s == nil {
		s = DefaultProtocolSpec()
	}
	target := strings.TrimSpace(model)
	if target == "" {
		return ""
	}
	if resolved, ok := s.ResolvePlaceholderModel(target); ok {
		target = resolved
	}
	if !preMapped {
		if mapped, ok := s.ResolveModelMapping(target); ok {
			target = mapped
		}
	}
	if s.IsRetiredModel(target) {
		if mapped, ok := s.ResolveModelMapping(target); ok && !s.IsRetiredModel(mapped) {
			return mapped
		}
		if fallback := strings.TrimSpace(s.Models.FallbackModel); fallback != "" {
			return fallback
		}
	}
	return target
}
