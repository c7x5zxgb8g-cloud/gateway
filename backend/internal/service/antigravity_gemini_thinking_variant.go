package service

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"

	"github.com/Wei-Shaw/sub2api/internal/pkg/antigravity"
)

// Gemini 原生请求（/v1beta/models/{model}:generateContent 等）经 Antigravity 账号转发时，
// 客户端（如 Antigravity CLI / go-genai）习惯发"裸"模型名（gemini-3.8-flash）并用
// generationConfig.thinkingConfig 表达思考深度；而 Antigravity 上游的模型目录只有
// gemini-3.8-flash-low / -medium / -high / -tiered 等带后缀的变体，裸名直接转发会被上游
// 以 404 "Requested entity was not found." 拒绝。
//
// 这里在账号 model_mapping 没有为裸名配置显式条目、但配置了它的后缀变体时，
// 按 thinkingConfig 自动挑一个变体：
//   - thinkingLevel: "minimal" / "low" / "medium" / "high" / "xhigh"（含线协议整数如 100）→ 同名后缀
//   - thinkingBudget: -1（动态）→ high；0 → low；1..1024 → low；1025..8192 → medium；>8192 → high
//   - 未携带 thinkingConfig → high（与 Gemini 3 系列默认开启动态思考一致）
// 选中的后缀在映射表里不存在时按 high → medium → low → tiered 的顺序降级到存在的变体。
// 显式映射（裸名本身在 model_mapping 里）始终优先，行为与现在完全一致。

// geminiThinkingTierSuffixes 是 Gemini 模型 ID 上表示思考档位的全部后缀（统一小写）。
// Antigravity 目录除 -low/-medium/-high/-tiered 外还会登记 -xhigh 等档位（如 gemini-4-neon-xhigh），
// 判断“是否已带档位后缀”、出站是否叠加 thinkingLevel、以及用量审计识别档位变体都以此为准。
// 注意：裸名自动解析时的候选档位顺序是另一份列表（见 resolveGeminiThinkingVariantForLevel），
// 不会因为这里多列了后缀而主动升档。
var geminiThinkingTierSuffixes = []string{"-minimal", "-low", "-medium", "-high", "-xhigh", "-max", "-tiered"}

const (
	geminiThinkingBudgetLowMax    = 1024
	geminiThinkingBudgetMediumMax = 8192
)

type geminiThinkingConfigProbe struct {
	GenerationConfig struct {
		ThinkingConfig *struct {
			ThinkingBudget *json.Number                   `json:"thinkingBudget"`
			ThinkingLevel  antigravity.ThinkingLevelValue `json:"thinkingLevel"`
		} `json:"thinkingConfig"`
	} `json:"generationConfig"`
}

func activeGeminiThinkingVariantSuffixes(ctx context.Context) []string {
	if spec := antigravity.ResolveProtocolSpec(ctx); spec != nil && len(spec.ThinkingWire.VariantSuffixes) > 0 {
		return spec.ThinkingWire.VariantSuffixes
	}
	return geminiThinkingTierSuffixes
}

// hasGeminiThinkingVariantSuffix 判断模型名是否已经带了思考深度后缀。
// 已带后缀（包括 -xhigh）的模型名不再参与裸名变体解析，直接走常规映射。
func hasGeminiThinkingVariantSuffix(model string) bool {
	return hasGeminiThinkingVariantSuffixWithContext(context.Background(), model)
}

func hasGeminiThinkingVariantSuffixWithContext(ctx context.Context, model string) bool {
	_, ok := trimGeminiThinkingTierSuffixWithContext(ctx, strings.TrimSpace(model))
	return ok
}

// trimGeminiThinkingTierSuffix 去掉 Gemini 模型 ID 末尾的思考档位后缀，返回 (基础模型名, 是否带后缀)。
// 比较不区分大小写，返回的基础模型名保留原始大小写；去掉后缀后为空的名字不视为档位变体。
func trimGeminiThinkingTierSuffix(model string) (string, bool) {
	return trimGeminiThinkingTierSuffixWithContext(context.Background(), model)
}

func trimGeminiThinkingTierSuffixWithContext(ctx context.Context, model string) (string, bool) {
	lower := strings.ToLower(model)
	for _, rawSuffix := range activeGeminiThinkingVariantSuffixes(ctx) {
		suffix := strings.ToLower(strings.TrimSpace(rawSuffix))
		if suffix != "" && strings.HasSuffix(lower, suffix) && len(model) > len(suffix) {
			return model[:len(model)-len(suffix)], true
		}
	}
	return model, false
}

// extractGeminiThinkingVariantSuffix 从模型名末尾提取思考档位后缀对应的逻辑档位（如 "-xhigh" -> "xhigh"）。
func extractGeminiThinkingVariantSuffix(ctx context.Context, model string) (string, bool) {
	lower := strings.ToLower(strings.TrimPrefix(strings.TrimSpace(model), "models/"))
	for _, suffix := range activeGeminiThinkingVariantSuffixes(ctx) {
		normSuffix := strings.ToLower(strings.TrimSpace(suffix))
		if normSuffix != "" && strings.HasSuffix(lower, normSuffix) {
			return strings.TrimPrefix(normSuffix, "-"), true
		}
	}
	return "", false
}

// resolveLogicalThinkingLevelFromValue 将 ThinkingLevelValue（字符串或整数，如 "xhigh" / 100 / "MEDIUM"）
// 归一为逻辑档位名（如 "minimal"/"low"/"medium"/"high"/"xhigh"）。
func resolveLogicalThinkingLevelFromValue(spec *antigravity.ProtocolSpec, val antigravity.ThinkingLevelValue) string {
	if val.IsEmpty() {
		return ""
	}
	if spec == nil {
		spec = antigravity.DefaultProtocolSpec()
	}

	// 1. 整数线协议值（如 100 -> "xhigh"）：反向匹配 LevelWireMap
	if intVal, isInt := val.Int(); isInt {
		for level, raw := range spec.ThinkingWire.LevelWireMap {
			if parsed, err := antigravity.ParseThinkingLevelRaw(raw); err == nil {
				if wireInt, ok := parsed.Int(); ok && wireInt == intVal {
					return strings.ToLower(strings.TrimSpace(level))
				}
			}
		}
		return ""
	}

	// 2. 字符串值：优先直接匹配已知档位或 LevelWireMap 键/值
	lower := strings.ToLower(strings.TrimSpace(val.String()))
	if lower == "" {
		return ""
	}
	if _, ok := spec.ThinkingWire.LevelWireMap[lower]; ok {
		return lower
	}
	switch lower {
	case "minimal", "low", "medium", "high", "xhigh":
		return lower
	}
	for level, raw := range spec.ThinkingWire.LevelWireMap {
		if parsed, err := antigravity.ParseThinkingLevelRaw(raw); err == nil {
			if _, isInt := parsed.Int(); !isInt && strings.EqualFold(parsed.String(), lower) {
				return strings.ToLower(strings.TrimSpace(level))
			}
		}
	}
	return ""
}

// resolveGeminiThinkingWire 按 ProtocolSpec 解析思考档位的线协议表示（如 xhigh -> JSON 整数 100）。
func resolveGeminiThinkingWire(ctx context.Context, level string) (antigravity.ThinkingLevelValue, bool) {
	return antigravity.ResolveProtocolSpec(ctx).ResolveThinkingWire(level)
}

// normalizeGeminiThinkingConfigMap 将单个 thinkingConfig map 中的 thinkingLevel/thinking_level
// 按 ProtocolSpec.ResolveThinkingWire 规范化（例如 "xhigh" -> JSON 整数 100）。
// 对与线协议大小写等价的字符串（如 "low" vs "LOW"），保留原样以避免干扰现有客户端与计费测试。
func normalizeGeminiThinkingConfigMap(spec *antigravity.ProtocolSpec, cfgMap map[string]any) bool {
	if spec == nil || cfgMap == nil {
		return false
	}
	changed := false
	for _, key := range []string{"thinkingLevel", "thinking_level"} {
		rawVal, exists := cfgMap[key]
		if !exists || rawVal == nil {
			continue
		}
		encoded, err := json.Marshal(rawVal)
		if err != nil {
			continue
		}
		parsed, err := antigravity.ParseThinkingLevelRaw(encoded)
		if err != nil || parsed.IsEmpty() {
			continue
		}
		logical := resolveLogicalThinkingLevelFromValue(spec, parsed)
		if logical == "" {
			continue
		}
		wireVal, ok := spec.ResolveThinkingWire(logical)
		if !ok || wireVal.IsEmpty() {
			continue
		}
		if wireInt, isInt := wireVal.Int(); isInt {
			// 如果原本不是相同的整数（例如原本是字符串 "xhigh"），则重写为整数（如 100）
			if curInt, curIsInt := parsed.Int(); !curIsInt || curInt != wireInt {
				cfgMap[key] = wireVal
				changed = true
			}
			continue
		}
		// 线协议为字符串：仅当与当前值非大小写等价时才重写（如自定义别名映射）
		if curIsStr := func() bool { _, isInt := parsed.Int(); return !isInt }(); !curIsStr || !strings.EqualFold(parsed.String(), wireVal.String()) {
			cfgMap[key] = wireVal
			changed = true
		}
	}
	return changed
}

// normalizeGeminiThinkingWireInEnvelope 在 OrderedGeminiEnvelope 上原地规范化 thinkingLevel 线协议值。
func normalizeGeminiThinkingWireInEnvelope(ctx context.Context, env *antigravity.OrderedGeminiEnvelope) bool {
	if env == nil {
		return false
	}
	spec := antigravity.ResolveProtocolSpec(ctx)
	modified := false

	processGenCfg := func(raw json.RawMessage) (json.RawMessage, bool) {
		trimmed := bytes.TrimSpace(raw)
		if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
			return raw, false
		}
		var genCfg map[string]any
		if err := json.Unmarshal(trimmed, &genCfg); err != nil || genCfg == nil {
			return raw, false
		}
		cfgChanged := false
		for _, tcKey := range []string{"thinkingConfig", "thinking_config"} {
			tc, ok := genCfg[tcKey].(map[string]any)
			if !ok {
				continue
			}
			if normalizeGeminiThinkingConfigMap(spec, tc) {
				cfgChanged = true
			}
		}
		if !cfgChanged {
			return raw, false
		}
		encoded, err := json.Marshal(genCfg)
		if err != nil {
			return raw, false
		}
		return encoded, true
	}

	if updated, ok := processGenCfg(env.GenerationConfig); ok {
		env.GenerationConfig = updated
		modified = true
	}
	if snakeRaw, exists := env.GetExtra("generation_config"); exists {
		if updated, ok := processGenCfg(snakeRaw); ok {
			env.SetExtra("generation_config", updated)
			modified = true
		}
	}

	return modified
}

// applyGeminiThinkingVariantWire 将请求体中的 thinkingLevel 按 ProtocolSpec 规范化为线协议值；
// 若模型名带有映射到整数线协议值的变体后缀（如 "-xhigh" -> 100）且请求体未显式设置 thinkingLevel，
// 自动写入对应的 ThinkingLevelValue（JSON 整数 100）。
func applyGeminiThinkingVariantWire(ctx context.Context, body []byte, requestedModel string) ([]byte, error) {
	var env antigravity.OrderedGeminiEnvelope
	if err := json.Unmarshal(body, &env); err != nil {
		return nil, err
	}

	spec := antigravity.ResolveProtocolSpec(ctx)
	modified := normalizeGeminiThinkingWireInEnvelope(ctx, &env)

	if suffixLevel, ok := extractGeminiThinkingVariantSuffix(ctx, requestedModel); ok {
		if wireVal, found := spec.ResolveThinkingWire(suffixLevel); found {
			if _, isInt := wireVal.Int(); isInt {
				// 仅当请求体尚未设置 thinkingLevel / thinking_level 时写入整数 wire 值（如 -xhigh -> 100）
				var genCfg map[string]any
				if trimmed := bytes.TrimSpace(env.GenerationConfig); len(trimmed) > 0 && !bytes.Equal(trimmed, []byte("null")) {
					_ = json.Unmarshal(trimmed, &genCfg)
				}
				if genCfg == nil {
					genCfg = make(map[string]any)
				}
				tc, _ := genCfg["thinkingConfig"].(map[string]any)
				if tc == nil {
					tc = make(map[string]any)
					genCfg["thinkingConfig"] = tc
				}
				_, hasCamel := tc["thinkingLevel"]
				_, hasSnake := tc["thinking_level"]
				if !hasCamel && !hasSnake {
					tc["thinkingLevel"] = wireVal
					if encoded, err := json.Marshal(genCfg); err == nil {
						env.GenerationConfig = encoded
						modified = true
					}
				}
			}
		}
	}

	if !modified {
		return body, nil
	}
	return json.Marshal(env)
}

// geminiThinkingLevelFromBody 从 Gemini 原生请求体推导期望的思考档位（minimal/low/medium/high/xhigh）。
// 解析失败或未携带 thinkingConfig 时返回 "high"。
func geminiThinkingLevelFromBody(body []byte) string {
	return geminiThinkingLevelFromBodyWithContext(context.Background(), body)
}

func geminiThinkingLevelFromBodyWithContext(ctx context.Context, body []byte) string {
	if len(body) == 0 {
		return "high"
	}
	var probe geminiThinkingConfigProbe
	if err := json.Unmarshal(body, &probe); err != nil || probe.GenerationConfig.ThinkingConfig == nil {
		return "high"
	}
	tc := probe.GenerationConfig.ThinkingConfig
	if logical := resolveLogicalThinkingLevelFromValue(antigravity.ResolveProtocolSpec(ctx), tc.ThinkingLevel); logical != "" {
		return logical
	}
	if tc.ThinkingBudget == nil {
		return "high"
	}
	budget, err := tc.ThinkingBudget.Float64()
	if err != nil {
		return "high"
	}
	switch {
	case budget < 0:
		return "high" // -1 = 动态思考
	case budget <= geminiThinkingBudgetLowMax:
		return "low" // 含 0（关闭思考）：上游没有"无思考"变体，取最浅档，budget 本身仍原样透传
	case budget <= geminiThinkingBudgetMediumMax:
		return "medium"
	default:
		return "high"
	}
}

// geminiThinkingLevelFromClaudeBody 结合兼容层转换后的 output_config.effort 与 thinking 配置推导档位。
// OpenAI Responses / Chat Completions 在 effort=low/minimal/none 时可能只写 output_config.effort 而不写 thinking，
// 优先读取显式 effort 可避免裸 Gemini 模型被默认归入 high 变体。
func geminiThinkingLevelFromClaudeBody(claudeBody []byte, thinking *antigravity.ThinkingConfig) string {
	switch parseClaudeThinkingIntent(claudeBody).tier {
	case "minimal", "low":
		return "low"
	case "medium":
		return "medium"
	case "high":
		return "high"
	default:
		return geminiThinkingLevelFromClaudeThinking(thinking)
	}
}

// geminiThinkingLevelFromClaudeThinking 用 Claude Messages 协议的 thinking 配置推导档位，
// 阈值与 geminiThinkingLevelFromBody 保持一致，使同一请求无论走 Gemini 原生还是
// Chat Completions / Messages 兼容层都落到同一个上游变体。
func geminiThinkingLevelFromClaudeThinking(thinking *antigravity.ThinkingConfig) string {
	if thinking == nil {
		return "high"
	}
	if strings.EqualFold(strings.TrimSpace(thinking.Type), "disabled") {
		return "low"
	}
	budget := thinking.BudgetTokens
	switch {
	case budget <= 0:
		return "high" // 动态思考 / 未指定预算
	case budget <= geminiThinkingBudgetLowMax:
		return "low"
	case budget <= geminiThinkingBudgetMediumMax:
		return "medium"
	default:
		return "high"
	}
}

// resolveGeminiThinkingVariant 为裸 Gemini 模型名挑选账号映射表里存在的思考深度变体。
// 返回 (映射后的上游模型名, 是否命中)。未命中时调用方应回退到常规 getMappedModel 流程。
func resolveGeminiThinkingVariant(account *Account, requestedModel string, body []byte) (string, bool) {
	return resolveGeminiThinkingVariantForLevel(account, requestedModel, geminiThinkingLevelFromBody(body))
}

// resolveGeminiThinkingVariantForLevel 是 resolveGeminiThinkingVariant 的协议无关内核：
// 调用方负责按自身协议推导 preferred 档位（Gemini 原生读 generationConfig.thinkingConfig，
// Claude/OpenAI 兼容层读 thinking.budget_tokens），此处只做映射查找与降级。
func resolveGeminiThinkingVariantForLevel(account *Account, requestedModel string, preferred string) (string, bool) {
	if account == nil {
		return "", false
	}
	model := strings.TrimSpace(strings.TrimPrefix(requestedModel, "models/"))
	if !strings.HasPrefix(model, "gemini-") || hasGeminiThinkingVariantSuffix(model) {
		return "", false
	}
	mapping := account.GetModelMapping()
	if len(mapping) == 0 {
		return "", false
	}
	// 裸名本身若已映射到其他具体模型（如 gemini-3.8-flash → gemini-3.8-flash-tiered、
	// gemini-3.1-pro → gemini-pro-agent），尊重显式别名配置。
	// 若裸名映射目标是自己（如前端从 DefaultAntigravityModelMapping 拉取并持久化的
	// gemini-3.8-flash → gemini-3.8-flash，或 ensureAntigravityDefaultPassthroughs 注入的条目），
	// 当映射表中存在该模型的精确思考变体（-high/-medium/-low/-tiered/-xhigh/-minimal）时继续解析变体，
	// 避免把上游不存在的裸名直接发出导致 404；而对已在映射表中的真实裸模型（如 gemini-2.5-flash），
	// 仅查找精确变体键以避免被通配符误匹配。
	mapped, modelMatched := resolveRequestedModelInMapping(mapping, model)
	if modelMatched && strings.TrimSpace(mapped) != model {
		return "", false
	}

	preferred = strings.ToLower(strings.TrimSpace(preferred))
	if preferred == "" {
		preferred = "high"
	}
	fallbackOrder := []string{"high", "medium", "low", "tiered"}
	if preferred == "minimal" {
		fallbackOrder = []string{"low", "medium", "high", "tiered"}
	}
	order := []string{preferred}
	for _, level := range fallbackOrder {
		if level != preferred {
			order = append(order, level)
		}
	}
	for _, level := range order {
		candidate := model + "-" + level
		var (
			variantMapped  string
			variantMatched bool
		)
		if modelMatched {
			variantMapped, variantMatched = mapping[candidate]
		} else {
			variantMapped, variantMatched = resolveRequestedModelInMapping(mapping, candidate)
		}
		if variantMatched && strings.TrimSpace(variantMapped) != "" {
			return variantMapped, true
		}
	}
	return "", false
}
