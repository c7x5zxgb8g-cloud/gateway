package antigravity

import (
	"fmt"
	"maps"
	"slices"
	"strings"
)

// CleanJSONSchema 清理 JSON Schema，移除 Antigravity/Gemini 不支持的字段
// 参考 Antigravity-Manager/src-tauri/src/proxy/common/json_schema.rs 实现
// 确保 schema 符合 JSON Schema draft 2020-12 且适配 Gemini v1internal
func CleanJSONSchema(schema map[string]any) map[string]any {
	if schema == nil {
		return nil
	}
	// 0. 预处理：展开 $ref (Schema Flattening)
	// (Go map 是引用的，直接修改 schema)
	flattenRefs(schema, extractDefs(schema))

	// 递归清理
	cleaned := cleanJSONSchemaRecursive(schema)
	result, ok := cleaned.(map[string]any)
	if !ok {
		return nil
	}

	return result
}

// extractDefs 提取并移除定义的 helper
func extractDefs(schema map[string]any) map[string]any {
	defs := make(map[string]any)
	if d, ok := schema["$defs"].(map[string]any); ok {
		for k, v := range d {
			defs[k] = v
		}
		delete(schema, "$defs")
	}
	if d, ok := schema["definitions"].(map[string]any); ok {
		for k, v := range d {
			defs[k] = v
		}
		delete(schema, "definitions")
	}
	return defs
}

// flattenRefs 递归展开 $ref
func flattenRefs(schema map[string]any, defs map[string]any) {
	if len(defs) == 0 {
		return // 无需展开
	}

	// 检查并替换 $ref
	if ref, ok := schema["$ref"].(string); ok {
		delete(schema, "$ref")
		// 解析引用名 (例如 #/$defs/MyType -> MyType)
		parts := strings.Split(ref, "/")
		refName := parts[len(parts)-1]

		if defSchema, exists := defs[refName]; exists {
			if defMap, ok := defSchema.(map[string]any); ok {
				// 合并定义内容 (不覆盖现有 key)
				for k, v := range defMap {
					if _, has := schema[k]; !has {
						schema[k] = deepCopy(v) // 需深拷贝避免共享引用
					}
				}
				// 递归处理刚刚合并进来的内容
				flattenRefs(schema, defs)
			}
		}
	}

	// 遍历子节点
	for _, v := range schema {
		if subMap, ok := v.(map[string]any); ok {
			flattenRefs(subMap, defs)
		} else if subArr, ok := v.([]any); ok {
			for _, item := range subArr {
				if itemMap, ok := item.(map[string]any); ok {
					flattenRefs(itemMap, defs)
				}
			}
		}
	}
}

// deepCopy 深拷贝 (简单实现，仅针对 JSON 类型)
func deepCopy(src any) any {
	if src == nil {
		return nil
	}
	switch v := src.(type) {
	case map[string]any:
		dst := make(map[string]any)
		for k, val := range v {
			dst[k] = deepCopy(val)
		}
		return dst
	case []any:
		dst := make([]any, len(v))
		for i, val := range v {
			dst[i] = deepCopy(val)
		}
		return dst
	default:
		return src
	}
}

// cleanJSONSchemaRecursive 递归核心清理逻辑
// 返回处理后的值 (通常是 input map，但可能修改内部结构)
func cleanJSONSchemaRecursive(value any) any {
	schemaMap, ok := value.(map[string]any)
	if !ok {
		return value
	}

	// 0. [NEW] 合并 allOf
	mergeAllOf(schemaMap)

	// 0.5 [FIX] 处理 Draft 2020-12 的 prefixItems (元组定义)
	if prefixItemsVal, hasPrefix := schemaMap["prefixItems"]; hasPrefix {
		if prefixItems, ok := prefixItemsVal.([]any); ok && len(prefixItems) > 0 {
			itemsVal, hasItems := schemaMap["items"]
			_, itemsIsBool := itemsVal.(bool)
			// 如果没有 items，或者 items 为 nil，或者 items 是布尔值（如 Draft 2020-12 中表示元组闭合的 items: false），
			// 用选出的最佳元组项填充 items，以满足 Gemini 对 array.items 必须为合法 Schema 对象的规范。
			if !hasItems || itemsVal == nil || itemsIsBool {
				best := extractBestSchemaFromUnion(prefixItems)
				if best == nil {
					best = map[string]any{"type": "string"}
				}
				schemaMap["items"] = best
			}
		}
		// 无论 prefixItems 是否为空数组，都彻底删除 prefixItems 关键字以防 Gemini 400
		delete(schemaMap, "prefixItems")
	}

	// 0.6 预先归约 JSON Schema 联合 type 数组（如 ["string", "null"] / ["null", "integer"]）
	isEffectivelyNullable := normalizeTypeArray(schemaMap)

	// 1. [CRITICAL] 深度递归处理子项
	if props, ok := schemaMap["properties"].(map[string]any); ok {
		for _, v := range props {
			cleanJSONSchemaRecursive(v)
		}
	}
	if items, ok := schemaMap["items"]; ok {
		// [FIX] Gemini 期望 "items" 是单个 Schema 对象（列表验证），而不是数组（元组验证）。
		if itemsArr, ok := items.([]any); ok {
			// 策略：将元组 [A, B] 视为 A、B 中的最佳匹配项。
			best := extractBestSchemaFromUnion(itemsArr)
			if best == nil {
				// 回退到通用字符串
				best = map[string]any{"type": "string"}
			}
			// 用处理后的对象替换原有数组
			cleanedBest := cleanJSONSchemaRecursive(best)
			schemaMap["items"] = cleanedBest
		} else {
			cleanJSONSchemaRecursive(items)
		}
	}
	// 如果既无 properties 也无 items，遍历其他 map/slice 子项递归；
	// 跳过 anyOf/oneOf，避免 {"type":"null"} 分支在 union 展平前被过早改写为 string。
	if !hasKey(schemaMap, "properties") && !hasKey(schemaMap, "items") {
		for k, v := range schemaMap {
			if k == "anyOf" || k == "oneOf" {
				continue
			}
			if _, isMap := v.(map[string]any); isMap {
				cleanJSONSchemaRecursive(v)
			} else if arr, isArr := v.([]any); isArr {
				for _, item := range arr {
					cleanJSONSchemaRecursive(item)
				}
			}
		}
	}

	// 2. [FIX] 展平 anyOf/oneOf 联合类型（含标量可空/枚举/类型联合与对象分支合并）
	if unionNullable := flattenUnionSchema(schemaMap); unionNullable {
		isEffectivelyNullable = true
	}

	// 3. [SAFETY] 检查当前对象是否为 JSON Schema 节点
	looksLikeSchema := hasKey(schemaMap, "type") ||
		hasKey(schemaMap, "properties") ||
		hasKey(schemaMap, "items") ||
		hasKey(schemaMap, "enum") ||
		hasKey(schemaMap, "const") ||
		hasKey(schemaMap, "anyOf") ||
		hasKey(schemaMap, "oneOf") ||
		hasKey(schemaMap, "allOf")

	if looksLikeSchema {
		// 4. [ROBUST] 约束迁移与 const 规范化
		migrateConstraints(schemaMap)

		// 规范化 const 关键字 (Draft 6+ 转换为 Gemini 兼容的 enum: [const])
		if constVal, exists := schemaMap["const"]; exists {
			if _, hasEnum := schemaMap["enum"]; !hasEnum {
				schemaMap["enum"] = []any{constVal}
			} else if constant, ok := constVal.(string); ok {
				if existing, ok := schemaMap["enum"].([]any); ok {
					// Both constraints apply; preserve their intersection before dropping const.
					values := []any{}
					for _, value := range existing {
						if text, ok := value.(string); ok && text == constant {
							values = append(values, constant)
							break
						}
					}
					schemaMap["enum"] = values
				}
			}
			if _, hasType := schemaMap["type"]; !hasType {
				switch constVal.(type) {
				case string:
					schemaMap["type"] = "string"
				case int, int32, int64:
					schemaMap["type"] = "integer"
				case float32, float64:
					schemaMap["type"] = "number"
				case bool:
					schemaMap["type"] = "boolean"
				default:
					schemaMap["type"] = "string"
				}
			}
			delete(schemaMap, "const")
		}

		// 5. [CRITICAL] 白名单过滤
		allowedFields := map[string]bool{
			"type":        true,
			"description": true,
			"properties":  true,
			"required":    true,
			"items":       true,
			"enum":        true,
			"title":       true,
		}
		for k := range schemaMap {
			if !allowedFields[k] {
				delete(schemaMap, k)
			}
		}

		// 6. 处理 type 字段 (Lowercase + Nullable 提取)
		if typeVal, exists := schemaMap["type"]; exists {
			var selectedType string
			switch v := typeVal.(type) {
			case string:
				lower := strings.ToLower(v)
				if lower == "null" {
					isEffectivelyNullable = true
					selectedType = "string" // fallback
				} else {
					selectedType = lower
				}
			case []any:
				selected, hasNull := reduceTypeList(v)
				if hasNull {
					isEffectivelyNullable = true
				}
				selectedType = selected
			case []string:
				asAny := make([]any, len(v))
				for i, s := range v {
					asAny[i] = s
				}
				selected, hasNull := reduceTypeList(asAny)
				if hasNull {
					isEffectivelyNullable = true
				}
				selectedType = selected
			}
			if selectedType == "" {
				selectedType = "string"
			}
			schemaMap["type"] = selectedType
		} else {
			// 如果没有 type，但有 properties/items/enum，推断并补全
			if hasKey(schemaMap, "properties") {
				schemaMap["type"] = "object"
			} else if hasKey(schemaMap, "items") {
				schemaMap["type"] = "array"
			} else if enumArr, ok := schemaMap["enum"].([]any); ok && len(enumArr) > 0 {
				// [FIX] 针对仅含 enum 的 schema，按其元素类型推断标量类型，避免被误判为 object 并注入 reason 属性
				switch enumArr[0].(type) {
				case int, int32, int64:
					schemaMap["type"] = "integer"
				case float32, float64:
					schemaMap["type"] = "number"
				case bool:
					schemaMap["type"] = "boolean"
				default:
					schemaMap["type"] = "string"
				}
			} else if hasKey(schemaMap, "enum") {
				schemaMap["type"] = "string"
			} else {
				schemaMap["type"] = "object"
			}
		}

		// 7. [SAFETY] 处理空 Object
		if t, _ := schemaMap["type"].(string); t == "object" {
			hasProps := false
			if props, ok := schemaMap["properties"].(map[string]any); ok && len(props) > 0 {
				hasProps = true
			}
			if !hasProps {
				schemaMap["properties"] = map[string]any{
					"reason": map[string]any{
						"type":        "string",
						"description": "Reason for calling this tool",
					},
				}
				schemaMap["required"] = []any{"reason"}
			}
		}

		// 8. Gemini 只允许 array 携带 items，且 items 必须是非空 Schema 对象。
		if t, _ := schemaMap["type"].(string); t == "array" {
			if items, ok := schemaMap["items"].(map[string]any); !ok || len(items) == 0 {
				schemaMap["items"] = map[string]any{
					"type": "string",
				}
			}
		} else {
			delete(schemaMap, "items")
		}

		// 9. [SAFETY] Required 字段对齐
		if props, ok := schemaMap["properties"].(map[string]any); ok {
			if req, ok := schemaMap["required"].([]any); ok {
				var validReq []any
				for _, r := range req {
					if rStr, ok := r.(string); ok {
						if _, exists := props[rStr]; exists {
							validReq = append(validReq, r)
						}
					}
				}
				if len(validReq) > 0 {
					schemaMap["required"] = validReq
				} else {
					delete(schemaMap, "required")
				}
			}
		}

		if isEffectivelyNullable {
			desc, _ := schemaMap["description"].(string)
			if !strings.Contains(desc, "nullable") {
				if desc != "" {
					desc += " "
				}
				desc += "(nullable)"
				schemaMap["description"] = desc
			}
		}

		// 9. Enum 值强制转字符串
		if enumVals, ok := schemaMap["enum"].([]any); ok {
			hasNonString := false
			for i, val := range enumVals {
				if _, isStr := val.(string); !isStr {
					hasNonString = true
					if val == nil {
						enumVals[i] = "null"
					} else {
						enumVals[i] = fmt.Sprintf("%v", val)
					}
				}
			}
			// If we mandated string values, we must ensure type is string
			if hasNonString {
				schemaMap["type"] = "string"
			}
		}
	}

	return schemaMap
}

func hasKey(m map[string]any, k string) bool {
	_, ok := m[k]
	return ok
}

func migrateConstraints(m map[string]any) {
	constraints := []struct {
		key   string
		label string
	}{
		{"minLength", "minLen"},
		{"maxLength", "maxLen"},
		{"pattern", "pattern"},
		{"minimum", "min"},
		{"maximum", "max"},
		{"multipleOf", "multipleOf"},
		{"exclusiveMinimum", "exclMin"},
		{"exclusiveMaximum", "exclMax"},
		{"minItems", "minItems"},
		{"maxItems", "maxItems"},
		{"propertyNames", "propertyNames"},
		{"format", "format"},
	}

	var hints []string
	for _, c := range constraints {
		if val, ok := m[c.key]; ok && val != nil {
			hints = append(hints, fmt.Sprintf("%s: %v", c.label, val))
		}
	}

	if len(hints) > 0 {
		suffix := fmt.Sprintf(" [Constraint: %s]", strings.Join(hints, ", "))
		desc, _ := m["description"].(string)
		if !strings.Contains(desc, suffix) {
			m["description"] = desc + suffix
		}
	}
}

// mergeAllOf 合并 allOf
func mergeAllOf(m map[string]any) {
	allOf, ok := m["allOf"].([]any)
	if !ok {
		return
	}
	delete(m, "allOf")

	mergedProps := make(map[string]any)
	mergedReq := make(map[string]bool)
	otherFields := make(map[string]any)

	for _, sub := range allOf {
		if subMap, ok := sub.(map[string]any); ok {
			// Props
			if props, ok := subMap["properties"].(map[string]any); ok {
				for k, v := range props {
					mergedProps[k] = v
				}
			}
			// Required
			if reqs, ok := subMap["required"].([]any); ok {
				for _, r := range reqs {
					if s, ok := r.(string); ok {
						mergedReq[s] = true
					}
				}
			}
			// Others
			for k, v := range subMap {
				if k != "properties" && k != "required" && k != "allOf" {
					if _, exists := otherFields[k]; !exists {
						otherFields[k] = v
					}
				}
			}
		}
	}

	// Apply
	for k, v := range otherFields {
		if _, exists := m[k]; !exists {
			m[k] = v
		}
	}
	if len(mergedProps) > 0 {
		existProps, _ := m["properties"].(map[string]any)
		if existProps == nil {
			existProps = make(map[string]any)
			m["properties"] = existProps
		}
		for k, v := range mergedProps {
			if _, exists := existProps[k]; !exists {
				existProps[k] = v
			}
		}
	}
	if len(mergedReq) > 0 {
		existReq, _ := m["required"].([]any)
		var validReqs []any
		for _, r := range existReq {
			if s, ok := r.(string); ok {
				validReqs = append(validReqs, s)
				delete(mergedReq, s) // already exists
			}
		}
		// append new
		for _, r := range slices.Sorted(maps.Keys(mergedReq)) {
			validReqs = append(validReqs, r)
		}
		m["required"] = validReqs
	}
}

// extractBestSchemaFromUnion 从 anyOf/oneOf 中选取最佳分支
func extractBestSchemaFromUnion(unionArray []any) any {
	var bestOption any
	bestScore := -1

	for _, item := range unionArray {
		score := scoreSchemaOption(item)
		if score > bestScore {
			bestScore = score
			bestOption = item
		}
	}
	return bestOption
}

// normalizeTypeArray reduces JSON Schema type arrays such as ["T", "null"] or
// ["null", "T"] to a single scalar type string, returning whether "null" was present.
func normalizeTypeArray(schemaMap map[string]any) bool {
	typeVal, exists := schemaMap["type"]
	if !exists {
		return false
	}
	var items []any
	switch v := typeVal.(type) {
	case []any:
		items = v
	case []string:
		items = make([]any, len(v))
		for i, s := range v {
			items[i] = s
		}
	default:
		return false
	}
	selected, hasNull := reduceTypeList(items)
	if selected != "" {
		schemaMap["type"] = selected
	} else if hasNull {
		schemaMap["type"] = "null"
	}
	return hasNull
}

// reduceTypeList collapses a JSON Schema type array into a single canonical type
// string and reports whether "null" appeared in the array.
func reduceTypeList(types []any) (string, bool) {
	hasNull := false
	nonNull := make([]string, 0, len(types))
	seen := make(map[string]bool, len(types))
	for _, item := range types {
		ts, ok := item.(string)
		if !ok {
			continue
		}
		lower := strings.ToLower(strings.TrimSpace(ts))
		if lower == "" {
			continue
		}
		if lower == "null" {
			hasNull = true
			continue
		}
		if !seen[lower] {
			seen[lower] = true
			nonNull = append(nonNull, lower)
		}
	}
	if len(nonNull) == 0 {
		return "", hasNull
	}
	if len(nonNull) == 1 {
		return nonNull[0], hasNull
	}
	if len(nonNull) == 2 && seen["integer"] && seen["number"] {
		return "number", hasNull
	}
	return nonNull[0], hasNull
}

func isNullSchemaBranch(val any) bool {
	m, ok := val.(map[string]any)
	if !ok {
		return false
	}
	switch t := m["type"].(type) {
	case string:
		if strings.EqualFold(strings.TrimSpace(t), "null") {
			return true
		}
	case []any:
		selected, hasNull := reduceTypeList(t)
		if hasNull && selected == "" {
			return true
		}
	case []string:
		asAny := make([]any, len(t))
		for i, s := range t {
			asAny[i] = s
		}
		selected, hasNull := reduceTypeList(asAny)
		if hasNull && selected == "" {
			return true
		}
	}
	if constVal, hasConst := m["const"]; hasConst && constVal == nil {
		return true
	}
	if enumArr, ok := m["enum"].([]any); ok && len(enumArr) == 1 && enumArr[0] == nil {
		return true
	}
	return false
}

func isScalarSchemaBranch(m map[string]any) bool {
	if hasKey(m, "properties") || hasKey(m, "items") || hasKey(m, "prefixItems") {
		return false
	}
	if hasKey(m, "anyOf") || hasKey(m, "oneOf") || hasKey(m, "allOf") {
		return false
	}
	if t, ok := m["type"].(string); ok {
		lower := strings.ToLower(strings.TrimSpace(t))
		if lower == "object" || lower == "array" {
			return false
		}
	}
	return true
}

func scalarBranchType(m map[string]any) string {
	if t, ok := m["type"].(string); ok {
		return strings.ToLower(strings.TrimSpace(t))
	}
	if constVal, hasConst := m["const"]; hasConst && constVal != nil {
		switch constVal.(type) {
		case string:
			return "string"
		case int, int32, int64:
			return "integer"
		case float32, float64:
			return "number"
		case bool:
			return "boolean"
		default:
			return "string"
		}
	}
	if enumArr, ok := m["enum"].([]any); ok && len(enumArr) > 0 {
		switch enumArr[0].(type) {
		case int, int32, int64:
			return "integer"
		case float32, float64:
			return "number"
		case bool:
			return "boolean"
		default:
			return "string"
		}
	}
	return ""
}

// flattenUnionSchema flattens anyOf / oneOf schemas into Gemini-compatible
// single-branch schemas, handling nullable scalar unions, scalar enum/const
// unions, mixed scalar unions, and object/array branch selection.
// Returns true if a null branch was present.
func flattenUnionSchema(schemaMap map[string]any) bool {
	var unionArray []any
	if anyOf, ok := schemaMap["anyOf"].([]any); ok {
		unionArray = anyOf
	} else if oneOf, ok := schemaMap["oneOf"].([]any); ok {
		unionArray = oneOf
	}
	if len(unionArray) == 0 {
		return false
	}

	hasNull := false
	nonNull := make([]any, 0, len(unionArray))
	for _, rawBranch := range unionArray {
		branchCopy := deepCopy(rawBranch)
		if bm, ok := branchCopy.(map[string]any); ok {
			if normalizeTypeArray(bm) {
				hasNull = true
			}
		}
		if isNullSchemaBranch(branchCopy) {
			hasNull = true
			continue
		}
		nonNull = append(nonNull, branchCopy)
	}

	delete(schemaMap, "anyOf")
	delete(schemaMap, "oneOf")

	if len(nonNull) == 0 {
		if !hasKey(schemaMap, "type") {
			schemaMap["type"] = "string"
		}
		return true
	}

	allScalar := true
	for _, item := range nonNull {
		bm, ok := item.(map[string]any)
		if !ok || !isScalarSchemaBranch(bm) {
			allScalar = false
			break
		}
	}

	if allScalar {
		// 1. Single non-null scalar branch (e.g. anyOf: [{"type":"string"},{"type":"null"}])
		if len(nonNull) == 1 {
			if bm, ok := nonNull[0].(map[string]any); ok {
				for k, v := range bm {
					if _, exists := schemaMap[k]; !exists {
						schemaMap[k] = deepCopy(v)
					}
				}
			}
			return hasNull
		}

		// 2. Pure enum/const scalar union (e.g. oneOf: [{"const":"a"},{"const":"b"}])
		allEnumOrConst := true
		var mergedEnum []any
		seenEnum := make(map[string]bool)
		scalarTypes := make(map[string]bool)
		for _, item := range nonNull {
			bm := item.(map[string]any)
			if st := scalarBranchType(bm); st != "" {
				scalarTypes[st] = true
			}
			if c, hasConst := bm["const"]; hasConst {
				key := fmt.Sprintf("%T:%v", c, c)
				if !seenEnum[key] {
					seenEnum[key] = true
					mergedEnum = append(mergedEnum, c)
				}
			} else if enums, hasEnum := bm["enum"].([]any); hasEnum && len(enums) > 0 {
				for _, ev := range enums {
					key := fmt.Sprintf("%T:%v", ev, ev)
					if !seenEnum[key] {
						seenEnum[key] = true
						mergedEnum = append(mergedEnum, ev)
					}
				}
			} else {
				allEnumOrConst = false
			}
		}
		if allEnumOrConst && len(mergedEnum) > 0 {
			if _, hasEnum := schemaMap["enum"]; !hasEnum {
				schemaMap["enum"] = mergedEnum
			}
			if _, hasType := schemaMap["type"]; !hasType {
				if len(scalarTypes) == 1 {
					for st := range scalarTypes {
						schemaMap["type"] = st
					}
				} else {
					schemaMap["type"] = "string"
				}
			}
			return hasNull
		}

		// 3. Mixed scalar type union (e.g. integer|number -> number, string|integer -> string)
		selectedType := ""
		if len(scalarTypes) == 1 {
			for st := range scalarTypes {
				selectedType = st
			}
		} else if len(scalarTypes) == 2 && scalarTypes["integer"] && scalarTypes["number"] {
			selectedType = "number"
		} else if scalarTypes["string"] {
			selectedType = "string"
		} else if best, ok := extractBestSchemaFromUnion(nonNull).(map[string]any); ok {
			selectedType = scalarBranchType(best)
		}
		if selectedType == "" {
			selectedType = "string"
		}
		if _, hasType := schemaMap["type"]; !hasType {
			schemaMap["type"] = selectedType
		}
		for _, item := range nonNull {
			if bm, ok := item.(map[string]any); ok {
				if desc, ok := bm["description"].(string); ok && desc != "" {
					if _, hasDesc := schemaMap["description"]; !hasDesc {
						schemaMap["description"] = desc
					}
				}
			}
		}
		return hasNull
	}

	// Non-scalar union (objects / arrays / mixed): select highest-priority branch and merge.
	if bestBranch := extractBestSchemaFromUnion(nonNull); bestBranch != nil {
		if bestMap, ok := bestBranch.(map[string]any); ok {
			for k, v := range bestMap {
				if k == "properties" {
					targetProps, _ := schemaMap["properties"].(map[string]any)
					if targetProps == nil {
						targetProps = make(map[string]any)
						schemaMap["properties"] = targetProps
					}
					if sourceProps, ok := v.(map[string]any); ok {
						for pk, pv := range sourceProps {
							if _, exists := targetProps[pk]; !exists {
								targetProps[pk] = deepCopy(pv)
							}
						}
					}
				} else if k == "required" {
					targetReq, _ := schemaMap["required"].([]any)
					if sourceReq, ok := v.([]any); ok {
						for _, rv := range sourceReq {
							exists := false
							for _, tr := range targetReq {
								if tr == rv {
									exists = true
									break
								}
							}
							if !exists {
								targetReq = append(targetReq, rv)
							}
						}
						schemaMap["required"] = targetReq
					}
				} else if _, exists := schemaMap[k]; !exists {
					schemaMap[k] = deepCopy(v)
				}
			}
			// 递归清洗合并进来的子结构（如嵌套 anyOf/oneOf/prefixItems/properties/items）
			if hasKey(schemaMap, "anyOf") || hasKey(schemaMap, "oneOf") {
				if nestedNull := flattenUnionSchema(schemaMap); nestedNull {
					hasNull = true
				}
			}
			if props, ok := schemaMap["properties"].(map[string]any); ok {
				for _, pv := range props {
					cleanJSONSchemaRecursive(pv)
				}
			}
			if items, ok := schemaMap["items"]; ok {
				cleanJSONSchemaRecursive(items)
			}
		}
	}

	return hasNull
}

func scoreSchemaOption(val any) int {
	m, ok := val.(map[string]any)
	if !ok {
		return 0
	}
	typeStr, _ := m["type"].(string)
	if typeStr == "" {
		if arr, ok := m["type"].([]any); ok {
			typeStr, _ = reduceTypeList(arr)
		} else if arr, ok := m["type"].([]string); ok {
			asAny := make([]any, len(arr))
			for i, s := range arr {
				asAny[i] = s
			}
			typeStr, _ = reduceTypeList(asAny)
		}
	}
	typeStr = strings.ToLower(strings.TrimSpace(typeStr))

	if hasKey(m, "properties") || typeStr == "object" {
		return 3
	}
	if hasKey(m, "items") || typeStr == "array" {
		return 2
	}
	if hasKey(m, "enum") || hasKey(m, "const") {
		return 1
	}
	if typeStr != "" && typeStr != "null" {
		return 1
	}
	return 0
}

// DeepCleanUndefined 深度清理值为 "[undefined]" 的字段
func DeepCleanUndefined(value any) {
	if value == nil {
		return
	}
	switch v := value.(type) {
	case map[string]any:
		for k, val := range v {
			if s, ok := val.(string); ok && s == "[undefined]" {
				delete(v, k)
				continue
			}
			DeepCleanUndefined(val)
		}
	case []any:
		for _, val := range v {
			DeepCleanUndefined(val)
		}
	}
}
