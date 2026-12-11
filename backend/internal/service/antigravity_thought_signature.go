package service

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/antigravity"
	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	"github.com/gin-gonic/gin"
)

const (
	thoughtSignatureAsyncWriteTimeout    = 150 * time.Millisecond
	thoughtSignaturePreflightReadTimeout = 150 * time.Millisecond
)

type thoughtSignatureScope struct {
	groupID     int64
	accountID   int64
	sessionHash string
}

func resolveThoughtSignatureScope(
	ctx context.Context,
	c *gin.Context,
	explicitGroupID int64,
	explicitSessionHash string,
	claudeReq *antigravity.ClaudeRequest,
) (int64, string) {
	groupID := explicitGroupID
	if groupID <= 0 && ctx != nil {
		if g, ok := ctx.Value(ctxkey.Group).(*Group); ok && g != nil && g.ID > 0 {
			groupID = g.ID
		}
	}
	if groupID <= 0 && c != nil && c.Request != nil {
		if g, ok := c.Request.Context().Value(ctxkey.Group).(*Group); ok && g != nil && g.ID > 0 {
			groupID = g.ID
		}
	}

	sessionHash := strings.TrimSpace(explicitSessionHash)
	if sessionHash == "" {
		sessionHash = strings.TrimSpace(getSessionID(c))
	}
	if sessionHash == "" && c != nil {
		if raw, exists := c.Get("parsed_request"); exists {
			if pr, ok := raw.(*ParsedRequest); ok && pr != nil && strings.TrimSpace(pr.MetadataUserID) != "" {
				if uid := ParseMetadataUserID(pr.MetadataUserID); uid != nil && strings.TrimSpace(uid.SessionID) != "" {
					sessionHash = strings.TrimSpace(uid.SessionID)
				} else {
					sessionHash = strings.TrimSpace(pr.MetadataUserID)
				}
			}
		}
	}
	if sessionHash == "" && claudeReq != nil && claudeReq.Metadata != nil {
		if rawUID := strings.TrimSpace(claudeReq.Metadata.UserID); rawUID != "" {
			if uid := ParseMetadataUserID(rawUID); uid != nil && strings.TrimSpace(uid.SessionID) != "" {
				sessionHash = strings.TrimSpace(uid.SessionID)
			} else {
				sessionHash = rawUID
			}
		}
	}

	return groupID, sessionHash
}

// cacheThoughtSignatureAsync asynchronously persists a real upstream thoughtSignature
// into Redis using context.WithoutCancel(ctx) + a bounded 150ms timeout so SSE latency
// is never blocked.
func (s *AntigravityGatewayService) cacheThoughtSignatureAsync(
	ctx context.Context,
	groupID int64,
	accountID int64,
	toolCallID string,
	sessionHash string,
	sig string,
) {
	if s == nil || s.thoughtSignatureCache == nil || accountID <= 0 {
		return
	}
	sig = strings.TrimSpace(sig)
	if !IsValidRealThoughtSignature(sig) {
		return
	}
	toolCallID = strings.TrimSpace(toolCallID)
	sessionHash = strings.TrimSpace(sessionHash)
	if toolCallID == "" && sessionHash == "" {
		return
	}

	cache := s.thoughtSignatureCache
	parentCtx := context.Background()
	if ctx != nil {
		parentCtx = context.WithoutCancel(ctx)
	}
	go func() {
		bgCtx, cancel := context.WithTimeout(parentCtx, thoughtSignatureAsyncWriteTimeout)
		defer cancel()
		if toolCallID != "" {
			if err := cache.SetToolSignature(bgCtx, groupID, accountID, toolCallID, sig); err != nil {
				logger.LegacyPrintf("service.antigravity_gateway", "[ThoughtSignature] async tool write failed group=%d account=%d tool=%s err=%v", groupID, accountID, toolCallID, err)
			}
		}
		if sessionHash != "" {
			if err := cache.SetSessionSignature(bgCtx, groupID, accountID, sessionHash, sig); err != nil {
				logger.LegacyPrintf("service.antigravity_gateway", "[ThoughtSignature] async session write failed group=%d account=%d err=%v", groupID, accountID, err)
			}
		}
	}()
}

// captureGeminiResponseThoughtSignatures inspects a decoded Gemini response frame
// and asynchronously caches valid real thoughtSignature values for functionCall and
// thinking/session parts.
func (s *AntigravityGatewayService) captureGeminiResponseThoughtSignatures(
	ctx context.Context,
	scope thoughtSignatureScope,
	parsed map[string]any,
) {
	if s == nil || s.thoughtSignatureCache == nil || scope.accountID <= 0 || parsed == nil {
		return
	}
	candidates, ok := parsed["candidates"].([]any)
	if !ok {
		return
	}
	for _, rawCand := range candidates {
		cand, ok := rawCand.(map[string]any)
		if !ok {
			continue
		}
		content, ok := cand["content"].(map[string]any)
		if !ok {
			continue
		}
		parts, ok := content["parts"].([]any)
		if !ok {
			continue
		}
		for _, rawPart := range parts {
			part, ok := rawPart.(map[string]any)
			if !ok {
				continue
			}
			sig, _ := part["thoughtSignature"].(string)
			sig = strings.TrimSpace(sig)
			if !IsValidRealThoughtSignature(sig) {
				continue
			}
			var toolCallID string
			if fc, ok := part["functionCall"].(map[string]any); ok && fc != nil {
				if id, ok := fc["id"].(string); ok {
					toolCallID = strings.TrimSpace(id)
				}
			}
			s.cacheThoughtSignatureAsync(ctx, scope.groupID, scope.accountID, toolCallID, scope.sessionHash, sig)
		}
	}
}

// preflightGeminiThoughtSignatures scans incoming Gemini contents[].parts[] before
// wrapping/sending upstream:
//  1. Batch-fetches cached tool signatures (single Redis Pipeline) + session signature
//     for (groupID, accountID).
//  2. Backfills missing/dummy signatures on functionCall and thinking parts with this
//     account's real cached signatures.
//  3. When !isStickySession, pre-sanitizes any incoming real thoughtSignature that does
//     not match this account's cached signature to DummyThoughtSignature to avoid a 400
//     foreign-signature round-trip.
func (s *AntigravityGatewayService) preflightGeminiThoughtSignatures(
	ctx context.Context,
	body []byte,
	scope thoughtSignatureScope,
	isStickySession bool,
) []byte {
	if s == nil || s.thoughtSignatureCache == nil || scope.accountID <= 0 || len(body) == 0 {
		return body
	}
	if !bytes.Contains(body, []byte(`"contents"`)) {
		return body
	}

	var env antigravity.OrderedGeminiEnvelope
	if err := json.Unmarshal(body, &env); err != nil {
		return body
	}
	trimmedContents := bytes.TrimSpace(env.Contents)
	if len(trimmedContents) == 0 || bytes.Equal(trimmedContents, []byte("null")) {
		return body
	}
	var contents []any
	if err := json.Unmarshal(trimmedContents, &contents); err != nil || len(contents) == 0 {
		return body
	}

	// Pass 1: collect needed tool call IDs and detect whether any signature work is needed.
	toolIDSet := make(map[string]struct{})
	var toolIDs []string
	needsSignatureCheck := false
	needsSessionFetch := false

	for _, rawContent := range contents {
		cm, ok := rawContent.(map[string]any)
		if !ok {
			continue
		}
		parts, ok := cm["parts"].([]any)
		if !ok {
			continue
		}
		for _, rawPart := range parts {
			pm, ok := rawPart.(map[string]any)
			if !ok || pm == nil {
				continue
			}
			rawSig, _ := pm["thoughtSignature"].(string)
			rawSig = strings.TrimSpace(rawSig)
			isThought, _ := pm["thought"].(bool)
			fc, hasFC := pm["functionCall"].(map[string]any)
			if hasFC && fc != nil {
				needsSignatureCheck = true
				if id, ok := fc["id"].(string); ok {
					id = strings.TrimSpace(id)
					if id != "" {
						if _, exists := toolIDSet[id]; !exists {
							toolIDSet[id] = struct{}{}
							toolIDs = append(toolIDs, id)
						}
					} else {
						needsSessionFetch = true
					}
				} else {
					needsSessionFetch = true
				}
			}
			if isThought {
				needsSignatureCheck = true
				needsSessionFetch = true
			}
			if !isStickySession && IsValidRealThoughtSignature(rawSig) {
				needsSignatureCheck = true
				needsSessionFetch = true
			}
		}
	}

	if !needsSignatureCheck {
		return body
	}

	readCtx := ctx
	if readCtx == nil {
		readCtx = context.Background()
	}
	fetchCtx, cancel := context.WithTimeout(readCtx, thoughtSignaturePreflightReadTimeout)
	defer cancel()

	var toolSigs map[string]string
	if len(toolIDs) > 0 {
		if fetched, err := s.thoughtSignatureCache.GetToolSignaturesBatch(fetchCtx, scope.groupID, scope.accountID, toolIDs); err == nil {
			toolSigs = fetched
		}
	}

	var sessionSig string
	if scope.sessionHash != "" && (needsSessionFetch || len(toolIDs) > len(toolSigs)) {
		if fetched, err := s.thoughtSignatureCache.GetSessionSignature(fetchCtx, scope.groupID, scope.accountID, scope.sessionHash); err == nil {
			sessionSig = strings.TrimSpace(fetched)
		}
	}

	// Pass 2: backfill missing real signatures and pre-sanitize foreign signatures when !isStickySession.
	modified := false
	for _, rawContent := range contents {
		cm, ok := rawContent.(map[string]any)
		if !ok {
			continue
		}
		parts, ok := cm["parts"].([]any)
		if !ok {
			continue
		}
		for _, rawPart := range parts {
			pm, ok := rawPart.(map[string]any)
			if !ok || pm == nil {
				continue
			}
			rawSig, _ := pm["thoughtSignature"].(string)
			rawSig = strings.TrimSpace(rawSig)
			isThought, _ := pm["thought"].(bool)
			fc, hasFC := pm["functionCall"].(map[string]any)
			var toolID string
			if hasFC && fc != nil {
				if id, ok := fc["id"].(string); ok {
					toolID = strings.TrimSpace(id)
				}
			}

			if !IsValidRealThoughtSignature(rawSig) {
				if hasFC && fc != nil {
					if toolID != "" {
						if cached := strings.TrimSpace(toolSigs[toolID]); IsValidRealThoughtSignature(cached) {
							pm["thoughtSignature"] = cached
							modified = true
							continue
						}
					} else if IsValidRealThoughtSignature(sessionSig) {
						pm["thoughtSignature"] = sessionSig
						modified = true
						continue
					}
				} else if isThought && IsValidRealThoughtSignature(sessionSig) {
					pm["thoughtSignature"] = sessionSig
					modified = true
					continue
				}
				continue
			}

			// Incoming part carries a real thoughtSignature.
			// On non-sticky requests, verify it belongs to this account; otherwise pre-sanitize to dummy.
			if !isStickySession {
				matchesAccount := (hasFC && toolID != "" && toolSigs[toolID] == rawSig) ||
					(sessionSig != "" && sessionSig == rawSig)
				if !matchesAccount {
					pm["thoughtSignature"] = antigravity.DummyThoughtSignature
					modified = true
				}
			}
		}
	}

	if !modified {
		return body
	}
	encodedContents, err := json.Marshal(contents)
	if err != nil {
		return body
	}
	env.Contents = encodedContents
	encoded, err := json.Marshal(env)
	if err != nil {
		return body
	}
	return encoded
}

// prepareClaudeThoughtSignatures strips invalid thinking.cache_control fields,
// batch-fetches cached tool/session thought signatures from Redis for (groupID, accountID),
// pre-sanitizes foreign signatures on non-sticky requests, and wires TransformOptions.SignatureResolver.
func (s *AntigravityGatewayService) prepareClaudeThoughtSignatures(
	ctx context.Context,
	claudeReq *antigravity.ClaudeRequest,
	scope thoughtSignatureScope,
	isStickySession bool,
	opts *antigravity.TransformOptions,
) {
	if claudeReq == nil {
		return
	}

	// Always strip illegal cache_control from thinking / redacted_thinking blocks.
	for i := range claudeReq.Messages {
		if len(claudeReq.Messages[i].Content) > 0 {
			claudeReq.Messages[i].Content = antigravity.StripThinkingCacheControl(claudeReq.Messages[i].Content)
		}
	}

	if s == nil || s.thoughtSignatureCache == nil || scope.accountID <= 0 || opts == nil {
		return
	}

	toolIDSet := make(map[string]struct{})
	var toolIDs []string
	needsSessionFetch := claudeReq.Thinking != nil
	hasRealIncomingSig := false

	for i := range claudeReq.Messages {
		raw := bytes.TrimSpace(claudeReq.Messages[i].Content)
		if len(raw) == 0 || raw[0] != '[' {
			continue
		}
		var blocks []antigravity.ContentBlock
		if err := json.Unmarshal(raw, &blocks); err != nil {
			continue
		}
		for _, b := range blocks {
			switch b.Type {
			case "tool_use":
				if id := strings.TrimSpace(b.ID); id != "" {
					if _, exists := toolIDSet[id]; !exists {
						toolIDSet[id] = struct{}{}
						toolIDs = append(toolIDs, id)
					}
				}
				if IsValidRealThoughtSignature(b.Signature) {
					hasRealIncomingSig = true
				}
			case "thinking":
				needsSessionFetch = true
				if IsValidRealThoughtSignature(b.Signature) {
					hasRealIncomingSig = true
				}
			}
		}
	}

	if len(toolIDs) == 0 && !needsSessionFetch && !hasRealIncomingSig {
		return
	}

	readCtx := ctx
	if readCtx == nil {
		readCtx = context.Background()
	}
	fetchCtx, cancel := context.WithTimeout(readCtx, thoughtSignaturePreflightReadTimeout)
	defer cancel()

	var toolSigs map[string]string
	if len(toolIDs) > 0 {
		if fetched, err := s.thoughtSignatureCache.GetToolSignaturesBatch(fetchCtx, scope.groupID, scope.accountID, toolIDs); err == nil {
			toolSigs = fetched
		}
	}

	var sessionSig string
	if scope.sessionHash != "" && (needsSessionFetch || hasRealIncomingSig) {
		if fetched, err := s.thoughtSignatureCache.GetSessionSignature(fetchCtx, scope.groupID, scope.accountID, scope.sessionHash); err == nil {
			sessionSig = strings.TrimSpace(fetched)
		}
	}

	// On non-sticky requests, pre-sanitize foreign real signatures that do not match this account's cache.
	if !isStickySession && hasRealIncomingSig {
		for i := range claudeReq.Messages {
			raw := bytes.TrimSpace(claudeReq.Messages[i].Content)
			if len(raw) == 0 || raw[0] != '[' {
				continue
			}
			var rawBlocks []map[string]any
			if err := json.Unmarshal(raw, &rawBlocks); err != nil {
				continue
			}
			msgModified := false
			for _, block := range rawBlocks {
				blockType, _ := block["type"].(string)
				if blockType != "thinking" && blockType != "tool_use" {
					continue
				}
				sig, _ := block["signature"].(string)
				sig = strings.TrimSpace(sig)
				if !IsValidRealThoughtSignature(sig) {
					continue
				}
				toolID, _ := block["id"].(string)
				toolID = strings.TrimSpace(toolID)
				matchesAccount := (blockType == "tool_use" && toolID != "" && toolSigs[toolID] == sig) ||
					(sessionSig != "" && sessionSig == sig)
				if !matchesAccount {
					block["signature"] = antigravity.DummyThoughtSignature
					msgModified = true
				}
			}
			if msgModified {
				if encoded, err := json.Marshal(rawBlocks); err == nil {
					claudeReq.Messages[i].Content = encoded
				}
			}
		}
	}

	if len(toolSigs) > 0 || IsValidRealThoughtSignature(sessionSig) {
		opts.SignatureResolver = func(toolID string) (string, bool) {
			toolID = strings.TrimSpace(toolID)
			if toolID != "" {
				if sig, ok := toolSigs[toolID]; ok && IsValidRealThoughtSignature(sig) {
					return sig, true
				}
				return "", false
			}
			if IsValidRealThoughtSignature(sessionSig) {
				return sessionSig, true
			}
			return "", false
		}
	}
}
