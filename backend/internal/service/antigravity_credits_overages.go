package service

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/antigravity"
	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
)

const (
	// creditsExhaustedKey 是 model_rate_limits / ModelCooldownCache 中标记积分耗尽的特殊 key。
	// 与普通模型限流完全同构：通过 SetModelRateLimit / ModelCooldownCache / isRateLimitActiveForKey 读写。
	creditsExhaustedKey             = "AICredits"
	creditsExhaustedDuration        = 5 * time.Hour
	creditsExhaustedReasonDefault   = "credits_exhausted"
	creditsExhaustedReasonG1Balance = "insufficient_g1_credits_balance"

	googleRPCReasonInsufficientG1CreditsBalance = "INSUFFICIENT_G1_CREDITS_BALANCE"
)

type antigravity429Category string

const (
	antigravity429Unknown        antigravity429Category = "unknown"
	antigravity429RateLimited    antigravity429Category = "rate_limited"
	antigravity429QuotaExhausted antigravity429Category = "quota_exhausted"
)

var (
	antigravityQuotaExhaustedKeywords = []string{
		"quota_exhausted",
		"quota exhausted",
	}

	creditsExhaustedKeywords = []string{
		"insufficient_g1_credits_balance",
		"google_one_ai",
		"insufficient credit",
		"insufficient credits",
		"not enough credit",
		"not enough credits",
		"credit exhausted",
		"credits exhausted",
		"credit balance",
		"minimumcreditamountforusage",
		"minimum credit amount for usage",
		"minimum credit",
		"resource has been exhausted",
	}
)

// IsInsufficientG1CreditsBalance parses the upstream JSON error body and returns true
// when error.details[].reason == "INSUFFICIENT_G1_CREDITS_BALANCE" (case-insensitive).
func IsInsufficientG1CreditsBalance(body []byte) bool {
	payload := parseAntigravityRPCError(body)
	if payload == nil {
		return false
	}
	for _, detail := range payload.Details {
		if strings.EqualFold(strings.TrimSpace(detail.Reason), googleRPCReasonInsufficientG1CreditsBalance) {
			return true
		}
	}
	return false
}

// isInsufficientG1CreditsBalance is an internal alias of IsInsufficientG1CreditsBalance.
func isInsufficientG1CreditsBalance(body []byte) bool {
	return IsInsufficientG1CreditsBalance(body)
}

func (s *AntigravityGatewayService) creditsModelCooldownCache() antigravityModelCooldownWriter {
	if s == nil {
		return nil
	}
	if s.modelCooldownCache != nil {
		return s.modelCooldownCache
	}
	if s.rateLimitService == nil {
		return nil
	}
	return s.rateLimitService.modelCooldownCache
}

func setAccountInMemoryModelRateLimit(account *Account, modelKey string, now time.Time, resetAt time.Time) {
	if account == nil || modelKey == "" {
		return
	}
	if account.Extra == nil {
		account.Extra = make(map[string]any)
	}
	limits, _ := account.Extra[modelRateLimitsKey].(map[string]any)
	if limits == nil {
		limits = make(map[string]any)
		account.Extra[modelRateLimitsKey] = limits
	}
	limits[modelKey] = map[string]any{
		"rate_limited_at":     now.UTC().Format(time.RFC3339),
		"rate_limit_reset_at": resetAt.UTC().Format(time.RFC3339),
	}
}

func newInsufficientG1CreditsFailoverError(statusCode int, headers http.Header, body []byte, isStickySession bool) *UpstreamFailoverError {
	if statusCode <= 0 {
		statusCode = http.StatusTooManyRequests
	}
	var bodyCopy []byte
	if len(body) > 0 {
		bodyCopy = append([]byte(nil), body...)
	}
	var clonedHeaders http.Header
	if headers != nil {
		clonedHeaders = headers.Clone()
	}
	return &UpstreamFailoverError{
		StatusCode:             statusCode,
		ResponseBody:           bodyCopy,
		ResponseHeaders:        clonedHeaders,
		ForceCacheBilling:      isStickySession,
		RetryableOnSameAccount: false,
	}
}

// HandleInsufficientG1CreditsBalance checks whether an upstream error response indicates
// structured INSUFFICIENT_G1_CREDITS_BALANCE. When detected, it writes a 5h hard AICredits
// cooldown to ModelCooldownCache (ag:cd:{accountID}:AICredits) and returns an immediate
// account-switch UpstreamFailoverError so callers do not burn retries on the same account.
func (s *AntigravityGatewayService) HandleInsufficientG1CreditsBalance(
	ctx context.Context,
	account *Account,
	statusCode int,
	headers http.Header,
	body []byte,
	isStickySession bool,
) *UpstreamFailoverError {
	if statusCode >= 500 || statusCode == http.StatusRequestTimeout {
		return nil
	}
	if !IsInsufficientG1CreditsBalance(body) {
		return nil
	}
	if s != nil && account != nil {
		s.setCreditsExhaustedWithReason(ctx, account, creditsExhaustedReasonG1Balance)
	}
	return newInsufficientG1CreditsFailoverError(statusCode, headers, body, isStickySession)
}

// isCreditsExhausted 检查账号的 AICredits 限流 key 是否生效（积分是否耗尽）。
func (a *Account) isCreditsExhausted() bool {
	if a == nil {
		return false
	}
	return a.isRateLimitActiveForKey(creditsExhaustedKey)
}

// setCreditsExhausted 标记账号积分耗尽：写入独立 ModelCooldownCache（或回退到 legacy 缓存）+ DB。
func (s *AntigravityGatewayService) setCreditsExhausted(ctx context.Context, account *Account) {
	s.setCreditsExhaustedWithReason(ctx, account, creditsExhaustedReasonDefault)
}

func (s *AntigravityGatewayService) setCreditsExhaustedWithReason(ctx context.Context, account *Account, reason string) {
	if account == nil || account.ID == 0 {
		return
	}
	if strings.TrimSpace(reason) == "" {
		reason = creditsExhaustedReasonDefault
	}
	now := s.now()
	resetAt := now.Add(creditsExhaustedDuration)

	cooldownCache := s.creditsModelCooldownCache()
	if cooldownCache != nil {
		if err := cooldownCache.SetCooldown(ctx, account.ID, creditsExhaustedKey, resetAt, reason, true); err != nil {
			logger.LegacyPrintf("service.antigravity_gateway", "set credits cooldown cache failed: account=%d reason=%s err=%v", account.ID, reason, err)
		}
		setAccountInMemoryModelRateLimit(account, creditsExhaustedKey, now, resetAt)
		if s.accountRepo != nil {
			if err := s.accountRepo.SetModelRateLimit(ctx, account.ID, creditsExhaustedKey, resetAt); err != nil {
				logger.LegacyPrintf("service.antigravity_gateway", "set credits exhausted failed: account=%d err=%v", account.ID, err)
			}
		}
		logger.LegacyPrintf("service.antigravity_gateway", "credits_exhausted_marked account=%d reason=%s reset_at=%s via=model_cooldown_cache",
			account.ID, reason, resetAt.UTC().Format(time.RFC3339))
		return
	}

	if s.accountRepo != nil {
		if err := s.accountRepo.SetModelRateLimit(ctx, account.ID, creditsExhaustedKey, resetAt); err != nil {
			logger.LegacyPrintf("service.antigravity_gateway", "set credits exhausted failed: account=%d err=%v", account.ID, err)
			return
		}
	}
	setAccountInMemoryModelRateLimit(account, creditsExhaustedKey, now, resetAt)
	s.updateAccountModelRateLimitInCache(ctx, account, creditsExhaustedKey, resetAt)
	logger.LegacyPrintf("service.antigravity_gateway", "credits_exhausted_marked account=%d reason=%s reset_at=%s",
		account.ID, reason, resetAt.UTC().Format(time.RFC3339))
}

// clearCreditsExhausted 清除账号的 AICredits 限流 key。
func (s *AntigravityGatewayService) clearCreditsExhausted(ctx context.Context, account *Account) {
	if account == nil || account.ID == 0 {
		return
	}
	if clearer, ok := s.creditsModelCooldownCache().(interface {
		ClearCooldown(ctx context.Context, accountID int64, bucketKey string) error
	}); ok {
		if err := clearer.ClearCooldown(ctx, account.ID, creditsExhaustedKey); err != nil {
			logger.LegacyPrintf("service.antigravity_gateway", "clear credits cooldown cache failed: account=%d err=%v", account.ID, err)
		}
	}
	if account.Extra == nil {
		return
	}
	rawLimits, ok := account.Extra[modelRateLimitsKey].(map[string]any)
	if !ok {
		return
	}
	if _, exists := rawLimits[creditsExhaustedKey]; !exists {
		return
	}
	delete(rawLimits, creditsExhaustedKey)
	account.Extra[modelRateLimitsKey] = rawLimits
	if s.accountRepo == nil {
		return
	}
	if err := s.accountRepo.UpdateExtra(ctx, account.ID, map[string]any{
		modelRateLimitsKey: rawLimits,
	}); err != nil {
		logger.LegacyPrintf("service.antigravity_gateway", "clear credits exhausted failed: account=%d err=%v", account.ID, err)
	}
}

// classifyAntigravity429 将 Antigravity 的 429 响应归类为配额耗尽、限流或未知。
func classifyAntigravity429(body []byte) antigravity429Category {
	if len(body) == 0 {
		return antigravity429Unknown
	}
	lowerBody := strings.ToLower(string(body))
	for _, keyword := range antigravityQuotaExhaustedKeywords {
		if strings.Contains(lowerBody, keyword) {
			return antigravity429QuotaExhausted
		}
	}
	if info := parseAntigravitySmartRetryInfo(body); info != nil && !info.IsModelCapacityExhausted {
		return antigravity429RateLimited
	}
	return antigravity429Unknown
}

// injectEnabledCreditTypes 在已序列化的 v1internal JSON body 中注入 AI Credits 类型。
func injectEnabledCreditTypes(body []byte) []byte {
	var payload map[string]any
	if err := json.Unmarshal(body, &payload); err != nil {
		return nil
	}
	payload["enabledCreditTypes"] = []string{"GOOGLE_ONE_AI"}
	result, err := json.Marshal(payload)
	if err != nil {
		return nil
	}
	return result
}

// resolveCreditsOveragesModelKey 解析当前请求对应的 overages 状态模型 key。
func resolveCreditsOveragesModelKey(ctx context.Context, account *Account, upstreamModelName, requestedModel string) string {
	modelKey := strings.TrimSpace(upstreamModelName)
	if modelKey != "" {
		return modelKey
	}
	if account == nil {
		return ""
	}
	modelKey = resolveFinalAntigravityModelKey(ctx, account, requestedModel)
	if strings.TrimSpace(modelKey) != "" {
		return modelKey
	}
	return resolveAntigravityModelKey(requestedModel)
}

// shouldMarkCreditsExhausted 判断一次 credits 请求失败是否应标记为 credits 耗尽。
func shouldMarkCreditsExhausted(resp *http.Response, respBody []byte, reqErr error) bool {
	if reqErr != nil || resp == nil {
		return false
	}
	if resp.StatusCode >= 500 || resp.StatusCode == http.StatusRequestTimeout {
		return false
	}
	if IsInsufficientG1CreditsBalance(respBody) {
		return true
	}
	// 注意：不再检查 isURLLevelRateLimit。此函数仅在积分重试失败后调用，
	// 如果注入 enabledCreditTypes 后仍返回 "Resource has been exhausted"，
	// 说明积分也已耗尽，应该标记。clearCreditsExhausted 会在后续成功时自动清除。
	if info := parseAntigravitySmartRetryInfo(respBody); info != nil {
		return false
	}
	bodyLower := strings.ToLower(string(respBody))
	for _, keyword := range creditsExhaustedKeywords {
		if strings.Contains(bodyLower, keyword) {
			return true
		}
	}
	return false
}

type creditsOveragesRetryResult struct {
	handled     bool
	resp        *http.Response
	failoverErr *UpstreamFailoverError
}

// attemptCreditsOveragesRetry 在确认免费配额耗尽后，尝试注入 AI Credits 继续请求。
func (s *AntigravityGatewayService) attemptCreditsOveragesRetry(
	p antigravityRetryLoopParams,
	baseURL string,
	modelName string,
	waitDuration time.Duration,
	originalStatusCode int,
	respBody []byte,
) *creditsOveragesRetryResult {
	creditsBody := injectEnabledCreditTypes(p.body)
	if creditsBody == nil {
		return &creditsOveragesRetryResult{handled: false}
	}
	modelKey := resolveCreditsOveragesModelKey(p.ctx, p.account, modelName, p.requestedModel)
	logger.LegacyPrintf("service.antigravity_gateway", "%s status=429 credit_overages_retry model=%s account=%d (injecting enabledCreditTypes)",
		p.prefix, modelKey, p.account.ID)

	creditsReq, err := antigravity.NewAPIRequestWithURL(p.ctx, baseURL, p.action, p.accessToken, creditsBody)
	if err != nil {
		logger.LegacyPrintf("service.antigravity_gateway", "%s credit_overages_failed model=%s account=%d build_request_err=%v",
			p.prefix, modelKey, p.account.ID, err)
		return &creditsOveragesRetryResult{handled: true}
	}

	creditsResp, err := s.doAntigravityUpstream(p.httpUpstream, creditsReq, p.account, p.proxyURL, "gateway_credits_overages")
	if err == nil && creditsResp != nil && creditsResp.StatusCode < 400 {
		s.clearCreditsExhausted(p.ctx, p.account)
		logger.LegacyPrintf("service.antigravity_gateway", "%s status=%d credit_overages_success model=%s account=%d",
			p.prefix, creditsResp.StatusCode, modelKey, p.account.ID)
		return &creditsOveragesRetryResult{handled: true, resp: creditsResp}
	}

	if failoverErr := s.handleCreditsRetryFailure(p.ctx, p.prefix, modelKey, p.account, creditsResp, err); failoverErr != nil {
		failoverErr.ForceCacheBilling = p.isStickySession
		s.clearStickySession(p.ctx, p.groupID, p.sessionHash)
		return &creditsOveragesRetryResult{
			handled:     true,
			failoverErr: failoverErr,
		}
	}
	return &creditsOveragesRetryResult{handled: true}
}

func (s *AntigravityGatewayService) handleCreditsRetryFailure(
	ctx context.Context,
	prefix string,
	modelKey string,
	account *Account,
	creditsResp *http.Response,
	reqErr error,
) *UpstreamFailoverError {
	var creditsRespBody []byte
	var creditsRespHeaders http.Header
	creditsStatusCode := 0
	if creditsResp != nil {
		creditsStatusCode = creditsResp.StatusCode
		if creditsResp.Header != nil {
			creditsRespHeaders = creditsResp.Header.Clone()
		}
		if creditsResp.Body != nil {
			creditsRespBody, _ = io.ReadAll(io.LimitReader(creditsResp.Body, 64<<10))
			_ = creditsResp.Body.Close()
		}
	}

	if reqErr == nil && creditsResp != nil &&
		creditsStatusCode < 500 && creditsStatusCode != http.StatusRequestTimeout &&
		IsInsufficientG1CreditsBalance(creditsRespBody) {
		if account != nil {
			s.setCreditsExhaustedWithReason(ctx, account, creditsExhaustedReasonG1Balance)
			logger.LegacyPrintf("service.antigravity_gateway", "%s credit_overages_failed model=%s account=%d reason=%s marked_exhausted=true status=%d body=%s",
				prefix, modelKey, account.ID, creditsExhaustedReasonG1Balance, creditsStatusCode, truncateForLog(creditsRespBody, 200))
		}
		return newInsufficientG1CreditsFailoverError(creditsStatusCode, creditsRespHeaders, creditsRespBody, false)
	}

	if shouldMarkCreditsExhausted(creditsResp, creditsRespBody, reqErr) && account != nil {
		s.setCreditsExhaustedWithReason(ctx, account, creditsExhaustedReasonDefault)
		logger.LegacyPrintf("service.antigravity_gateway", "%s credit_overages_failed model=%s account=%d marked_exhausted=true status=%d body=%s",
			prefix, modelKey, account.ID, creditsStatusCode, truncateForLog(creditsRespBody, 200))
		return nil
	}
	if account != nil {
		logger.LegacyPrintf("service.antigravity_gateway", "%s credit_overages_failed model=%s account=%d marked_exhausted=false status=%d err=%v body=%s",
			prefix, modelKey, account.ID, creditsStatusCode, reqErr, truncateForLog(creditsRespBody, 200))
	}
	return nil
}
