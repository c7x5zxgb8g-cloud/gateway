package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	mathrand "math/rand"
	"net"
	"net/http"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/antigravity"
	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	"github.com/gin-gonic/gin"
)

// antigravityRetryLoopParams 重试循环的参数
type antigravityRetryLoopParams struct {
	ctx             context.Context
	prefix          string
	account         *Account
	proxyURL        string
	accessToken     string
	action          string
	body            []byte
	c               *gin.Context
	httpUpstream    HTTPUpstream
	settingService  *SettingService
	accountRepo     AccountRepository // 用于智能重试的模型级别限流
	handleError     func(ctx context.Context, prefix string, account *Account, statusCode int, headers http.Header, body []byte, requestedModel string, groupID int64, sessionHash string, isStickySession bool) *handleModelRateLimitResult
	requestedModel  string // 用于限流检查的原始请求模型
	isStickySession bool   // 是否为粘性会话（用于账号切换时的缓存计费判断）
	groupID         int64  // 用于模型级限流时清除粘性会话
	sessionHash     string // 用于模型级限流时清除粘性会话
}

func resolveUpstreamModelBucket(requestedModel string) string {
	trimmed := strings.TrimSpace(requestedModel)
	if trimmed == "" {
		return "unknown"
	}
	if bucket := AntigravityModelFamilyBucket(trimmed); bucket != "" {
		return bucket
	}
	return "other"
}

func (s *AntigravityGatewayService) doAntigravityUpstreamObserved(
	p antigravityRetryLoopParams,
	req *http.Request,
	caller string,
) (*http.Response, error) {
	start := time.Now()
	resp, err := s.doAntigravityUpstream(p.httpUpstream, req, p.account, p.proxyURL, caller)
	statusCode := 0
	if err == nil && resp != nil {
		statusCode = resp.StatusCode
	}
	platform := PlatformAntigravity
	if p.account != nil && strings.TrimSpace(p.account.Platform) != "" {
		platform = p.account.Platform
	}
	NotifyUpstreamRequestDuration(platform, resolveUpstreamModelBucket(p.requestedModel), statusCode, time.Since(start))
	return resp, err
}

// antigravityRetryLoopResult 重试循环的结果
type antigravityRetryLoopResult struct {
	resp *http.Response
}

const (
	antigravityForwardBaseURLCompatEnv = "ANTIGRAVITY_FORWARD_BASE_URL"
	antigravityBaseURLCompatEnv        = "ANTIGRAVITY_BASE_URL"
)

func antigravityForwardEnvOverride() string {
	for _, key := range []string{
		antigravityForwardBaseURLEnv,
		antigravityForwardBaseURLCompatEnv,
		antigravityBaseURLCompatEnv,
	} {
		if val := strings.TrimSpace(os.Getenv(key)); val != "" {
			return val
		}
	}
	return ""
}

func antigravityBaseURLsOverriddenForTest() bool {
	def := antigravity.DefaultProtocolSpec()
	if len(antigravity.BaseURLs) != 2 {
		return true
	}
	return antigravity.BaseURLs[0] != def.Endpoints.ProdURL || antigravity.BaseURLs[1] != def.Endpoints.DailyURL
}

// resolveAntigravityForwardBaseURL 解析转发用 base URL。
//
// 优先级：
//  1. 环境变量覆盖（GATEWAY_ANTIGRAVITY_FORWARD_BASE_URL > ANTIGRAVITY_FORWARD_BASE_URL > ANTIGRAVITY_BASE_URL），
//     支持模式名（prod/daily/sandbox）或直接 http(s) URL。
//  2. ProtocolSpec（Endpoints.DefaultMode / ProdURL / DailyURL / SandboxURL / FallbackOrder）：
//     auto_by_tier 模式下 paidTier 账号优先 daily，其余账号优先 prod，避免免费账号 OAuth token 401。
//
// 若测试显式覆盖了包级 antigravity.BaseURLs，则保持测试隔离返回覆盖地址。
func resolveAntigravityForwardBaseURL(account *Account) string {
	return resolveAntigravityForwardBaseURLWithContext(context.Background(), account)
}

func resolveAntigravityForwardBaseURLWithContext(ctx context.Context, account *Account) string {
	urls := resolveAntigravityForwardBaseURLsWithContext(ctx, account)
	if len(urls) == 0 {
		return ""
	}
	return urls[0]
}

func resolveAntigravityForwardBaseURLsWithContext(ctx context.Context, account *Account) []string {
	spec := antigravity.ResolveProtocolSpec(ctx)
	envVal := antigravityForwardEnvOverride()
	lowerEnv := strings.ToLower(envVal)

	// 1. 最高优先级：环境变量直接指定 http(s) URL
	if strings.HasPrefix(lowerEnv, "http://") || strings.HasPrefix(lowerEnv, "https://") {
		return []string{strings.TrimRight(envVal, "/")}
	}

	// 测试覆写了包级 antigravity.BaseURLs 时，保持与历史测试一致的隔离语义
	if antigravityBaseURLsOverriddenForTest() {
		baseURLs := antigravity.BaseURLs
		if len(baseURLs) == 0 {
			return nil
		}
		effectiveMode := lowerEnv
		if effectiveMode == "" {
			effectiveMode = strings.ToLower(strings.TrimSpace(spec.Endpoints.DefaultMode))
		}
		preferDaily := effectiveMode == antigravity.ProtocolEndpointModeDaily ||
			effectiveMode == "sandbox" ||
			((effectiveMode == "" || effectiveMode == antigravity.ProtocolEndpointModeAutoByTier) && accountHasAntigravityPaidTier(account))
		if preferDaily && len(baseURLs) > 1 {
			out := make([]string, 0, len(baseURLs))
			out = append(out, baseURLs[1], baseURLs[0])
			out = append(out, baseURLs[2:]...)
			return out
		}
		return append([]string(nil), baseURLs...)
	}

	// 2. 环境变量指定模式名（prod / daily / sandbox）
	switch lowerEnv {
	case antigravity.ProtocolEndpointModeProd, antigravity.ProtocolEndpointModeDaily, "sandbox":
		return spec.ResolveBaseURLs(lowerEnv)
	}

	// 3. ProtocolSpec 决定路由模式与 FallbackOrder
	mode := strings.ToLower(strings.TrimSpace(spec.Endpoints.DefaultMode))
	if mode == "" || mode == antigravity.ProtocolEndpointModeAutoByTier {
		if accountHasAntigravityPaidTier(account) {
			mode = antigravity.ProtocolEndpointModeDaily
		} else {
			mode = antigravity.ProtocolEndpointModeProd
		}
	}
	return spec.ResolveBaseURLs(mode)
}

func accountHasAntigravityPaidTier(account *Account) bool {
	if account == nil || account.Credentials == nil {
		return false
	}
	planType, ok := account.Credentials["plan_type"].(string)
	if !ok {
		return false
	}
	return antigravity.IsPaidPlanType(planType)
}

// smartRetryAction 智能重试的处理结果
type smartRetryAction int

const (
	smartRetryActionContinue      smartRetryAction = iota // 继续默认重试逻辑
	smartRetryActionBreakWithResp                         // 结束循环并返回 resp
	smartRetryActionContinueURL                           // 继续 URL fallback 循环
)

// smartRetryResult 智能重试的结果
type smartRetryResult struct {
	action      smartRetryAction
	resp        *http.Response
	err         error
	switchError *AntigravityAccountSwitchError // 模型限流时返回账号切换信号
}

// handleSmartRetry 处理 OAuth 账号的智能重试逻辑
// 将 429/503 限流处理逻辑抽取为独立函数，减少 antigravityRetryLoop 的复杂度
func (s *AntigravityGatewayService) handleSmartRetry(p antigravityRetryLoopParams, resp *http.Response, respBody []byte, baseURL string, urlIdx int, availableURLs []string) *smartRetryResult {
	retryAfter := time.Duration(0)
	if p.account.Platform == PlatformAntigravity {
		retryAfter = time.Until(antigravity429RetryAt(resp.StatusCode, resp.Header, respBody))
	}
	if retryAfter >= antigravityRateLimitThreshold {
		return s.cooldownAndSwitchAntigravity429(p, resp, respBody, true)
	}

	// "Resource has been exhausted" 是 URL 级别限流，切换 URL（仅 429）
	if resp.StatusCode == http.StatusTooManyRequests && retryAfter <= 0 && isURLLevelRateLimit(respBody) && urlIdx < len(availableURLs)-1 {
		logger.LegacyPrintf("service.antigravity_gateway", "%s URL fallback (429): %s -> %s", p.prefix, baseURL, availableURLs[urlIdx+1])
		return &smartRetryResult{action: smartRetryActionContinueURL}
	}

	category := antigravity429Unknown
	if resp.StatusCode == http.StatusTooManyRequests {
		category = classifyAntigravity429(respBody)
	}

	// 判断是否触发智能重试
	shouldSmartRetry, shouldRateLimitModel, waitDuration, modelName, isModelCapacityExhausted := shouldTriggerAntigravitySmartRetry(p.account, respBody)
	if !isModelCapacityExhausted && p.account.Platform == PlatformAntigravity {
		if mergedDelay := parseAntigravityMergedResetDelay(resp.Header, respBody, s.now()); mergedDelay > waitDuration {
			waitDuration = mergedDelay
			if (shouldSmartRetry || shouldRateLimitModel) && waitDuration >= antigravityRateLimitThreshold {
				shouldSmartRetry = false
				shouldRateLimitModel = true
			}
		}
	}

	// AI Credits 超量请求：
	// 仅在上游明确返回免费配额耗尽时才允许切换到 credits。
	if resp.StatusCode == http.StatusTooManyRequests &&
		retryAfter <= 0 &&
		category == antigravity429QuotaExhausted &&
		p.account.IsOveragesEnabled() &&
		!s.isAccountCreditsExhaustedWithCache(p.ctx, p.account) {
		result := s.attemptCreditsOveragesRetry(p, baseURL, modelName, waitDuration, resp.StatusCode, respBody)
		if result.handled {
			if result.resp != nil {
				return &smartRetryResult{
					action: smartRetryActionBreakWithResp,
					resp:   result.resp,
				}
			}
			if result.failoverErr != nil {
				return &smartRetryResult{
					action: smartRetryActionBreakWithResp,
					switchError: &AntigravityAccountSwitchError{
						OriginalAccountID: p.account.ID,
						RateLimitedModel:  resolveCreditsOveragesModelKey(p.ctx, p.account, modelName, p.requestedModel),
						IsStickySession:   p.isStickySession,
						upstream429:       result.failoverErr,
					},
				}
			}
		}
	}

	// 免费配额耗尽（QUOTA_EXHAUSTED）：上游已明确该账号在配额重置前不可用（重置时间通常以小时计），
	// 同号指数退避重试只会多打必然失败的请求并白等数秒，积分路径还会被逐次重复尝试。
	// 积分未接住时，按重试用尽时的同一套规则冷却账号，并像 RATE_LIMIT_EXCEEDED 长延迟一样立即切换账号。
	if resp.StatusCode == http.StatusTooManyRequests &&
		category == antigravity429QuotaExhausted &&
		p.account.Platform == PlatformAntigravity {
		return s.cooldownAndSwitchAntigravity429(p, resp, respBody, false)
	}

	// 情况1: retryDelay >= 阈值，限流模型并切换账号
	if shouldRateLimitModel {
		// 单账号 503 退避重试模式：不设限流、不切换账号，改为原地等待+重试
		// 谷歌上游 503 (MODEL_CAPACITY_EXHAUSTED) 通常是暂时性的，等几秒就能恢复。
		// 多账号场景下切换账号是最优选择，但单账号场景下设限流毫无意义（只会导致双重等待）。
		if resp.StatusCode == http.StatusServiceUnavailable && isSingleAccountRetry(p.ctx) {
			return s.handleSingleAccountRetryInPlace(p, resp, respBody, baseURL, waitDuration, modelName)
		}

		rateLimitDuration := waitDuration
		if rateLimitDuration <= 0 {
			rateLimitDuration = antigravityDefaultRateLimitDuration
		}
		logger.LegacyPrintf("service.antigravity_gateway", "%s status=%d oauth_long_delay model=%s account=%d upstream_retry_delay=%v body=%s (model rate limit, switch account)",
			p.prefix, resp.StatusCode, modelName, p.account.ID, rateLimitDuration, truncateForLog(respBody, 200))

		resetAt := time.Now().Add(rateLimitDuration)
		if !s.setAntigravityModelRateLimits(p.ctx, p.accountRepo, p.account, modelName, p.prefix, resp.StatusCode, resetAt, false) {
			p.handleError(p.ctx, p.prefix, p.account, resp.StatusCode, resp.Header, respBody, p.requestedModel, p.groupID, p.sessionHash, p.isStickySession)
			logger.LegacyPrintf("service.antigravity_gateway", "%s status=%d rate_limited account=%d (no model mapping)", p.prefix, resp.StatusCode, p.account.ID)
		} else if resp.StatusCode == http.StatusTooManyRequests && !resetAt.IsZero() {
			s.scheduleQuotaSyncAfterResetAsync(p.ctx, p.account.ID, resetAt)
		}
		s.clearStickySession(p.ctx, p.groupID, p.sessionHash)

		// 返回账号切换信号，让上层切换账号重试
		return &smartRetryResult{
			action: smartRetryActionBreakWithResp,
			switchError: &AntigravityAccountSwitchError{
				OriginalAccountID: p.account.ID,
				RateLimitedModel:  modelName,
				IsStickySession:   p.isStickySession,
			},
		}
	}

	// 情况2: retryDelay < 阈值（或 MODEL_CAPACITY_EXHAUSTED），智能重试
	if shouldSmartRetry {
		var lastRetryResp *http.Response
		var lastRetryBody []byte

		// MODEL_CAPACITY_EXHAUSTED 使用独立的重试参数：
		// 多账号池下同账号最多重试 2 次（~2s）后切换账号；单账号模式保留原地重试次数。
		maxAttempts := antigravitySmartRetryMaxAttempts
		singleAccount := isSingleAccountRetry(p.ctx)
		if isModelCapacityExhausted {
			if singleAccount {
				maxAttempts = antigravitySingleAccountSmartRetryMaxAttempts
			} else {
				maxAttempts = antigravityModelCapacityRetryMaxAttempts
			}
			waitDuration = antigravityModelCapacityRetryWait

			// 全局去重：优先检查分布式 ModelCooldownCache (ag:cap_exhausted:{model})，
			// 未注入时回退进程内 map；尚在冷却窗口内直接跳过同账号重试。
			if modelName != "" {
				if cooldownUntil, active := s.getModelCapacityExhaustedUntil(p.ctx, modelName); active {
					log.Printf("%s status=%d model_capacity_exhausted_dedup model=%s account=%d cooldown_until=%v (skip retry)",
						p.prefix, resp.StatusCode, modelName, p.account.ID, cooldownUntil.Format("15:04:05"))
					return &smartRetryResult{
						action: smartRetryActionBreakWithResp,
						resp: &http.Response{
							StatusCode: resp.StatusCode,
							Header:     resp.Header.Clone(),
							Body:       io.NopCloser(bytes.NewReader(respBody)),
						},
					}
				}
			}
		}

		if retryAfter > waitDuration {
			waitDuration = retryAfter
		}
		for attempt := 1; attempt <= maxAttempts; attempt++ {
			log.Printf("%s status=%d oauth_smart_retry attempt=%d/%d delay=%v model=%s account=%d",
				p.prefix, resp.StatusCode, attempt, maxAttempts, waitDuration, modelName, p.account.ID)

			timer := time.NewTimer(waitDuration)
			select {
			case <-p.ctx.Done():
				timer.Stop()
				log.Printf("%s status=context_canceled_during_smart_retry", p.prefix)
				return &smartRetryResult{action: smartRetryActionBreakWithResp, err: p.ctx.Err()}
			case <-timer.C:
			}

			// 智能重试：创建新请求
			retryReq, err := antigravity.NewAPIRequestWithURL(p.ctx, baseURL, p.action, p.accessToken, p.body)
			if err != nil {
				logger.LegacyPrintf("service.antigravity_gateway", "%s status=smart_retry_request_build_failed error=%v", p.prefix, err)
				p.handleError(p.ctx, p.prefix, p.account, resp.StatusCode, resp.Header, respBody, p.requestedModel, p.groupID, p.sessionHash, p.isStickySession)
				return &smartRetryResult{
					action: smartRetryActionBreakWithResp,
					resp: &http.Response{
						StatusCode: resp.StatusCode,
						Header:     resp.Header.Clone(),
						Body:       io.NopCloser(bytes.NewReader(respBody)),
					},
				}
			}

			retryResp, retryErr := s.doAntigravityUpstreamObserved(p, retryReq, "gateway_smart_retry")
			if errors.Is(retryErr, ErrDirectEgressBlocked) {
				return &smartRetryResult{action: smartRetryActionBreakWithResp, err: retryErr}
			}
			if retryErr == nil && retryResp != nil && retryResp.StatusCode != http.StatusTooManyRequests && retryResp.StatusCode != http.StatusServiceUnavailable {
				log.Printf("%s status=%d smart_retry_success attempt=%d/%d", p.prefix, retryResp.StatusCode, attempt, maxAttempts)
				// 重试成功，清除本地回退缓存中的 MODEL_CAPACITY_EXHAUSTED 记录
				if isModelCapacityExhausted && modelName != "" {
					s.clearModelCapacityExhaustedLocal(modelName)
				}
				return &smartRetryResult{action: smartRetryActionBreakWithResp, resp: retryResp}
			}

			// 网络错误时，继续重试
			if retryErr != nil || retryResp == nil {
				log.Printf("%s status=smart_retry_network_error attempt=%d/%d error=%v", p.prefix, attempt, maxAttempts, retryErr)
				continue
			}

			// 重试失败，关闭之前的响应
			if lastRetryResp != nil {
				_ = lastRetryResp.Body.Close()
			}
			lastRetryResp = retryResp
			if retryResp != nil {
				lastRetryBody, _ = io.ReadAll(io.LimitReader(retryResp.Body, 8<<10))
				_ = retryResp.Body.Close()
			}
			if !antigravity429RetryAt(retryResp.StatusCode, retryResp.Header, nil).IsZero() {
				return s.cooldownAndSwitchAntigravity429(p, retryResp, lastRetryBody, true)
			}

			// Honor updated reset information even on the final attempt: it also
			// determines the cooldown below. A long delay requests model limiting
			// rather than another in-place retry, but is still authoritative.
			// Capacity exhaustion retains its separate fixed retry/cooldown policy.
			if !isModelCapacityExhausted && lastRetryBody != nil {
				newShouldRetry, newShouldRateLimit, newWaitDuration, newModelName, newIsCapacity := shouldTriggerAntigravitySmartRetry(p.account, lastRetryBody)
				if !newIsCapacity && (newShouldRetry || newShouldRateLimit) && newModelName == modelName && newWaitDuration > 0 {
					waitDuration = newWaitDuration
				}
				if mergedRetryDelay := parseAntigravityMergedResetDelay(retryResp.Header, lastRetryBody, s.now()); mergedRetryDelay > waitDuration {
					waitDuration = mergedRetryDelay
				}
			}
		}

		// 所有重试都失败
		rateLimitDuration := waitDuration
		if rateLimitDuration <= 0 {
			rateLimitDuration = antigravityDefaultRateLimitDuration
		}
		retryBody := lastRetryBody
		if retryBody == nil {
			retryBody = respBody
		}

		// MODEL_CAPACITY_EXHAUSTED：
		// 写入分布式 15s 短去重键 ag:cap_exhausted:{model}（不写账号级或模型级冷却）；
		// 单账号模式直接返回 503，多账号池下达到 2 次上限后立刻切换账号。
		if isModelCapacityExhausted {
			if modelName != "" {
				s.setModelCapacityExhausted(p.ctx, modelName)
			}
			if singleAccount {
				log.Printf("%s status=%d smart_retry_exhausted_model_capacity_single_account attempts=%d model=%s account=%d body=%s (return 503 directly)",
					p.prefix, resp.StatusCode, maxAttempts, modelName, p.account.ID, truncateForLog(retryBody, 200))
				return &smartRetryResult{
					action: smartRetryActionBreakWithResp,
					resp: &http.Response{
						StatusCode: resp.StatusCode,
						Header:     resp.Header.Clone(),
						Body:       io.NopCloser(bytes.NewReader(retryBody)),
					},
				}
			}
			log.Printf("%s status=%d smart_retry_exhausted_model_capacity attempts=%d model=%s account=%d body=%s (switch account)",
				p.prefix, resp.StatusCode, maxAttempts, modelName, p.account.ID, truncateForLog(retryBody, 200))
			s.clearStickySession(p.ctx, p.groupID, p.sessionHash)
			return &smartRetryResult{
				action: smartRetryActionBreakWithResp,
				switchError: &AntigravityAccountSwitchError{
					OriginalAccountID: p.account.ID,
					RateLimitedModel:  modelName,
					IsStickySession:   p.isStickySession,
				},
			}
		}

		// 单账号 503 退避重试模式：智能重试耗尽后不设限流、不切换账号，
		// 直接返回 503 让 Handler 层的单账号退避循环做最终处理。
		if resp.StatusCode == http.StatusServiceUnavailable && isSingleAccountRetry(p.ctx) {
			logger.LegacyPrintf("service.antigravity_gateway", "%s status=%d smart_retry_exhausted_single_account attempts=%d model=%s account=%d body=%s (return 503 directly)",
				p.prefix, resp.StatusCode, antigravitySmartRetryMaxAttempts, modelName, p.account.ID, truncateForLog(retryBody, 200))
			return &smartRetryResult{
				action: smartRetryActionBreakWithResp,
				resp: &http.Response{
					StatusCode: resp.StatusCode,
					Header:     resp.Header.Clone(),
					Body:       io.NopCloser(bytes.NewReader(retryBody)),
				},
			}
		}

		log.Printf("%s status=%d smart_retry_exhausted attempts=%d model=%s account=%d upstream_retry_delay=%v body=%s (switch account)",
			p.prefix, resp.StatusCode, maxAttempts, modelName, p.account.ID, rateLimitDuration, truncateForLog(retryBody, 200))

		resetAt := time.Now().Add(rateLimitDuration)
		s.setAntigravityModelRateLimits(p.ctx, p.accountRepo, p.account, modelName, p.prefix, resp.StatusCode, resetAt, true)
		if resp.StatusCode == http.StatusTooManyRequests && !resetAt.IsZero() {
			s.scheduleQuotaSyncAfterResetAsync(p.ctx, p.account.ID, resetAt)
		}

		// 清除粘性会话绑定，避免下次请求仍命中限流账号
		s.clearStickySession(p.ctx, p.groupID, p.sessionHash)

		// 返回账号切换信号，让上层切换账号重试
		return &smartRetryResult{
			action: smartRetryActionBreakWithResp,
			switchError: &AntigravityAccountSwitchError{
				OriginalAccountID: p.account.ID,
				RateLimitedModel:  modelName,
				IsStickySession:   p.isStickySession,
			},
		}
	}

	// 未触发智能重试，继续默认重试逻辑
	return &smartRetryResult{action: smartRetryActionContinue}
}

func (s *AntigravityGatewayService) cooldownAndSwitchAntigravity429(
	p antigravityRetryLoopParams, resp *http.Response, respBody []byte, explicitRetryAfter bool,
) *smartRetryResult {
	reason := "quota_exhausted"
	switchErr := &AntigravityAccountSwitchError{
		OriginalAccountID: p.account.ID,
		RateLimitedModel:  p.requestedModel,
		IsStickySession:   p.isStickySession,
	}
	if explicitRetryAfter {
		reason = "retry_after"
		// Keep the actual 429 so selection exhaustion never treats it as a
		// capacity 503 and retries the single account before its deadline.
		switchErr.upstream429 = &UpstreamFailoverError{
			StatusCode:        resp.StatusCode,
			ResponseBody:      respBody,
			ResponseHeaders:   resp.Header.Clone(),
			ForceCacheBilling: p.isStickySession,
		}
	}
	logger.LegacyPrintf("service.antigravity_gateway", "%s status=%d %s account=%d body=%s (cool down and switch account, skip same-account retries)",
		p.prefix, resp.StatusCode, reason, p.account.ID, truncateForLog(respBody, 200))
	// Preserve the upstream 429 in the diagnostic event when the caller switches accounts.
	appendOpsUpstreamError(p.c, OpsUpstreamErrorEvent{
		ProxyID:            opsUpstreamProxyID(p.account),
		ProxyName:          opsUpstreamProxyName(p.account),
		Platform:           p.account.Platform,
		AccountID:          p.account.ID,
		AccountName:        p.account.Name,
		UpstreamStatusCode: resp.StatusCode,
		UpstreamRequestID:  resp.Header.Get("x-request-id"),
		Kind:               "failover",
		Message:            sanitizeUpstreamErrorMessage(strings.TrimSpace(extractAntigravityErrorMessage(respBody))),
		Detail:             s.getUpstreamErrorDetail(respBody),
	})
	s.applyAntigravity429Cooldown(p, resp, respBody)
	s.clearStickySession(p.ctx, p.groupID, p.sessionHash)
	return &smartRetryResult{
		action:      smartRetryActionBreakWithResp,
		switchError: switchErr,
	}
}

// handleSingleAccountRetryInPlace 单账号 503 退避重试的原地重试逻辑。
//
// 在多账号场景下，收到 503 + 长 retryDelay（≥ 7s）时会设置模型限流 + 切换账号；
// 但在单账号场景下，设限流毫无意义（因为切换回来的还是同一个账号，还要等限流过期）。
// 此方法改为在 Service 层原地等待 + 重试，避免双重等待问题：
//
//	旧流程：Service 设限流 → Handler 退避等待 → Service 等限流过期 → 再请求（总耗时 = 退避 + 限流）
//	新流程：Service 直接等 retryDelay → 重试 → 成功/再等 → 重试...（总耗时 ≈ 实际 retryDelay × 重试次数）
//
// 约束：
//   - 单次等待不超过 antigravitySingleAccountSmartRetryMaxWait
//   - 总累计等待不超过 antigravitySingleAccountSmartRetryTotalMaxWait
//   - 最多重试 antigravitySingleAccountSmartRetryMaxAttempts 次
func (s *AntigravityGatewayService) handleSingleAccountRetryInPlace(
	p antigravityRetryLoopParams,
	resp *http.Response,
	respBody []byte,
	baseURL string,
	waitDuration time.Duration,
	modelName string,
) *smartRetryResult {
	// 限制单次等待时间
	if waitDuration > antigravitySingleAccountSmartRetryMaxWait {
		waitDuration = antigravitySingleAccountSmartRetryMaxWait
	}
	if waitDuration < antigravitySmartRetryMinWait {
		waitDuration = antigravitySmartRetryMinWait
	}

	logger.LegacyPrintf("service.antigravity_gateway", "%s status=%d single_account_503_retry_in_place model=%s account=%d upstream_retry_delay=%v (retrying in-place instead of rate-limiting)",
		p.prefix, resp.StatusCode, modelName, p.account.ID, waitDuration)

	var lastRetryResp *http.Response
	var lastRetryBody []byte
	totalWaited := time.Duration(0)

	for attempt := 1; attempt <= antigravitySingleAccountSmartRetryMaxAttempts; attempt++ {
		// 检查累计等待是否超限
		if totalWaited+waitDuration > antigravitySingleAccountSmartRetryTotalMaxWait {
			remaining := antigravitySingleAccountSmartRetryTotalMaxWait - totalWaited
			if remaining <= 0 {
				logger.LegacyPrintf("service.antigravity_gateway", "%s single_account_503_retry: total_wait_exceeded total=%v max=%v, giving up",
					p.prefix, totalWaited, antigravitySingleAccountSmartRetryTotalMaxWait)
				break
			}
			waitDuration = remaining
		}

		logger.LegacyPrintf("service.antigravity_gateway", "%s status=%d single_account_503_retry attempt=%d/%d delay=%v total_waited=%v model=%s account=%d",
			p.prefix, resp.StatusCode, attempt, antigravitySingleAccountSmartRetryMaxAttempts, waitDuration, totalWaited, modelName, p.account.ID)

		timer := time.NewTimer(waitDuration)
		select {
		case <-p.ctx.Done():
			timer.Stop()
			logger.LegacyPrintf("service.antigravity_gateway", "%s status=context_canceled_during_single_account_retry", p.prefix)
			return &smartRetryResult{action: smartRetryActionBreakWithResp, err: p.ctx.Err()}
		case <-timer.C:
		}
		totalWaited += waitDuration

		// 创建新请求
		retryReq, err := antigravity.NewAPIRequestWithURL(p.ctx, baseURL, p.action, p.accessToken, p.body)
		if err != nil {
			logger.LegacyPrintf("service.antigravity_gateway", "%s single_account_503_retry: request_build_failed error=%v", p.prefix, err)
			break
		}

		retryResp, retryErr := s.doAntigravityUpstreamObserved(p, retryReq, "gateway_single_account_retry")
		if errors.Is(retryErr, ErrDirectEgressBlocked) {
			return &smartRetryResult{action: smartRetryActionBreakWithResp, err: retryErr}
		}
		if retryErr == nil && retryResp != nil && retryResp.StatusCode != http.StatusTooManyRequests && retryResp.StatusCode != http.StatusServiceUnavailable {
			logger.LegacyPrintf("service.antigravity_gateway", "%s status=%d single_account_503_retry_success attempt=%d/%d total_waited=%v",
				p.prefix, retryResp.StatusCode, attempt, antigravitySingleAccountSmartRetryMaxAttempts, totalWaited)
			// 关闭之前的响应
			if lastRetryResp != nil {
				_ = lastRetryResp.Body.Close()
			}
			return &smartRetryResult{action: smartRetryActionBreakWithResp, resp: retryResp}
		}

		// 网络错误时继续重试
		if retryErr != nil || retryResp == nil {
			logger.LegacyPrintf("service.antigravity_gateway", "%s single_account_503_retry: network_error attempt=%d/%d error=%v",
				p.prefix, attempt, antigravitySingleAccountSmartRetryMaxAttempts, retryErr)
			continue
		}

		// 关闭之前的响应
		if lastRetryResp != nil {
			_ = lastRetryResp.Body.Close()
		}
		lastRetryResp = retryResp
		lastRetryBody, _ = io.ReadAll(io.LimitReader(retryResp.Body, 8<<10))
		_ = retryResp.Body.Close()
		if !antigravity429RetryAt(retryResp.StatusCode, retryResp.Header, nil).IsZero() {
			return s.cooldownAndSwitchAntigravity429(p, retryResp, lastRetryBody, true)
		}

		// 解析新的重试信息，更新下次等待时间
		if attempt < antigravitySingleAccountSmartRetryMaxAttempts && lastRetryBody != nil {
			_, _, newWaitDuration, _, _ := shouldTriggerAntigravitySmartRetry(p.account, lastRetryBody)
			if newWaitDuration > 0 {
				waitDuration = newWaitDuration
				if waitDuration > antigravitySingleAccountSmartRetryMaxWait {
					waitDuration = antigravitySingleAccountSmartRetryMaxWait
				}
				if waitDuration < antigravitySmartRetryMinWait {
					waitDuration = antigravitySmartRetryMinWait
				}
			}
		}
	}

	// 所有重试都失败，不设限流，直接返回 503
	// Handler 层的单账号退避循环会做最终处理
	retryBody := lastRetryBody
	if retryBody == nil {
		retryBody = respBody
	}
	logger.LegacyPrintf("service.antigravity_gateway", "%s status=%d single_account_503_retry_exhausted attempts=%d total_waited=%v model=%s account=%d body=%s (return 503 directly)",
		p.prefix, resp.StatusCode, antigravitySingleAccountSmartRetryMaxAttempts, totalWaited, modelName, p.account.ID, truncateForLog(retryBody, 200))

	return &smartRetryResult{
		action: smartRetryActionBreakWithResp,
		resp: &http.Response{
			StatusCode: resp.StatusCode,
			Header:     resp.Header.Clone(),
			Body:       io.NopCloser(bytes.NewReader(retryBody)),
		},
	}
}

// antigravityRetryLoop 执行带 URL fallback 的重试循环
func (s *AntigravityGatewayService) antigravityRetryLoop(p antigravityRetryLoopParams) (*antigravityRetryLoopResult, error) {
	loopStart := s.now()

	// 预检查：模型限流 + overages 启用 + 积分未耗尽 → 直接注入 AI Credits
	overagesInjected := false
	precheckRemaining, precheckHard := s.getAntigravityModelCooldownRemaining(p.ctx, p.account, p.requestedModel)
	if p.requestedModel != "" && p.account.Platform == PlatformAntigravity &&
		precheckRemaining > 0 && !precheckHard &&
		p.account.IsOveragesEnabled() && !s.isAccountCreditsExhaustedWithCache(p.ctx, p.account) {
		if creditsBody := injectEnabledCreditTypes(p.body); creditsBody != nil {
			p.body = creditsBody
			overagesInjected = true
			logger.LegacyPrintf("service.antigravity_gateway", "%s pre_check: model_rate_limited_credits_inject model=%s account=%d (injecting enabledCreditTypes)",
				p.prefix, p.requestedModel, p.account.ID)
		}
	}

	// 预检查：如果账号已限流，直接返回切换信号
	if p.requestedModel != "" {
		if remaining := precheckRemaining; remaining > 0 {
			// 已注入积分的请求不再受普通（非硬性）模型限流预检查阻断。
			if overagesInjected && !precheckHard {
				logger.LegacyPrintf("service.antigravity_gateway", "%s pre_check: credits_injected_ignore_rate_limit remaining=%v model=%s account=%d",
					p.prefix, remaining.Truncate(time.Millisecond), p.requestedModel, p.account.ID)
			} else if !precheckHard && isSingleAccountRetry(p.ctx) {
				// 单账号 503 退避重试模式：跳过限流预检查，直接发请求。
				// 首次请求设的限流是为了多账号调度器跳过该账号，在单账号模式下无意义。
				// 如果上游确实还不可用，handleSmartRetry → handleSingleAccountRetryInPlace
				// 会在 Service 层原地等待+重试，不需要在预检查这里等。
				logger.LegacyPrintf("service.antigravity_gateway", "%s pre_check: single_account_retry skipping rate_limit remaining=%v model=%s account=%d (will retry in-place if 503)",
					p.prefix, remaining.Truncate(time.Millisecond), p.requestedModel, p.account.ID)
			} else {
				logger.LegacyPrintf("service.antigravity_gateway", "%s pre_check: rate_limit_switch remaining=%v model=%s account=%d hard=%v",
					p.prefix, remaining.Truncate(time.Millisecond), p.requestedModel, p.account.ID, precheckHard)
				return nil, &AntigravityAccountSwitchError{
					OriginalAccountID: p.account.ID,
					RateLimitedModel:  p.requestedModel,
					IsStickySession:   p.isStickySession,
				}
			}
		}
	}

	baseURL := resolveAntigravityForwardBaseURLWithContext(p.ctx, p.account)
	if baseURL == "" {
		return nil, errors.New("no antigravity forward base url configured")
	}
	availableURLs := []string{baseURL}

	var resp *http.Response
	var usedBaseURL string
	logBody := p.settingService != nil && p.settingService.cfg != nil && p.settingService.cfg.Gateway.LogUpstreamErrorBody
	maxBytes := 2048
	if p.settingService != nil && p.settingService.cfg != nil && p.settingService.cfg.Gateway.LogUpstreamErrorBodyMaxBytes > 0 {
		maxBytes = p.settingService.cfg.Gateway.LogUpstreamErrorBodyMaxBytes
	}
	getUpstreamDetail := func(body []byte) string {
		if !logBody {
			return ""
		}
		return truncateString(string(body), maxBytes)
	}

	retried401 := false

urlFallbackLoop:
	for urlIdx, baseURL := range availableURLs {
		usedBaseURL = baseURL
		allAttemptsInternal500 := true // 追踪本轮所有 attempt 是否全部命中 INTERNAL 500
		for attempt := 1; attempt <= antigravityMaxRetries; attempt++ {
			select {
			case <-p.ctx.Done():
				logger.LegacyPrintf("service.antigravity_gateway", "%s status=context_canceled error=%v", p.prefix, p.ctx.Err())
				return nil, p.ctx.Err()
			default:
			}

			upstreamReq, err := antigravity.NewAPIRequestWithURL(p.ctx, baseURL, p.action, p.accessToken, p.body)
			if err != nil {
				return nil, err
			}

			resp, err = s.doAntigravityUpstreamObserved(p, upstreamReq, "gateway_forward")
			if err == nil && resp == nil {
				err = errors.New("upstream returned nil response")
			}
			if errors.Is(err, ErrDirectEgressBlocked) {
				safeErr := sanitizeUpstreamErrorMessage(err.Error())
				appendOpsUpstreamError(p.c, OpsUpstreamErrorEvent{
					ProxyID:            opsUpstreamProxyID(p.account),
					ProxyName:          opsUpstreamProxyName(p.account),
					Platform:           p.account.Platform,
					AccountID:          p.account.ID,
					AccountName:        p.account.Name,
					UpstreamStatusCode: 0,
					UpstreamURL:        safeUpstreamURL(upstreamReq.URL.String()),
					Kind:               "request_error",
					Message:            safeErr,
				})
				setOpsUpstreamError(p.c, 0, safeErr, "")
				return nil, err
			}
			if err != nil {
				safeErr := sanitizeUpstreamErrorMessage(err.Error())
				appendOpsUpstreamError(p.c, OpsUpstreamErrorEvent{
					ProxyID:            opsUpstreamProxyID(p.account),
					ProxyName:          opsUpstreamProxyName(p.account),
					Platform:           p.account.Platform,
					AccountID:          p.account.ID,
					AccountName:        p.account.Name,
					UpstreamStatusCode: 0,
					UpstreamURL:        safeUpstreamURL(upstreamReq.URL.String()),
					Kind:               "request_error",
					Message:            safeErr,
				})
				if shouldAntigravityFallbackToNextURL(err, 0) && urlIdx < len(availableURLs)-1 {
					logger.LegacyPrintf("service.antigravity_gateway", "%s URL fallback (connection error): %s -> %s", p.prefix, baseURL, availableURLs[urlIdx+1])
					continue urlFallbackLoop
				}
				if attempt < antigravityMaxRetries {
					logger.LegacyPrintf("service.antigravity_gateway", "%s status=request_failed retry=%d/%d error=%v", p.prefix, attempt, antigravityMaxRetries, err)
					if !sleepAntigravityBackoffWithContext(p.ctx, attempt, 0) {
						logger.LegacyPrintf("service.antigravity_gateway", "%s status=context_canceled_during_backoff", p.prefix)
						return nil, p.ctx.Err()
					}
					continue
				}
				logger.LegacyPrintf("service.antigravity_gateway", "%s status=request_failed retries_exhausted error=%v", p.prefix, err)
				setOpsUpstreamError(p.c, 0, safeErr, "")
				return nil, fmt.Errorf("upstream request failed after retries: %w", err)
			}

			// 统一处理错误响应
			if resp.StatusCode >= 400 {
				respBody := s.readUpstreamErrorBody(resp)
				_ = resp.Body.Close()

				// PR-5: HTTP 401 原地 singleflight 强制刷新并同号重放 1 次（保留 KV Cache）
				if resp.StatusCode == http.StatusUnauthorized && !retried401 && s.tokenProvider != nil && p.account != nil {
					retried401 = true
					refreshCtx, cancel := context.WithTimeout(p.ctx, 5*time.Second)
					newToken, refreshErr := s.tokenProvider.ForceRefreshOn401(refreshCtx, p.account, p.accessToken)
					cancel()
					if refreshErr == nil && strings.TrimSpace(newToken) != "" {
						logger.LegacyPrintf("service.antigravity_gateway", "%s status=401 force_refresh_success account=%d (replaying once in-place)",
							p.prefix, p.account.ID)
						p.accessToken = newToken
						attempt--
						continue
					}
					logger.LegacyPrintf("service.antigravity_gateway", "%s status=401 force_refresh_failed account=%d err=%v (proceeding with normal 401 handling)",
						p.prefix, p.account.ID, refreshErr)
				}

				// 结构化 INSUFFICIENT_G1_CREDITS_BALANCE：立即写入 5h AICredits 硬冷却并切换账号
				if failoverErr := s.HandleInsufficientG1CreditsBalance(p.ctx, p.account, resp.StatusCode, resp.Header, respBody, p.isStickySession); failoverErr != nil {
					s.clearStickySession(p.ctx, p.groupID, p.sessionHash)
					return nil, &AntigravityAccountSwitchError{
						OriginalAccountID: p.account.ID,
						RateLimitedModel:  resolveCreditsOveragesModelKey(p.ctx, p.account, "", p.requestedModel),
						IsStickySession:   p.isStickySession,
						upstream429:       failoverErr,
					}
				}

				if overagesInjected && shouldMarkCreditsExhausted(resp, respBody, nil) {
					modelKey := resolveCreditsOveragesModelKey(p.ctx, p.account, "", p.requestedModel)
					s.handleCreditsRetryFailure(p.ctx, p.prefix, modelKey, p.account, &http.Response{
						StatusCode: resp.StatusCode,
						Header:     resp.Header.Clone(),
						Body:       io.NopCloser(bytes.NewReader(respBody)),
					}, nil)
				}

				// ★ 统一入口：自定义错误码 + 临时不可调度
				if handled, outStatus, policyErr := s.applyErrorPolicy(p, resp.StatusCode, resp.Header, respBody); handled {
					if policyErr != nil {
						return nil, policyErr
					}
					resp = &http.Response{
						StatusCode: outStatus,
						Header:     resp.Header.Clone(),
						Body:       io.NopCloser(bytes.NewReader(respBody)),
					}
					break urlFallbackLoop
				}

				// 429/503 限流处理：区分 URL 级别限流、智能重试和账户配额限流
				if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusServiceUnavailable {
					// 尝试智能重试处理（OAuth 账号专用）
					smartResult := s.handleSmartRetry(p, resp, respBody, baseURL, urlIdx, availableURLs)
					switch smartResult.action {
					case smartRetryActionContinueURL:
						continue urlFallbackLoop
					case smartRetryActionBreakWithResp:
						if smartResult.err != nil {
							return nil, smartResult.err
						}
						// 模型限流时返回切换账号信号
						if smartResult.switchError != nil {
							if resp.StatusCode == http.StatusTooManyRequests {
								s.reportAccountFSMOutcomeAsync(p.ctx, p.account, UpstreamOutcome{
									Kind:   OutcomeRateLimit429,
									Reason: "upstream_429_switch",
								})
							} else if resp.StatusCode >= 500 {
								s.reportAccountFSMOutcomeAsync(p.ctx, p.account, UpstreamOutcome{
									Kind:   OutcomeServerError5xx,
									Reason: fmt.Sprintf("upstream_%d_switch", resp.StatusCode),
								})
							}
							return nil, smartResult.switchError
						}
						resp = smartResult.resp
						break urlFallbackLoop
					}
					// smartRetryActionContinue: 继续默认重试逻辑

					// 账户/模型配额限流，重试 3 次（指数退避）- 默认逻辑（非 OAuth 账号或解析失败）
					if attempt < antigravityMaxRetries {
						upstreamMsg := strings.TrimSpace(extractAntigravityErrorMessage(respBody))
						upstreamMsg = sanitizeUpstreamErrorMessage(upstreamMsg)
						appendOpsUpstreamError(p.c, OpsUpstreamErrorEvent{
							ProxyID:            opsUpstreamProxyID(p.account),
							ProxyName:          opsUpstreamProxyName(p.account),
							Platform:           p.account.Platform,
							AccountID:          p.account.ID,
							AccountName:        p.account.Name,
							UpstreamStatusCode: resp.StatusCode,
							UpstreamRequestID:  resp.Header.Get("x-request-id"),
							UpstreamURL:        safeUpstreamURL(upstreamReq.URL.String()),
							Kind:               "retry",
							Message:            upstreamMsg,
							Detail:             getUpstreamDetail(respBody),
						})
						logger.LegacyPrintf("service.antigravity_gateway", "%s status=%d retry=%d/%d body=%s", p.prefix, resp.StatusCode, attempt, antigravityMaxRetries, truncateForLog(respBody, 200))
						minimumDelay := time.Duration(0)
						if p.account.Platform == PlatformAntigravity {
							minimumDelay = time.Until(antigravity429RetryAt(resp.StatusCode, resp.Header, respBody))
						}
						if !sleepAntigravityBackoffWithContext(p.ctx, attempt, minimumDelay) {
							logger.LegacyPrintf("service.antigravity_gateway", "%s status=context_canceled_during_backoff", p.prefix)
							return nil, p.ctx.Err()
						}
						continue
					}

					// 重试用尽，标记账户限流（无原因的 429 每个请求最多冷却一个账号）
					s.applyAntigravity429Cooldown(p, resp, respBody)
					logger.LegacyPrintf("service.antigravity_gateway", "%s status=%d rate_limited base_url=%s body=%s", p.prefix, resp.StatusCode, baseURL, truncateForLog(respBody, 200))
					resp = &http.Response{
						StatusCode: resp.StatusCode,
						Header:     resp.Header.Clone(),
						Body:       io.NopCloser(bytes.NewReader(respBody)),
					}
					break urlFallbackLoop
				}

				// 其他可重试错误（500/502/504/529，不包括 429 和 503）
				if shouldRetryAntigravityError(resp.StatusCode) {
					if attempt < antigravityMaxRetries {
						upstreamMsg := strings.TrimSpace(extractAntigravityErrorMessage(respBody))
						upstreamMsg = sanitizeUpstreamErrorMessage(upstreamMsg)
						appendOpsUpstreamError(p.c, OpsUpstreamErrorEvent{
							ProxyID:            opsUpstreamProxyID(p.account),
							ProxyName:          opsUpstreamProxyName(p.account),
							Platform:           p.account.Platform,
							AccountID:          p.account.ID,
							AccountName:        p.account.Name,
							UpstreamStatusCode: resp.StatusCode,
							UpstreamRequestID:  resp.Header.Get("x-request-id"),
							UpstreamURL:        safeUpstreamURL(upstreamReq.URL.String()),
							Kind:               "retry",
							Message:            upstreamMsg,
							Detail:             getUpstreamDetail(respBody),
						})
						logger.LegacyPrintf("service.antigravity_gateway", "%s status=%d retry=%d/%d body=%s", p.prefix, resp.StatusCode, attempt, antigravityMaxRetries, truncateForLog(respBody, 500))
						if !sleepAntigravityBackoffWithContext(p.ctx, attempt, 0) {
							logger.LegacyPrintf("service.antigravity_gateway", "%s status=context_canceled_during_backoff", p.prefix)
							return nil, p.ctx.Err()
						}
						// 追踪 INTERNAL 500：非匹配的 attempt 清除标记
						if !isAntigravityInternalServerError(resp.StatusCode, respBody) {
							allAttemptsInternal500 = false
						}
						continue
					}
				}

				// INTERNAL 500 渐进惩罚：3 次重试全部命中特定 500 时递增计数器并惩罚
				if allAttemptsInternal500 && isAntigravityInternalServerError(resp.StatusCode, respBody) {
					s.handleInternal500ForModel(p.ctx, p.prefix, p.account, resolveFinalAntigravityModelKey(p.ctx, p.account, p.requestedModel))
				}

				// 其他 4xx 错误或重试用尽，直接返回
				resp = &http.Response{
					StatusCode: resp.StatusCode,
					Header:     resp.Header.Clone(),
					Body:       io.NopCloser(bytes.NewReader(respBody)),
				}
				break urlFallbackLoop
			}

			// 成功响应（< 400）
			break urlFallbackLoop
		}
	}

	if resp != nil && resp.StatusCode < 400 && usedBaseURL != "" {
		antigravity.DefaultURLAvailability.MarkSuccess(usedBaseURL)
	}

	// 成功响应时清零 INTERNAL 500 连续失败计数器（覆盖所有成功路径，含 smart retry）
	if resp != nil {
		switch {
		case resp.StatusCode < 400:
			s.resetInternal500Counter(p.ctx, p.prefix, p.account.ID)
			if resp.StatusCode >= 200 && resp.StatusCode < 300 {
				s.reportAccountFSMOutcomeAsync(p.ctx, p.account, UpstreamOutcome{
					Kind:   OutcomeSuccess2xx,
					Reason: "upstream_2xx",
					TTFT:   s.now().Sub(loopStart),
				})
			}
		case resp.StatusCode == http.StatusTooManyRequests:
			s.reportAccountFSMOutcomeAsync(p.ctx, p.account, UpstreamOutcome{
				Kind:   OutcomeRateLimit429,
				Reason: "upstream_429",
			})
		case resp.StatusCode >= 500:
			s.reportAccountFSMOutcomeAsync(p.ctx, p.account, UpstreamOutcome{
				Kind:   OutcomeServerError5xx,
				Reason: fmt.Sprintf("upstream_%d", resp.StatusCode),
			})
		}
	}

	return &antigravityRetryLoopResult{resp: resp}, nil
}

// shouldRetryAntigravityError 判断是否应该重试
func shouldRetryAntigravityError(statusCode int) bool {
	switch statusCode {
	case 429, 500, 502, 503, 504, 529:
		return true
	default:
		return false
	}
}

// isURLLevelRateLimit 判断是否为 URL 级别的限流（应切换 URL 重试）
// "Resource has been exhausted" 是 URL/节点级别限流，切换 URL 可能成功
// "exhausted your capacity on this model" 是账户/模型配额限流，切换 URL 无效
func isURLLevelRateLimit(body []byte) bool {
	// 快速检查：包含 "Resource has been exhausted" 且不包含 "capacity on this model"
	bodyStr := string(body)
	return strings.Contains(bodyStr, "Resource has been exhausted") &&
		!strings.Contains(bodyStr, "capacity on this model")
}

// isAntigravityConnectionError 判断是否为连接错误（网络超时、DNS 失败、连接拒绝）
func isAntigravityConnectionError(err error) bool {
	if err == nil {
		return false
	}

	// 检查超时错误
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return true
	}

	// 检查连接错误（DNS 失败、连接拒绝）
	var opErr *net.OpError
	return errors.As(err, &opErr)
}

// shouldAntigravityFallbackToNextURL 判断是否应切换到下一个 URL
// 仅连接错误和 HTTP 429 触发 URL 降级
func shouldAntigravityFallbackToNextURL(err error, statusCode int) bool {
	if isAntigravityConnectionError(err) {
		return true
	}
	return statusCode == http.StatusTooManyRequests
}

// getSessionID 从 gin.Context 获取 session_id（用于日志追踪）
func getSessionID(c *gin.Context) string {
	if c == nil {
		return ""
	}
	return c.GetHeader("session_id")
}

// logPrefix 生成统一的日志前缀
func logPrefix(sessionID, accountName string) string {
	if sessionID != "" {
		return fmt.Sprintf("[antigravity-Forward] session=%s account=%s", sessionID, accountName)
	}
	return fmt.Sprintf("[antigravity-Forward] account=%s", accountName)
}

func (s *AntigravityGatewayService) shouldFailoverUpstreamError(statusCode int) bool {
	switch statusCode {
	case 401, 403, 429, 529:
		return true
	default:
		return statusCode >= 500
	}
}

// isGoogleProjectConfigError 判断（已提取的小写）错误消息是否属于 Google 服务端配置类问题。
// 只精确匹配已知的服务端侧错误，避免对客户端请求错误做无意义重试。
// 适用于所有走 Google 后端的平台（Antigravity、Gemini）。
func isGoogleProjectConfigError(lowerMsg string) bool {
	// Google 间歇性 Bug：Project ID 有效但被临时识别失败
	return strings.Contains(lowerMsg, "invalid project resource name")
}

// googleConfigErrorCooldown 服务端配置类 400 错误的临时封禁时长
const googleConfigErrorCooldown = 1 * time.Minute

// tempUnscheduleGoogleConfigError 对服务端配置类 400 错误触发临时封禁，
// 避免短时间内反复调度到同一个有问题的账号。
func tempUnscheduleGoogleConfigError(ctx context.Context, repo AccountRepository, accountID int64, logPrefix string) {
	until := time.Now().Add(googleConfigErrorCooldown)
	reason := "400: invalid project resource name (auto temp-unschedule 1m)"
	if err := repo.SetTempUnschedulable(ctx, accountID, until, reason); err != nil {
		log.Printf("%s temp_unschedule_failed account=%d error=%v", logPrefix, accountID, err)
	} else {
		log.Printf("%s temp_unscheduled account=%d until=%v reason=%q", logPrefix, accountID, until.Format("15:04:05"), reason)
	}
}

// emptyResponseCooldown 空流式响应的临时封禁时长
const emptyResponseCooldown = 1 * time.Minute

// tempUnscheduleEmptyResponse 对空流式响应触发临时封禁，
// 避免短时间内反复调度到同一个返回空响应的账号。
func tempUnscheduleEmptyResponse(ctx context.Context, repo AccountRepository, accountID int64, logPrefix string) {
	until := time.Now().Add(emptyResponseCooldown)
	reason := "empty stream response (auto temp-unschedule 1m)"
	if err := repo.SetTempUnschedulable(ctx, accountID, until, reason); err != nil {
		log.Printf("%s temp_unschedule_failed account=%d error=%v", logPrefix, accountID, err)
	} else {
		log.Printf("%s temp_unscheduled account=%d until=%v reason=%q", logPrefix, accountID, until.Format("15:04:05"), reason)
	}
}

// sleepAntigravityBackoffWithContext 带 context 取消检查的退避等待
// 返回 true 表示正常完成等待，false 表示 context 已取消
func sleepAntigravityBackoffWithContext(ctx context.Context, attempt int, minimumDelay time.Duration) bool {
	delay := antigravityRetryBaseDelay * time.Duration(1<<uint(attempt-1))
	if delay > antigravityRetryMaxDelay {
		delay = antigravityRetryMaxDelay
	}

	// +/- 20% jitter
	r := mathrand.New(mathrand.NewSource(time.Now().UnixNano()))
	jitter := time.Duration(float64(delay) * 0.2 * (r.Float64()*2 - 1))
	sleepFor := delay + jitter
	if sleepFor < minimumDelay {
		sleepFor = minimumDelay
	}

	timer := time.NewTimer(sleepFor)
	select {
	case <-ctx.Done():
		timer.Stop()
		return false
	case <-timer.C:
		return true
	}
}

// isSingleAccountRetry 检查是否处于单账号退避重试模式：显式标记优先，否则使用请求挂载的延迟判定。
func isSingleAccountRetry(ctx context.Context) bool {
	if v, ok := SingleAccountRetryFromContext(ctx); ok {
		return v
	}
	return singleAccountRetryProbeResult(ctx)
}

// setModelRateLimitByModelName 使用官方模型 ID 设置模型级限流
// 直接使用上游返回的模型 ID（如 claude-sonnet-4-5）作为限流 key
// 返回是否已成功设置（若模型名为空或 repo 为 nil 将返回 false）
func setModelRateLimitByModelName(ctx context.Context, repo AccountRepository, accountID int64, modelName, prefix string, statusCode int, resetAt time.Time, afterSmartRetry bool) bool {
	if repo == nil || modelName == "" {
		return false
	}
	// 直接使用官方模型 ID 作为 key，不再转换为 scope
	if err := repo.SetModelRateLimit(ctx, accountID, modelName, resetAt); err != nil {
		logger.LegacyPrintf("service.antigravity_gateway", "%s status=%d model_rate_limit_failed model=%s error=%v", prefix, statusCode, modelName, err)
		return false
	}
	if afterSmartRetry {
		logger.LegacyPrintf("service.antigravity_gateway", "%s status=%d model_rate_limited_after_smart_retry model=%s account=%d reset_in=%v", prefix, statusCode, modelName, accountID, time.Until(resetAt).Truncate(time.Second))
	} else {
		logger.LegacyPrintf("service.antigravity_gateway", "%s status=%d model_rate_limited model=%s account=%d reset_in=%v", prefix, statusCode, modelName, accountID, time.Until(resetAt).Truncate(time.Second))
	}
	return true
}

func (s *AntigravityGatewayService) setAntigravityModelRateLimits(ctx context.Context, repo AccountRepository, account *Account, modelName, prefix string, statusCode int, resetAt time.Time, afterSmartRetry bool) bool {
	return s.setAntigravityModelRateLimitsWithReason(ctx, repo, account, modelName, prefix, statusCode, resetAt, "rate_limit_429", false, afterSmartRetry)
}

func (s *AntigravityGatewayService) setAntigravityModelRateLimitsWithReason(ctx context.Context, repo AccountRepository, account *Account, modelName, prefix string, statusCode int, resetAt time.Time, reason string, hard bool, afterSmartRetry bool) bool {
	if account == nil {
		return false
	}
	keys := antigravityModelRateLimitKeys(account, modelName)
	if len(keys) == 0 {
		return false
	}

	// PR-4: 独立 ModelCooldownCache 路径 —— 仅写 ag:cd:{accountID}:{bucket}，不写 sched:meta:*，不触发 sched:meta:rev 重建。
	if s != nil && s.modelCooldownCache != nil {
		now := s.now()
		success := false
		for _, key := range keys {
			if err := s.modelCooldownCache.SetCooldown(ctx, account.ID, key, resetAt, reason, hard); err != nil {
				logger.LegacyPrintf("service.antigravity_gateway", "%s status=%d model_cooldown_cache_failed model=%s account=%d error=%v", prefix, statusCode, key, account.ID, err)
				continue
			}
			setAccountModelRateLimitSnapshot(account, key, resetAt, reason, now)
			success = true
		}
		if success {
			if afterSmartRetry {
				logger.LegacyPrintf("service.antigravity_gateway", "%s status=%d model_rate_limited_after_smart_retry model=%s account=%d reset_in=%v via=model_cooldown_cache", prefix, statusCode, modelName, account.ID, time.Until(resetAt).Truncate(time.Second))
			} else {
				logger.LegacyPrintf("service.antigravity_gateway", "%s status=%d model_rate_limited model=%s account=%d reset_in=%v via=model_cooldown_cache", prefix, statusCode, modelName, account.ID, time.Until(resetAt).Truncate(time.Second))
			}
		}
		return success
	}

	// Legacy 回退路径：仅当 modelCooldownCache == nil（如旧单测 mock）时保留。
	if repo == nil {
		return false
	}
	success := false
	for _, key := range keys {
		if setModelRateLimitByModelName(ctx, repo, account.ID, key, prefix, statusCode, resetAt, afterSmartRetry) {
			s.updateAccountModelRateLimitInCache(ctx, account, key, resetAt)
			success = true
		}
	}
	return success
}

func (s *AntigravityGatewayService) getAntigravityModelCooldownRemaining(ctx context.Context, account *Account, requestedModel string) (time.Duration, bool) {
	if account == nil || strings.TrimSpace(requestedModel) == "" {
		return 0, false
	}
	remaining := account.GetRateLimitRemainingTimeWithContext(ctx, requestedModel)
	hard := false
	if s == nil || s.modelCooldownCache == nil || account.Platform != PlatformAntigravity || account.ID <= 0 {
		return remaining, hard
	}
	modelKey := resolveFinalAntigravityModelKey(ctx, account, requestedModel)
	if strings.TrimSpace(modelKey) == "" {
		modelKey = resolveAntigravityModelKey(requestedModel)
	}
	buckets := AntigravityModelCooldownBuckets(modelKey)
	if len(buckets) == 0 {
		return remaining, hard
	}
	entries, err := s.modelCooldownCache.GetCooldownsBatch(ctx, []int64{account.ID}, buckets)
	if err != nil {
		return remaining, hard
	}
	entry := entries[account.ID]
	if entry == nil {
		return remaining, hard
	}
	now := s.now()
	if rem := entry.Until.Sub(now); rem > 0 {
		if rem > remaining {
			remaining = rem
		}
		if entry.Hard {
			hard = true
		}
	}
	return remaining, hard
}

func (s *AntigravityGatewayService) isAccountCreditsExhaustedWithCache(ctx context.Context, account *Account) bool {
	if account == nil {
		return false
	}
	if account.isCreditsExhausted() {
		return true
	}
	if s == nil || s.modelCooldownCache == nil || account.ID <= 0 {
		return false
	}
	entry, err := s.modelCooldownCache.GetCooldown(ctx, account.ID, AICreditsCooldownBucket)
	if err != nil || entry == nil {
		return false
	}
	return s.now().Before(entry.Until)
}

func (s *AntigravityGatewayService) getModelCapacityExhaustedUntil(ctx context.Context, modelName string) (time.Time, bool) {
	modelName = strings.TrimSpace(modelName)
	if modelName == "" {
		return time.Time{}, false
	}
	if s != nil && s.modelCooldownCache != nil {
		until, active, err := s.modelCooldownCache.GetModelCapacityExhaustedUntil(ctx, modelName)
		if err == nil {
			return until, active
		}
	}
	modelCapacityExhaustedMu.RLock()
	cooldownUntil, exists := modelCapacityExhaustedUntil[modelName]
	modelCapacityExhaustedMu.RUnlock()
	if exists && s.now().Before(cooldownUntil) {
		return cooldownUntil, true
	}
	return time.Time{}, false
}

func (s *AntigravityGatewayService) setModelCapacityExhausted(ctx context.Context, modelName string) {
	modelName = strings.TrimSpace(modelName)
	if modelName == "" {
		return
	}
	if s != nil && s.modelCooldownCache != nil {
		if err := s.modelCooldownCache.SetModelCapacityExhausted(ctx, modelName, DefaultModelCapacityExhaustedTTL); err != nil {
			logger.LegacyPrintf("service.antigravity_gateway", "[Antigravity] set distributed model capacity exhausted failed model=%s err=%v", modelName, err)
		}
		return
	}
	modelCapacityExhaustedMu.Lock()
	modelCapacityExhaustedUntil[modelName] = s.now().Add(antigravityModelCapacityCooldown)
	modelCapacityExhaustedMu.Unlock()
}

func (s *AntigravityGatewayService) clearModelCapacityExhaustedLocal(modelName string) {
	modelName = strings.TrimSpace(modelName)
	if modelName == "" || (s != nil && s.modelCooldownCache != nil) {
		return
	}
	modelCapacityExhaustedMu.Lock()
	delete(modelCapacityExhaustedUntil, modelName)
	modelCapacityExhaustedMu.Unlock()
}

func (s *AntigravityGatewayService) reportAccountFSMOutcomeAsync(ctx context.Context, account *Account, outcome UpstreamOutcome) {
	if s == nil || s.accountFSMService == nil || account == nil || account.ID <= 0 {
		return
	}
	if outcome.OccurredAt.IsZero() {
		outcome.OccurredAt = s.now()
	}
	fsm := s.accountFSMService
	accountID := account.ID
	parentCtx := context.Background()
	if ctx != nil {
		parentCtx = context.WithoutCancel(ctx)
	}
	go func() {
		fsmCtx, cancel := context.WithTimeout(parentCtx, 500*time.Millisecond)
		defer cancel()
		if _, err := fsm.OnUpstreamOutcome(fsmCtx, accountID, outcome); err != nil {
			logger.LegacyPrintf("service.antigravity_gateway", "[AccountFSM] passive outcome report failed account=%d kind=%s err=%v", accountID, outcome.Kind, err)
		}
	}()
}

// scheduleQuotaSyncAfterResetAsync non-blockingly schedules a targeted quota
// refresh 5..30s after a 429 resetAt timestamp via AntigravityQuotaSyncService.
func (s *AntigravityGatewayService) scheduleQuotaSyncAfterResetAsync(ctx context.Context, accountID int64, resetAt time.Time) {
	if s == nil || s.quotaSyncService == nil || accountID <= 0 || resetAt.IsZero() {
		return
	}
	syncSvc := s.quotaSyncService
	parentCtx := context.Background()
	if ctx != nil {
		parentCtx = context.WithoutCancel(ctx)
	}
	go func() {
		syncCtx, cancel := context.WithTimeout(parentCtx, 500*time.Millisecond)
		defer cancel()
		if err := syncSvc.ScheduleAfterReset(syncCtx, accountID, resetAt); err != nil {
			logger.LegacyPrintf("service.antigravity_gateway", "[QuotaSync] schedule after reset failed account=%d reset_at=%s err=%v", accountID, resetAt.Format(time.RFC3339), err)
		}
	}()
}

// applyAntigravity429Cooldown 对 429/503 的账号执行冷却（p.handleError）。
// 无原因、无重置时间的裸 429 每个请求最多冷却一个账号：它更可能由请求本身触发，
// 不能让同一个请求把它碰到的每个账号都冷却掉。
func (s *AntigravityGatewayService) applyAntigravity429Cooldown(p antigravityRetryLoopParams, resp *http.Response, respBody []byte) {
	if isBareAntigravity429(resp.StatusCode, resp.Header, respBody) && !claimBare429Cooldown(p.c, p.account.ID) {
		logger.LegacyPrintf("service.antigravity_gateway", "%s status=%d bare_429_cooldown_skipped account=%d (this request already cooled another account; the request is the likely cause)", p.prefix, resp.StatusCode, p.account.ID)
		return
	}
	p.handleError(p.ctx, p.prefix, p.account, resp.StatusCode, resp.Header, respBody, p.requestedModel, p.groupID, p.sessionHash, p.isStickySession)
}

func (s *AntigravityGatewayService) clearStickySession(ctx context.Context, groupID int64, sessionHash string) {
	if s == nil || s.cache == nil || strings.TrimSpace(sessionHash) == "" {
		return
	}
	if err := s.cache.DeleteSessionAccountID(ctx, groupID, sessionHash); err != nil {
		logger.LegacyPrintf("service.antigravity_gateway", "[antigravity-Forward] sticky_session_clear_failed group_id=%d session=%s err=%v", groupID, shortSessionHash(sessionHash), err)
	}
}

func antigravityFallbackCooldownSeconds() (time.Duration, bool) {
	raw := strings.TrimSpace(os.Getenv(antigravityFallbackSecondsEnv))
	if raw == "" {
		return 0, false
	}
	seconds, err := strconv.Atoi(raw)
	if err != nil || seconds <= 0 {
		return 0, false
	}
	return time.Duration(seconds) * time.Second, true
}

var (
	antigravityNaturalResetClauseRe = regexp.MustCompile(`(?i)(?:resets?\s+(?:after|in)|(?:please\s+)?retry\s+(?:in|after)|try\s+again\s+(?:in|after)|available\s+(?:in|after)|wait\s+)\s*([0-9]+(?:\.[0-9]+)?\s*(?:ms|milliseconds?|days?|d|hours?|hrs?|hr|h|minutes?|mins?|min|m|seconds?|secs?|sec|s)(?:\s*,?\s*(?:and\s+)?[0-9]+(?:\.[0-9]+)?\s*(?:ms|milliseconds?|days?|d|hours?|hrs?|hr|h|minutes?|mins?|min|m|seconds?|secs?|sec|s))*)`)
	antigravityDurationTokenRe      = regexp.MustCompile(`(?i)([0-9]+(?:\.[0-9]+)?)\s*(ms|milliseconds?|days?|d|hours?|hrs?|hr|h|minutes?|mins?|min|m|seconds?|secs?|sec|s)`)
)

func parseAntigravityFlexibleDuration(raw string) (time.Duration, bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return 0, false
	}
	if dur, err := time.ParseDuration(trimmed); err == nil && dur > 0 {
		return dur, true
	}
	if secs, err := strconv.ParseFloat(trimmed, 64); err == nil && secs > 0 {
		return time.Duration(math.Ceil(secs * float64(time.Second))), true
	}
	matches := antigravityDurationTokenRe.FindAllStringSubmatch(trimmed, -1)
	if len(matches) == 0 {
		return 0, false
	}
	var total time.Duration
	for _, m := range matches {
		if len(m) < 3 {
			continue
		}
		val, err := strconv.ParseFloat(m[1], 64)
		if err != nil || val <= 0 {
			continue
		}
		unit := strings.ToLower(m[2])
		switch {
		case unit == "ms" || strings.HasPrefix(unit, "millisecond"):
			total += time.Duration(val * float64(time.Millisecond))
		case unit == "s" || strings.HasPrefix(unit, "sec"):
			total += time.Duration(val * float64(time.Second))
		case unit == "m" || strings.HasPrefix(unit, "min"):
			total += time.Duration(val * float64(time.Minute))
		case unit == "h" || strings.HasPrefix(unit, "hr") || strings.HasPrefix(unit, "hour"):
			total += time.Duration(val * float64(time.Hour))
		case unit == "d" || strings.HasPrefix(unit, "day"):
			total += time.Duration(val * 24 * float64(time.Hour))
		}
	}
	if total <= 0 {
		return 0, false
	}
	return total, true
}

// parseNaturalLanguageResetDuration parses reset/retry durations from natural-language
// error messages (e.g. "reset after 2h15m30s", "Please retry in 12.5s", "resets in 4 minutes 30 seconds").
func parseNaturalLanguageResetDuration(text string) time.Duration {
	if strings.TrimSpace(text) == "" {
		return 0
	}
	var maxDelay time.Duration
	for _, m := range antigravityNaturalResetClauseRe.FindAllStringSubmatch(text, -1) {
		if len(m) < 2 {
			continue
		}
		if dur, ok := parseAntigravityFlexibleDuration(m[1]); ok && dur > maxDelay {
			maxDelay = dur
		}
	}
	return maxDelay
}

func extractAntigravityErrorMap(body []byte) map[string]any {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 {
		return nil
	}
	if trimmed[0] == '[' {
		var arr []map[string]any
		if err := json.Unmarshal(trimmed, &arr); err == nil {
			for _, item := range arr {
				if errObj, ok := item["error"].(map[string]any); ok {
					return errObj
				}
			}
		}
		return nil
	}
	var parsed map[string]any
	if err := json.Unmarshal(trimmed, &parsed); err != nil {
		return nil
	}
	errObj, _ := parsed["error"].(map[string]any)
	return errObj
}

// parseAntigravityBodyResetDelay extracts the longest reset/retry duration from
// RetryInfo.retryDelay, ErrorInfo.metadata.quotaResetDelay / quotaResetTimeStamp,
// and natural-language reset durations in the error body.
func parseAntigravityBodyResetDelay(body []byte, now time.Time) time.Duration {
	if len(body) == 0 {
		return 0
	}
	if now.IsZero() {
		now = time.Now()
	}
	var maxDelay time.Duration
	updateMax := func(d time.Duration) {
		if d > maxDelay {
			maxDelay = d
		}
	}

	if errObj := extractAntigravityErrorMap(body); errObj != nil {
		if details, ok := errObj["details"].([]any); ok {
			for _, d := range details {
				dm, ok := d.(map[string]any)
				if !ok {
					continue
				}
				atType, _ := dm["@type"].(string)
				if atType == googleRPCTypeRetryInfo {
					if raw, ok := dm["retryDelay"].(string); ok {
						if dur, ok := parseAntigravityFlexibleDuration(raw); ok {
							updateMax(dur)
						}
					}
				}
				if meta, ok := dm["metadata"].(map[string]any); ok {
					if raw, ok := meta["quotaResetDelay"].(string); ok {
						if dur, ok := parseAntigravityFlexibleDuration(raw); ok {
							updateMax(dur)
						}
					}
					if rawTS, ok := meta["quotaResetTimeStamp"].(string); ok {
						if ts, err := time.Parse(time.RFC3339, strings.TrimSpace(rawTS)); err == nil && ts.After(now) {
							updateMax(ts.Sub(now))
						}
					}
				}
			}
		}
		if msg, ok := errObj["message"].(string); ok && msg != "" {
			updateMax(parseNaturalLanguageResetDuration(msg))
		}
	}
	// Fallback scan on raw text if structured message didn't contain a natural duration
	if maxDelay == 0 {
		updateMax(parseNaturalLanguageResetDuration(string(body)))
	}
	return maxDelay
}

// parseAntigravityMergedResetDelay parses HTTP Retry-After header and body reset delays
// (RetryInfo.retryDelay, ErrorInfo.metadata.quotaResetDelay, natural-language durations)
// and returns max(header, body).
func parseAntigravityMergedResetDelay(headers http.Header, body []byte, now time.Time) time.Duration {
	if now.IsZero() {
		now = time.Now()
	}
	var headerDelay time.Duration
	if retryAt := parseRetryAfterResetTime(headers, now); retryAt != nil && retryAt.After(now) {
		headerDelay = retryAt.Sub(now)
	}
	bodyDelay := parseAntigravityBodyResetDelay(body, now)
	if bodyDelay > headerDelay {
		return bodyDelay
	}
	return headerDelay
}

// antigravitySmartRetryInfo 智能重试所需的信息
type antigravitySmartRetryInfo struct {
	RetryDelay               time.Duration // 重试延迟时间
	ModelName                string        // 限流的模型名称（如 "claude-sonnet-4-5"）
	IsModelCapacityExhausted bool          // 是否为模型容量不足（MODEL_CAPACITY_EXHAUSTED）
}

// parseAntigravitySmartRetryInfo 解析 Google RPC RetryInfo、ErrorInfo.metadata.quotaResetDelay 及自然语言重置时长，
// 取其中最大值作为 RetryDelay；如果解析失败或不满足条件返回 nil。
func parseAntigravitySmartRetryInfo(body []byte) *antigravitySmartRetryInfo {
	errObj := extractAntigravityErrorMap(body)
	if errObj == nil {
		return nil
	}

	// 检查 status 是否符合条件
	// 情况1: 429 RESOURCE_EXHAUSTED (需要进一步检查 reason == RATE_LIMIT_EXCEEDED)
	// 情况2: 503 UNAVAILABLE (需要进一步检查 reason == MODEL_CAPACITY_EXHAUSTED)
	status, _ := errObj["status"].(string)
	isResourceExhausted := status == googleRPCStatusResourceExhausted
	isUnavailable := status == googleRPCStatusUnavailable

	if !isResourceExhausted && !isUnavailable {
		return nil
	}

	details, ok := errObj["details"].([]any)
	if !ok {
		return nil
	}

	now := time.Now()
	var retryDelay time.Duration
	var modelName string
	var hasRateLimitExceeded bool      // 429 需要此 reason
	var hasModelCapacityExhausted bool // 503 需要此 reason

	for _, d := range details {
		dm, ok := d.(map[string]any)
		if !ok {
			continue
		}

		atType, _ := dm["@type"].(string)

		// 从 ErrorInfo 提取模型名称、reason 和 quotaResetDelay
		if atType == googleRPCTypeErrorInfo {
			if meta, ok := dm["metadata"].(map[string]any); ok {
				if model, ok := meta["model"].(string); ok {
					modelName = normalizeAntigravityModelName(model)
				}
				if rawDelay, ok := meta["quotaResetDelay"].(string); ok {
					if dur, ok := parseAntigravityFlexibleDuration(rawDelay); ok && dur > retryDelay {
						retryDelay = dur
					}
				}
				if rawTS, ok := meta["quotaResetTimeStamp"].(string); ok {
					if ts, err := time.Parse(time.RFC3339, strings.TrimSpace(rawTS)); err == nil && ts.After(now) {
						if dur := ts.Sub(now); dur > retryDelay {
							retryDelay = dur
						}
					}
				}
			}
			// 检查 reason
			if reason, ok := dm["reason"].(string); ok {
				if reason == googleRPCReasonModelCapacityExhausted {
					hasModelCapacityExhausted = true
				}
				if reason == googleRPCReasonRateLimitExceeded {
					hasRateLimitExceeded = true
				}
			}
			continue
		}

		// 从 RetryInfo 提取重试延迟
		if atType == googleRPCTypeRetryInfo {
			delay, ok := dm["retryDelay"].(string)
			if !ok || delay == "" {
				continue
			}
			dur, ok := parseAntigravityFlexibleDuration(delay)
			if !ok {
				logger.LegacyPrintf("service.antigravity_gateway", "[Antigravity] failed to parse retryDelay: %s", delay)
				continue
			}
			if dur > retryDelay {
				retryDelay = dur
			}
		}
	}

	// 自然语言重置时长（取 max）
	if msg, ok := errObj["message"].(string); ok && msg != "" {
		if dur := parseNaturalLanguageResetDuration(msg); dur > retryDelay {
			retryDelay = dur
		}
	}

	// 验证条件
	// 情况1: RESOURCE_EXHAUSTED 需要有 RATE_LIMIT_EXCEEDED reason
	// 情况2: UNAVAILABLE 需要有 MODEL_CAPACITY_EXHAUSTED reason
	if isResourceExhausted && !hasRateLimitExceeded {
		return nil
	}
	if isUnavailable && !hasModelCapacityExhausted {
		return nil
	}

	// 必须有模型名才返回有效结果
	if modelName == "" {
		return nil
	}

	// 如果上游未提供任何延迟信息，使用默认限流时间
	if retryDelay <= 0 {
		retryDelay = antigravityDefaultRateLimitDuration
	}

	return &antigravitySmartRetryInfo{
		RetryDelay:               retryDelay,
		ModelName:                modelName,
		IsModelCapacityExhausted: hasModelCapacityExhausted,
	}
}

// shouldTriggerAntigravitySmartRetry 判断是否应该触发智能重试
// 返回：
//   - shouldRetry: 是否应该智能重试（retryDelay < antigravityRateLimitThreshold，或 MODEL_CAPACITY_EXHAUSTED）
//   - shouldRateLimitModel: 是否应该限流模型并切换账号（仅 RATE_LIMIT_EXCEEDED 且 retryDelay >= 阈值）
//   - waitDuration: 等待时间
//   - modelName: 限流的模型名称
//   - isModelCapacityExhausted: 是否为模型容量不足（MODEL_CAPACITY_EXHAUSTED）
func shouldTriggerAntigravitySmartRetry(account *Account, respBody []byte) (shouldRetry bool, shouldRateLimitModel bool, waitDuration time.Duration, modelName string, isModelCapacityExhausted bool) {
	if account.Platform != PlatformAntigravity {
		return false, false, 0, "", false
	}

	info := parseAntigravitySmartRetryInfo(respBody)
	if info == nil {
		return false, false, 0, "", false
	}

	// MODEL_CAPACITY_EXHAUSTED（模型容量不足）：所有账号共享同一模型容量池
	// 切换账号无意义，使用固定 1s 间隔重试
	if info.IsModelCapacityExhausted {
		return true, false, antigravityModelCapacityRetryWait, info.ModelName, true
	}

	// RATE_LIMIT_EXCEEDED（账号级限流）：
	// retryDelay >= 阈值：直接限流模型，不重试
	// 注意：如果上游未提供 retryDelay，parseAntigravitySmartRetryInfo 已设置为默认 30s
	if info.RetryDelay >= antigravityRateLimitThreshold {
		return false, true, info.RetryDelay, info.ModelName, false
	}

	// retryDelay < 阈值：智能重试
	waitDuration = info.RetryDelay
	if waitDuration < antigravitySmartRetryMinWait {
		waitDuration = antigravitySmartRetryMinWait
	}

	return true, false, waitDuration, info.ModelName, false
}

// handleModelRateLimitParams 模型级限流处理参数
type handleModelRateLimitParams struct {
	ctx             context.Context
	prefix          string
	account         *Account
	statusCode      int
	retryAt         time.Time
	body            []byte
	cache           GatewayCache
	groupID         int64
	sessionHash     string
	isStickySession bool
}

// handleModelRateLimitResult 模型级限流处理结果
type handleModelRateLimitResult struct {
	Handled      bool                           // 是否已处理
	ShouldRetry  bool                           // 是否等待后重试
	WaitDuration time.Duration                  // 等待时间
	SwitchError  *AntigravityAccountSwitchError // 账号切换错误
}

// handleModelRateLimit 处理模型级限流（在原有逻辑之前调用）
// 仅处理 429/503，解析模型名和 retryDelay
// - MODEL_CAPACITY_EXHAUSTED: 返回 Handled=true（实际重试由 handleSmartRetry 处理）
// - RATE_LIMIT_EXCEEDED + retryDelay < 阈值: 返回 ShouldRetry=true，由调用方等待后重试
// - RATE_LIMIT_EXCEEDED + retryDelay >= 阈值: 设置模型限流 + 清除粘性会话 + 返回 SwitchError
func (s *AntigravityGatewayService) handleModelRateLimit(p *handleModelRateLimitParams) *handleModelRateLimitResult {
	if p.statusCode != 429 && p.statusCode != 503 {
		return &handleModelRateLimitResult{Handled: false}
	}

	info := parseAntigravitySmartRetryInfo(p.body)
	if info == nil || info.ModelName == "" {
		return &handleModelRateLimitResult{Handled: false}
	}

	// MODEL_CAPACITY_EXHAUSTED：模型容量不足，所有账号共享同一容量池
	// 切换账号无意义，不设置模型限流（实际重试由 handleSmartRetry 处理）
	if info.IsModelCapacityExhausted {
		log.Printf("%s status=%d model_capacity_exhausted model=%s (not switching account, retry handled by smart retry)",
			p.prefix, p.statusCode, info.ModelName)
		return &handleModelRateLimitResult{
			Handled: true,
		}
	}

	// RATE_LIMIT_EXCEEDED: < antigravityRateLimitThreshold: 等待后重试
	if info.RetryDelay < antigravityRateLimitThreshold && p.retryAt.IsZero() {
		logger.LegacyPrintf("service.antigravity_gateway", "%s status=%d model_rate_limit_wait model=%s wait=%v",
			p.prefix, p.statusCode, info.ModelName, info.RetryDelay)
		return &handleModelRateLimitResult{
			Handled:      true,
			ShouldRetry:  true,
			WaitDuration: info.RetryDelay,
		}
	}

	// RATE_LIMIT_EXCEEDED: >= antigravityRateLimitThreshold: 设置限流 + 清除粘性会话 + 切换账号
	s.setModelRateLimitAndClearSession(p, info)

	return &handleModelRateLimitResult{
		Handled: true,
		SwitchError: &AntigravityAccountSwitchError{
			OriginalAccountID: p.account.ID,
			RateLimitedModel:  info.ModelName,
			IsStickySession:   p.isStickySession,
		},
	}
}

// setModelRateLimitAndClearSession 设置模型限流并清除粘性会话
func (s *AntigravityGatewayService) setModelRateLimitAndClearSession(p *handleModelRateLimitParams, info *antigravitySmartRetryInfo) {
	resetAt := time.Now().Add(info.RetryDelay)
	if p.retryAt.After(resetAt) {
		resetAt = p.retryAt
	}
	logger.LegacyPrintf("service.antigravity_gateway", "%s status=%d model_rate_limited model=%s account=%d reset_in=%v",
		p.prefix, p.statusCode, info.ModelName, p.account.ID, info.RetryDelay)

	s.setAntigravityModelRateLimits(p.ctx, s.accountRepo, p.account, info.ModelName, p.prefix, p.statusCode, resetAt, false)
	if p.statusCode == http.StatusTooManyRequests && !resetAt.IsZero() {
		s.scheduleQuotaSyncAfterResetAsync(p.ctx, p.account.ID, resetAt)
	}

	// 清除粘性会话绑定
	if p.cache != nil && p.sessionHash != "" {
		_ = p.cache.DeleteSessionAccountID(p.ctx, p.groupID, p.sessionHash)
	}
}

// updateAccountModelRateLimitInCache 立即更新 Redis 中账号的模型限流状态
func (s *AntigravityGatewayService) updateAccountModelRateLimitInCache(ctx context.Context, account *Account, modelKey string, resetAt time.Time) {
	if s.schedulerSnapshot == nil || account == nil || modelKey == "" {
		return
	}

	// 更新账号对象的 Extra 字段
	if account.Extra == nil {
		account.Extra = make(map[string]any)
	}

	limits, _ := account.Extra["model_rate_limits"].(map[string]any)
	if limits == nil {
		limits = make(map[string]any)
		account.Extra["model_rate_limits"] = limits
	}

	limits[modelKey] = map[string]any{
		"rate_limited_at":     time.Now().UTC().Format(time.RFC3339),
		"rate_limit_reset_at": resetAt.UTC().Format(time.RFC3339),
	}

	// 更新 Redis 快照
	if err := s.schedulerSnapshot.UpdateAccountInCache(ctx, account); err != nil {
		logger.LegacyPrintf("service.antigravity_gateway", "[antigravity-Forward] cache_update_failed account=%d model=%s err=%v", account.ID, modelKey, err)
	}
}

func (s *AntigravityGatewayService) handleUpstreamError(
	ctx context.Context, prefix string, account *Account,
	statusCode int, headers http.Header, body []byte,
	requestedModel string,
	groupID int64, sessionHash string, isStickySession bool,
) *handleModelRateLimitResult {
	// 遵守自定义错误码策略：未命中则跳过所有限流处理
	if !account.ShouldHandleErrorCode(statusCode) {
		return nil
	}
	retryAt := time.Time{}
	if account.Platform == PlatformAntigravity {
		retryAt = antigravity429RetryAt(statusCode, headers, body)
	}
	// 模型级限流处理（优先）
	result := s.handleModelRateLimit(&handleModelRateLimitParams{
		ctx:             ctx,
		prefix:          prefix,
		account:         account,
		statusCode:      statusCode,
		retryAt:         retryAt,
		body:            body,
		cache:           s.cache,
		groupID:         groupID,
		sessionHash:     sessionHash,
		isStickySession: isStickySession,
	})
	if result.Handled {
		return result
	}

	// 500/503 NEVER write account-level cooldown.
	// 503 仅处理 MODEL_CAPACITY_EXHAUSTED；500 不写账号级冷却（3 轮连续 INTERNAL 500 由 retryLoop 渐进策略单独处理）。
	if statusCode == http.StatusServiceUnavailable || statusCode == http.StatusInternalServerError {
		return nil
	}

	// 529（上游过载）：仅写入 8s 模型级短冷却（不写账号级 SetOverloaded/SetRateLimited）。
	if statusCode == 529 {
		modelKey := resolveFinalAntigravityModelKey(ctx, account, requestedModel)
		if strings.TrimSpace(modelKey) == "" {
			modelKey = resolveAntigravityModelKey(requestedModel)
		}
		if modelKey != "" {
			resetAt := s.now().Add(antigravityOverloaded529Cooldown)
			s.setAntigravityModelRateLimitsWithReason(ctx, s.accountRepo, account, modelKey, prefix, statusCode, resetAt, "overloaded_529", false, false)
			s.clearStickySession(ctx, groupID, sessionHash)
		}
		return nil
	}

	// 429：解析 max(header, body) 重置时长并写入模型级冷却（绝不兜底为账号级 SetRateLimited）
	if statusCode == 429 {
		if logBody, maxBytes := s.getLogConfig(); logBody {
			logger.LegacyPrintf("service.antigravity_gateway", "[Antigravity-Debug] 429 response body: %s", truncateString(string(body), maxBytes))
		}

		now := s.now()
		resetAt := retryAt
		if mergedDelay := parseAntigravityMergedResetDelay(headers, body, now); mergedDelay > 0 {
			if mergedResetAt := now.Add(mergedDelay); mergedResetAt.After(resetAt) {
				resetAt = mergedResetAt
			}
		}
		if bodyReset := ParseGeminiRateLimitResetTime(body); bodyReset != nil {
			if bodyResetAt := time.Unix(*bodyReset, 0); bodyResetAt.After(resetAt) {
				resetAt = bodyResetAt
			}
		}
		if !resetAt.IsZero() {
			s.scheduleQuotaSyncAfterResetAsync(ctx, account.ID, resetAt)
		}
		if resetAt.IsZero() {
			resetAt = now.Add(s.getDefaultRateLimitDuration())
		}

		// 尝试解析模型 key 并设置模型级限流
		//
		// 注意：requestedModel 可能是"映射前"的请求模型名（例如 claude-opus-4-6），
		// 调度与限流判定使用的是 Antigravity 最终模型名（包含映射与 thinking 后缀）。
		// 因此这里必须写入最终模型 key，确保后续调度能正确避开已限流模型。
		modelKey := resolveFinalAntigravityModelKey(ctx, account, requestedModel)
		if strings.TrimSpace(modelKey) == "" {
			// 极少数情况下无法映射（理论上不应发生：能转发成功说明映射已通过），
			// 保持旧行为作为兜底，避免完全丢失模型级限流记录。
			modelKey = resolveAntigravityModelKey(requestedModel)
		}
		if modelKey != "" {
			if !s.setAntigravityModelRateLimitsWithReason(ctx, s.accountRepo, account, modelKey, prefix, statusCode, resetAt, "rate_limit_429", false, false) {
				logger.LegacyPrintf("service.antigravity_gateway", "%s status=429 model_rate_limit_set_failed model=%s", prefix, modelKey)
			} else {
				logger.LegacyPrintf("service.antigravity_gateway", "%s status=429 model_rate_limited model=%s account=%d reset_at=%v reset_in=%v",
					prefix, modelKey, account.ID, resetAt.Format("15:04:05"), time.Until(resetAt).Truncate(time.Second))
			}
			return nil
		}

		// 无法解析模型 key：禁止回退为账号级 SetRateLimited（避免误杀整号其他模型）
		logger.LegacyPrintf("service.antigravity_gateway", "%s status=429 model_key_unresolved account=%d (skipping account-level SetRateLimited fallback)",
			prefix, account.ID)
		return nil
	}
	// 其他错误码（含 403 语义四分类路由）继续使用 rateLimitService，透传 requestedModel
	if s.rateLimitService == nil {
		return nil
	}
	shouldDisable := s.rateLimitService.HandleUpstreamError(ctx, account, statusCode, headers, body, requestedModel)
	if shouldDisable {
		logger.LegacyPrintf("service.antigravity_gateway", "%s status=%d marked_error", prefix, statusCode)
	}
	return nil
}

// getDefaultRateLimitDuration 获取默认限流时间
func (s *AntigravityGatewayService) getDefaultRateLimitDuration() time.Duration {
	defaultDur := antigravityDefaultRateLimitDuration
	if s.settingService != nil && s.settingService.cfg != nil && s.settingService.cfg.Gateway.AntigravityFallbackCooldownMinutes > 0 {
		defaultDur = time.Duration(s.settingService.cfg.Gateway.AntigravityFallbackCooldownMinutes) * time.Minute
	}
	if override, ok := antigravityFallbackCooldownSeconds(); ok {
		defaultDur = override
	}
	return defaultDur
}
