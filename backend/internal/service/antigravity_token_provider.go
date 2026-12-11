package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"
)

const (
	antigravityTokenRefreshSkew = 3 * time.Minute
	antigravityTokenCacheSkew   = 5 * time.Minute
	antigravityBackfillCooldown = 5 * time.Minute
	// antigravityRequestRefreshTimeout 请求路径上 token 刷新的最大等待时间。
	// 超过此时间直接放弃刷新、标记账号临时不可调度并触发 failover，
	// 让后台 TokenRefreshService 在下个周期继续重试。
	antigravityRequestRefreshTimeout = 8 * time.Second
	antigravity401RefreshCooldownTTL = 30 * time.Second
	antigravity401CooldownKeyPrefix  = "ag:401_cool:"
)

// ErrAntigravity401RefreshCooldown indicates that a 401 forced refresh for this
// account is already within its anti-loop cooldown window and no fresher token
// has been published yet.
var ErrAntigravity401RefreshCooldown = errors.New("antigravity 401 forced refresh in cooldown")

// Antigravity401CooldownRedisKey returns the Redis Cluster-safe single key for
// anti-loop 401 forced refresh rate-limiting (`SET ag:401_cool:{accountID} 1 NX EX 30`).
func Antigravity401CooldownRedisKey(accountID int64) string {
	return antigravity401CooldownKeyPrefix + strconv.FormatInt(accountID, 10)
}

// ForceRefreshCooldownStore coordinates the anti-loop 401 forced refresh cooldown
// across instances using a single-key Redis SET NX EX (`ag:401_cool:{accountID}`).
type ForceRefreshCooldownStore interface {
	TryAcquire401Cooldown(ctx context.Context, accountID int64, ttl time.Duration) (bool, error)
}

type inMemoryForceRefreshCooldownStore struct {
	mu    sync.Mutex
	until map[int64]time.Time
}

// NewInMemoryForceRefreshCooldownStore creates a thread-safe in-memory fallback
// cooldown store used when Redis is unavailable.
func NewInMemoryForceRefreshCooldownStore() ForceRefreshCooldownStore {
	return &inMemoryForceRefreshCooldownStore{
		until: make(map[int64]time.Time),
	}
}

func (s *inMemoryForceRefreshCooldownStore) TryAcquire401Cooldown(_ context.Context, accountID int64, ttl time.Duration) (bool, error) {
	if ttl <= 0 {
		ttl = antigravity401RefreshCooldownTTL
	}
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.until == nil {
		s.until = make(map[int64]time.Time)
	}
	if exp, ok := s.until[accountID]; ok && now.Before(exp) {
		return false, nil
	}
	if len(s.until) > 4096 {
		for id, exp := range s.until {
			if !now.Before(exp) {
				delete(s.until, id)
			}
		}
	}
	s.until[accountID] = now.Add(ttl)
	return true, nil
}

// AntigravityTokenCache token cache interface.
type AntigravityTokenCache = GeminiTokenCache

// AntigravityTokenProvider manages access_token for antigravity accounts.
type AntigravityTokenProvider struct {
	accountRepo               AccountRepository
	tokenCache                AntigravityTokenCache
	antigravityOAuthService   *AntigravityOAuthService
	backfillCooldown          sync.Map // key: accountID -> last attempt time
	refreshAPI                *OAuthRefreshAPI
	executor                  OAuthRefreshExecutor
	refreshPolicy             ProviderRefreshPolicy
	tempUnschedCache          TempUnschedCache // 用于同步更新 Redis 临时不可调度缓存
	forceRefreshSF            singleflight.Group
	forceRefreshCooldownStore ForceRefreshCooldownStore
	forceRefreshCooldownTTL   time.Duration
	local401CooldownOnce      sync.Once
	local401Cooldown          ForceRefreshCooldownStore
}

func NewAntigravityTokenProvider(
	accountRepo AccountRepository,
	tokenCache AntigravityTokenCache,
	antigravityOAuthService *AntigravityOAuthService,
) *AntigravityTokenProvider {
	return &AntigravityTokenProvider{
		accountRepo:             accountRepo,
		tokenCache:              tokenCache,
		antigravityOAuthService: antigravityOAuthService,
		refreshPolicy:           AntigravityProviderRefreshPolicy(),
	}
}

// SetRefreshAPI injects unified OAuth refresh API and executor.
func (p *AntigravityTokenProvider) SetRefreshAPI(api *OAuthRefreshAPI, executor OAuthRefreshExecutor) {
	p.refreshAPI = api
	p.executor = executor
}

// SetRefreshPolicy injects caller-side refresh policy.
func (p *AntigravityTokenProvider) SetRefreshPolicy(policy ProviderRefreshPolicy) {
	p.refreshPolicy = policy
}

// SetTempUnschedCache injects temp unschedulable cache for immediate scheduler sync.
func (p *AntigravityTokenProvider) SetTempUnschedCache(cache TempUnschedCache) {
	p.tempUnschedCache = cache
}

// SetForceRefreshCooldownStore injects the optional Redis-backed anti-loop
// cooldown store (`SET ag:401_cool:{accountID} 1 NX EX 30`). When nil, an
// in-memory fallback store is used automatically.
func (p *AntigravityTokenProvider) SetForceRefreshCooldownStore(store ForceRefreshCooldownStore) {
	p.forceRefreshCooldownStore = store
}

// SetForceRefreshCooldownTTL overrides the 401 forced refresh cooldown TTL
// (defaults to 30s when <= 0).
func (p *AntigravityTokenProvider) SetForceRefreshCooldownTTL(ttl time.Duration) {
	p.forceRefreshCooldownTTL = ttl
}

func (p *AntigravityTokenProvider) getForceRefreshCooldownTTL() time.Duration {
	if p != nil && p.forceRefreshCooldownTTL > 0 {
		return p.forceRefreshCooldownTTL
	}
	return antigravity401RefreshCooldownTTL
}

func (p *AntigravityTokenProvider) fallback401CooldownStore() ForceRefreshCooldownStore {
	p.local401CooldownOnce.Do(func() {
		p.local401Cooldown = NewInMemoryForceRefreshCooldownStore()
	})
	return p.local401Cooldown
}

func (p *AntigravityTokenProvider) tryAcquire401Cooldown(ctx context.Context, accountID int64) (bool, error) {
	ttl := p.getForceRefreshCooldownTTL()
	if p.forceRefreshCooldownStore != nil {
		acquired, err := p.forceRefreshCooldownStore.TryAcquire401Cooldown(ctx, accountID, ttl)
		if err == nil {
			return acquired, nil
		}
		slog.Warn("antigravity_401_cooldown_store_degraded",
			"account_id", accountID,
			"error", err,
		)
	}
	return p.fallback401CooldownStore().TryAcquire401Cooldown(ctx, accountID, ttl)
}

// ForceRefreshOn401 forces an OAuth access_token refresh after an upstream 401,
// coalescing concurrent callers per account with singleflight and enforcing an
// anti-loop cooldown (`ag:401_cool:{accountID}`, 30s TTL).
//
// If another worker or replica already refreshed the account's token to a value
// distinct from failedToken, ForceRefreshOn401 returns the fresher token without
// calling Google again.
func (p *AntigravityTokenProvider) ForceRefreshOn401(ctx context.Context, account *Account, failedToken string) (string, error) {
	if account == nil {
		return "", errors.New("account is nil")
	}
	if account.Platform != PlatformAntigravity {
		return "", errors.New("not an antigravity account")
	}
	if account.Type != AccountTypeOAuth {
		return "", errors.New("not an antigravity oauth account")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}

	failedToken = strings.TrimSpace(failedToken)
	accountSnapshot := snapshotOAuthRefreshAccount(account)
	sfKey := fmt.Sprintf("%d", account.ID)

	ch := p.forceRefreshSF.DoChan(sfKey, func() (any, error) {
		refreshCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), antigravityRequestRefreshTimeout)
		defer cancel()
		return p.executeForceRefreshOn401(refreshCtx, accountSnapshot, failedToken)
	})

	select {
	case <-ctx.Done():
		return "", ctx.Err()
	case res := <-ch:
		if res.Err != nil {
			return "", res.Err
		}
		token, _ := res.Val.(string)
		return token, nil
	}
}

func (p *AntigravityTokenProvider) executeForceRefreshOn401(ctx context.Context, account *Account, failedToken string) (string, error) {
	cacheKey := AntigravityTokenCacheKey(account)

	// 1) Fast DB re-read: if another worker already rotated the token past failedToken,
	// immediately populate cache and return it without calling Google or burning cooldown.
	latestAccount, freshToken := p.readFreshTokenFromDB(ctx, account.ID)
	if freshToken != "" && failedToken != "" && freshToken != failedToken {
		p.populateAccessTokenCache(ctx, cacheKey, latestAccount, freshToken)
		return freshToken, nil
	}

	// 2) Acquire anti-loop cooldown lock: SET ag:401_cool:{accountID} 1 NX EX 30.
	acquired, _ := p.tryAcquire401Cooldown(ctx, account.ID)
	if !acquired {
		if newer := p.readNewerTokenFromCacheOrDB(ctx, account.ID, cacheKey, failedToken); newer != "" {
			return newer, nil
		}
		return "", ErrAntigravity401RefreshCooldown
	}

	// 3) Coordinate with distributed refresh lock when tokenCache is configured.
	if p.tokenCache != nil {
		locked, lockErr := p.tokenCache.AcquireRefreshLock(ctx, cacheKey, 30*time.Second)
		if lockErr != nil {
			slog.Warn("antigravity_401_refresh_lock_failed_degraded",
				"account_id", account.ID,
				"error", lockErr,
			)
		} else if !locked {
			if newer := p.readNewerTokenFromCacheOrDB(ctx, account.ID, cacheKey, failedToken); newer != "" {
				return newer, nil
			}
			return "", ErrAntigravity401RefreshCooldown
		} else {
			defer func() {
				releaseCtx, cancel := context.WithTimeout(context.Background(), defaultRefreshLockReleaseTimeout)
				defer cancel()
				_ = p.tokenCache.ReleaseRefreshLock(releaseCtx, cacheKey)
			}()
			// Double-check DB under distributed refresh lock.
			latestAccount, freshToken = p.readFreshTokenFromDB(ctx, account.ID)
			if freshToken != "" && failedToken != "" && freshToken != failedToken {
				p.populateAccessTokenCache(ctx, cacheKey, latestAccount, freshToken)
				return freshToken, nil
			}
		}
	}

	targetAccount := latestAccount
	if targetAccount == nil {
		targetAccount = snapshotOAuthRefreshAccount(account)
	}

	// 4) Execute forced upstream OAuth refresh.
	newCredentials, err := p.refreshAntigravityCredentials(ctx, targetAccount)
	if err != nil {
		return "", err
	}
	newToken := strings.TrimSpace(antigravityCredentialString(newCredentials, "access_token"))
	if newToken == "" {
		return "", errors.New("refreshed credentials missing access_token")
	}

	// 5) Persist updated credentials (+ oauth_expires_at via repository) and update cache.
	newCredentials["_token_version"] = time.Now().UnixMilli()
	if p.accountRepo != nil {
		if persistErr := persistAccountCredentials(ctx, p.accountRepo, targetAccount, newCredentials); persistErr != nil {
			return "", fmt.Errorf("failed to persist forced refresh credentials: %w", persistErr)
		}
	} else {
		targetAccount.Credentials = shallowCopyMap(newCredentials)
	}
	targetAccount.OAuthExpiresAt = ExtractOAuthExpiresAt(newCredentials)

	p.populateAccessTokenCache(ctx, cacheKey, targetAccount, newToken)
	return newToken, nil
}

func (p *AntigravityTokenProvider) refreshAntigravityCredentials(ctx context.Context, account *Account) (map[string]any, error) {
	if p.executor != nil {
		return p.executor.Refresh(ctx, account)
	}
	if p.antigravityOAuthService != nil {
		refresher := NewAntigravityTokenRefresher(p.antigravityOAuthService)
		return refresher.Refresh(ctx, account)
	}
	return nil, errors.New("antigravity oauth refresh executor is not configured")
}

func (p *AntigravityTokenProvider) readFreshTokenFromDB(ctx context.Context, accountID int64) (*Account, string) {
	if p.accountRepo == nil || accountID <= 0 {
		return nil, ""
	}
	freshAccount, err := p.accountRepo.GetByID(ctx, accountID)
	if err != nil || freshAccount == nil {
		return nil, ""
	}
	return freshAccount, strings.TrimSpace(freshAccount.GetCredential("access_token"))
}

func (p *AntigravityTokenProvider) readNewerTokenFromCacheOrDB(ctx context.Context, accountID int64, cacheKey, failedToken string) string {
	if failedToken == "" {
		return ""
	}
	if p.tokenCache != nil {
		if cached, err := p.tokenCache.GetAccessToken(ctx, cacheKey); err == nil {
			cached = strings.TrimSpace(cached)
			if cached != "" && cached != failedToken {
				return cached
			}
		}
	}
	freshAccount, freshToken := p.readFreshTokenFromDB(ctx, accountID)
	if freshToken != "" && freshToken != failedToken {
		p.populateAccessTokenCache(ctx, cacheKey, freshAccount, freshToken)
		return freshToken
	}
	return ""
}

func (p *AntigravityTokenProvider) populateAccessTokenCache(ctx context.Context, cacheKey string, account *Account, accessToken string) {
	if p.tokenCache == nil || strings.TrimSpace(accessToken) == "" {
		return
	}
	ttl := 30 * time.Minute
	var expiresAt *time.Time
	if account != nil {
		expiresAt = ExtractOAuthExpiresAt(account.Credentials)
		if expiresAt == nil {
			expiresAt = account.OAuthExpiresAt
		}
	}
	if expiresAt != nil {
		until := time.Until(*expiresAt)
		switch {
		case until > antigravityTokenCacheSkew:
			ttl = until - antigravityTokenCacheSkew
		case until > 0:
			ttl = until
		default:
			ttl = time.Minute
		}
	}
	_ = p.tokenCache.SetAccessToken(ctx, cacheKey, accessToken, ttl)
}

func antigravityCredentialString(credentials map[string]any, key string) string {
	if credentials == nil {
		return ""
	}
	if v, ok := credentials[key].(string); ok {
		return v
	}
	return ""
}

// GetAccessToken returns a valid access_token.
func (p *AntigravityTokenProvider) GetAccessToken(ctx context.Context, account *Account) (string, error) {
	if account == nil {
		return "", errors.New("account is nil")
	}
	if account.Platform != PlatformAntigravity {
		return "", errors.New("not an antigravity account")
	}

	// upstream accounts use static api_key and never refresh oauth token.
	if account.Type == AccountTypeUpstream {
		apiKey := account.GetCredential("api_key")
		if apiKey == "" {
			return "", errors.New("upstream account missing api_key in credentials")
		}
		return apiKey, nil
	}
	if account.Type != AccountTypeOAuth {
		return "", errors.New("not an antigravity oauth account")
	}

	cacheKey := AntigravityTokenCacheKey(account)

	// 1) Try cache first.
	if p.tokenCache != nil {
		if token, err := p.tokenCache.GetAccessToken(ctx, cacheKey); err == nil && strings.TrimSpace(token) != "" {
			return token, nil
		}
	}

	// 2) Refresh if needed (pre-expiry skew).
	expiresAt := account.GetCredentialAsTime("expires_at")
	needsRefresh := expiresAt == nil || time.Until(*expiresAt) <= antigravityTokenRefreshSkew
	if needsRefresh && p.refreshAPI != nil && p.executor != nil {
		// 请求路径使用短超时，避免代理不通时阻塞过久（后台刷新服务会继续重试）
		refreshCtx, cancel := context.WithTimeout(ctx, antigravityRequestRefreshTimeout)
		defer cancel()
		result, err := p.refreshAPI.RefreshIfNeeded(refreshCtx, account, p.executor, antigravityTokenRefreshSkew)
		if err != nil {
			// 标记账号临时不可调度，避免后续请求继续命中
			p.markTempUnschedulable(account, err)
			if p.refreshPolicy.OnRefreshError == ProviderRefreshErrorReturn {
				return "", err
			}
		} else if result.LockHeld {
			if p.refreshPolicy.OnLockHeld == ProviderLockHeldWaitForCache && p.tokenCache != nil {
				if token, cacheErr := p.tokenCache.GetAccessToken(ctx, cacheKey); cacheErr == nil && strings.TrimSpace(token) != "" {
					return token, nil
				}
			}
			// default policy: continue with existing token.
		} else {
			account = result.Account
			expiresAt = account.GetCredentialAsTime("expires_at")
		}
	} else if needsRefresh && p.tokenCache != nil {
		// Backward-compatible test path when refreshAPI is not injected.
		locked, err := p.tokenCache.AcquireRefreshLock(ctx, cacheKey, 30*time.Second)
		if err == nil && locked {
			defer func() { _ = p.tokenCache.ReleaseRefreshLock(ctx, cacheKey) }()
		}
	}

	accessToken := account.GetCredential("access_token")
	if strings.TrimSpace(accessToken) == "" {
		return "", errors.New("access_token not found in credentials")
	}

	// Backfill project_id online when missing, with cooldown to avoid hammering.
	if strings.TrimSpace(account.GetCredential("project_id")) == "" && p.antigravityOAuthService != nil {
		if p.shouldAttemptBackfill(account.ID) {
			p.markBackfillAttempted(account.ID)
			if projectID, err := p.antigravityOAuthService.FillProjectID(ctx, account, accessToken); err == nil && projectID != "" {
				account.Credentials["project_id"] = projectID
				if updateErr := persistAccountCredentials(ctx, p.accountRepo, account, account.Credentials); updateErr != nil {
					slog.Warn("antigravity_project_id_backfill_persist_failed",
						"account_id", account.ID,
						"error", updateErr,
					)
				}
			}
		}
	}

	// 3) Populate cache with TTL.
	if p.tokenCache != nil {
		latestAccount, isStale := CheckTokenVersion(ctx, account, p.accountRepo)
		if isStale && latestAccount != nil {
			slog.Debug("antigravity_token_version_stale_use_latest", "account_id", account.ID)
			accessToken = latestAccount.GetCredential("access_token")
			if strings.TrimSpace(accessToken) == "" {
				return "", errors.New("access_token not found after version check")
			}
		} else {
			ttl := 30 * time.Minute
			if expiresAt != nil {
				until := time.Until(*expiresAt)
				switch {
				case until > antigravityTokenCacheSkew:
					ttl = until - antigravityTokenCacheSkew
				case until > 0:
					ttl = until
				default:
					ttl = time.Minute
				}
			}
			_ = p.tokenCache.SetAccessToken(ctx, cacheKey, accessToken, ttl)
		}
	}

	return accessToken, nil
}

// shouldAttemptBackfill checks backfill cooldown.
func (p *AntigravityTokenProvider) shouldAttemptBackfill(accountID int64) bool {
	if v, ok := p.backfillCooldown.Load(accountID); ok {
		if lastAttempt, ok := v.(time.Time); ok {
			return time.Since(lastAttempt) > antigravityBackfillCooldown
		}
	}
	return true
}

// markTempUnschedulable 在请求路径上 token 刷新失败时标记账号临时不可调度。
// 同时写 DB 和 Redis 缓存，确保调度器立即跳过该账号。
// 使用 background context 因为请求 context 可能已超时。
func (p *AntigravityTokenProvider) markTempUnschedulable(account *Account, refreshErr error) {
	if p.accountRepo == nil || account == nil {
		return
	}
	now := time.Now()
	until := now.Add(tokenRefreshTempUnschedDuration)
	reason := "token refresh failed on request path: " + refreshErr.Error()
	bgCtx := context.Background()
	if err := p.accountRepo.SetTempUnschedulable(bgCtx, account.ID, until, reason); err != nil {
		slog.Warn("antigravity_token_provider.set_temp_unschedulable_failed",
			"account_id", account.ID,
			"error", err,
		)
		return
	}
	slog.Warn("antigravity_token_provider.temp_unschedulable_set",
		"account_id", account.ID,
		"until", until.Format(time.RFC3339),
		"reason", reason,
	)
	// 同步写 Redis 缓存，调度器立即生效
	if p.tempUnschedCache != nil {
		state := &TempUnschedState{
			UntilUnix:       until.Unix(),
			TriggeredAtUnix: now.Unix(),
			ErrorMessage:    reason,
		}
		if err := p.tempUnschedCache.SetTempUnsched(bgCtx, account.ID, state); err != nil {
			slog.Warn("antigravity_token_provider.temp_unsched_cache_set_failed",
				"account_id", account.ID,
				"error", err,
			)
		}
	}
}

func (p *AntigravityTokenProvider) markBackfillAttempted(accountID int64) {
	p.backfillCooldown.Store(accountID, time.Now())
}

func AntigravityTokenCacheKey(account *Account) string {
	return "ag:account:" + strconv.FormatInt(account.ID, 10)
}
