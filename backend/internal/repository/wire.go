package repository

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	entsql "entgo.io/ent/dialect/sql"
	"github.com/Wei-Shaw/sub2api/ent"
	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/crypto"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/google/wire"
	"github.com/redis/go-redis/v9"
)

// ProvideConcurrencyCache 创建并发控制缓存，从配置读取 TTL 参数
// 性能优化：TTL 可配置，支持长时间运行的 LLM 请求场景
func ProvideConcurrencyCache(rdb *redis.Client, cfg *config.Config) service.ConcurrencyCache {
	waitTTLSeconds := int(cfg.Gateway.Scheduling.StickySessionWaitTimeout.Seconds())
	if cfg.Gateway.Scheduling.FallbackWaitTimeout > cfg.Gateway.Scheduling.StickySessionWaitTimeout {
		waitTTLSeconds = int(cfg.Gateway.Scheduling.FallbackWaitTimeout.Seconds())
	}
	if waitTTLSeconds <= 0 {
		waitTTLSeconds = cfg.Gateway.ConcurrencySlotTTLMinutes * 60
	}
	return NewConcurrencyCache(rdb, cfg.Gateway.ConcurrencySlotTTLMinutes, waitTTLSeconds)
}

// ProvideGitHubReleaseClient 创建 GitHub Release 客户端
// 从配置中读取代理设置，支持国内服务器通过代理访问 GitHub
func ProvideGitHubReleaseClient(cfg *config.Config) service.GitHubReleaseClient {
	return NewGitHubReleaseClient(cfg.Update.ProxyURL, cfg.Security.ProxyFallback.AllowDirectOnError)
}

// ProvidePricingRemoteClient 创建定价数据远程客户端
// 从配置中读取代理设置，支持国内服务器通过代理访问 GitHub 上的定价数据
func ProvidePricingRemoteClient(cfg *config.Config) service.PricingRemoteClient {
	return NewPricingRemoteClient(cfg.Update.ProxyURL, cfg.Security.ProxyFallback.AllowDirectOnError)
}

// ProvideSessionLimitCache 创建会话限制缓存
// 用于 Anthropic OAuth/SetupToken 账号的并发会话数量控制
func ProvideSessionLimitCache(rdb *redis.Client, cfg *config.Config) service.SessionLimitCache {
	defaultIdleTimeoutMinutes := 5 // 默认 5 分钟空闲超时
	if cfg != nil && cfg.Gateway.SessionIdleTimeoutMinutes > 0 {
		defaultIdleTimeoutMinutes = cfg.Gateway.SessionIdleTimeoutMinutes
	}
	return NewSessionLimitCache(rdb, defaultIdleTimeoutMinutes)
}

// ProvideSchedulerCache 创建调度快照缓存，并注入快照分块参数。
func ProvideSchedulerCache(rdb *redis.Client, cfg *config.Config) service.SchedulerCache {
	mgetChunkSize := defaultSchedulerSnapshotMGetChunkSize
	writeChunkSize := defaultSchedulerSnapshotWriteChunkSize
	if cfg != nil {
		if cfg.Gateway.Scheduling.SnapshotMGetChunkSize > 0 {
			mgetChunkSize = cfg.Gateway.Scheduling.SnapshotMGetChunkSize
		}
		if cfg.Gateway.Scheduling.SnapshotWriteChunkSize > 0 {
			writeChunkSize = cfg.Gateway.Scheduling.SnapshotWriteChunkSize
		}
	}
	return newSchedulerCacheWithChunkSizes(rdb, mgetChunkSize, writeChunkSize)
}

// ProviderSet is the Wire provider set for all repositories
var ProviderSet = wire.NewSet(
	NewUserRepository,
	NewMCPOAuthRepository,
	NewAPIKeyRepository,
	NewGroupRepository,
	NewAdminGroupRepository,
	NewCompositeModelRouteRepository,
	ProvideAccountRepository,
	ProvideAccountLifecycleRepository,
	ProvideASNAccountQuarantineRepo,
	ProvideOAuthRefreshDueRepository,
	ProvideGPTDegradationMigrationRepo,
	ProvideAdminAccountRepository,
	NewScheduledTestPlanRepository,   // 定时测试计划仓储
	NewScheduledTestResultRepository, // 定时测试结果仓储
	ProvideProxyRepository,
	ProvideProxyIsolationRepository,
	ProvideASNProxyQuarantineRepo,
	NewASNBanWindowStore,
	NewRedeemCodeRepository,
	NewPromoCodeRepository,
	NewAnnouncementRepository,
	NewAnnouncementReadRepository,
	NewUsageLogRepository,
	NewUsageBillingRepository,
	NewBatchImageRepository,
	NewGeminiCachedContentRepository,
	NewIdempotencyRepository,
	NewUsageCleanupRepository,
	NewDashboardAggregationRepository,
	NewSettingRepository,
	NewScopedAdminKeyRepository,
	NewOpsRepository,
	NewAuditLogRepository,
	NewPasskeyRepository,
	NewPasskeySessionStore,
	NewUserSubscriptionRepository,
	NewUserAttributeDefinitionRepository,
	NewUserAttributeValueRepository,
	NewUserGroupRateRepository,
	NewErrorPassthroughRepository,
	NewTLSFingerprintProfileRepository,
	NewPluginRepository,
	NewPluginKVStore,
	NewChannelRepository,
	NewChannelMonitorRepository,
	NewChannelMonitorV2Repository,
	NewChannelMonitorRequestTemplateRepository,
	NewContentModerationRepository,
	NewAffiliateRepository,
	NewUserPlatformQuotaRepository,     // T14: user × platform quota
	NewUserPlatformQuotaServiceAdapter, // T14: adapter → service.UserPlatformQuotaRepository

	// Cache implementations
	NewGatewayCache,
	NewBillingCache,
	NewAPIKeyCache,
	NewTempUnschedCache,
	NewTimeoutCounterCache,
	NewOpenAI403CounterCache,
	NewInternal500CounterCache,
	NewModelCooldownCache,
	wire.Bind(new(service.ModelCooldownCache), new(*ModelCooldownCacheRepo)),
	NewAntigravityQuotaWindowStore,
	wire.Bind(new(service.QuotaWindowStore), new(*AntigravityQuotaWindowStore)),
	NewForceRefreshCooldownStore,
	NewInvalidGrantCounter,
	NewThoughtSignatureCache,
	ProvideConcurrencyCache,
	ProvideAntigravityImageConcurrencyCache,
	ProvideSessionLimitCache,
	NewRPMCache,
	ProvideBucketRPMCache,
	NewUserRPMCache,
	NewUserMsgQueueCache,
	NewDashboardCache,
	NewEmailCache,
	NewIdentityCache,
	NewRedeemCache,
	NewUpdateCache,
	NewGeminiTokenCache,
	NewImageTaskStore,
	NewBatchImageQueue,
	NewBatchImageDownloadLimiter,
	NewLeaderLockCache,
	ProvideSchedulerCache,
	NewSchedulerOutboxRepository,
	NewAuthCacheInvalidationOutboxRepository,
	NewProxyLatencyCache,
	NewTotpCache,
	NewRefreshTokenCache,
	NewErrorPassthroughCache,
	NewTLSFingerprintProfileCache,
	NewChannelCache,
	NewContentModerationHashCache,

	// Encryptors
	NewAESEncryptor,
	ProvideCredentialEnvelopeEncryptor,

	// Backup infrastructure
	NewPgDumper,
	NewS3BackupStoreFactory,

	// Image storage (async image task result offload)
	ProvideImageStorageFactory,

	// HTTP service ports (DI Strategy A: return interface directly)
	NewTurnstileVerifier,
	NewTencentCaptchaVerifier,
	NewAliyunCaptchaVerifier,
	ProvidePricingRemoteClient,
	ProvideGitHubReleaseClient,
	NewProxyExitInfoProber,
	NewClaudeUsageFetcher,
	NewClaudeOAuthClient,
	NewHTTPUpstream,
	ProvideUpstreamClientEvictor,
	NewOpenAIOAuthClient,
	NewOpenAIReferralClient,
	NewGrokOAuthClient,
	NewGeminiOAuthClient,
	NewGeminiCliCodeAssistClient,
	NewGeminiDriveClient,

	ProvideEnt,
	ProvideSQLDB,
	ProvideRedis,
)

// ProvideEnt 为依赖注入提供 Ent 客户端。
//
// 该函数是 InitEnt 的包装器，符合 Wire 的依赖提供函数签名要求。
// Wire 会在编译时分析依赖关系，自动生成初始化代码。
//
// 依赖：config.Config
// 提供：*ent.Client
func ProvideEnt(cfg *config.Config) (*ent.Client, error) {
	client, _, err := InitEnt(cfg)
	return client, err
}

// ProvideImageStorageFactory 提供按需构造对象存储客户端的工厂。
//
// 这里返回工厂而不是实例：异步生图的开关与凭证可以在后台随时改动，客户端必须能在
// 设置保存后重建，而不是在启动时定死一份。
func ProvideImageStorageFactory() service.ImageStorageFactory {
	return func(ctx context.Context, cfg *config.ImageStorageConfig) (service.ImageStorage, error) {
		return NewS3ImageStorage(ctx, cfg)
	}
}

// ProvideSQLDB 从 Ent 客户端提取底层的 *sql.DB 连接。
//
// 某些 Repository 需要直接执行原生 SQL（如复杂的批量更新、聚合查询），
// 此时需要访问底层的 sql.DB 而不是通过 Ent ORM。
//
// 设计说明：
//   - Ent 底层使用 sql.DB，通过 Driver 接口可以访问
//   - 这种设计允许在同一事务中混用 Ent 和原生 SQL
//
// 依赖：*ent.Client
// 提供：*sql.DB
func ProvideSQLDB(client *ent.Client) (*sql.DB, error) {
	if client == nil {
		return nil, errors.New("nil ent client")
	}
	// 从 Ent 客户端获取底层驱动
	drv, ok := client.Driver().(*entsql.Driver)
	if !ok {
		return nil, errors.New("ent driver does not expose *sql.DB")
	}
	// 返回驱动持有的 sql.DB 实例
	return drv.DB(), nil
}

// ProvideRedis 为依赖注入提供 Redis 客户端。
//
// Redis 用于：
//   - 分布式锁（如并发控制）
//   - 缓存（如用户会话、API 响应缓存）
//   - 速率限制
//   - 实时统计数据
//
// 依赖：config.Config
// 提供：*redis.Client
func ProvideRedis(cfg *config.Config) *redis.Client {
	return InitRedis(cfg)
}

type noopUpstreamClientEvictor struct{}

func (noopUpstreamClientEvictor) EvictAccountClient(int64) {}

// ProvideUpstreamClientEvictor exposes account-level upstream HTTP client eviction
// from the concrete HTTPUpstream implementation without expanding the HTTPUpstream interface.
func ProvideUpstreamClientEvictor(u service.HTTPUpstream) service.UpstreamClientEvictor {
	if evictor, ok := u.(service.UpstreamClientEvictor); ok {
		return evictor
	}
	return noopUpstreamClientEvictor{}
}

// ProvideProxyIsolationRepository exposes strict 1:1 proxy isolation operations
// from the concrete ProxyRepository implementation without expanding ProxyRepository.
func ProvideProxyIsolationRepository(r service.ProxyRepository) service.ProxyIsolationRepository {
	if iso, ok := r.(service.ProxyIsolationRepository); ok {
		return iso
	}
	return nil
}

// ProvideASNProxyQuarantineRepo exposes ASN/subnet proxy quarantine operations
// from the concrete ProxyRepository implementation without expanding ProxyRepository.
func ProvideASNProxyQuarantineRepo(r service.ProxyRepository) service.ASNProxyQuarantineRepo {
	if repo, ok := r.(service.ASNProxyQuarantineRepo); ok {
		return repo
	}
	return nil
}

// ProvideAccountLifecycleRepository exposes 6-state account lifecycle FSM persistence
// from the concrete AccountRepository implementation without expanding AccountRepository.
func ProvideAccountLifecycleRepository(r service.AccountRepository) service.AccountLifecycleRepository {
	if repo, ok := r.(service.AccountLifecycleRepository); ok {
		return repo
	}
	return nil
}

// ProvideASNAccountQuarantineRepo exposes bulk account quarantine by proxy IDs
// from the concrete AccountLifecycleRepository implementation.
func ProvideASNAccountQuarantineRepo(r service.AccountLifecycleRepository) service.ASNAccountQuarantineRepo {
	if repo, ok := r.(service.ASNAccountQuarantineRepo); ok {
		return repo
	}
	return nil
}

// ProvideOAuthRefreshDueRepository exposes indexed OAuth refresh due pagination
// from the concrete AccountRepository implementation without expanding AccountRepository.
func ProvideOAuthRefreshDueRepository(r service.AccountRepository) service.OAuthRefreshDueRepository {
	if repo, ok := r.(service.OAuthRefreshDueRepository); ok {
		return repo
	}
	return nil
}

// ProvideGPTDegradationMigrationRepo exposes atomic account-group migration and
// GPT degradation queries from the concrete AccountRepository implementation
// without expanding AccountRepository.
func ProvideGPTDegradationMigrationRepo(r service.AccountRepository) service.GPTDegradationMigrationRepo {
	if repo, ok := r.(service.GPTDegradationMigrationRepo); ok {
		return repo
	}
	return nil
}

// ProvideBucketRPMCache exposes bucket-scoped per-account RPM tracking
// from the concrete RPMCache implementation without expanding RPMCache.
func ProvideBucketRPMCache(c service.RPMCache) service.BucketRPMCache {
	if brc, ok := c.(service.BucketRPMCache); ok {
		return brc
	}
	return nil
}

// ProvideAntigravityImageConcurrencyCache exposes dedicated Antigravity image
// concurrency ZSET operations from the concrete ConcurrencyCache implementation.
func ProvideAntigravityImageConcurrencyCache(c service.ConcurrencyCache) service.AntigravityImageConcurrencyCache {
	if ic, ok := c.(service.AntigravityImageConcurrencyCache); ok {
		return ic
	}
	return nil
}

// ProvideCredentialEnvelopeEncryptor builds the optional AES-256-GCM envelope
// encryptor used for account credentials and proxy passwords.
// Returns (nil, nil) when credential encryption is disabled; fails closed on
// any misconfiguration when enabled.
func ProvideCredentialEnvelopeEncryptor(cfg *config.Config) (*crypto.EnvelopeEncryptor, error) {
	if cfg == nil || !cfg.Security.CredentialEncryption.Enabled {
		return nil, nil
	}
	ceCfg := cfg.Security.CredentialEncryption
	providerName := strings.ToLower(strings.TrimSpace(ceCfg.Provider))
	if providerName == "" {
		providerName = crypto.ProviderEnv
	}
	activeKeyID := strings.TrimSpace(ceCfg.ActiveKeyID)

	var (
		kekProvider crypto.KEKProvider
		err         error
	)
	switch providerName {
	case crypto.ProviderEnv, crypto.ProviderFile:
		keys, resolveErr := ceCfg.ResolveLocalKeys()
		if resolveErr != nil {
			return nil, fmt.Errorf("credential encryption resolve local keys: %w", resolveErr)
		}
		defer func() {
			for id, raw := range keys {
				clear(raw)
				delete(keys, id)
			}
		}()
		kekProvider, err = crypto.NewLocalKEKProvider(activeKeyID, keys)
		if err != nil {
			return nil, fmt.Errorf("credential encryption init local KEK provider: %w", err)
		}
	case crypto.ProviderAWSKMS, crypto.ProviderGCPKMS, crypto.ProviderVault:
		kekProvider, err = crypto.NewExternalKEKProvider(context.Background(), crypto.ExternalKEKConfig{
			Provider:    providerName,
			ActiveKeyID: activeKeyID,
			Options:     ceCfg.Keys,
		})
		if err != nil {
			return nil, fmt.Errorf("credential encryption init external KEK provider %q: %w", providerName, err)
		}
	default:
		return nil, fmt.Errorf("credential encryption unsupported provider %q", ceCfg.Provider)
	}

	if ceCfg.DEKCacheTTLSeconds < 0 {
		_ = kekProvider.Close()
		return nil, fmt.Errorf("credential encryption dek_cache_ttl_seconds must be non-negative")
	}

	enc, err := crypto.NewEnvelopeEncryptor(kekProvider, crypto.EnvelopeOptions{
		DEKCacheTTL:           time.Duration(ceCfg.DEKCacheTTLSeconds) * time.Second,
		DEKCacheMaxEntries:    ceCfg.DEKCacheMaxEntries,
		RejectPlaintextOnRead: ceCfg.RejectPlaintextOnRead,
	})
	if err != nil {
		_ = kekProvider.Close()
		return nil, fmt.Errorf("credential encryption init envelope encryptor: %w", err)
	}
	return enc, nil
}

// ProvideAccountRepository creates the account repository with optional envelope encryption wired.
func ProvideAccountRepository(client *ent.Client, sqlDB *sql.DB, schedulerCache service.SchedulerCache, enc *crypto.EnvelopeEncryptor) service.AccountRepository {
	repo := newAccountRepositoryWithSQL(client, sqlDB, schedulerCache)
	repo.SetCredentialEncryptor(enc)
	return repo
}

// ProvideAdminAccountRepository creates the admin account repository with optional envelope encryption wired.
func ProvideAdminAccountRepository(client *ent.Client, sqlDB *sql.DB, schedulerCache service.SchedulerCache, enc *crypto.EnvelopeEncryptor) service.AdminAccountRepository {
	repo := newAccountRepositoryWithSQL(client, sqlDB, schedulerCache)
	repo.SetCredentialEncryptor(enc)
	return repo
}

// ProvideProxyRepository creates the proxy repository with optional envelope encryption wired.
func ProvideProxyRepository(client *ent.Client, sqlDB *sql.DB, enc *crypto.EnvelopeEncryptor) service.ProxyRepository {
	repo := newProxyRepositoryWithSQL(client, sqlDB)
	repo.SetCredentialEncryptor(enc)
	return repo
}
