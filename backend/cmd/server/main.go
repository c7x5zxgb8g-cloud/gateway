package main

//go:generate go run github.com/google/wire/cmd/wire

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/Wei-Shaw/sub2api/ent"
	_ "github.com/Wei-Shaw/sub2api/ent/runtime"
	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/handler"
	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	"github.com/Wei-Shaw/sub2api/internal/repository"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/setup"
	"github.com/Wei-Shaw/sub2api/internal/web"

	"github.com/gin-gonic/gin"
)

//go:embed VERSION
var embeddedVersion string

// Build-time variables (can be set by ldflags)
var (
	Version   = ""
	Commit    = "unknown"
	Date      = "unknown"
	BuildType = "source" // "source" for manual builds, "release" for CI builds (set by ldflags)
)

func init() {
	// 如果 Version 已通过 ldflags 注入（例如 -X main.Version=...），则不要覆盖。
	if strings.TrimSpace(Version) != "" {
		return
	}

	// 默认从 embedded VERSION 文件读取版本号（编译期打包进二进制）。
	Version = strings.TrimSpace(embeddedVersion)
	if Version == "" {
		Version = "0.0.0-dev"
	}
}

// initLogger configures the default slog handler based on gin.Mode().
// In non-release mode, Debug level logs are enabled.
func main() {
	logger.InitBootstrap()
	defer logger.Sync()

	// Parse command line flags
	setupMode := flag.Bool("setup", false, "Run setup wizard in CLI mode")
	showVersion := flag.Bool("version", false, "Show version information")
	backfillCredEncryption := flag.Bool("backfill-credential-encryption", false, "Encrypt legacy plaintext account credentials and proxy passwords in place (idempotent)")
	backfillBatchSize := flag.Int("backfill-batch-size", 500, "Batch size for -backfill-credential-encryption")
	flag.Parse()

	if *showVersion {
		log.Printf("Sub2API %s (commit: %s, built: %s)\n", Version, Commit, Date)
		return
	}

	// CLI setup mode
	if *setupMode {
		if err := setup.RunCLI(); err != nil {
			log.Fatalf("Setup failed: %v", err)
		}
		return
	}

	// Idempotent Phase-2 credential envelope encryption backfill CLI mode
	if *backfillCredEncryption {
		if err := runCredentialEncryptionBackfillCLI(*backfillBatchSize); err != nil {
			log.Fatalf("Credential encryption backfill failed: %v", err)
		}
		return
	}

	// Check if setup is needed
	if setup.NeedsSetup() {
		// Check if auto-setup is enabled (for Docker deployment)
		if setup.AutoSetupEnabled() {
			log.Println("Auto setup mode enabled...")
			if err := setup.AutoSetupFromEnv(); err != nil {
				log.Fatalf("Auto setup failed: %v", err)
			}
			// Continue to main server after auto-setup
		} else {
			log.Println("First run detected, starting setup wizard...")
			runSetupServer()
			return
		}
	}

	// Normal server mode
	runMainServer()
}

func runSetupServer() {
	r := gin.New()
	r.Use(middleware.Recovery())
	r.Use(middleware.CORS(config.CORSConfig{}))
	r.Use(middleware.SecurityHeaders(config.CSPConfig{Enabled: true, Policy: config.DefaultCSPPolicy}, nil))

	// Register setup routes
	setup.RegisterRoutes(r)

	// Serve embedded frontend if available
	if web.HasEmbeddedFrontend() {
		r.Use(web.ServeEmbeddedFrontend())
	}

	// Get server address from config.yaml or environment variables (SERVER_HOST, SERVER_PORT)
	// This allows users to run setup on a different address if needed
	addr := config.GetServerAddress()
	log.Printf("Setup wizard available at http://%s", addr)
	log.Println("Complete the setup wizard to configure Sub2API")

	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true)

	server := &http.Server{
		Addr:              addr,
		Handler:           r,
		ReadHeaderTimeout: 30 * time.Second,
		IdleTimeout:       120 * time.Second,
		Protocols:         protocols,
	}

	if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("Failed to start setup server: %v", err)
	}
}

func runMainServer() {
	cfg, err := config.LoadForBootstrap()
	if err != nil {
		log.Fatalf("Failed to load config: %v", err)
	}
	if err := logger.Init(logger.OptionsFromConfig(cfg.Log)); err != nil {
		log.Fatalf("Failed to initialize logger: %v", err)
	}
	if cfg.RunMode == config.RunModeSimple {
		log.Println("⚠️  WARNING: Running in SIMPLE mode - billing and quota checks are DISABLED")
	}

	buildInfo := handler.BuildInfo{
		Version:   Version,
		BuildType: BuildType,
	}

	app, err := initializeApplication(buildInfo)
	if err != nil {
		log.Fatalf("Failed to initialize application: %v", err)
	}
	defer app.Cleanup()
	if app.PluginManager != nil {
		if err := app.PluginManager.Start(context.Background()); err != nil {
			log.Printf("Plugin manager started in degraded state: %v", err)
		}
	}
	if app.PromptAudit != nil {
		if err := app.PromptAudit.Start(context.Background()); err != nil {
			// Startup continues so unrelated APIs stay up. Fail-closed (unavailable)
			// applies only when a persisted blocking policy was observed; without
			// blocking intent, Prompt Audit stays ModeOff so the gateway remains
			// usable and administrators can still disable the feature (#4560).
			log.Printf("Prompt Audit started in degraded state: %v", err)
		}
	}
	if app.AntigravityQuotaSync != nil {
		app.AntigravityQuotaSync.Start(context.Background())
		go func() {
			enrollCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			if _, err := app.AntigravityQuotaSync.EnrollAllAccounts(enrollCtx); err != nil {
				log.Printf("Antigravity quota sync initial enrollment warning: %v", err)
			}
		}()
	}
	if app.GPTDegradation != nil {
		app.GPTDegradation.Start(context.Background())
	}
	if app.PoolMetricsCollector != nil {
		app.PoolMetricsCollector.Start(context.Background())
	}

	if app.MetricsServer != nil && app.MetricsServer.Server != nil {
		go func() {
			if err := app.MetricsServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				log.Printf("Internal metrics server error on %s: %v", app.MetricsServer.Addr(), err)
			}
		}()
		log.Printf("Internal metrics server started on %s", app.MetricsServer.Addr())
	}

	// 启动服务器
	go func() {
		if err := app.Server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("Failed to start server: %v", err)
		}
	}()

	log.Printf("Server started on %s", app.Server.Addr)

	// 等待中断信号
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("Shutting down server...")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := app.Server.Shutdown(ctx); err != nil {
		log.Printf("Server forced to shutdown: %v", err)
	}
	if app.MetricsServer != nil && app.MetricsServer.Server != nil {
		if err := app.MetricsServer.Shutdown(ctx); err != nil {
			log.Printf("Internal metrics server forced to shutdown: %v", err)
		}
	}

	log.Println("Server exited")
}

// CredentialBackfillResult summarizes the counts processed and encrypted by
// runCredentialEncryptionBackfill.
type CredentialBackfillResult struct {
	AccountsProcessed int
	AccountsUpdated   int
	ProxiesProcessed  int
	ProxiesUpdated    int
}

type accountCredentialBackfiller interface {
	BackfillEncryptedCredentials(ctx context.Context, batchSize int) (processed int, updated int, err error)
}

type proxyPasswordBackfiller interface {
	BackfillEncryptedPasswords(ctx context.Context, batchSize int) (processed int, updated int, err error)
}

func runCredentialEncryptionBackfillCLI(batchSize int) error {
	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}
	if err := logger.Init(logger.OptionsFromConfig(cfg.Log)); err != nil {
		return fmt.Errorf("init logger: %w", err)
	}
	entClient, db, err := repository.InitEnt(cfg)
	if err != nil {
		return fmt.Errorf("init database: %w", err)
	}
	defer func() {
		if closeErr := entClient.Close(); closeErr != nil {
			log.Printf("Warning: failed to close ent client after backfill: %v", closeErr)
		}
	}()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	_, err = runCredentialEncryptionBackfill(ctx, cfg, db, entClient, batchSize)
	return err
}

func runCredentialEncryptionBackfill(
	ctx context.Context,
	cfg *config.Config,
	db *sql.DB,
	entClient *ent.Client,
	batchSize int,
) (CredentialBackfillResult, error) {
	var res CredentialBackfillResult
	if cfg == nil || !cfg.Security.CredentialEncryption.Enabled {
		return res, errors.New("credential encryption is disabled: set security.credential_encryption.enabled=true before running backfill")
	}
	if batchSize <= 0 {
		batchSize = 500
	}
	if ctx == nil {
		ctx = context.Background()
	}

	enc, err := repository.ProvideCredentialEnvelopeEncryptor(cfg)
	if err != nil {
		return res, fmt.Errorf("init credential envelope encryptor: %w", err)
	}
	if enc == nil {
		return res, errors.New("credential envelope encryptor is nil despite credential encryption being enabled")
	}
	defer func() {
		if closeErr := enc.Close(); closeErr != nil {
			log.Printf("Warning: failed to close credential envelope encryptor: %v", closeErr)
		}
	}()

	accountRepo, ok := repository.ProvideAccountRepository(entClient, db, nil, enc).(accountCredentialBackfiller)
	if !ok {
		return res, errors.New("account repository does not support credential encryption backfill")
	}
	proxyRepo, ok := repository.ProvideProxyRepository(entClient, db, enc).(proxyPasswordBackfiller)
	if !ok {
		return res, errors.New("proxy repository does not support password encryption backfill")
	}

	res.AccountsProcessed, res.AccountsUpdated, err = accountRepo.BackfillEncryptedCredentials(ctx, batchSize)
	if err != nil {
		return res, fmt.Errorf("backfill account credentials (processed=%d updated=%d): %w", res.AccountsProcessed, res.AccountsUpdated, err)
	}
	log.Printf("[Backfill] accounts credentials: processed=%d updated=%d", res.AccountsProcessed, res.AccountsUpdated)

	res.ProxiesProcessed, res.ProxiesUpdated, err = proxyRepo.BackfillEncryptedPasswords(ctx, batchSize)
	if err != nil {
		return res, fmt.Errorf("backfill proxy passwords (processed=%d updated=%d): %w", res.ProxiesProcessed, res.ProxiesUpdated, err)
	}
	log.Printf("[Backfill] proxies passwords: processed=%d updated=%d", res.ProxiesProcessed, res.ProxiesUpdated)

	return res, nil
}
