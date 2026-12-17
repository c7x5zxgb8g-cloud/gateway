package main

import (
	"context"
	"crypto/subtle"
	"embed"
	"encoding/json"
	"errors"
	"io/fs"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

//go:embed web/*
var webAssets embed.FS

type Server struct {
	cfg     Config
	gateway *GatewayClient
	cage    *CageClient
	syncer  *ProxySyncer
	onboard *OnboardManager

	sessMu   sync.Mutex
	sessions map[string]int64
}

func NewServer(cfg Config) *Server {
	gw := NewGatewayClient(cfg.GatewayURL, cfg.GatewayAdminEmail, cfg.GatewayAdminPass)
	cage := NewCageClient(cfg.CageProfileDir, cfg.CageBin, cfg.GuestAddonDir, cfg.CagePasswordFile)
	syncer := NewProxySyncer(gw, cage, cfg.DataDir)
	onboard := NewOnboardManager(cfg, gw, cage, syncer)
	return &Server{
		cfg:      cfg,
		gateway:  gw,
		cage:     cage,
		syncer:   syncer,
		onboard:  onboard,
		sessions: map[string]int64{},
	}
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func (s *Server) requireAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if s.cfg.OpsPassword == "" {
			next(w, r)
			return
		}
		ck, err := r.Cookie("claudehub_ops_session")
		if err != nil || ck.Value == "" {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "请先登录 Ops 控制台"})
			return
		}
		s.sessMu.Lock()
		exp, ok := s.sessions[ck.Value]
		if ok && time.Now().Unix() > exp {
			delete(s.sessions, ck.Value)
			ok = false
		}
		s.sessMu.Unlock()
		if !ok {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "登录已过期，请重新登录"})
			return
		}
		next(w, r)
	}
}

func (s *Server) handleLogin(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Password string `json:"password"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json"})
		return
	}
	if subtle.ConstantTimeCompare([]byte(body.Password), []byte(s.cfg.OpsPassword)) != 1 {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "密码错误"})
		return
	}
	tok := randomHex(24)
	s.sessMu.Lock()
	s.sessions[tok] = time.Now().Add(24 * time.Hour).Unix()
	s.sessMu.Unlock()
	http.SetCookie(w, &http.Cookie{
		Name:     "claudehub_ops_session",
		Value:    tok,
		Path:     "/",
		HttpOnly: true,
		SameSite: http.SameSiteLaxMode,
		MaxAge:   86400,
	})
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (s *Server) handleOverview(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()

	gwErr := s.gateway.Health(ctx)
	accounts, accErr := s.gateway.ListAccounts(ctx)
	proxies, prxErr := s.gateway.ListProxies(ctx)

	cageAcc, cageAccErr := s.cage.AccountStatus(ctx)
	if cageAccErr == nil && cageAcc != nil && !cageAcc.Unlocked && s.cage.AutoUnlockConfigured() {
		if err := s.cage.EnsureUnlocked(ctx); err != nil {
			log.Printf("overview auto-unlock failed: %v", err)
		} else {
			cageAcc, cageAccErr = s.cage.AccountStatus(ctx)
		}
	}
	cageRuntime, cageRunErr := s.cage.RuntimeStatus(ctx)
	desktops, desktopErr := s.cage.ListDesktopInstances(ctx)
	s.onboard.RefreshRuntimeLocks(ctx)

	var cageError string
	for _, err := range []error{cageAccErr, cageRunErr, desktopErr} {
		if err != nil {
			cageError = err.Error()
			break
		}
	}
	var gwError string
	for _, err := range []error{gwErr, accErr, prxErr} {
		if err != nil {
			gwError = err.Error()
			break
		}
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"auth_required":       s.cfg.OpsPassword != "",
		"cage_auto_unlock":    s.cage.AutoUnlockConfigured(),
		"gateway_ok":          gwErr == nil && accErr == nil,
		"gateway_error":       gwError,
		"cage_account":        cageAcc,
		"cage_runtime":        cageRuntime,
		"cage_desktops":       desktops,
		"cage_error":          cageError,
		"accounts":            accounts,
		"proxies":             proxies,
		"active_locks":        s.onboard.ActiveLocks(),
		"max_active_browsers": s.cfg.MaxActiveBrowsers,
		"account_desktop_map": s.syncer.state.AccountMap,
	})
}

func (s *Server) handleCageUnlock(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Password string `json:"password"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Password == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "请输入 Cage 主密码"})
		return
	}
	if err := s.cage.Unlock(r.Context(), body.Password); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (s *Server) handleCageStart(w http.ResponseWriter, r *http.Request) {
	if err := s.cage.EnsureUnlocked(r.Context()); err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
		return
	}
	s.cage.ReleaseInitializationIfNeeded(r.Context())
	if err := s.cage.StartVM(r.Context()); err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (s *Server) handleCageStop(w http.ResponseWriter, r *http.Request) {
	if err := s.cage.StopVM(r.Context()); err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (s *Server) handleInstallAddon(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 60*time.Second)
	defer cancel()
	out, err := s.cage.InstallGuestAddon(ctx)
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error(), "output": out})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "output": out})
}

func (s *Server) handleSyncProxies(w http.ResponseWriter, r *http.Request) {
	synced, err := s.syncer.Sync(r.Context())
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "proxies": synced})
}

func (s *Server) handleCreateProxy(w http.ResponseWriter, r *http.Request) {
	var in CreateProxyInput
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json"})
		return
	}
	pr, err := s.gateway.CreateProxy(r.Context(), in)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	synced, syncErr := s.syncer.Sync(r.Context())
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":         true,
		"proxy":      pr,
		"synced":     synced,
		"sync_error": errorString(syncErr),
	})
}

func (s *Server) handleDeleteProxy(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id <= 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid proxy id"})
		return
	}
	if err := s.gateway.DeleteProxy(r.Context(), id); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	var synced []SyncedProxy
	var syncErr error
	if proxies, listErr := s.gateway.ListProxies(r.Context()); listErr == nil && len(proxies) > 0 {
		synced, syncErr = s.syncer.Sync(r.Context())
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":         true,
		"synced":     synced,
		"sync_error": errorString(syncErr),
	})
}

func (s *Server) handleStartOnboard(w http.ResponseWriter, r *http.Request) {
	var req StartOnboardReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json"})
		return
	}
	task, err := s.onboard.Start(r.Context(), req)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, task)
}

func (s *Server) handleGetTask(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	task := s.onboard.GetTask(id)
	if task == nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "task not found"})
		return
	}
	writeJSON(w, http.StatusOK, task)
}

func (s *Server) handleManualCode(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var body struct {
		Code string `json:"code"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || strings.TrimSpace(body.Code) == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "请输入有效的授权码"})
		return
	}
	if err := s.onboard.CompleteWithCode(r.Context(), id, body.Code); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, s.onboard.GetTask(id))
}

func (s *Server) handleStopBrowser(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if err := s.onboard.StopBrowser(r.Context(), id); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (s *Server) handleOpenExistingBrowser(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !desktopIDPattern.MatchString(id) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid desktop id"})
		return
	}
	if err := s.onboard.StartInspectByDesktop(r.Context(), id); err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "desktop_id": id})
}

func errorString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func (s *Server) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /onboard/healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
	})
	mux.HandleFunc("POST /onboard/api/auth", s.handleLogin)
	mux.HandleFunc("GET /onboard/api/auth/check", s.requireAuth(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]bool{"authenticated": true})
	}))
	mux.HandleFunc("GET /onboard/api/overview", s.requireAuth(s.handleOverview))
	mux.HandleFunc("POST /onboard/api/cage/unlock", s.requireAuth(s.handleCageUnlock))
	mux.HandleFunc("POST /onboard/api/cage/start", s.requireAuth(s.handleCageStart))
	mux.HandleFunc("POST /onboard/api/cage/stop", s.requireAuth(s.handleCageStop))
	mux.HandleFunc("POST /onboard/api/cage/install-addon", s.requireAuth(s.handleInstallAddon))
	mux.HandleFunc("POST /onboard/api/proxies/sync", s.requireAuth(s.handleSyncProxies))
	mux.HandleFunc("POST /onboard/api/proxies", s.requireAuth(s.handleCreateProxy))
	mux.HandleFunc("DELETE /onboard/api/proxies/{id}", s.requireAuth(s.handleDeleteProxy))
	mux.HandleFunc("POST /onboard/api/onboard", s.requireAuth(s.handleStartOnboard))
	mux.HandleFunc("GET /onboard/api/tasks/{id}", s.requireAuth(s.handleGetTask))
	mux.HandleFunc("POST /onboard/api/tasks/{id}/manual-code", s.requireAuth(s.handleManualCode))
	mux.HandleFunc("POST /onboard/api/desktop/{id}/open", s.requireAuth(s.handleOpenExistingBrowser))
	mux.HandleFunc("POST /onboard/api/desktop/{id}/stop", s.requireAuth(s.handleStopBrowser))

	// Whitelisted desktop VNC & interactive passthrough (both GET and POST)
	mux.HandleFunc("GET /onboard/api/vnc/{id}", s.requireAuth(func(w http.ResponseWriter, r *http.Request) {
		r.SetPathValue("action", "vnc")
		s.handleDesktopPassthrough(w, r)
	}))
	mux.HandleFunc("/onboard/api/desktop/{id}/{action}", s.requireAuth(s.handleDesktopPassthrough))

	subWeb, _ := fs.Sub(webAssets, "web")
	fileSrv := http.StripPrefix("/onboard/", http.FileServer(http.FS(subWeb)))
	mux.HandleFunc("/onboard", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/onboard/", http.StatusMovedPermanently)
	})
	mux.Handle("/onboard/", fileSrv)

	return mux
}

func main() {
	cfg := LoadConfig()
	if err := os.MkdirAll(cfg.DataDir, 0o700); err != nil {
		log.Fatalf("create data dir: %v", err)
	}
	srv := NewServer(cfg)
	unlockCtx, unlockCancel := context.WithTimeout(context.Background(), 5*time.Second)
	if err := srv.cage.EnsureUnlocked(unlockCtx); err != nil {
		log.Printf("warning: startup cage auto-unlock failed: %v", err)
	}
	unlockCancel()
	httpSrv := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           srv.routes(),
		ReadHeaderTimeout: 10 * time.Second,
	}

	go func() {
		log.Printf("ops-bff listening on %s (gateway=%s cage_profile=%s max_browsers=%d)",
			cfg.ListenAddr, cfg.GatewayURL, cfg.CageProfileDir, cfg.MaxActiveBrowsers)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("listen: %v", err)
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(ctx)
	log.Println("ops-bff stopped (" + strconv.Itoa(os.Getpid()) + ")")
}
