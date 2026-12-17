package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestComputeCageNodeID(t *testing.T) {
	id1 := ComputeCageNodeID("src123", "s2a-proxy-1")
	id2 := ComputeCageNodeID("src123", "s2a-proxy-1")
	id3 := ComputeCageNodeID("src123", "s2a-proxy-2")
	if len(id1) != 24 {
		t.Fatalf("expected 24 hex chars, got %d (%s)", len(id1), id1)
	}
	if id1 != id2 {
		t.Fatalf("expected deterministic hash, got %s vs %s", id1, id2)
	}
	if id1 == id3 {
		t.Fatalf("expected distinct hashes for distinct node names")
	}
}

func TestRenderMihomoYAML(t *testing.T) {
	proxies := []GatewayProxy{
		{ID: 1, Name: "us-isp-1", Protocol: "socks5", Host: "1.2.3.4", Port: 1080, Username: "u1", Password: "p1", Status: "active"},
		{ID: 2, Name: "inactive", Protocol: "socks5", Host: "5.6.7.8", Port: 1080, Status: "inactive"},
		{ID: 3, Name: "https-proxy", Protocol: "https", Host: "9.9.9.9", Port: 8443, Status: "active"},
	}
	yml, valid, err := RenderMihomoYAML(proxies)
	if err != nil {
		t.Fatalf("RenderMihomoYAML error: %v", err)
	}
	if len(valid) != 2 {
		t.Fatalf("expected 2 active proxies, got %d", len(valid))
	}
	if !strings.Contains(yml, "s2a-proxy-1") || !strings.Contains(yml, "s2a-proxy-3") {
		t.Fatalf("missing expected node names in YAML:\n%s", yml)
	}
	if strings.Contains(yml, "5.6.7.8") {
		t.Fatalf("inactive proxy should not be rendered:\n%s", yml)
	}
}

func TestNormalizeOAuthCode(t *testing.T) {
	if got := NormalizeOAuthCode("abc123", "st456"); got != "abc123#st456" {
		t.Fatalf("got %q", got)
	}
	if got := NormalizeOAuthCode("abc123#st456", "ignored"); got != "abc123#st456" {
		t.Fatalf("got %q", got)
	}
}

func TestIsWhitelistedDesktopAction(t *testing.T) {
	for _, ok := range []string{"vnc", "vnc-credentials", "resize", "clipboard", "input"} {
		if !IsWhitelistedDesktopAction(ok) {
			t.Fatalf("expected %s to be whitelisted", ok)
		}
	}
	for _, bad := range []string{"terminals", "projects", "host-tools", "vault", "../etc"} {
		if IsWhitelistedDesktopAction(bad) {
			t.Fatalf("expected %s to be rejected", bad)
		}
	}
}

func TestWhitelistRejectsNonDesktopRoutes(t *testing.T) {
	cfg := LoadConfig()
	cfg.OpsPassword = ""
	srv := NewServer(cfg)
	handler := srv.routes()

	for _, path := range []string{"/api/terminals", "/api/vault", "/onboard/api/desktop/0123456789abcdef01234567/shell"} {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusNotFound {
			t.Fatalf("expected 404 for %s, got %d", path, rec.Code)
		}
	}
}

func TestCageRuntimeStatusJSON(t *testing.T) {
	raw := `{"ready":false,"vm_running":true,"network_paused":false,"job":{"id":"job-1","kind":"prepare","message":"pulling image","running":true}}`
	var rt CageRuntimeStatus
	if err := json.Unmarshal([]byte(raw), &rt); err != nil {
		t.Fatalf("unmarshal CageRuntimeStatus: %v", err)
	}
	if rt.Ready {
		t.Fatalf("expected Ready=false")
	}
	if !rt.VMRunning {
		t.Fatalf("expected VMRunning=true")
	}
	if rt.Job == nil || rt.Job.ID != "job-1" || rt.Job.Kind != "prepare" || rt.Job.Message != "pulling image" || !rt.Job.Running {
		t.Fatalf("unexpected Job: %+v", rt.Job)
	}
}

func TestLoadConfigCagePasswordFile(t *testing.T) {
	t.Setenv("CAGE_PASSWORD_FILE", "/etc/claude-hub/cage-password")
	t.Setenv("OPS_BFF_PASSWORD", "")
	cfg := LoadConfig()
	if cfg.CagePasswordFile != "/etc/claude-hub/cage-password" {
		t.Fatalf("expected CagePasswordFile to be loaded, got %q", cfg.CagePasswordFile)
	}
	if cfg.OpsPassword != "" {
		t.Fatalf("expected empty OpsPassword, got %q", cfg.OpsPassword)
	}
}

func TestOnboardManagerStartAsyncValidation(t *testing.T) {
	gwSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/v1/auth/login":
			_, _ = w.Write([]byte(`{"code":0,"data":{"access_token":"tok-1"}}`))
		case "/api/v1/admin/accounts":
			_, _ = w.Write([]byte(`{"code":0,"data":{"items":[],"total":0}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer gwSrv.Close()

	tmpDir := t.TempDir()
	cfg := Config{
		GatewayURL:         gwSrv.URL,
		GatewayAdminEmail:  "admin@test.local",
		GatewayAdminPass:   "pass",
		CageProfileDir:     filepath.Join(tmpDir, "missing-cage"),
		DataDir:            filepath.Join(tmpDir, "data"),
		MaxActiveBrowsers:  1,
		IdleBrowserMinutes: 10,
	}
	gw := NewGatewayClient(cfg.GatewayURL, cfg.GatewayAdminEmail, cfg.GatewayAdminPass)
	cage := NewCageClient(cfg.CageProfileDir, "claude-cage", "", "")
	syncer := NewProxySyncer(gw, cage, cfg.DataDir)
	mgr := NewOnboardManager(cfg, gw, cage, syncer)

	// Missing proxy_id must fail synchronously
	if _, err := mgr.Start(context.Background(), StartOnboardReq{Mode: "create"}); err == nil {
		t.Fatalf("expected error when gateway_proxy_id is missing")
	}

	// Non-existent account must fail synchronously
	if _, err := mgr.Start(context.Background(), StartOnboardReq{Mode: "reauth", GatewayAccountID: 999}); err == nil {
		t.Fatalf("expected error when gateway_account_id is not found")
	}

	// Valid proxy_id must return preparing task immediately (non-blocking)
	start := time.Now()
	task, err := mgr.Start(context.Background(), StartOnboardReq{
		Mode:           "create",
		GatewayProxyID: 7,
		AccountName:    "test-acc",
	})
	if err != nil {
		t.Fatalf("expected Start to succeed asynchronously, got error: %v", err)
	}
	if time.Since(start) > 2*time.Second {
		t.Fatalf("expected Start to return immediately, took %v", time.Since(start))
	}
	if task.TaskID == "" || task.Status != "preparing" || task.GatewayProxyID != 7 {
		t.Fatalf("unexpected task returned: %+v", task)
	}
	if !strings.HasPrefix(task.StepDetail, "1/5") {
		t.Fatalf("expected initial StepDetail to start with 1/5, got %q", task.StepDetail)
	}

	// Background goroutine should transition cleanly to failed since cage profile dir doesn't exist
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		cur := mgr.GetTask(task.TaskID)
		if cur != nil && cur.Status == "failed" {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("expected background task to transition to failed on missing cage control.json")
}

func TestCageAutoUnlock(t *testing.T) {
	tmpDir := t.TempDir()
	pwFile := filepath.Join(tmpDir, "pw.txt")
	if err := os.WriteFile(pwFile, []byte("  secret-master-pw\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	unlocked := false
	cageSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/launch":
			_, _ = w.Write([]byte(`{"url":"http://localhost/#ticket-1"}`))
		case "/api/session":
			http.SetCookie(w, &http.Cookie{Name: "cage_session", Value: "ok", Path: "/"})
			_, _ = w.Write([]byte(`{"ok":true}`))
		case "/api/account":
			if unlocked {
				_, _ = w.Write([]byte(`{"configured":true,"exists":true,"unlocked":true,"username":"admin"}`))
			} else {
				_, _ = w.Write([]byte(`{"configured":true,"exists":true,"unlocked":false,"username":"admin"}`))
			}
		case "/api/account/unlock":
			var body struct {
				Password string `json:"password"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Password != "secret-master-pw" {
				http.Error(w, "bad password", http.StatusBadRequest)
				return
			}
			unlocked = true
			_, _ = w.Write([]byte(`{"ok":true}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer cageSrv.Close()

	// Extract port from cageSrv.URL (http://127.0.0.1:<port>)
	portStr := strings.TrimPrefix(cageSrv.URL, "http://127.0.0.1:")
	ctrlPath := filepath.Join(tmpDir, "control.json")
	if err := os.WriteFile(ctrlPath, []byte(`{"port":`+portStr+`,"token":"tok"}`), 0o600); err != nil {
		t.Fatal(err)
	}

	cNoFile := NewCageClient(tmpDir, "claude-cage", "", "")
	if cNoFile.AutoUnlockConfigured() {
		t.Fatalf("expected AutoUnlockConfigured=false")
	}
	if err := cNoFile.EnsureUnlocked(context.Background()); err == nil {
		t.Fatalf("expected error when locked and CAGE_PASSWORD_FILE is empty")
	}

	cWithFile := NewCageClient(tmpDir, "claude-cage", "", pwFile)
	if !cWithFile.AutoUnlockConfigured() {
		t.Fatalf("expected AutoUnlockConfigured=true")
	}
	if err := cWithFile.EnsureUnlocked(context.Background()); err != nil {
		t.Fatalf("expected EnsureUnlocked to succeed, got: %v", err)
	}
	if !unlocked {
		t.Fatalf("expected mock cage to be unlocked")
	}
}

func TestCageEnsureVMReadyAndDeleteProxyRoute(t *testing.T) {
	tmpDir := t.TempDir()
	released := false
	started := false
	polls := 0
	cageSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/launch":
			_, _ = w.Write([]byte(`{"url":"http://localhost/#ticket-2"}`))
		case "/api/session":
			http.SetCookie(w, &http.Cookie{Name: "cage_session", Value: "ok", Path: "/"})
			_, _ = w.Write([]byte(`{"ok":true}`))
		case "/api/status":
			polls++
			if !started {
				_, _ = w.Write([]byte(`{"ready":false,"vm_running":false}`))
				return
			}
			if polls == 2 {
				_, _ = w.Write([]byte(`{"ready":false,"vm_running":true,"job":{"id":"j1","kind":"start","message":"booting","running":true}}`))
				return
			}
			_, _ = w.Write([]byte(`{"ready":true,"vm_running":true}`))
		case "/api/environment/initialization":
			if r.Method == http.MethodGet {
				_, _ = w.Write([]byte(`{"required":true,"prepared":false}`))
				return
			}
			released = true
			_, _ = w.Write([]byte(`{"ok":true}`))
		case "/api/start":
			started = true
			_, _ = w.Write([]byte(`{"ok":true}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer cageSrv.Close()

	portStr := strings.TrimPrefix(cageSrv.URL, "http://127.0.0.1:")
	if err := os.WriteFile(filepath.Join(tmpDir, "control.json"), []byte(`{"port":`+portStr+`,"token":"tok"}`), 0o600); err != nil {
		t.Fatal(err)
	}

	c := NewCageClient(tmpDir, "claude-cage", "", "")
	var msgs []string
	if err := c.EnsureVMReady(context.Background(), func(s string) { msgs = append(msgs, s) }); err != nil {
		t.Fatalf("EnsureVMReady failed: %v", err)
	}
	if !released || !started {
		t.Fatalf("expected env release (%v) and start (%v)", released, started)
	}
	if len(msgs) == 0 || msgs[0] != "Debian 13 VM: booting" {
		t.Fatalf("expected progress message, got %v", msgs)
	}

	deleted := false
	gwSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/auth/login":
			_, _ = w.Write([]byte(`{"code":0,"data":{"access_token":"tok-1"}}`))
		case r.Method == http.MethodDelete && r.URL.Path == "/api/v1/admin/proxies/42":
			deleted = true
			_, _ = w.Write([]byte(`{"code":0}`))
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/admin/proxies/all":
			_, _ = w.Write([]byte(`{"code":0,"data":[]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer gwSrv.Close()

	cfg := Config{
		GatewayURL:        gwSrv.URL,
		GatewayAdminEmail: "admin@test.local",
		GatewayAdminPass:  "pass",
		CageProfileDir:    tmpDir,
		DataDir:           filepath.Join(tmpDir, "data"),
	}
	srv := NewServer(cfg)
	req := httptest.NewRequest(http.MethodDelete, "/onboard/api/proxies/42", nil)
	rec := httptest.NewRecorder()
	srv.routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !deleted {
		t.Fatalf("expected DELETE /onboard/api/proxies/42 to succeed, code=%d deleted=%v body=%s", rec.Code, deleted, rec.Body.String())
	}
}

func TestCageEnsureVMReadyWaitsForProxyJobBeforeStart(t *testing.T) {
	tmpDir := t.TempDir()
	statusPolls := 0
	started := false
	cageSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/launch":
			_, _ = w.Write([]byte(`{"url":"http://localhost/#ticket-3"}`))
		case "/api/session":
			http.SetCookie(w, &http.Cookie{Name: "cage_session", Value: "ok", Path: "/"})
			_, _ = w.Write([]byte(`{"ok":true}`))
		case "/api/status":
			statusPolls++
			if !started {
				if statusPolls == 1 {
					_, _ = w.Write([]byte(`{"ready":false,"vm_running":false,"job":{"id":"p1","kind":"proxy","message":"正在准备…","running":true}}`))
					return
				}
				_, _ = w.Write([]byte(`{"ready":false,"vm_running":false,"job":{"id":"p1","kind":"proxy","message":"已完成","running":false}}`))
				return
			}
			if statusPolls == 3 {
				_, _ = w.Write([]byte(`{"ready":true,"vm_running":true,"job":{"id":"s1","kind":"start","message":"正在核对静态 IP…","running":true}}`))
				return
			}
			_, _ = w.Write([]byte(`{"ready":true,"vm_running":true,"network_open":true,"job":{"id":"s1","kind":"start","message":"已完成","running":false}}`))
		case "/api/environment/initialization":
			_, _ = w.Write([]byte(`{"required":false,"prepared":true}`))
		case "/api/start":
			started = true
			_, _ = w.Write([]byte(`{"ok":true}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer cageSrv.Close()

	portStr := strings.TrimPrefix(cageSrv.URL, "http://127.0.0.1:")
	if err := os.WriteFile(filepath.Join(tmpDir, "control.json"), []byte(`{"port":`+portStr+`,"token":"tok"}`), 0o600); err != nil {
		t.Fatal(err)
	}

	c := NewCageClient(tmpDir, "nonexistent-claude-cage-test-bin", "", "")
	if err := c.EnsureVMReady(context.Background(), nil); err != nil {
		t.Fatalf("EnsureVMReady failed: %v", err)
	}
	if !started || statusPolls < 4 {
		t.Fatalf("expected start after proxy job and wait for start job completion, started=%v polls=%d", started, statusPolls)
	}
}

func TestParseOAuthCallbackInput(t *testing.T) {
	cases := []struct {
		name          string
		raw           string
		fallbackState string
		wantCode      string
		wantState     string
	}{
		{
			name:      "openai localhost 1455",
			raw:       "http://localhost:1455/auth/callback?code=ac_openai_123&state=st_openai_456",
			wantCode:  "ac_openai_123",
			wantState: "st_openai_456",
		},
		{
			name:      "antigravity localhost 8085 url encoded slash",
			raw:       "http://localhost:8085/callback?code=4%2F0AanRRrt_xyz&state=st_ag_789",
			wantCode:  "4/0AanRRrt_xyz",
			wantState: "st_ag_789",
		},
		{
			name:      "gemini codeassist authcode",
			raw:       "https://codeassist.google.com/authcode?code=4%2F0GemCode&state=st_gem_111",
			wantCode:  "4/0GemCode",
			wantState: "st_gem_111",
		},
		{
			name:      "anthropic hash format",
			raw:       "claude_code_abc#claude_state_def",
			wantCode:  "claude_code_abc",
			wantState: "claude_state_def",
		},
		{
			name:          "bare code with fallback state",
			raw:           "bare_code_only",
			fallbackState: "fallback_st",
			wantCode:      "bare_code_only",
			wantState:     "fallback_st",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotCode, gotState := ParseOAuthCallbackInput(tc.raw, tc.fallbackState)
			if gotCode != tc.wantCode || gotState != tc.wantState {
				t.Fatalf("got (%q, %q), want (%q, %q)", gotCode, gotState, tc.wantCode, tc.wantState)
			}
		})
	}
}

func TestMultiPlatformOAuthComplete(t *testing.T) {
	var createdPayloads []map[string]any
	var reauthBodies []map[string]any

	gwSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/api/v1/auth/login":
			_, _ = w.Write([]byte(`{"code":0,"data":{"access_token":"tok-1"}}`))
		case r.URL.Path == "/api/v1/admin/openai/exchange-code":
			var req map[string]any
			_ = json.NewDecoder(r.Body).Decode(&req)
			if req["code"] != "oa_code" || req["state"] != "oa_state" {
				t.Fatalf("unexpected openai exchange req: %+v", req)
			}
			_, _ = w.Write([]byte(`{"code":0,"data":{"access_token":"oa-at","refresh_token":"oa-rt","expires_at":1800000000,"email":"oa@test.local","chatgpt_account_id":"acct-1"}}`))
		case r.URL.Path == "/api/v1/admin/gemini/oauth/exchange-code":
			var req map[string]any
			_ = json.NewDecoder(r.Body).Decode(&req)
			if req["code"] != "4/gem_code" || req["state"] != "gem_state" || req["oauth_type"] != "google_one" {
				t.Fatalf("unexpected gemini exchange req: %+v", req)
			}
			_, _ = w.Write([]byte(`{"code":0,"data":{"access_token":"gem-at","refresh_token":"gem-rt","expires_at":1800000100,"oauth_type":"google_one","tier_id":"google_one_free"}}`))
		case r.URL.Path == "/api/v1/admin/antigravity/oauth/exchange-code":
			var req map[string]any
			_ = json.NewDecoder(r.Body).Decode(&req)
			if req["code"] != "4/ag_code" || req["state"] != "ag_state" {
				t.Fatalf("unexpected antigravity exchange req: %+v", req)
			}
			_, _ = w.Write([]byte(`{"code":0,"data":{"access_token":"ag-at","refresh_token":"ag-rt","expires_at":1800000200,"email":"ag@test.local","project_id":"proj-auto","plan_type":"free"}}`))
		case r.URL.Path == "/api/v1/admin/accounts/antigravity/default-model-mapping":
			_, _ = w.Write([]byte(`{"code":0,"data":{"claude-opus-4-6":"claude-opus-4-6-thinking"}}`))
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/admin/accounts":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			createdPayloads = append(createdPayloads, body)
			id := int64(100 + len(createdPayloads))
			_ = json.NewEncoder(w).Encode(map[string]any{
				"code": 0,
				"data": map[string]any{"id": id, "name": body["name"], "platform": body["platform"], "type": "oauth", "status": "active"},
			})
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/apply-oauth-credentials"):
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			reauthBodies = append(reauthBodies, body)
			_, _ = w.Write([]byte(`{"code":0,"data":{"id":101,"name":"oa-acc","platform":"openai","type":"oauth","status":"active"}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer gwSrv.Close()

	cageSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/launch":
			_, _ = w.Write([]byte(`{"url":"http://localhost/#ticket-4"}`))
		case "/api/session":
			http.SetCookie(w, &http.Cookie{Name: "cage_session", Value: "ok", Path: "/"})
			_, _ = w.Write([]byte(`{"ok":true}`))
		case "/api/claude-accounts":
			_, _ = w.Write([]byte(`{"ok":true}`))
		default:
			_, _ = w.Write([]byte(`{"ok":true}`))
		}
	}))
	defer cageSrv.Close()

	tmpDir := t.TempDir()
	portStr := strings.TrimPrefix(cageSrv.URL, "http://127.0.0.1:")
	_ = os.WriteFile(filepath.Join(tmpDir, "control.json"), []byte(`{"port":`+portStr+`,"token":"tok"}`), 0o600)

	cfg := Config{
		GatewayURL:        gwSrv.URL,
		GatewayAdminEmail: "admin@test.local",
		GatewayAdminPass:  "pass",
		CageProfileDir:    tmpDir,
		DataDir:           filepath.Join(tmpDir, "data"),
	}
	gw := NewGatewayClient(cfg.GatewayURL, cfg.GatewayAdminEmail, cfg.GatewayAdminPass)
	cage := NewCageClient(cfg.CageProfileDir, "claude-cage", "", "")
	syncer := NewProxySyncer(gw, cage, cfg.DataDir)
	mgr := NewOnboardManager(cfg, gw, cage, syncer)

	// OpenAI create
	mgr.tasks["t-oa"] = &OnboardTask{
		TaskID: "t-oa", Mode: "create", Platform: "openai", Status: "waiting_auth",
		GatewayProxyID: 2, CageDesktopID: "000000000000000000000001", CageAccountID: "000000000000000000000001",
		SessionID: "sess-oa", OAuthState: "oa_state", Priority: 10, Concurrency: 2,
	}
	if err := mgr.CompleteWithCode(context.Background(), "t-oa", "http://localhost:1455/auth/callback?code=oa_code&state=oa_state"); err != nil {
		t.Fatalf("openai complete failed: %v", err)
	}

	// Gemini create
	mgr.tasks["t-gem"] = &OnboardTask{
		TaskID: "t-gem", Mode: "create", Platform: "gemini", GeminiOAuthType: "google_one", Status: "waiting_auth",
		GatewayProxyID: 2, CageDesktopID: "000000000000000000000002",
		SessionID: "sess-gem", OAuthState: "gem_state", Priority: 10, Concurrency: 2,
	}
	if err := mgr.CompleteWithCode(context.Background(), "t-gem", "https://codeassist.google.com/authcode?code=4%2Fgem_code&state=gem_state"); err != nil {
		t.Fatalf("gemini complete failed: %v", err)
	}

	// Antigravity create
	mgr.tasks["t-ag"] = &OnboardTask{
		TaskID: "t-ag", Mode: "create", Platform: "antigravity", Status: "waiting_auth",
		GatewayProxyID: 2, CageDesktopID: "000000000000000000000003",
		SessionID: "sess-ag", OAuthState: "ag_state", Priority: 10, Concurrency: 2,
	}
	if err := mgr.CompleteWithCode(context.Background(), "t-ag", "http://localhost:8085/callback?code=4%2Fag_code&state=ag_state"); err != nil {
		t.Fatalf("antigravity complete failed: %v", err)
	}

	if len(createdPayloads) != 3 {
		t.Fatalf("expected 3 created accounts, got %d", len(createdPayloads))
	}
	oaCreds := createdPayloads[0]["credentials"].(map[string]any)
	if oaCreds["expires_at"] != "2027-01-15T08:00:00Z" {
		t.Fatalf("expected RFC3339 expires_at for openai, got %#v", oaCreds["expires_at"])
	}
	gemCreds := createdPayloads[1]["credentials"].(map[string]any)
	if gemCreds["expires_at"] != "1800000100" {
		t.Fatalf("expected unix string expires_at for gemini, got %#v", gemCreds["expires_at"])
	}
	agCreds := createdPayloads[2]["credentials"].(map[string]any)
	if agCreds["expires_at"] != "1800000200" {
		t.Fatalf("expected unix string expires_at for antigravity, got %#v", agCreds["expires_at"])
	}
	if mm, ok := agCreds["model_mapping"].(map[string]any); !ok || mm["claude-opus-4-6"] != "claude-opus-4-6-thinking" {
		t.Fatalf("expected default antigravity model_mapping attached, got %#v", agCreds["model_mapping"])
	}
	if syncer.GetDesktopForAccount(101) != "000000000000000000000001" || syncer.GetDesktopForAccount(103) != "000000000000000000000003" {
		t.Fatalf("desktop bindings mismatch: 101=%q 103=%q", syncer.GetDesktopForAccount(101), syncer.GetDesktopForAccount(103))
	}

	// OpenAI reauth
	mgr.tasks["t-reauth"] = &OnboardTask{
		TaskID: "t-reauth", Mode: "reauth", Platform: "openai", GatewayAccountID: 101, Status: "waiting_auth",
		GatewayProxyID: 2, CageDesktopID: "000000000000000000000001",
		SessionID: "sess-oa", OAuthState: "oa_state",
	}
	if err := mgr.CompleteWithCodeAndState(context.Background(), "t-reauth", "oa_code", "oa_state"); err != nil {
		t.Fatalf("openai reauth failed: %v", err)
	}
	if len(reauthBodies) != 1 {
		t.Fatalf("expected 1 apply-oauth-credentials call, got %d", len(reauthBodies))
	}
}

func TestPerPlatformProxyExclusivity(t *testing.T) {
	proxyID := int64(2)
	gwSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/v1/auth/login":
			_, _ = w.Write([]byte(`{"code":0,"data":{"access_token":"tok-1"}}`))
		case "/api/v1/admin/proxies/all":
			_, _ = w.Write([]byte(`{"code":0,"data":[{"id":2,"name":"us-isp-01","protocol":"socks5","host":"proxy.example.net","port":10000,"status":"active"}]}`))
		case "/api/v1/admin/accounts":
			_, _ = w.Write([]byte(`{"code":0,"data":{"items":[{"id":1,"name":"claude-1","platform":"anthropic","type":"oauth","status":"active","proxy_id":2}],"total":1}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer gwSrv.Close()

	var capturedBody map[string]string
	cageSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/api/launch":
			_, _ = w.Write([]byte(`{"url":"http://localhost/#ticket-5"}`))
		case r.URL.Path == "/api/session":
			http.SetCookie(w, &http.Cookie{Name: "cage_session", Value: "ok", Path: "/"})
			_, _ = w.Write([]byte(`{"ok":true}`))
		case r.URL.Path == "/api/proxy":
			_, _ = w.Write([]byte(`{"selected":"n1","sources":[{"id":"src1","name":"sub2api-pool","nodes":[{"id":"n1","name":"s2a-proxy-2"}]}]}`))
		case r.URL.Path == "/api/proxy/refresh":
			_, _ = w.Write([]byte(`{"ok":true}`))
		case r.URL.Path == "/api/account":
			_, _ = w.Write([]byte(`{"configured":true,"exists":true,"unlocked":true}`))
		case r.URL.Path == "/api/status":
			_, _ = w.Write([]byte(`{"ready":false,"vm_running":false}`))
		case r.URL.Path == "/api/desktop-instances":
			_, _ = w.Write([]byte(`{"instances":[]}`))
		case r.URL.Path == "/api/claude-account-browsers":
			_ = json.NewDecoder(r.Body).Decode(&capturedBody)
			_, _ = w.Write([]byte(`{"id":"aaaaaaaaaaaaaaaaaaaaaaaa"}`))
		default:
			_, _ = w.Write([]byte(`{"ok":true}`))
		}
	}))
	defer cageSrv.Close()

	tmpDir := t.TempDir()
	portStr := strings.TrimPrefix(cageSrv.URL, "http://127.0.0.1:")
	_ = os.WriteFile(filepath.Join(tmpDir, "control.json"), []byte(`{"port":`+portStr+`,"token":"tok"}`), 0o600)

	gw := NewGatewayClient(gwSrv.URL, "admin@test.local", "pass")
	cage := NewCageClient(tmpDir, "nonexistent-bin", "", "")
	syncer := NewProxySyncer(gw, cage, filepath.Join(tmpDir, "data"))

	synced, err := syncer.Sync(context.Background())
	if err != nil {
		t.Fatalf("Sync failed: %v", err)
	}
	if len(synced) != 1 || synced[0].GatewayProxyID != proxyID {
		t.Fatalf("unexpected synced proxies: %+v", synced)
	}
	if synced[0].BoundForPlatform("anthropic") == nil {
		t.Fatalf("expected anthropic bound on proxy #2")
	}
	if synced[0].BoundForPlatform("openai") != nil {
		t.Fatalf("expected openai free on proxy #2")
	}

	// Same-platform create on occupied proxy must fail
	mgr := NewOnboardManager(Config{MaxActiveBrowsers: 1, IdleBrowserMinutes: 10}, gw, cage, syncer)
	tSame, err := mgr.Start(context.Background(), StartOnboardReq{Mode: "create", Platform: "anthropic", GatewayProxyID: 2})
	if err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		cur := mgr.GetTask(tSame.TaskID)
		if cur != nil && cur.Status == "failed" {
			if !strings.Contains(cur.Error, "同平台须保持 1:1 隔离") {
				t.Fatalf("unexpected same-platform conflict error: %s", cur.Error)
			}
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("expected same-platform create on occupied proxy to fail")
}
