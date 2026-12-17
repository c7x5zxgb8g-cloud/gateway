package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

type OnboardTask struct {
	TaskID           string `json:"task_id"`
	Mode             string `json:"mode"`     // "create" | "reauth" | "inspect"
	Platform         string `json:"platform"` // "anthropic" | "openai" | "gemini" | "antigravity"
	GeminiOAuthType  string `json:"gemini_oauth_type,omitempty"`
	ProjectID        string `json:"project_id,omitempty"`
	Status           string `json:"status"` // "preparing" | "waiting_auth" | "exchanging" | "completed" | "failed"
	StepDetail       string `json:"step_detail"`
	Error            string `json:"error,omitempty"`
	GatewayProxyID   int64  `json:"gateway_proxy_id"`
	GatewayAccountID int64  `json:"gateway_account_id,omitempty"`
	AccountName      string `json:"account_name,omitempty"`
	CageDesktopID    string `json:"cage_desktop_id"`
	CageAccountID    string `json:"cage_account_id"`
	CageNodeID       string `json:"cage_node_id"`
	SessionID        string `json:"session_id,omitempty"`
	OAuthState       string `json:"-"`
	AuthURL          string `json:"auth_url,omitempty"`
	MaxSessions      int    `json:"max_sessions"`
	Priority         int    `json:"priority"`
	Concurrency      int    `json:"concurrency"`
	CreatedAt        int64  `json:"created_at"`
	UpdatedAt        int64  `json:"updated_at"`
	CreatedEmail     string `json:"created_email,omitempty"`
}

type activeLock struct {
	DesktopID  string
	Operator   string
	AcquiredAt time.Time
	LastTouch  time.Time
}

type OnboardManager struct {
	cfg     Config
	gateway *GatewayClient
	cage    *CageClient
	syncer  *ProxySyncer

	mu     sync.Mutex
	tasks  map[string]*OnboardTask
	locks  map[string]*activeLock
	cancels map[string]context.CancelFunc
}

func NewOnboardManager(cfg Config, gw *GatewayClient, cage *CageClient, syncer *ProxySyncer) *OnboardManager {
	m := &OnboardManager{
		cfg:     cfg,
		gateway: gw,
		cage:    cage,
		syncer:  syncer,
		tasks:   map[string]*OnboardTask{},
		locks:   map[string]*activeLock{},
		cancels: map[string]context.CancelFunc{},
	}
	go m.reapIdleLoop()
	return m
}

func randomHex(nBytes int) string {
	b := make([]byte, nBytes)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func (m *OnboardManager) reapIdleLoop() {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	idleLimit := time.Duration(m.cfg.IdleBrowserMinutes) * time.Minute
	for range ticker.C {
		m.mu.Lock()
		var expired []string
		for desktopID, lk := range m.locks {
			if time.Since(lk.LastTouch) > idleLimit {
				expired = append(expired, desktopID)
			}
		}
		m.mu.Unlock()
		for _, id := range expired {
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			_ = m.cage.StopAccountBrowser(ctx, id)
			cancel()
			m.releaseLock(id)
		}
	}
}

func (m *OnboardManager) TouchBrowser(desktopID string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if lk, ok := m.locks[desktopID]; ok {
		lk.LastTouch = time.Now()
	}
}

func (m *OnboardManager) acquireLock(desktopID, operator string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if existing, ok := m.locks[desktopID]; ok {
		if existing.Operator != operator && time.Since(existing.LastTouch) < 5*time.Minute {
			return fmt.Errorf("该账号浏览器正由 %s 操作中，请稍后再试", existing.Operator)
		}
		existing.LastTouch = time.Now()
		return nil
	}
	if len(m.locks) >= m.cfg.MaxActiveBrowsers {
		return fmt.Errorf("当前已有 %d 个隔离浏览器正在运行（服务器上限 %d），请先关闭空闲浏览器释放内存", len(m.locks), m.cfg.MaxActiveBrowsers)
	}
	now := time.Now()
	m.locks[desktopID] = &activeLock{
		DesktopID:  desktopID,
		Operator:   operator,
		AcquiredAt: now,
		LastTouch:  now,
	}
	return nil
}

func (m *OnboardManager) releaseLock(desktopID string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.locks, desktopID)
	if cancel, ok := m.cancels[desktopID]; ok {
		cancel()
		delete(m.cancels, desktopID)
	}
}

func (m *OnboardManager) ActiveLocks() []activeLock {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]activeLock, 0, len(m.locks))
	for _, lk := range m.locks {
		out = append(out, *lk)
	}
	return out
}

type StartOnboardReq struct {
	Mode             string `json:"mode"`     // "create" | "reauth" | "inspect"
	Platform         string `json:"platform"` // "anthropic" | "openai" | "gemini" | "antigravity"
	GeminiOAuthType  string `json:"gemini_oauth_type"`
	ProjectID        string `json:"project_id"`
	GatewayProxyID   int64  `json:"gateway_proxy_id"`
	GatewayAccountID int64  `json:"gateway_account_id"`
	AccountName      string `json:"account_name"`
	MaxSessions      int    `json:"max_sessions"`
	Priority         int    `json:"priority"`
	Concurrency      int    `json:"concurrency"`
	Operator         string `json:"operator"`
}

func (m *OnboardManager) Start(ctx context.Context, req StartOnboardReq) (*OnboardTask, error) {
	if req.Mode == "" {
		req.Mode = "create"
	}
	if req.Operator == "" {
		req.Operator = "admin"
	}
	if req.MaxSessions <= 0 {
		req.MaxSessions = 1
	}
	if req.Priority <= 0 {
		req.Priority = 10
	}
	if req.Concurrency <= 0 {
		req.Concurrency = 2
	}

	if req.GatewayAccountID > 0 {
		accs, err := m.gateway.ListAccounts(ctx)
		if err != nil {
			return nil, err
		}
		var existingAcc *GatewayAccount
		for i := range accs {
			if accs[i].ID == req.GatewayAccountID {
				existingAcc = &accs[i]
				break
			}
		}
		if existingAcc == nil {
			return nil, fmt.Errorf("未找到 Gateway 账号 #%d", req.GatewayAccountID)
		}
		if req.GatewayProxyID == 0 && existingAcc.ProxyID != nil {
			req.GatewayProxyID = *existingAcc.ProxyID
		}
		if req.AccountName == "" {
			req.AccountName = existingAcc.Name
		}
		if req.Platform == "" {
			req.Platform = existingAcc.Platform
		}
	}

	platform, err := NormalizeOAuthPlatform(req.Platform)
	if err != nil {
		return nil, err
	}
	req.Platform = platform
	if req.Platform == "gemini" {
		gt := strings.ToLower(strings.TrimSpace(req.GeminiOAuthType))
		if gt == "" {
			gt = "google_one"
		}
		if gt != "google_one" && gt != "code_assist" && gt != "ai_studio" {
			return nil, fmt.Errorf("不支持的 Gemini OAuth 类型: %s", req.GeminiOAuthType)
		}
		req.GeminiOAuthType = gt
	} else {
		req.GeminiOAuthType = ""
	}
	req.ProjectID = strings.TrimSpace(req.ProjectID)

	if req.GatewayProxyID <= 0 {
		return nil, errors.New("请先为账号指定唯一的静态代理节点 (gateway_proxy_id)")
	}

	now := time.Now().Unix()
	task := &OnboardTask{
		TaskID:           randomHex(12),
		Mode:             req.Mode,
		Platform:         req.Platform,
		GeminiOAuthType:  req.GeminiOAuthType,
		ProjectID:        req.ProjectID,
		Status:           "preparing",
		StepDetail:       "1/5 校验并自动解锁 Claude-Cage...",
		GatewayProxyID:   req.GatewayProxyID,
		GatewayAccountID: req.GatewayAccountID,
		AccountName:      req.AccountName,
		MaxSessions:      req.MaxSessions,
		Priority:         req.Priority,
		Concurrency:      req.Concurrency,
		CreatedAt:        now,
		UpdatedAt:        now,
	}

	m.mu.Lock()
	m.tasks[task.TaskID] = task
	m.mu.Unlock()

	go m.runPrepareAndStart(task.TaskID, req)
	return m.GetTask(task.TaskID), nil
}

func (m *OnboardManager) runPrepareAndStart(taskID string, req StartOnboardReq) {
	prepCtx, cancel := context.WithTimeout(context.Background(), 12*time.Minute)
	defer cancel()

	var lockedDesktopID string
	setStep := func(detail string) {
		m.mu.Lock()
		if t, ok := m.tasks[taskID]; ok {
			t.StepDetail = detail
			t.UpdatedAt = time.Now().Unix()
		}
		m.mu.Unlock()
	}
	fail := func(err error) {
		if lockedDesktopID != "" {
			m.releaseLock(lockedDesktopID)
		}
		m.mu.Lock()
		if t, ok := m.tasks[taskID]; ok {
			t.Status = "failed"
			t.Error = err.Error()
			t.UpdatedAt = time.Now().Unix()
		}
		m.mu.Unlock()
	}

	// Step 1: Ensure Cage is unlocked
	if err := m.cage.EnsureUnlocked(prepCtx); err != nil {
		fail(err)
		return
	}

	// Step 2: Sync proxies from gateway -> Cage and verify 1:1 exclusivity
	setStep("2/5 同步静态代理并校验 1:1 独占...")
	synced, err := m.syncer.Sync(prepCtx)
	if err != nil {
		fail(fmt.Errorf("同步代理到 Cage 失败: %w", err))
		return
	}

	var existingAcc *GatewayAccount
	if req.GatewayAccountID > 0 {
		accs, err := m.gateway.ListAccounts(prepCtx)
		if err != nil {
			fail(err)
			return
		}
		for i := range accs {
			if accs[i].ID == req.GatewayAccountID {
				existingAcc = &accs[i]
				break
			}
		}
		if existingAcc == nil {
			fail(fmt.Errorf("未找到 Gateway 账号 #%d", req.GatewayAccountID))
			return
		}
	}

	var matchedProxy *SyncedProxy
	for i := range synced {
		if synced[i].GatewayProxyID == req.GatewayProxyID {
			matchedProxy = &synced[i]
			break
		}
	}
	if matchedProxy == nil {
		fail(fmt.Errorf("代理 #%d 未启用或协议不支持 (仅支持 active 的 socks5/http)", req.GatewayProxyID))
		return
	}
	if req.Mode == "create" {
		if bound := matchedProxy.BoundForPlatform(req.Platform); bound != nil {
			fail(fmt.Errorf("代理 #%d (%s:%d) 在 %s 平台已绑定账号 #%d (%s)，同平台须保持 1:1 隔离",
				matchedProxy.GatewayProxyID, matchedProxy.Host, matchedProxy.Port, req.Platform, bound.ID, bound.Name))
			return
		}
	}

	// Step 3: Ensure Debian 13 VM is ready
	setStep("3/5 启动 Debian 13 隔离引擎...")
	if err := m.cage.EnsureVMReady(prepCtx, setStep); err != nil {
		fail(err)
		return
	}

	// Step 4: Ensure OAuth capture guest addon is installed
	setStep("4/5 校验/注入 OAuth 自动抓码扩展...")
	if err := m.cage.EnsureGuestAddonInstalled(prepCtx); err != nil {
		fail(fmt.Errorf("注入 OAuth 抓码扩展失败: %w", err))
		return
	}

	// Step 5: Find or create persistent Cage Account Browser and start it
	setStep("5/5 拉起同源隔离浏览器...")
	instances, err := m.cage.ListDesktopInstances(prepCtx)
	if err != nil {
		fail(fmt.Errorf("读取 Cage 桌面实例失败: %w", err))
		return
	}

	var desktop *CageDesktopEntry
	if req.Mode != "create" {
		preferredDesktopID := ""
		if req.GatewayAccountID > 0 {
			preferredDesktopID = m.syncer.GetDesktopForAccount(req.GatewayAccountID)
		}
		for i := range instances {
			inst := &instances[i]
			if !inst.BrowserProfile {
				continue
			}
			if preferredDesktopID != "" && inst.ID == preferredDesktopID {
				desktop = inst
				break
			}
		}
		if desktop == nil {
			for i := range instances {
				inst := &instances[i]
				if !inst.BrowserProfile || inst.ProxyNodeID != matchedProxy.CageNodeID {
					continue
				}
				if !m.syncer.IsDesktopClaimedByOtherAccount(inst.ID, req.GatewayAccountID) {
					desktop = inst
					break
				}
			}
		}
	}
	if desktop == nil {
		label := fmt.Sprintf("P#%d [%s] | %s", matchedProxy.GatewayProxyID, req.Platform, matchedProxy.Host)
		if existingAcc != nil {
			label = fmt.Sprintf("S2A#%d [%s] | %s", existingAcc.ID, req.Platform, existingAcc.Name)
		} else if req.AccountName != "" {
			label = fmt.Sprintf("New [%s] | %s", req.Platform, req.AccountName)
		}
		if len(label) > 64 {
			label = label[:64]
		}
		created, err := m.cage.CreateAccountBrowser(prepCtx, label, matchedProxy.CageNodeID)
		if err != nil {
			fail(fmt.Errorf("创建 Cage 账号浏览器失败: %w", err))
			return
		}
		desktop = created
	}
	if req.GatewayAccountID > 0 {
		m.syncer.BindDesktop(req.GatewayAccountID, desktop.ID)
	}

	if err := m.acquireLock(desktop.ID, req.Operator); err != nil {
		fail(err)
		return
	}
	lockedDesktopID = desktop.ID

	if err := m.cage.StartAccountBrowser(prepCtx, desktop.ID); err != nil {
		fail(fmt.Errorf("启动隔离浏览器失败 (请检查静态代理 IPv4 连通性): %w", err))
		return
	}

	if req.Mode != "inspect" {
		authResp, err := m.generatePlatformAuthURL(prepCtx, matchedProxy.GatewayProxyID, req)
		if err != nil {
			_ = m.cage.StopAccountBrowser(context.Background(), desktop.ID)
			fail(fmt.Errorf("生成 OAuth 授权链接失败: %w", err))
			return
		}
		oauthState := strings.TrimSpace(authResp.State)
		if oauthState == "" {
			oauthState = ExtractOAuthState(authResp.AuthURL)
		}

		// Give Chromium a moment to bind account-browser.sock then push OAuth URL over stdin
		time.Sleep(1200 * time.Millisecond)
		stepDetail := "隔离浏览器已就绪，请在画面中完成登录与授权"
		if err := m.cage.PushAuthURL(prepCtx, desktop.ID, authResp.AuthURL); err != nil {
			stepDetail = "浏览器已启动，若未自动打开授权页，请使用下方链接或手动粘贴授权码"
		}

		m.mu.Lock()
		if t, ok := m.tasks[taskID]; ok {
			t.CageDesktopID = desktop.ID
			t.CageAccountID = desktop.AccountID
			t.CageNodeID = matchedProxy.CageNodeID
			t.SessionID = authResp.SessionID
			t.AuthURL = authResp.AuthURL
			t.OAuthState = oauthState
			t.Status = "waiting_auth"
			t.StepDetail = stepDetail
			t.UpdatedAt = time.Now().Unix()
		}
		m.mu.Unlock()

		watchCtx, watchCancel := context.WithTimeout(context.Background(), 6*time.Minute)
		m.mu.Lock()
		if old, ok := m.cancels[desktop.ID]; ok {
			old()
		}
		m.cancels[desktop.ID] = watchCancel
		m.mu.Unlock()
		go m.watchCallbackLoop(watchCtx, taskID)
	} else {
		m.mu.Lock()
		if t, ok := m.tasks[taskID]; ok {
			t.CageDesktopID = desktop.ID
			t.CageAccountID = desktop.AccountID
			t.CageNodeID = matchedProxy.CageNodeID
			t.Status = "inspecting"
			t.StepDetail = "排查模式已打开，完成验证后请关闭浏览器释放内存"
			t.UpdatedAt = time.Now().Unix()
		}
		m.mu.Unlock()
	}
}

func (m *OnboardManager) GetTask(taskID string) *OnboardTask {
	m.mu.Lock()
	defer m.mu.Unlock()
	t, ok := m.tasks[taskID]
	if !ok {
		return nil
	}
	cp := *t
	return &cp
}

func (m *OnboardManager) watchCallbackLoop(ctx context.Context, taskID string) {
	ticker := time.NewTicker(1500 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			m.mu.Lock()
			if t, ok := m.tasks[taskID]; ok && t.Status == "waiting_auth" {
				t.Status = "failed"
				t.Error = "等待 OAuth 授权超时，请重新发起或手动粘贴授权码"
				t.UpdatedAt = time.Now().Unix()
			}
			m.mu.Unlock()
			return
		case <-ticker.C:
			t := m.GetTask(taskID)
			if t == nil || t.Status != "waiting_auth" {
				return
			}
			probeCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
			cb, err := m.cage.ConsumeOAuthCallback(probeCtx, t.CageDesktopID)
			cancel()
			if err != nil || cb == nil || cb.Code == "" {
				continue
			}
			if t.OAuthState != "" && cb.State != "" && cb.State != t.OAuthState {
				continue
			}
			_ = m.CompleteWithCodeAndState(context.Background(), taskID, cb.Code, cb.State)
			return
		}
	}
}

func (m *OnboardManager) generatePlatformAuthURL(ctx context.Context, proxyID int64, req StartOnboardReq) (*GenerateAuthURLResp, error) {
	switch req.Platform {
	case "openai":
		return m.gateway.GenerateOpenAIAuthURL(ctx, proxyID)
	case "gemini":
		return m.gateway.GenerateGeminiAuthURL(ctx, proxyID, req.GeminiOAuthType, req.ProjectID)
	case "antigravity":
		return m.gateway.GenerateAntigravityAuthURL(ctx, proxyID)
	default:
		return m.gateway.GenerateClaudeAuthURL(ctx, proxyID)
	}
}

func ParseOAuthCallbackInput(rawInput, fallbackState string) (string, string) {
	trimmed := strings.TrimSpace(rawInput)
	fallbackState = strings.TrimSpace(fallbackState)
	if trimmed == "" {
		return "", fallbackState
	}

	extractFromQuery := func(q url.Values) (string, string) {
		c := strings.TrimSpace(q.Get("code"))
		s := strings.TrimSpace(q.Get("state"))
		if strings.Contains(c, "#") {
			parts := strings.SplitN(c, "#", 2)
			c = strings.TrimSpace(parts[0])
			if s == "" {
				s = strings.TrimSpace(parts[1])
			}
		}
		return c, s
	}

	if strings.HasPrefix(trimmed, "http://") || strings.HasPrefix(trimmed, "https://") {
		if u, err := url.Parse(trimmed); err == nil {
			c, s := extractFromQuery(u.Query())
			if (c == "" || s == "") && u.Fragment != "" {
				if fq, err := url.ParseQuery(strings.TrimPrefix(u.Fragment, "?")); err == nil {
					fc, fs := extractFromQuery(fq)
					if c == "" {
						c = fc
					}
					if s == "" {
						s = fs
					}
				}
			}
			if c != "" {
				if s == "" {
					s = fallbackState
				}
				return c, s
			}
		}
	}

	if strings.HasPrefix(trimmed, "?") || (strings.Contains(trimmed, "code=") && strings.Contains(trimmed, "&")) {
		if q, err := url.ParseQuery(strings.TrimPrefix(trimmed, "?")); err == nil {
			c, s := extractFromQuery(q)
			if c != "" {
				if s == "" {
					s = fallbackState
				}
				return c, s
			}
		}
	}

	if strings.Contains(trimmed, "#") {
		parts := strings.SplitN(trimmed, "#", 2)
		c := strings.TrimSpace(parts[0])
		s := strings.TrimSpace(parts[1])
		if s == "" {
			s = fallbackState
		}
		return c, s
	}

	return trimmed, fallbackState
}

func NormalizeOAuthCode(code, state string) string {
	code = strings.TrimSpace(code)
	state = strings.TrimSpace(state)
	if code == "" {
		return ""
	}
	if strings.Contains(code, "#") || state == "" {
		return code
	}
	return code + "#" + state
}

func (m *OnboardManager) CompleteWithCode(ctx context.Context, taskID, rawCode string) error {
	fallbackState := ""
	if t := m.GetTask(taskID); t != nil {
		fallbackState = t.OAuthState
	}
	code, state := ParseOAuthCallbackInput(rawCode, fallbackState)
	return m.CompleteWithCodeAndState(ctx, taskID, code, state)
}

func (m *OnboardManager) exchangeAndSaveAccount(ctx context.Context, snapshot *OnboardTask, code, state string) (*GatewayAccount, string, error) {
	platform, err := NormalizeOAuthPlatform(snapshot.Platform)
	if err != nil {
		return nil, "", err
	}
	defaultName := func(email string) string {
		if strings.TrimSpace(snapshot.AccountName) != "" {
			return strings.TrimSpace(snapshot.AccountName)
		}
		if strings.TrimSpace(email) != "" {
			return strings.TrimSpace(email)
		}
		return platform + "-p" + strconv.FormatInt(snapshot.GatewayProxyID, 10)
	}

	switch platform {
	case "openai":
		tok, err := m.gateway.ExchangeOpenAICode(ctx, snapshot.SessionID, code, state, snapshot.GatewayProxyID)
		if err != nil {
			return nil, "", fmt.Errorf("换取 Token 失败: %w", err)
		}
		var saved *GatewayAccount
		if snapshot.Mode == "reauth" && snapshot.GatewayAccountID > 0 {
			saved, err = m.gateway.ApplyOpenAIOAuthCredentials(ctx, snapshot.GatewayAccountID, tok)
		} else {
			saved, err = m.gateway.CreateOpenAIOAuthAccount(ctx, defaultName(tok.Email), snapshot.GatewayProxyID, tok, snapshot.Priority, snapshot.Concurrency)
		}
		if err != nil {
			return nil, "", fmt.Errorf("写入 Gateway 账号池失败: %w", err)
		}
		return saved, tok.Email, nil

	case "gemini":
		tok, err := m.gateway.ExchangeGeminiCode(ctx, snapshot.SessionID, code, state, snapshot.GatewayProxyID, snapshot.GeminiOAuthType)
		if err != nil {
			return nil, "", fmt.Errorf("换取 Token 失败: %w", err)
		}
		if strings.TrimSpace(tok.ProjectID) == "" && strings.TrimSpace(snapshot.ProjectID) != "" {
			tok.ProjectID = strings.TrimSpace(snapshot.ProjectID)
		}
		var saved *GatewayAccount
		if snapshot.Mode == "reauth" && snapshot.GatewayAccountID > 0 {
			saved, err = m.gateway.ApplyGeminiOAuthCredentials(ctx, snapshot.GatewayAccountID, tok)
		} else {
			saved, err = m.gateway.CreateGeminiOAuthAccount(ctx, defaultName(""), snapshot.GatewayProxyID, tok, snapshot.Priority, snapshot.Concurrency)
		}
		if err != nil {
			return nil, "", fmt.Errorf("写入 Gateway 账号池失败: %w", err)
		}
		return saved, "", nil

	case "antigravity":
		tok, err := m.gateway.ExchangeAntigravityCode(ctx, snapshot.SessionID, code, state, snapshot.GatewayProxyID)
		if err != nil {
			return nil, "", fmt.Errorf("换取 Token 失败: %w", err)
		}
		var saved *GatewayAccount
		if snapshot.Mode == "reauth" && snapshot.GatewayAccountID > 0 {
			saved, err = m.gateway.ApplyAntigravityOAuthCredentials(ctx, snapshot.GatewayAccountID, tok, snapshot.ProjectID)
		} else {
			saved, err = m.gateway.CreateAntigravityOAuthAccount(ctx, defaultName(tok.Email), snapshot.GatewayProxyID, tok, snapshot.ProjectID, snapshot.Priority, snapshot.Concurrency)
		}
		if err != nil {
			return nil, "", fmt.Errorf("写入 Gateway 账号池失败: %w", err)
		}
		return saved, tok.Email, nil

	default:
		fullCode := NormalizeOAuthCode(code, state)
		tok, err := m.gateway.ExchangeClaudeCode(ctx, snapshot.SessionID, fullCode, snapshot.GatewayProxyID)
		if err != nil {
			return nil, "", fmt.Errorf("换取 Token 失败: %w", err)
		}
		var saved *GatewayAccount
		if snapshot.Mode == "reauth" && snapshot.GatewayAccountID > 0 {
			saved, err = m.gateway.ApplyClaudeOAuthCredentials(ctx, snapshot.GatewayAccountID, tok)
		} else {
			saved, err = m.gateway.CreateClaudeOAuthAccount(
				ctx, defaultName(tok.EmailAddress), snapshot.GatewayProxyID, tok,
				snapshot.MaxSessions, snapshot.Priority, snapshot.Concurrency,
			)
		}
		if err != nil {
			return nil, "", fmt.Errorf("写入 Gateway 账号池失败: %w", err)
		}
		return saved, tok.EmailAddress, nil
	}
}

func (m *OnboardManager) CompleteWithCodeAndState(ctx context.Context, taskID, code, state string) error {
	code = strings.TrimSpace(code)
	state = strings.TrimSpace(state)
	if code == "" {
		return errors.New("授权码不能为空")
	}

	m.mu.Lock()
	t, ok := m.tasks[taskID]
	if !ok {
		m.mu.Unlock()
		return errors.New("未找到上号任务")
	}
	if t.Status == "completed" || t.Status == "exchanging" {
		m.mu.Unlock()
		return nil
	}
	if state == "" {
		state = t.OAuthState
	}
	if t.OAuthState != "" && state != "" && state != t.OAuthState {
		m.mu.Unlock()
		return errors.New("OAuth state 不匹配，请确认使用的是当前任务的回调链接")
	}
	t.Status = "exchanging"
	t.StepDetail = "已捕获授权码，正在通过同源静态代理换取 OAuth Token..."
	t.UpdatedAt = time.Now().Unix()
	snapshot := *t
	m.mu.Unlock()

	savedAcc, email, err := m.exchangeAndSaveAccount(ctx, &snapshot, code, state)
	if err != nil {
		m.mu.Lock()
		t.Status = "failed"
		t.Error = err.Error()
		t.UpdatedAt = time.Now().Unix()
		m.mu.Unlock()
		return err
	}

	if savedAcc != nil {
		m.syncer.BindDesktop(savedAcc.ID, snapshot.CageDesktopID)
		if snapshot.CageAccountID != "" {
			lblName := email
			if lblName == "" {
				lblName = savedAcc.Name
			}
			label := fmt.Sprintf("S2A#%d [%s] | %s", savedAcc.ID, snapshot.Platform, lblName)
			if len(label) > 64 {
				label = label[:64]
			}
			_ = m.cage.UpdateAccountLabel(ctx, snapshot.CageAccountID, label)
		}
	}

	m.mu.Lock()
	t.Status = "completed"
	if savedAcc != nil {
		t.GatewayAccountID = savedAcc.ID
	}
	t.CreatedEmail = email
	t.StepDetail = "已通过同源静态代理自动入池，10 秒后自动关闭隔离浏览器释放内存"
	t.UpdatedAt = time.Now().Unix()
	m.mu.Unlock()

	go func(desktopID string) {
		time.Sleep(10 * time.Second)
		stopCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		_ = m.cage.StopAccountBrowser(stopCtx, desktopID)
		m.releaseLock(desktopID)
	}(snapshot.CageDesktopID)

	return nil
}

func (m *OnboardManager) StartInspectByDesktop(ctx context.Context, desktopID string) error {
	if !desktopIDPattern.MatchString(desktopID) {
		return errors.New("invalid desktop ID")
	}
	if err := m.cage.EnsureUnlocked(ctx); err != nil {
		return err
	}
	if err := m.cage.EnsureVMReady(ctx, nil); err != nil {
		return err
	}
	if err := m.acquireLock(desktopID, "admin"); err != nil {
		return err
	}
	if err := m.cage.StartAccountBrowser(ctx, desktopID); err != nil {
		m.releaseLock(desktopID)
		return err
	}
	return nil
}

func (m *OnboardManager) StopBrowser(ctx context.Context, desktopID string) error {
	if !desktopIDPattern.MatchString(desktopID) {
		return errors.New("invalid desktop ID")
	}
	err := m.cage.StopAccountBrowser(ctx, desktopID)
	m.releaseLock(desktopID)
	return err
}

func (m *OnboardManager) RefreshRuntimeLocks(ctx context.Context) {
	// Ensure stale locks are removed if a browser stopped externally
	instances, err := m.cage.ListDesktopInstances(ctx)
	if err != nil {
		return
	}
	running := map[string]bool{}
	for _, inst := range instances {
		if inst.Running {
			running[inst.ID] = true
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for id, lk := range m.locks {
		if !running[id] && time.Since(lk.AcquiredAt) > 20*time.Second {
			delete(m.locks, id)
		}
	}
}

func ValidateGatewayAccountAuth(w http.ResponseWriter, r *http.Request) {}
