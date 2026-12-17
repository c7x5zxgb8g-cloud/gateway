package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

type GatewayClient struct {
	baseURL string
	email   string
	pass    string
	http    *http.Client

	mu    sync.Mutex
	token string
}

func NewGatewayClient(baseURL, email, pass string) *GatewayClient {
	return &GatewayClient{
		baseURL: strings.TrimRight(baseURL, "/"),
		email:   email,
		pass:    pass,
		http:    &http.Client{Timeout: 30 * time.Second},
	}
}

type apiEnvelope struct {
	Code    int             `json:"code"`
	Message string          `json:"message"`
	Reason  string          `json:"reason"`
	Data    json.RawMessage `json:"data"`
}

type GatewayProxy struct {
	ID       int64  `json:"id"`
	Name     string `json:"name"`
	Protocol string `json:"protocol"`
	Host     string `json:"host"`
	Port     int    `json:"port"`
	Username string `json:"username,omitempty"`
	Password string `json:"password,omitempty"`
	Status   string `json:"status"`
}

type CreateProxyInput struct {
	Name     string `json:"name"`
	Protocol string `json:"protocol"`
	Host     string `json:"host"`
	Port     int    `json:"port"`
	Username string `json:"username,omitempty"`
	Password string `json:"password,omitempty"`
}

type GatewayAccount struct {
	ID           int64          `json:"id"`
	Name         string         `json:"name"`
	Notes        *string        `json:"notes,omitempty"`
	Platform     string         `json:"platform"`
	Type         string         `json:"type"`
	Status       string         `json:"status"`
	Schedulable  bool           `json:"schedulable"`
	ProxyID      *int64         `json:"proxy_id,omitempty"`
	Concurrency  int            `json:"concurrency"`
	Priority     int            `json:"priority"`
	ErrorMessage *string        `json:"error_message,omitempty"`
	Extra        map[string]any `json:"extra,omitempty"`
	LastUsedAt   *time.Time     `json:"last_used_at,omitempty"`
}

type GenerateAuthURLResp struct {
	AuthURL   string `json:"auth_url"`
	SessionID string `json:"session_id"`
	State     string `json:"state,omitempty"`
}

func NormalizeOAuthPlatform(raw string) (string, error) {
	p := strings.ToLower(strings.TrimSpace(raw))
	if p == "" {
		return "anthropic", nil
	}
	switch p {
	case "anthropic", "openai", "gemini", "antigravity":
		return p, nil
	default:
		return "", fmt.Errorf("不支持的平台: %s (可选: anthropic, openai, gemini, antigravity)", raw)
	}
}

type TokenInfo struct {
	AccessToken  string `json:"access_token"`
	TokenType    string `json:"token_type"`
	ExpiresIn    int64  `json:"expires_in"`
	ExpiresAt    int64  `json:"expires_at"`
	RefreshToken string `json:"refresh_token,omitempty"`
	Scope        string `json:"scope,omitempty"`
	OrgUUID      string `json:"org_uuid,omitempty"`
	AccountUUID  string `json:"account_uuid,omitempty"`
	EmailAddress string `json:"email_address,omitempty"`
}

func (g *GatewayClient) login(ctx context.Context) (string, error) {
	if g.email == "" || g.pass == "" {
		return "", errors.New("gateway admin credentials not configured")
	}
	body, _ := json.Marshal(map[string]string{
		"email":    g.email,
		"password": g.pass,
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, g.baseURL+"/api/v1/auth/login", bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := g.http.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode >= 400 {
		return "", fmt.Errorf("gateway login HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	var env apiEnvelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return "", fmt.Errorf("gateway login parse: %w", err)
	}
	var data struct {
		AccessToken string `json:"access_token"`
	}
	if err := json.Unmarshal(env.Data, &data); err != nil || data.AccessToken == "" {
		return "", fmt.Errorf("gateway login missing access_token")
	}
	g.mu.Lock()
	g.token = data.AccessToken
	g.mu.Unlock()
	return data.AccessToken, nil
}

func (g *GatewayClient) getToken(ctx context.Context, forceRefresh bool) (string, error) {
	g.mu.Lock()
	tok := g.token
	g.mu.Unlock()
	if tok != "" && !forceRefresh {
		return tok, nil
	}
	return g.login(ctx)
}

func (g *GatewayClient) doJSON(ctx context.Context, method, path string, in any, out any) error {
	for attempt := 0; attempt < 2; attempt++ {
		tok, err := g.getToken(ctx, attempt > 0)
		if err != nil {
			return err
		}
		var bodyReader io.Reader
		if in != nil {
			b, err := json.Marshal(in)
			if err != nil {
				return err
			}
			bodyReader = bytes.NewReader(b)
		}
		req, err := http.NewRequestWithContext(ctx, method, g.baseURL+path, bodyReader)
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Bearer "+tok)
		if in != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, err := g.http.Do(req)
		if err != nil {
			return err
		}
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
		resp.Body.Close()
		if resp.StatusCode == http.StatusUnauthorized && attempt == 0 {
			continue
		}
		if resp.StatusCode >= 400 {
			var env apiEnvelope
			if json.Unmarshal(raw, &env) == nil && env.Message != "" {
				return fmt.Errorf("gateway %s %s HTTP %d: %s", method, path, resp.StatusCode, env.Message)
			}
			return fmt.Errorf("gateway %s %s HTTP %d: %s", method, path, resp.StatusCode, strings.TrimSpace(string(raw)))
		}
		if out == nil {
			return nil
		}
		var env apiEnvelope
		if err := json.Unmarshal(raw, &env); err != nil {
			return err
		}
		if len(env.Data) == 0 {
			return nil
		}
		return json.Unmarshal(env.Data, out)
	}
	return errors.New("gateway unauthorized after retry")
}

func (g *GatewayClient) Health(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, g.baseURL+"/health", nil)
	if err != nil {
		return err
	}
	resp, err := g.http.Do(req)
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode >= 400 {
		return fmt.Errorf("gateway health HTTP %d", resp.StatusCode)
	}
	return nil
}

func (g *GatewayClient) ListProxies(ctx context.Context) ([]GatewayProxy, error) {
	var out []GatewayProxy
	if err := g.doJSON(ctx, http.MethodGet, "/api/v1/admin/proxies/all", nil, &out); err != nil {
		return nil, err
	}
	return out, nil
}

func (g *GatewayClient) CreateProxy(ctx context.Context, in CreateProxyInput) (*GatewayProxy, error) {
	var out GatewayProxy
	if err := g.doJSON(ctx, http.MethodPost, "/api/v1/admin/proxies", in, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (g *GatewayClient) DeleteProxy(ctx context.Context, proxyID int64) error {
	path := "/api/v1/admin/proxies/" + strconv.FormatInt(proxyID, 10)
	return g.doJSON(ctx, http.MethodDelete, path, nil, nil)
}

func (g *GatewayClient) ListAccounts(ctx context.Context) ([]GatewayAccount, error) {
	var page struct {
		Items []GatewayAccount `json:"items"`
		Total int64            `json:"total"`
	}
	if err := g.doJSON(ctx, http.MethodGet, "/api/v1/admin/accounts?page=1&page_size=200", nil, &page); err != nil {
		return nil, err
	}
	return page.Items, nil
}

func (g *GatewayClient) GenerateClaudeAuthURL(ctx context.Context, proxyID int64) (*GenerateAuthURLResp, error) {
	var out GenerateAuthURLResp
	body := map[string]any{"proxy_id": proxyID}
	if err := g.doJSON(ctx, http.MethodPost, "/api/v1/admin/accounts/generate-auth-url", body, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (g *GatewayClient) ExchangeClaudeCode(ctx context.Context, sessionID, code string, proxyID int64) (*TokenInfo, error) {
	var out TokenInfo
	body := map[string]any{
		"session_id": sessionID,
		"code":       code,
		"proxy_id":   proxyID,
	}
	if err := g.doJSON(ctx, http.MethodPost, "/api/v1/admin/accounts/exchange-code", body, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (g *GatewayClient) createOAuthAccount(ctx context.Context, name, platform string, proxyID int64, creds, extra map[string]any, priority, concurrency int) (*GatewayAccount, error) {
	if priority <= 0 {
		priority = 10
	}
	if concurrency <= 0 {
		concurrency = 2
	}
	reqBody := map[string]any{
		"name":        name,
		"platform":    platform,
		"type":        "oauth",
		"credentials": creds,
		"extra":       extra,
		"proxy_id":    proxyID,
		"concurrency": concurrency,
		"priority":    priority,
	}
	var out GatewayAccount
	if err := g.doJSON(ctx, http.MethodPost, "/api/v1/admin/accounts", reqBody, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (g *GatewayClient) applyOAuthCredentials(ctx context.Context, accountID int64, creds, extra map[string]any) (*GatewayAccount, error) {
	reqBody := map[string]any{
		"type":        "oauth",
		"credentials": creds,
		"extra":       extra,
	}
	var out GatewayAccount
	path := "/api/v1/admin/accounts/" + strconv.FormatInt(accountID, 10) + "/apply-oauth-credentials"
	if err := g.doJSON(ctx, http.MethodPost, path, reqBody, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func buildClaudeOAuthPayload(tok *TokenInfo, maxSessions int, includeDefaults bool) (map[string]any, map[string]any) {
	creds := map[string]any{
		"access_token":                 tok.AccessToken,
		"token_type":                   tok.TokenType,
		"expires_in":                   tok.ExpiresIn,
		"expires_at":                   tok.ExpiresAt,
		"refresh_token":                tok.RefreshToken,
		"scope":                        tok.Scope,
		"account_scheduling_threshold": 90,
	}
	extra := map[string]any{}
	if includeDefaults {
		if maxSessions <= 0 {
			maxSessions = 1
		}
		extra["max_sessions"] = maxSessions
		extra["session_idle_timeout_minutes"] = 5
		extra["enable_tls_fingerprint"] = true
	}
	if tok.OrgUUID != "" {
		extra["org_uuid"] = tok.OrgUUID
	}
	if tok.AccountUUID != "" {
		extra["account_uuid"] = tok.AccountUUID
	}
	if tok.EmailAddress != "" {
		extra["email_address"] = tok.EmailAddress
	}
	return creds, extra
}

func (g *GatewayClient) CreateClaudeOAuthAccount(ctx context.Context, name string, proxyID int64, tok *TokenInfo, maxSessions int, priority, concurrency int) (*GatewayAccount, error) {
	creds, extra := buildClaudeOAuthPayload(tok, maxSessions, true)
	return g.createOAuthAccount(ctx, name, "anthropic", proxyID, creds, extra, priority, concurrency)
}

func (g *GatewayClient) ApplyClaudeOAuthCredentials(ctx context.Context, accountID int64, tok *TokenInfo) (*GatewayAccount, error) {
	creds, extra := buildClaudeOAuthPayload(tok, 0, false)
	return g.applyOAuthCredentials(ctx, accountID, creds, extra)
}

type OpenAITokenInfo struct {
	AccessToken           string `json:"access_token"`
	RefreshToken          string `json:"refresh_token"`
	IDToken               string `json:"id_token,omitempty"`
	ExpiresIn             int64  `json:"expires_in"`
	ExpiresAt             int64  `json:"expires_at"`
	ClientID              string `json:"client_id,omitempty"`
	AuthMode              string `json:"auth_mode,omitempty"`
	Email                 string `json:"email,omitempty"`
	Name                  string `json:"name,omitempty"`
	ChatGPTAccountID      string `json:"chatgpt_account_id,omitempty"`
	ChatGPTUserID         string `json:"chatgpt_user_id,omitempty"`
	ChatGPTAccountFedRAMP bool   `json:"chatgpt_account_is_fedramp,omitempty"`
	OrganizationID        string `json:"organization_id,omitempty"`
	PlanType              string `json:"plan_type,omitempty"`
	SubscriptionExpiresAt string `json:"subscription_expires_at,omitempty"`
	PrivacyMode           string `json:"privacy_mode,omitempty"`
}

func (g *GatewayClient) GenerateOpenAIAuthURL(ctx context.Context, proxyID int64) (*GenerateAuthURLResp, error) {
	var out GenerateAuthURLResp
	body := map[string]any{"proxy_id": proxyID}
	if err := g.doJSON(ctx, http.MethodPost, "/api/v1/admin/openai/generate-auth-url", body, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (g *GatewayClient) ExchangeOpenAICode(ctx context.Context, sessionID, code, state string, proxyID int64) (*OpenAITokenInfo, error) {
	var out OpenAITokenInfo
	body := map[string]any{
		"session_id": sessionID,
		"code":       code,
		"state":      state,
		"proxy_id":   proxyID,
	}
	if err := g.doJSON(ctx, http.MethodPost, "/api/v1/admin/openai/exchange-code", body, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func buildOpenAIOAuthPayload(tok *OpenAITokenInfo, includeDefaults bool) (map[string]any, map[string]any) {
	creds := map[string]any{
		"access_token": tok.AccessToken,
	}
	if tok.ExpiresAt > 0 {
		creds["expires_at"] = time.Unix(tok.ExpiresAt, 0).UTC().Format(time.RFC3339)
	}
	if strings.TrimSpace(tok.RefreshToken) != "" {
		creds["refresh_token"] = tok.RefreshToken
	}
	if tok.IDToken != "" {
		creds["id_token"] = tok.IDToken
	}
	if tok.Email != "" {
		creds["email"] = tok.Email
	}
	if tok.ChatGPTAccountID != "" {
		creds["chatgpt_account_id"] = tok.ChatGPTAccountID
	}
	if tok.ChatGPTUserID != "" {
		creds["chatgpt_user_id"] = tok.ChatGPTUserID
	}
	if tok.OrganizationID != "" {
		creds["organization_id"] = tok.OrganizationID
	}
	if tok.PlanType != "" {
		creds["plan_type"] = tok.PlanType
	}
	if tok.SubscriptionExpiresAt != "" {
		creds["subscription_expires_at"] = tok.SubscriptionExpiresAt
	}
	if strings.TrimSpace(tok.ClientID) != "" {
		creds["client_id"] = strings.TrimSpace(tok.ClientID)
	}
	if tok.ChatGPTAccountFedRAMP {
		creds["chatgpt_account_is_fedramp"] = true
	}

	extra := map[string]any{}
	if includeDefaults {
		extra["enable_tls_fingerprint"] = true
	}
	if tok.Email != "" {
		extra["email"] = tok.Email
	}
	if tok.Name != "" {
		extra["name"] = tok.Name
	}
	if tok.PrivacyMode != "" {
		extra["privacy_mode"] = tok.PrivacyMode
	}
	return creds, extra
}

func (g *GatewayClient) CreateOpenAIOAuthAccount(ctx context.Context, name string, proxyID int64, tok *OpenAITokenInfo, priority, concurrency int) (*GatewayAccount, error) {
	creds, extra := buildOpenAIOAuthPayload(tok, true)
	return g.createOAuthAccount(ctx, name, "openai", proxyID, creds, extra, priority, concurrency)
}

func (g *GatewayClient) ApplyOpenAIOAuthCredentials(ctx context.Context, accountID int64, tok *OpenAITokenInfo) (*GatewayAccount, error) {
	creds, extra := buildOpenAIOAuthPayload(tok, false)
	return g.applyOAuthCredentials(ctx, accountID, creds, extra)
}

type GeminiTokenInfo struct {
	AccessToken  string         `json:"access_token"`
	RefreshToken string         `json:"refresh_token"`
	TokenType    string         `json:"token_type"`
	Scope        string         `json:"scope,omitempty"`
	ExpiresIn    int64          `json:"expires_in"`
	ExpiresAt    int64          `json:"expires_at"`
	ProjectID    string         `json:"project_id,omitempty"`
	OAuthType    string         `json:"oauth_type,omitempty"`
	TierID       string         `json:"tier_id,omitempty"`
	Extra        map[string]any `json:"extra,omitempty"`
}

func (g *GatewayClient) GenerateGeminiAuthURL(ctx context.Context, proxyID int64, oauthType, projectID string) (*GenerateAuthURLResp, error) {
	if strings.TrimSpace(oauthType) == "" {
		oauthType = "google_one"
	}
	body := map[string]any{
		"proxy_id":   proxyID,
		"oauth_type": oauthType,
	}
	if pid := strings.TrimSpace(projectID); pid != "" {
		body["project_id"] = pid
	}
	var out GenerateAuthURLResp
	if err := g.doJSON(ctx, http.MethodPost, "/api/v1/admin/gemini/oauth/auth-url", body, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (g *GatewayClient) ExchangeGeminiCode(ctx context.Context, sessionID, code, state string, proxyID int64, oauthType string) (*GeminiTokenInfo, error) {
	if strings.TrimSpace(oauthType) == "" {
		oauthType = "google_one"
	}
	body := map[string]any{
		"session_id": sessionID,
		"state":      state,
		"code":       code,
		"proxy_id":   proxyID,
		"oauth_type": oauthType,
	}
	var out GeminiTokenInfo
	if err := g.doJSON(ctx, http.MethodPost, "/api/v1/admin/gemini/oauth/exchange-code", body, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func buildGeminiOAuthPayload(tok *GeminiTokenInfo) (map[string]any, map[string]any) {
	creds := map[string]any{
		"access_token": tok.AccessToken,
	}
	if tok.ExpiresAt > 0 {
		creds["expires_at"] = strconv.FormatInt(tok.ExpiresAt, 10)
	}
	if strings.TrimSpace(tok.RefreshToken) != "" {
		creds["refresh_token"] = tok.RefreshToken
	}
	if tok.TokenType != "" {
		creds["token_type"] = tok.TokenType
	}
	if tok.Scope != "" {
		creds["scope"] = tok.Scope
	}
	if tok.ProjectID != "" {
		creds["project_id"] = tok.ProjectID
	}
	if tok.OAuthType != "" {
		creds["oauth_type"] = tok.OAuthType
	}
	if tok.TierID != "" {
		creds["tier_id"] = tok.TierID
	}
	extra := map[string]any{}
	for k, v := range tok.Extra {
		extra[k] = v
	}
	return creds, extra
}

func (g *GatewayClient) CreateGeminiOAuthAccount(ctx context.Context, name string, proxyID int64, tok *GeminiTokenInfo, priority, concurrency int) (*GatewayAccount, error) {
	creds, extra := buildGeminiOAuthPayload(tok)
	return g.createOAuthAccount(ctx, name, "gemini", proxyID, creds, extra, priority, concurrency)
}

func (g *GatewayClient) ApplyGeminiOAuthCredentials(ctx context.Context, accountID int64, tok *GeminiTokenInfo) (*GatewayAccount, error) {
	creds, extra := buildGeminiOAuthPayload(tok)
	return g.applyOAuthCredentials(ctx, accountID, creds, extra)
}

type AntigravityTokenInfo struct {
	AccessToken  string `json:"access_token"`
	RefreshToken string `json:"refresh_token"`
	TokenType    string `json:"token_type"`
	ExpiresIn    int64  `json:"expires_in"`
	ExpiresAt    int64  `json:"expires_at"`
	Email        string `json:"email,omitempty"`
	ProjectID    string `json:"project_id,omitempty"`
	PlanType     string `json:"plan_type,omitempty"`
}

func (g *GatewayClient) GenerateAntigravityAuthURL(ctx context.Context, proxyID int64) (*GenerateAuthURLResp, error) {
	var out GenerateAuthURLResp
	body := map[string]any{"proxy_id": proxyID}
	if err := g.doJSON(ctx, http.MethodPost, "/api/v1/admin/antigravity/oauth/auth-url", body, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (g *GatewayClient) ExchangeAntigravityCode(ctx context.Context, sessionID, code, state string, proxyID int64) (*AntigravityTokenInfo, error) {
	var out AntigravityTokenInfo
	body := map[string]any{
		"session_id": sessionID,
		"state":      state,
		"code":       code,
		"proxy_id":   proxyID,
	}
	if err := g.doJSON(ctx, http.MethodPost, "/api/v1/admin/antigravity/oauth/exchange-code", body, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (g *GatewayClient) GetAntigravityDefaultModelMapping(ctx context.Context) map[string]string {
	var out map[string]string
	if err := g.doJSON(ctx, http.MethodGet, "/api/v1/admin/accounts/antigravity/default-model-mapping", nil, &out); err != nil {
		return nil
	}
	return out
}

func buildAntigravityOAuthPayload(tok *AntigravityTokenInfo, projectIDOverride string, includeDefaults bool) (map[string]any, map[string]any) {
	creds := map[string]any{
		"access_token": tok.AccessToken,
	}
	if tok.ExpiresAt > 0 {
		creds["expires_at"] = strconv.FormatInt(tok.ExpiresAt, 10)
	}
	if strings.TrimSpace(tok.RefreshToken) != "" {
		creds["refresh_token"] = tok.RefreshToken
	}
	if tok.TokenType != "" {
		creds["token_type"] = tok.TokenType
	}
	if tok.Email != "" {
		creds["email"] = tok.Email
	}
	projectID := strings.TrimSpace(projectIDOverride)
	if projectID == "" {
		projectID = strings.TrimSpace(tok.ProjectID)
	}
	if projectID != "" {
		creds["project_id"] = projectID
	}
	if tok.PlanType != "" {
		creds["plan_type"] = tok.PlanType
	}
	extra := map[string]any{}
	if includeDefaults {
		extra["enable_tls_fingerprint"] = true
	}
	if tok.Email != "" {
		extra["email"] = tok.Email
	}
	return creds, extra
}

func (g *GatewayClient) CreateAntigravityOAuthAccount(ctx context.Context, name string, proxyID int64, tok *AntigravityTokenInfo, projectIDOverride string, priority, concurrency int) (*GatewayAccount, error) {
	creds, extra := buildAntigravityOAuthPayload(tok, projectIDOverride, true)
	if mapping := g.GetAntigravityDefaultModelMapping(ctx); len(mapping) > 0 {
		creds["model_mapping"] = mapping
	}
	return g.createOAuthAccount(ctx, name, "antigravity", proxyID, creds, extra, priority, concurrency)
}

func (g *GatewayClient) ApplyAntigravityOAuthCredentials(ctx context.Context, accountID int64, tok *AntigravityTokenInfo, projectIDOverride string) (*GatewayAccount, error) {
	creds, extra := buildAntigravityOAuthPayload(tok, projectIDOverride, false)
	return g.applyOAuthCredentials(ctx, accountID, creds, extra)
}

func ExtractOAuthState(authURL string) string {
	u, err := url.Parse(authURL)
	if err != nil {
		return ""
	}
	return strings.TrimSpace(u.Query().Get("state"))
}
