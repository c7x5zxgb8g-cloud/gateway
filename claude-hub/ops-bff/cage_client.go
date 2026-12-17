package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"
)

var desktopIDPattern = regexp.MustCompile(`^[a-f0-9]{24}$`)

type CageClient struct {
	profileDir       string
	cageBin          string
	guestAddon       string
	cagePasswordFile string
	http             *http.Client
	mu               sync.Mutex
	port             int
	controlToken     string
	cookies          *cookiejar.Jar
}

type cageControlRecord struct {
	Port       int             `json:"port"`
	Token      string          `json:"token"`
	PID        int             `json:"pid"`
	Controller json.RawMessage `json:"controller"`
}

type CageAccountStatus struct {
	Configured        bool   `json:"configured"`
	Exists            bool   `json:"exists"`
	Unlocked          bool   `json:"unlocked"`
	Username          string `json:"username,omitempty"`
	BackgroundRunning bool   `json:"background_running,omitempty"`
}

type CageJobStatus struct {
	ID      string `json:"id"`
	Kind    string `json:"kind"`
	Message string `json:"message"`
	Running bool   `json:"running"`
}

type CageRuntimeStatus struct {
	Ready         bool           `json:"ready"`
	VMRunning     bool           `json:"vm_running"`
	NetworkOpen   *bool          `json:"network_open,omitempty"`
	NetworkPaused bool           `json:"network_paused"`
	Job           *CageJobStatus `json:"job,omitempty"`
}

type CageDesktopEntry struct {
	ID             string `json:"id"`
	AccountID      string `json:"account_id"`
	Number         uint32 `json:"number"`
	Label          string `json:"label"`
	Dedicated      bool   `json:"dedicated"`
	BrowserProfile bool   `json:"browser_profile"`
	AccountBound   bool   `json:"account_bound"`
	ProxyNodeID    string `json:"proxy_node_id"`
	Running        bool   `json:"running"`
	BrowserOnly    bool   `json:"browser_only"`
}

func NewCageClient(profileDir, cageBin, guestAddonDir, cagePasswordFile string) *CageClient {
	jar, _ := cookiejar.New(nil)
	return &CageClient{
		profileDir:       profileDir,
		cageBin:          cageBin,
		guestAddon:       guestAddonDir,
		cagePasswordFile: cagePasswordFile,
		cookies:          jar,
		http: &http.Client{
			Timeout: 120 * time.Second,
			Jar:     jar,
		},
	}
}

func (c *CageClient) readControlLocked() (cageControlRecord, error) {
	raw, err := os.ReadFile(filepath.Join(c.profileDir, "control.json"))
	if err != nil {
		return cageControlRecord{}, fmt.Errorf("read cage control.json: %w", err)
	}
	var rec cageControlRecord
	if err := json.Unmarshal(raw, &rec); err != nil {
		return cageControlRecord{}, err
	}
	if rec.Port <= 0 || rec.Token == "" {
		return cageControlRecord{}, errors.New("cage control.json missing port or token")
	}
	return rec, nil
}

func (c *CageClient) ensureSession(ctx context.Context, force bool) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	rec, err := c.readControlLocked()
	if err != nil {
		return 0, err
	}
	if !force && c.port == rec.Port && c.controlToken == rec.Token {
		u, _ := url.Parse(fmt.Sprintf("http://127.0.0.1:%d/", rec.Port))
		if len(c.cookies.Cookies(u)) > 0 {
			return rec.Port, nil
		}
	}

	jar, _ := cookiejar.New(nil)
	client := &http.Client{Timeout: 20 * time.Second, Jar: jar}
	origin := fmt.Sprintf("http://localhost:%d", rec.Port)
	hostHeader := fmt.Sprintf("localhost:%d", rec.Port)

	// Step 1: exchange control token for a scoped launch ticket
	launchBody, _ := json.Marshal(map[string]any{
		"token":          rec.Token,
		"remote_desktop": true,
	})
	req1, err := http.NewRequestWithContext(ctx, http.MethodPost, fmt.Sprintf("http://127.0.0.1:%d/api/launch", rec.Port), bytes.NewReader(launchBody))
	if err != nil {
		return 0, err
	}
	req1.Host = hostHeader
	req1.Header.Set("Origin", origin)
	req1.Header.Set("Content-Type", "application/json")
	resp1, err := client.Do(req1)
	if err != nil {
		return 0, fmt.Errorf("cage /api/launch: %w", err)
	}
	raw1, _ := io.ReadAll(io.LimitReader(resp1.Body, 1<<20))
	resp1.Body.Close()
	if resp1.StatusCode >= 400 {
		return 0, fmt.Errorf("cage /api/launch HTTP %d: %s", resp1.StatusCode, strings.TrimSpace(string(raw1)))
	}
	var launchResp struct {
		URL string `json:"url"`
	}
	if err := json.Unmarshal(raw1, &launchResp); err != nil {
		return 0, err
	}
	u, err := url.Parse(launchResp.URL)
	if err != nil || u.Fragment == "" {
		return 0, errors.New("cage launch url missing ticket fragment")
	}

	// Step 2: exchange ticket fragment for cage_session cookie
	sessBody, _ := json.Marshal(map[string]string{"token": u.Fragment})
	req2, err := http.NewRequestWithContext(ctx, http.MethodPost, fmt.Sprintf("http://127.0.0.1:%d/api/session", rec.Port), bytes.NewReader(sessBody))
	if err != nil {
		return 0, err
	}
	req2.Host = hostHeader
	req2.Header.Set("Origin", origin)
	req2.Header.Set("Content-Type", "application/json")
	resp2, err := client.Do(req2)
	if err != nil {
		return 0, fmt.Errorf("cage /api/session: %w", err)
	}
	raw2, _ := io.ReadAll(io.LimitReader(resp2.Body, 1<<20))
	resp2.Body.Close()
	if resp2.StatusCode >= 400 {
		return 0, fmt.Errorf("cage /api/session HTTP %d: %s", resp2.StatusCode, strings.TrimSpace(string(raw2)))
	}

	c.port = rec.Port
	c.controlToken = rec.Token
	c.cookies = jar
	c.http.Jar = jar
	return rec.Port, nil
}

func (c *CageClient) SessionDetails(ctx context.Context) (int, []*http.Cookie, error) {
	port, err := c.ensureSession(ctx, false)
	if err != nil {
		return 0, nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	u, _ := url.Parse(fmt.Sprintf("http://127.0.0.1:%d/", port))
	return port, c.cookies.Cookies(u), nil
}

func (c *CageClient) DoJSON(ctx context.Context, method, path string, in any, out any) error {
	for attempt := 0; attempt < 2; attempt++ {
		port, err := c.ensureSession(ctx, attempt > 0)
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
		target := fmt.Sprintf("http://127.0.0.1:%d%s", port, path)
		req, err := http.NewRequestWithContext(ctx, method, target, bodyReader)
		if err != nil {
			return err
		}
		req.Host = fmt.Sprintf("localhost:%d", port)
		req.Header.Set("Origin", fmt.Sprintf("http://localhost:%d", port))
		if in != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, err := c.http.Do(req)
		if err != nil {
			return err
		}
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
		resp.Body.Close()
		if resp.StatusCode == http.StatusUnauthorized && attempt == 0 {
			continue
		}
		if resp.StatusCode >= 400 {
			return fmt.Errorf("cage %s %s HTTP %d: %s", method, path, resp.StatusCode, strings.TrimSpace(string(raw)))
		}
		if out != nil && len(bytes.TrimSpace(raw)) > 0 {
			return json.Unmarshal(raw, out)
		}
		return nil
	}
	return errors.New("cage session failed after retry")
}

func (c *CageClient) AccountStatus(ctx context.Context) (*CageAccountStatus, error) {
	var out CageAccountStatus
	if err := c.DoJSON(ctx, http.MethodGet, "/api/account", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *CageClient) Unlock(ctx context.Context, password string) error {
	return c.DoJSON(ctx, http.MethodPost, "/api/account/unlock", map[string]string{"password": password}, nil)
}

func (c *CageClient) RuntimeStatus(ctx context.Context) (*CageRuntimeStatus, error) {
	var out CageRuntimeStatus
	if err := c.DoJSON(ctx, http.MethodGet, "/api/status?view=runtime", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *CageClient) AutoUnlockConfigured() bool {
	return strings.TrimSpace(c.cagePasswordFile) != ""
}

func (c *CageClient) EnsureUnlocked(ctx context.Context) error {
	acc, err := c.AccountStatus(ctx)
	if err != nil {
		return err
	}
	if acc.Unlocked {
		return nil
	}
	if !c.AutoUnlockConfigured() {
		return errors.New("Cage 已锁定，请在 ops-bff 配置 CAGE_PASSWORD_FILE 或手动解锁")
	}
	raw, err := os.ReadFile(strings.TrimSpace(c.cagePasswordFile))
	if err != nil {
		return fmt.Errorf("read CAGE_PASSWORD_FILE: %w", err)
	}
	pw := strings.TrimSpace(string(raw))
	if pw == "" {
		return errors.New("CAGE_PASSWORD_FILE 内容为空")
	}
	return c.Unlock(ctx, pw)
}

func (c *CageClient) StartVM(ctx context.Context) error {
	return c.DoJSON(ctx, http.MethodPost, "/api/start", map[string]any{}, nil)
}

func (c *CageClient) ReleaseInitializationIfNeeded(ctx context.Context) {
	statusCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(statusCtx, c.cageBin, "agent", "call", "initialization.status")
	cmd.Env = append(os.Environ(), "CLAUDE_CAGE_CONFIG="+filepath.Join(c.profileDir, "config.json"))
	out, err := cmd.CombinedOutput()
	if err == nil {
		var parsed struct {
			Data struct {
				Required bool `json:"required"`
				Prepared bool `json:"prepared"`
			} `json:"data"`
		}
		if json.Unmarshal(out, &parsed) == nil && parsed.Data.Required && !parsed.Data.Prepared {
			relCtx, relCancel := context.WithTimeout(ctx, 15*time.Second)
			defer relCancel()
			relCmd := exec.CommandContext(relCtx, c.cageBin, "agent", "call", "initialization.set", "--input", "-")
			relCmd.Env = append(os.Environ(), "CLAUDE_CAGE_CONFIG="+filepath.Join(c.profileDir, "config.json"))
			relCmd.Stdin = strings.NewReader(`{"action":"release"}`)
			if relOut, relErr := relCmd.CombinedOutput(); relErr != nil {
				log.Printf("cage initialization.set release ignored: %v (%s)", relErr, strings.TrimSpace(string(relOut)))
			}
		}
		return
	}
	// Fallback to HTTP endpoint when cage CLI is unavailable (e.g. unit test mocks)
	var envInit struct {
		Required bool `json:"required"`
		Prepared bool `json:"prepared"`
	}
	if err := c.DoJSON(ctx, http.MethodGet, "/api/environment/initialization", nil, &envInit); err == nil {
		if envInit.Required && !envInit.Prepared {
			_ = c.DoJSON(ctx, http.MethodPost, "/api/environment/initialization", map[string]string{"action": "release"}, nil)
		}
	}
}

func (c *CageClient) EnsureVMReady(ctx context.Context, onProgress func(string)) error {
	var rt *CageRuntimeStatus
	var err error
	for waitIdx := 0; waitIdx < 30; waitIdx++ {
		rt, err = c.RuntimeStatus(ctx)
		if err != nil {
			return err
		}
		if rt.Job == nil || !rt.Job.Running || rt.Job.Kind == "start" {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}

	if rt.Ready && (rt.Job == nil || !rt.Job.Running) {
		return nil
	}

	var lastMsg string
	if rt.Job != nil && rt.Job.Message != "" && (rt.Job.Kind == "" || rt.Job.Kind == "start") {
		lastMsg = rt.Job.Message
		if onProgress != nil {
			onProgress("Debian 13 VM: " + rt.Job.Message)
		}
	}

	if !rt.VMRunning && (rt.Job == nil || !rt.Job.Running || rt.Job.Kind != "start") {
		c.ReleaseInitializationIfNeeded(ctx)
		if err := c.StartVM(ctx); err != nil {
			if strings.Contains(err.Error(), "HTTP 409") {
				time.Sleep(800 * time.Millisecond)
				if err2 := c.StartVM(ctx); err2 != nil {
					return err2
				}
			} else {
				return err
			}
		}
	}

	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()

	idlePolls := 0
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			rt, err = c.RuntimeStatus(ctx)
			if err != nil {
				return err
			}
			if rt.Ready && (rt.Job == nil || !rt.Job.Running) {
				return nil
			}
			if rt.Job != nil && rt.Job.Message != "" && (rt.Job.Kind == "" || rt.Job.Kind == "start") {
				lastMsg = rt.Job.Message
				if onProgress != nil {
					onProgress("Debian 13 VM: " + rt.Job.Message)
				}
			}
			if !rt.VMRunning && (rt.Job == nil || !rt.Job.Running) {
				idlePolls++
				if idlePolls >= 3 {
					if lastMsg != "" {
						return fmt.Errorf("Debian 13 VM 未就绪: %s", lastMsg)
					}
					return errors.New("Debian 13 VM 未就绪")
				}
			} else {
				idlePolls = 0
			}
		}
	}
}

func (c *CageClient) StopVM(ctx context.Context) error {
	return c.DoJSON(ctx, http.MethodPost, "/api/stop", map[string]any{}, nil)
}

func (c *CageClient) ListDesktopInstances(ctx context.Context) ([]CageDesktopEntry, error) {
	var resp struct {
		Instances []CageDesktopEntry `json:"instances"`
	}
	if err := c.DoJSON(ctx, http.MethodGet, "/api/desktop-instances", nil, &resp); err != nil {
		return nil, err
	}
	return resp.Instances, nil
}

func (c *CageClient) CreateAccountBrowser(ctx context.Context, label, proxyNodeID string) (*CageDesktopEntry, error) {
	var out CageDesktopEntry
	body := map[string]string{
		"label":         label,
		"proxy_node_id": proxyNodeID,
	}
	if err := c.DoJSON(ctx, http.MethodPost, "/api/claude-account-browsers", body, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *CageClient) UpdateAccountLabel(ctx context.Context, accountID, label string) error {
	body := map[string]any{
		"action": "update",
		"id":     accountID,
		"label":  label,
	}
	return c.DoJSON(ctx, http.MethodPost, "/api/claude-accounts", body, nil)
}

func (c *CageClient) StartAccountBrowser(ctx context.Context, desktopID string) error {
	if !desktopIDPattern.MatchString(desktopID) {
		return errors.New("invalid desktop ID")
	}
	if err := c.DoJSON(ctx, http.MethodPost, "/api/desktop-instances/"+desktopID+"/browser", map[string]any{}, nil); err != nil {
		return err
	}
	doneIdle := 0
	for i := 0; i < 40; i++ {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
		instances, err := c.ListDesktopInstances(ctx)
		if err == nil {
			for _, inst := range instances {
				if inst.ID == desktopID && inst.Running {
					return nil
				}
			}
		}
		rt, rerr := c.RuntimeStatus(ctx)
		if rerr == nil && rt.Job != nil && rt.Job.Kind == "desktop-instance-browser" && !rt.Job.Running {
			doneIdle++
			if doneIdle >= 3 {
				msg := strings.TrimSpace(rt.Job.Message)
				if msg == "" {
					msg = "隔离浏览器未能完成启动"
				}
				return fmt.Errorf("隔离浏览器启动失败: %s", msg)
			}
		} else {
			doneIdle = 0
		}
	}
	return errors.New("等待隔离浏览器就绪超时")
}

func (c *CageClient) StopAccountBrowser(ctx context.Context, desktopID string) error {
	if !desktopIDPattern.MatchString(desktopID) {
		return errors.New("invalid desktop ID")
	}
	return c.DoJSON(ctx, http.MethodPost, "/api/desktop-instances/"+desktopID+"/stop", map[string]any{}, nil)
}

func (c *CageClient) RunInVM(ctx context.Context, stdinText string, args ...string) (string, error) {
	cmdArgs := append([]string{"run", "--"}, args...)
	cmd := exec.CommandContext(ctx, c.cageBin, cmdArgs...)
	cmd.Env = append(os.Environ(), "CLAUDE_CAGE_CONFIG="+filepath.Join(c.profileDir, "config.json"))
	if stdinText != "" {
		cmd.Stdin = strings.NewReader(stdinText)
	}
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	if err := cmd.Run(); err != nil {
		return outBuf.String(), fmt.Errorf("%w: %s", err, strings.TrimSpace(errBuf.String()))
	}
	return outBuf.String(), nil
}

func (c *CageClient) PushAuthURL(ctx context.Context, desktopID, authURL string) error {
	if !desktopIDPattern.MatchString(desktopID) {
		return errors.New("invalid desktop ID")
	}
	_, err := c.RunInVM(ctx, authURL, "/usr/local/lib/desktop-auth-browser.py", "--account-id", desktopID, "--stdin")
	return err
}

type OAuthCallbackPayload struct {
	Code  string `json:"code"`
	State string `json:"state"`
	URL   string `json:"url"`
	TS    int64  `json:"ts"`
}

func (c *CageClient) ConsumeOAuthCallback(ctx context.Context, desktopID string) (*OAuthCallbackPayload, error) {
	if !desktopIDPattern.MatchString(desktopID) {
		return nil, errors.New("invalid desktop ID")
	}
	script := fmt.Sprintf(
		`f="/run/desktop-%s/oauth-callback.json"; if [ -f "$f" ] || sudo -n test -f "$f" 2>/dev/null; then (cat "$f" 2>/dev/null || sudo -n cat "$f"); (rm -f "$f" 2>/dev/null || sudo -n rm -f "$f"); fi`,
		desktopID,
	)
	out, err := c.RunInVM(ctx, "", "sh", "-c", script)
	if err != nil {
		return nil, err
	}
	trimmed := strings.TrimSpace(out)
	if trimmed == "" {
		return nil, nil
	}
	var payload OAuthCallbackPayload
	if err := json.Unmarshal([]byte(trimmed), &payload); err != nil {
		return nil, err
	}
	return &payload, nil
}

func (c *CageClient) IsGuestAddonInstalled(ctx context.Context) bool {
	_, err := c.RunInVM(ctx, "", "sh", "-c", `command -v gnome-keyring-daemon >/dev/null 2>&1 && command -v gdbus >/dev/null 2>&1 && test -f /usr/local/lib/cage-oauth-bridge.py && test -f /usr/local/share/cage-oauth-capture/captured.html && grep -q '"2.0.0"' /usr/local/share/cage-oauth-capture/manifest.json && grep -q cage-oauth-capture /usr/local/lib/desktop-auth-browser.py`)
	return err == nil
}

func (c *CageClient) EnsureGuestAddonInstalled(ctx context.Context) error {
	if c.IsGuestAddonInstalled(ctx) {
		return nil
	}
	_, err := c.InstallGuestAddon(ctx)
	return err
}

func (c *CageClient) InstallGuestAddon(ctx context.Context) (string, error) {
	if c.guestAddon == "" {
		return "", errors.New("guest addon dir not configured")
	}
	// Copy files into VM /tmp/cage-addon via tar-over-stdin through `claude-cage run`, then run installer.
	tarCmd := exec.CommandContext(ctx, "tar", "-C", c.guestAddon, "-cf", "-", ".")
	tarBytes, err := tarCmd.Output()
	if err != nil {
		return "", fmt.Errorf("pack cage-addon: %w", err)
	}
	cmd := exec.CommandContext(ctx, c.cageBin, "run", "--", "sh", "-c",
		"rm -rf /tmp/cage-addon && mkdir -p /tmp/cage-addon && tar -C /tmp/cage-addon -xf - && bash /tmp/cage-addon/install-guest-addon.sh && rm -rf /tmp/cage-addon")
	cmd.Env = append(os.Environ(), "CLAUDE_CAGE_CONFIG="+filepath.Join(c.profileDir, "config.json"))
	cmd.Stdin = bytes.NewReader(tarBytes)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return string(out), fmt.Errorf("install guest addon: %w (%s)", err, strings.TrimSpace(string(out)))
	}
	return string(out), nil
}
