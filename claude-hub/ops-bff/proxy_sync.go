package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"gopkg.in/yaml.v3"
)

const proxySourceName = "sub2api-pool"

type BoundAccountRef struct {
	ID       int64  `json:"id"`
	Name     string `json:"name"`
	Platform string `json:"platform"`
}

type SyncedProxy struct {
	GatewayProxyID int64             `json:"gateway_proxy_id"`
	Name           string            `json:"name"`
	Protocol       string            `json:"protocol"`
	Host           string            `json:"host"`
	Port           int               `json:"port"`
	CageNodeID     string            `json:"cage_node_id"`
	CageNodeName   string            `json:"cage_node_name"`
	BoundAccountID *int64            `json:"bound_account_id,omitempty"`
	BoundEmail     string            `json:"bound_email,omitempty"`
	BoundAccounts  []BoundAccountRef `json:"bound_accounts,omitempty"`
}

func (sp *SyncedProxy) BoundForPlatform(platform string) *BoundAccountRef {
	if sp == nil {
		return nil
	}
	for i := range sp.BoundAccounts {
		if sp.BoundAccounts[i].Platform == platform {
			return &sp.BoundAccounts[i]
		}
	}
	return nil
}

type PersistedState struct {
	ProxySourceID string            `json:"proxy_source_id"`
	AccountMap    map[int64]string  `json:"account_desktop_map,omitempty"`
	LastSyncAt    int64             `json:"last_sync_at,omitempty"`
}

type ProxySyncer struct {
	gateway *GatewayClient
	cage    *CageClient
	dataDir string

	mu    sync.Mutex
	state PersistedState
}

func NewProxySyncer(gw *GatewayClient, cage *CageClient, dataDir string) *ProxySyncer {
	ps := &ProxySyncer{
		gateway: gw,
		cage:    cage,
		dataDir: dataDir,
		state: PersistedState{
			AccountMap: map[int64]string{},
		},
	}
	ps.loadState()
	return ps
}

func (p *ProxySyncer) statePath() string {
	return filepath.Join(p.dataDir, "state.json")
}

func (p *ProxySyncer) loadState() {
	raw, err := os.ReadFile(p.statePath())
	if err != nil {
		return
	}
	var st PersistedState
	if json.Unmarshal(raw, &st) == nil {
		if st.AccountMap == nil {
			st.AccountMap = map[int64]string{}
		}
		p.state = st
	}
}

func (p *ProxySyncer) saveStateLocked() error {
	if err := os.MkdirAll(p.dataDir, 0o700); err != nil {
		return err
	}
	b, err := json.MarshalIndent(p.state, "", "  ")
	if err != nil {
		return err
	}
	tmp := p.statePath() + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, p.statePath())
}

func ComputeCageNodeID(sourceID, nodeName string) string {
	sum := sha256.Sum256([]byte(sourceID + "\x00" + nodeName))
	return hex.EncodeToString(sum[:12])
}

func CageNodeName(proxyID int64) string {
	return fmt.Sprintf("s2a-proxy-%d", proxyID)
}

func RenderMihomoYAML(proxies []GatewayProxy) (string, []GatewayProxy, error) {
	var valid []GatewayProxy
	nodes := make([]map[string]any, 0, len(proxies))
	names := make([]string, 0, len(proxies))

	for _, pr := range proxies {
		if strings.ToLower(pr.Status) != "active" {
			continue
		}
		proto := strings.ToLower(strings.TrimSpace(pr.Protocol))
		var mihomoType string
		switch proto {
		case "socks5", "socks5h":
			mihomoType = "socks5"
		case "http", "https":
			mihomoType = "http"
		default:
			continue
		}
		nodeName := CageNodeName(pr.ID)
		node := map[string]any{
			"name":   nodeName,
			"type":   mihomoType,
			"server": pr.Host,
			"port":   pr.Port,
			"udp":    false,
		}
		if proto == "https" {
			node["tls"] = true
		}
		if pr.Username != "" {
			node["username"] = pr.Username
			node["password"] = pr.Password
		}
		nodes = append(nodes, node)
		names = append(names, nodeName)
		valid = append(valid, pr)
	}

	if len(nodes) == 0 {
		return "", nil, errors.New("no active socks5/http proxies found in gateway")
	}

	doc := map[string]any{
		"proxies": nodes,
		"proxy-groups": []map[string]any{
			{
				"name":    "sub2api-pool",
				"type":    "select",
				"proxies": names,
			},
		},
	}
	b, err := yaml.Marshal(doc)
	if err != nil {
		return "", nil, err
	}
	return string(b), valid, nil
}

type cageProxyNode struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

type cageProxyStatus struct {
	Selected string `json:"selected"`
	Sources  []struct {
		ID    string          `json:"id"`
		Name  string          `json:"name"`
		Nodes []cageProxyNode `json:"nodes"`
	} `json:"sources"`
	Nodes []cageProxyNode `json:"nodes"`
}

func (p *ProxySyncer) fetchPoolState(ctx context.Context) (sourceID, selected string, nodeByName map[string]string, err error) {
	var st cageProxyStatus
	if err = p.cage.DoJSON(ctx, http.MethodGet, "/api/proxy", nil, &st); err != nil {
		return "", "", nil, err
	}
	selected = st.Selected
	nodeByName = make(map[string]string)
	for _, s := range st.Sources {
		if s.Name == proxySourceName {
			sourceID = s.ID
			for _, n := range s.Nodes {
				if n.Name != "" && n.ID != "" {
					nodeByName[n.Name] = n.ID
				}
			}
			break
		}
	}
	for _, n := range st.Nodes {
		if n.Name != "" && n.ID != "" {
			if _, exists := nodeByName[n.Name]; !exists {
				nodeByName[n.Name] = n.ID
			}
		}
	}
	return sourceID, selected, nodeByName, nil
}

func (p *ProxySyncer) findExistingSourceID(ctx context.Context) (string, error) {
	id, _, _, err := p.fetchPoolState(ctx)
	return id, err
}

func (p *ProxySyncer) Sync(ctx context.Context) ([]SyncedProxy, error) {
	proxies, err := p.gateway.ListProxies(ctx)
	if err != nil {
		return nil, err
	}
	accounts, err := p.gateway.ListAccounts(ctx)
	if err != nil {
		return nil, err
	}

	yml, valid, err := RenderMihomoYAML(proxies)
	if err != nil {
		return nil, err
	}

	// Always verify live Cage sources instead of blindly trusting state.json
	sourceID, _, _, err := p.fetchPoolState(ctx)
	if err != nil {
		return nil, fmt.Errorf("query cage proxies: %w", err)
	}

	if sourceID == "" {
		importBody := map[string]any{
			"name":           proxySourceName,
			"content":        yml,
			"interval_hours": 0,
		}
		var res struct {
			Source struct {
				ID string `json:"id"`
			} `json:"source"`
			ID string `json:"id"`
		}
		err = p.cage.DoJSON(ctx, http.MethodPost, "/api/proxy/import", importBody, &res)
		if err != nil && strings.Contains(err.Error(), "HTTP 409") {
			time.Sleep(600 * time.Millisecond)
			err = p.cage.DoJSON(ctx, http.MethodPost, "/api/proxy/import", importBody, &res)
		}
		if err != nil {
			return nil, fmt.Errorf("cage proxy import: %w", err)
		}
		sourceID = res.Source.ID
		if sourceID == "" {
			sourceID = res.ID
		}
	} else {
		refreshBody := map[string]any{
			"id":      sourceID,
			"content": yml,
		}
		err = p.cage.DoJSON(ctx, http.MethodPost, "/api/proxy/refresh", refreshBody, nil)
		if err != nil && strings.Contains(err.Error(), "HTTP 409") {
			time.Sleep(600 * time.Millisecond)
			err = p.cage.DoJSON(ctx, http.MethodPost, "/api/proxy/refresh", refreshBody, nil)
		}
		if err != nil {
			return nil, fmt.Errorf("cage proxy refresh: %w", err)
		}
	}

	var selected string
	var nodeByName map[string]string
	for i := 0; i < 20; i++ {
		if i > 0 {
			time.Sleep(300 * time.Millisecond)
		}
		sid, sel, nodes, ferr := p.fetchPoolState(ctx)
		if ferr != nil {
			continue
		}
		if sid != "" {
			sourceID = sid
		}
		selected = sel
		nodeByName = nodes
		if sourceID != "" && len(nodeByName) >= len(valid) {
			allPresent := true
			for _, pr := range valid {
				if nodeByName[CageNodeName(pr.ID)] == "" {
					allPresent = false
					break
				}
			}
			if allPresent {
				break
			}
		}
	}

	if sourceID == "" {
		return nil, errors.New("could not determine cage proxy source id")
	}

	p.mu.Lock()
	p.state.ProxySourceID = sourceID
	p.state.LastSyncAt = time.Now().Unix()
	_ = p.saveStateLocked()
	p.mu.Unlock()

	boundByProxy := map[int64][]BoundAccountRef{}
	for _, acc := range accounts {
		if acc.ProxyID == nil || acc.Type != "oauth" || strings.ToLower(acc.Status) == "disabled" {
			continue
		}
		if _, err := NormalizeOAuthPlatform(acc.Platform); err != nil {
			continue
		}
		boundByProxy[*acc.ProxyID] = append(boundByProxy[*acc.ProxyID], BoundAccountRef{
			ID:       acc.ID,
			Name:     acc.Name,
			Platform: strings.ToLower(strings.TrimSpace(acc.Platform)),
		})
	}

	out := make([]SyncedProxy, 0, len(valid))
	for _, pr := range valid {
		name := CageNodeName(pr.ID)
		nodeID := nodeByName[name]
		if nodeID == "" {
			nodeID = ComputeCageNodeID(sourceID, name)
		}
		sp := SyncedProxy{
			GatewayProxyID: pr.ID,
			Name:           pr.Name,
			Protocol:       pr.Protocol,
			Host:           pr.Host,
			Port:           pr.Port,
			CageNodeName:   name,
			CageNodeID:     nodeID,
		}
		if refs := boundByProxy[pr.ID]; len(refs) > 0 {
			sp.BoundAccounts = refs
			id := refs[0].ID
			sp.BoundAccountID = &id
			sp.BoundEmail = refs[0].Name
		}
		out = append(out, sp)
	}
	if len(out) > 0 {
		validIDs := make(map[string]bool, len(out))
		for _, item := range out {
			validIDs[item.CageNodeID] = true
		}
		if selected == "" || !validIDs[selected] {
			selBody := map[string]any{"node_id": out[0].CageNodeID}
			if err := p.cage.DoJSON(ctx, http.MethodPost, "/api/proxy/select", selBody, nil); err != nil {
				time.Sleep(600 * time.Millisecond)
				if err2 := p.cage.DoJSON(ctx, http.MethodPost, "/api/proxy/select", selBody, nil); err2 != nil {
					log.Printf("select initial cage proxy node %s: %v", out[0].CageNodeID, err2)
				} else {
					time.Sleep(500 * time.Millisecond)
				}
			} else {
				time.Sleep(500 * time.Millisecond)
			}
		}
	}
	return out, nil
}

func (p *ProxySyncer) BindDesktop(accountID int64, desktopID string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.state.AccountMap == nil {
		p.state.AccountMap = map[int64]string{}
	}
	p.state.AccountMap[accountID] = desktopID
	_ = p.saveStateLocked()
}

func (p *ProxySyncer) GetDesktopForAccount(accountID int64) string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.state.AccountMap[accountID]
}

func (p *ProxySyncer) IsDesktopClaimedByOtherAccount(desktopID string, accountID int64) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	for accID, did := range p.state.AccountMap {
		if did == desktopID && accID != accountID {
			return true
		}
	}
	return false
}
