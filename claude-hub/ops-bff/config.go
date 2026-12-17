package main

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

type Config struct {
	ListenAddr         string
	GatewayURL         string
	GatewayAdminEmail  string
	GatewayAdminPass   string
	CageProfileDir     string
	CageBin            string
	CagePasswordFile   string
	DataDir            string
	OpsPassword        string
	MaxActiveBrowsers  int
	IdleBrowserMinutes int
	GuestAddonDir      string
	NoVNCCompatDir     string
}

func LoadConfig() Config {
	home, _ := os.UserHomeDir()
	defaultCageDir := filepath.Join(home, ".claude-cage")
	return Config{
		ListenAddr:         envOr("LISTEN_ADDR", "127.0.0.1:18080"),
		GatewayURL:         strings.TrimRight(envOr("GATEWAY_URL", "http://127.0.0.1:8080"), "/"),
		GatewayAdminEmail:  envOr("GATEWAY_ADMIN_EMAIL", "admin@claudehub.local"),
		GatewayAdminPass:   os.Getenv("GATEWAY_ADMIN_PASSWORD"),
		CageProfileDir:     envOr("CAGE_PROFILE_DIR", defaultCageDir),
		CageBin:            envOr("CAGE_BIN", "claude-cage"),
		CagePasswordFile:   envOr("CAGE_PASSWORD_FILE", ""),
		DataDir:            envOr("DATA_DIR", "/opt/claude-hub/data"),
		OpsPassword:        os.Getenv("OPS_BFF_PASSWORD"),
		MaxActiveBrowsers:  envIntOr("MAX_ACTIVE_BROWSERS", 1),
		IdleBrowserMinutes: envIntOr("IDLE_BROWSER_MINUTES", 10),
		GuestAddonDir:      envOr("GUEST_ADDON_DIR", "/opt/claude-hub/cage-addon"),
	}
}

func envOr(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func envIntOr(key string, fallback int) int {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		return fallback
	}
	return n
}
