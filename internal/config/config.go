package config

import (
	"bufio"
	"os"
	"strconv"
	"strings"
	"time"
)

// LoadDotEnv loads KEY=VALUE pairs from the first readable .env file without overriding existing env vars.
func LoadDotEnv(paths ...string) string {
	if len(paths) == 0 {
		paths = []string{".env"}
	}
	for _, p := range paths {
		f, err := os.Open(p)
		if err != nil {
			continue
		}
		scanner := bufio.NewScanner(f)
		for scanner.Scan() {
			line := strings.TrimSpace(scanner.Text())
			if line == "" || strings.HasPrefix(line, "#") {
				continue
			}
			idx := strings.IndexByte(line, '=')
			if idx <= 0 {
				continue
			}
			key := strings.TrimSpace(line[:idx])
			val := strings.TrimSpace(line[idx+1:])
			if len(val) >= 2 && ((val[0] == '"' && val[len(val)-1] == '"') || (val[0] == '\'' && val[len(val)-1] == '\'')) {
				val = val[1 : len(val)-1]
			}
			if key != "" && os.Getenv(key) == "" {
				_ = os.Setenv(key, val)
			}
		}
		_ = f.Close()
		return p
	}
	return ""
}

// Config holds runtime configuration loaded from environment variables.
type Config struct {
	Port                   string
	DBPath                 string
	DatabaseURL            string
	SupabaseURL            string
	SupabaseServiceRoleKey string
	CookieFile             string
	OMSAPIKey              string
	JWTSecret              string
	AdminEmails            []string
	AdminPassword          string
	AllowedOrigins         []string
	DevMode            bool
	ShadowMode         bool
	CanarySKUs         map[string]struct{}
	PollInterval       time.Duration
	MeeshoEnabled         bool
	MeeshoBaseURL         string
	MeeshoSupplierID      int64
	MeeshoIdentifier      string
	MeeshoSupplierName    string
	MeeshoPushDelayMs     int
	MeeshoEmail           string
	MeeshoPassword        string
	MeeshoRefreshCmd      string
	FlipkartEnabled       bool
	FlipkartBaseURL       string
	FlipkartSellerID      string
	FlipkartLocationID    string
	FlipkartCookieFile    string
	FlipkartEmail         string
	FlipkartPassword      string
	FlipkartRefreshCmd    string
	IMAPHost              string
	IMAPPort              int
	IMAPUser              string
	IMAPPass              string
	PlaywrightAutoRelogin bool
	SystemLaunchAtMs      int64
	SessionRefreshCmd     string
	AlertWebhookURL       string
}

// LoadFromEnv loads Config from environment variables with safe defaults.
func LoadFromEnv() Config {
	devMode := getEnvBool("DEV_MODE", false)
	rawOrigins := getEnv("CORS_ALLOWED_ORIGINS", getEnv("ALLOWED_ORIGINS", "https://slynn.vercel.app,http://localhost:3000"))
	origins := parseCSV(rawOrigins)
	if devMode {
		hasLocal := false
		for _, o := range origins {
			if o == "http://localhost:3000" {
				hasLocal = true
				break
			}
		}
		if !hasLocal {
			origins = append(origins, "http://localhost:3000")
		}
	}

	var adminEmails []string
	for _, em := range parseCSV(os.Getenv("ADMIN_EMAILS")) {
		adminEmails = append(adminEmails, strings.ToLower(strings.TrimSpace(em)))
	}

	canarySet := make(map[string]struct{})
	for _, s := range parseCSV(os.Getenv("CANARY_SKUS")) {
		canarySet[strings.ToLower(s)] = struct{}{}
	}

	pollInterval := 4 * time.Minute
	if raw := strings.TrimSpace(os.Getenv("POLL_INTERVAL")); raw != "" {
		if d, err := time.ParseDuration(raw); err == nil && d > 0 {
			pollInterval = d
		}
	}

	meeshoRefreshCmd := strings.TrimSpace(os.Getenv("MEESHO_REFRESH_CMD"))
	if meeshoRefreshCmd == "" {
		meeshoRefreshCmd = strings.TrimSpace(os.Getenv("SESSION_REFRESH_CMD"))
	}
	if meeshoRefreshCmd == "" {
		meeshoRefreshCmd = "node deploy/scripts/refresh_meesho_session.mjs"
	}

	return Config{
		Port:                   getEnv("PORT", "8085"),
		DBPath:                 getEnv("SESSION_DB_PATH", getEnv("DB_PATH", "/app/data/sessions.db")),
		DatabaseURL:            strings.TrimSpace(os.Getenv("DATABASE_URL")),
		SupabaseURL:            strings.TrimRight(strings.TrimSpace(os.Getenv("SUPABASE_URL")), "/"),
		SupabaseServiceRoleKey: strings.TrimSpace(os.Getenv("SUPABASE_SERVICE_ROLE_KEY")),
		CookieFile:             getEnv("MEESHO_COOKIE_FILE", getEnv("COOKIE_FILE", "/app/data/meesho_cookies.json")),
		OMSAPIKey:              strings.TrimSpace(os.Getenv("OMS_API_KEY")),
		JWTSecret:              strings.TrimSpace(os.Getenv("JWT_SECRET")),
		AdminEmails:            adminEmails,
		AdminPassword:          strings.TrimSpace(os.Getenv("ADMIN_PASSWORD")),
		AllowedOrigins:         origins,
		DevMode:                devMode,
		ShadowMode:             getEnvBool("SHADOW_MODE", true),
		CanarySKUs:             canarySet,
		PollInterval:           pollInterval,
		MeeshoEnabled:          getEnvBool("MEESHO_ENABLED", false),
		MeeshoBaseURL:          strings.TrimRight(getEnv("MEESHO_BASE_URL", "https://supplier.meesho.com"), "/"),
		MeeshoSupplierID:       getEnvInt64("MEESHO_SUPPLIER_ID", 0),
		MeeshoIdentifier:       strings.TrimSpace(os.Getenv("MEESHO_IDENTIFIER")),
		MeeshoSupplierName:     strings.TrimSpace(os.Getenv("MEESHO_SUPPLIER_NAME")),
		MeeshoPushDelayMs:      getEnvInt("MEESHO_PUSH_DELAY_MS", 350),
		MeeshoEmail:            strings.TrimSpace(os.Getenv("MEESHO_EMAIL")),
		MeeshoPassword:         strings.TrimSpace(os.Getenv("MEESHO_PASSWORD")),
		MeeshoRefreshCmd:       meeshoRefreshCmd,
		FlipkartEnabled:        getEnvBool("FLIPKART_ENABLED", true),
		FlipkartBaseURL:        strings.TrimRight(getEnv("FLIPKART_BASE_URL", "https://seller.flipkart.com"), "/"),
		FlipkartSellerID:       strings.TrimSpace(os.Getenv("FLIPKART_SELLER_ID")),
		FlipkartLocationID:     strings.TrimSpace(os.Getenv("FLIPKART_LOCATION_ID")),
		FlipkartCookieFile:     getEnv("FLIPKART_COOKIE_FILE", "/app/data/flipkart_cookies.json"),
		FlipkartEmail:         strings.TrimSpace(os.Getenv("FLIPKART_EMAIL")),
		FlipkartPassword:      strings.TrimSpace(os.Getenv("FLIPKART_PASSWORD")),
		FlipkartRefreshCmd:    getEnv("FLIPKART_REFRESH_CMD", "node deploy/scripts/refresh_flipkart_session.mjs"),
		IMAPHost:              getEnv("IMAP_HOST", "imap.gmail.com"),
		IMAPPort:              getEnvInt("IMAP_PORT", 993),
		IMAPUser:              strings.TrimSpace(os.Getenv("IMAP_USER")),
		IMAPPass:              strings.TrimSpace(os.Getenv("IMAP_PASS")),
		PlaywrightAutoRelogin: getEnvBool("PLAYWRIGHT_AUTO_RELOGIN", true),
		SystemLaunchAtMs:      getEnvInt64("SYSTEM_LAUNCH_AT_MS", 0),
		SessionRefreshCmd:     strings.TrimSpace(os.Getenv("SESSION_REFRESH_CMD")),
		AlertWebhookURL:       strings.TrimSpace(os.Getenv("ALERT_WEBHOOK_URL")),
	}
}

func getEnv(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func getEnvBool(key string, fallback bool) bool {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback
	}
	v, err := strconv.ParseBool(raw)
	if err != nil {
		return fallback
	}
	return v
}

func getEnvInt(key string, fallback int) int {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
		return fallback
	}
	return v
}

func getEnvInt64(key string, fallback int64) int64 {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback
	}
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return fallback
	}
	return v
}

func parseCSV(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		trimmed := strings.TrimSpace(p)
		if trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}
