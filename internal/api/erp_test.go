package api_test

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"slyn-sync/internal/api"
	"slyn-sync/internal/config"
	"slyn-sync/internal/engine"
	"slyn-sync/internal/ledger"
)

func TestDegradedMode503AndJWTAuth(t *testing.T) {
	l, err := ledger.Open(filepath.Join(t.TempDir(), "sessions.db"), ledger.RealClock{}, 0)
	if err != nil {
		t.Fatalf("open ledger: %v", err)
	}
	defer l.Close()

	cfg := config.Config{
		OMSAPIKey:       "test-api-key",
		JWTSecret:       "test-jwt-secret",
		AdminEmails:     []string{"admin@slyn.in"},
		AdminPassword:   "super-secret",
		ShadowMode:      true,
		FlipkartEnabled: true,
		MeeshoEnabled:   false,
	}
	eng := engine.New(cfg, l, nil, nil)
	srv := api.NewServer(cfg, l, eng, nil, nil)
	ts := httptest.NewServer(srv)
	defer ts.Close()

	// 1. Login with valid admin credentials returns HS256 JWT
	loginBody := `{"email":"ADMIN@slyn.in","password":"super-secret"}`
	resp, err := http.Post(ts.URL+"/api/v1/auth/login", "application/json", strings.NewReader(loginBody))
	if err != nil {
		t.Fatalf("login request: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on login, got %d", resp.StatusCode)
	}
	var loginRes struct {
		Token string `json:"token"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&loginRes); err != nil || loginRes.Token == "" {
		t.Fatalf("expected non-empty JWT token, got %+v err=%v", loginRes, err)
	}

	// 2. Authenticated GET /api/v1/products in degraded mode (no PG store) returns 503 DATABASE_UNAVAILABLE
	req, _ := http.NewRequest(http.MethodGet, ts.URL+"/api/v1/products", nil)
	req.Header.Set("Authorization", "Bearer "+loginRes.Token)
	prodResp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("products request: %v", err)
	}
	defer prodResp.Body.Close()
	if prodResp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 DATABASE_UNAVAILABLE, got %d", prodResp.StatusCode)
	}
	var errPayload struct {
		Error    string `json:"error"`
		CanProbe bool   `json:"can_probe"`
	}
	_ = json.NewDecoder(prodResp.Body).Decode(&errPayload)
	if errPayload.Error != "DATABASE_UNAVAILABLE" || !errPayload.CanProbe {
		t.Fatalf("unexpected 503 payload: %+v", errPayload)
	}

	// 3. GET /api/v1/inventory/ingest-csv/template returns downloadable CSV
	tplReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/api/v1/inventory/ingest-csv/template", nil)
	tplReq.Header.Set("X-API-Key", cfg.OMSAPIKey)
	tplResp, err := http.DefaultClient.Do(tplReq)
	if err != nil {
		t.Fatalf("template request: %v", err)
	}
	defer tplResp.Body.Close()
	if tplResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on CSV template, got %d", tplResp.StatusCode)
	}
	buf := new(bytes.Buffer)
	_, _ = buf.ReadFrom(tplResp.Body)
	if !strings.Contains(buf.String(), "SHIRT-BLK-M") || !strings.Contains(buf.String(), "SHIRT-WHT-L") {
		t.Fatalf("unexpected CSV template body: %s", buf.String())
	}
}
