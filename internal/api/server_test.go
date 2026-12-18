package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"slyn-sync/internal/api"
	"slyn-sync/internal/config"
	"slyn-sync/internal/drivers"
	"slyn-sync/internal/drivers/meesho"
	"slyn-sync/internal/engine"
	"slyn-sync/internal/ledger"
	"slyn-sync/internal/mock"
)

func TestOMSAPIAuthCORSAndSessionHotSwap(t *testing.T) {
	twin := mock.NewMeeshoTwin()
	twin.SeedDefaultCatalog()
	twinTS := twin.StartTestServer()
	defer twinTS.Close()

	tmpDir := t.TempDir()
	cfg := config.Config{
		Port:               "0",
		DBPath:             filepath.Join(tmpDir, "slyn.db"),
		CookieFile:         filepath.Join(tmpDir, "cookies.json"),
		OMSAPIKey:          "secret-oms-key",
		AllowedOrigins:     []string{"https://slynn.vercel.app"},
		ShadowMode:         false,
		CanarySKUs:         map[string]struct{}{},
		PollInterval:       4 * time.Minute,
		MeeshoBaseURL:      twinTS.URL,
		MeeshoSupplierID:   3668114,
		MeeshoIdentifier:   "nyxd7",
		MeeshoSupplierName: "HIÈR",
		MeeshoPushDelayMs:  0,
	}

	l, err := ledger.Open(cfg.DBPath, ledger.RealClock{}, 0)
	if err != nil {
		t.Fatalf("open ledger: %v", err)
	}
	defer l.Close()

	mc := meesho.NewClient(cfg)
	eng := engine.New(cfg, l, []drivers.ChannelDriver{mc}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	srv := api.NewServer(cfg, l, eng, mc, slog.New(slog.NewTextHandler(io.Discard, nil)))
	apiTS := httptest.NewServer(srv)
	defer apiTS.Close()

	// 1. Public /health succeeds without X-API-Key
	resp, err := http.Get(apiTS.URL + "/health")
	if err != nil {
		t.Fatalf("GET /health: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on /health, got %d", resp.StatusCode)
	}

	// 2. Protected route rejects missing X-API-Key
	resp, err = http.Get(apiTS.URL + "/api/v1/inventory")
	if err != nil {
		t.Fatalf("GET /api/v1/inventory unauth: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 without X-API-Key, got %d", resp.StatusCode)
	}

	// 3. CORS preflight allows https://slynn.vercel.app
	preReq, _ := http.NewRequest(http.MethodOptions, apiTS.URL+"/api/v1/inventory", nil)
	preReq.Header.Set("Origin", "https://slynn.vercel.app")
	preResp, err := http.DefaultClient.Do(preReq)
	if err != nil {
		t.Fatalf("OPTIONS preflight: %v", err)
	}
	preResp.Body.Close()
	if preResp.StatusCode != http.StatusNoContent {
		t.Fatalf("expected 204 on OPTIONS, got %d", preResp.StatusCode)
	}
	if got := preResp.Header.Get("Access-Control-Allow-Origin"); got != "https://slynn.vercel.app" {
		t.Fatalf("expected CORS allow origin, got %q", got)
	}

	// 4. Hot-swap Meesho session via POST /api/v1/channels/meesho/session
	sessBody, _ := json.Marshal(map[string]string{
		"cookie_header": twin.ValidCookieHeader(),
	})
	sessReq, _ := http.NewRequest(http.MethodPost, apiTS.URL+"/api/v1/channels/meesho/session", bytes.NewReader(sessBody))
	sessReq.Header.Set("X-API-Key", "secret-oms-key")
	sessReq.Header.Set("Content-Type", "application/json")
	sessResp, err := http.DefaultClient.Do(sessReq)
	if err != nil {
		t.Fatalf("POST session: %v", err)
	}
	defer sessResp.Body.Close()
	if sessResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on session hot-swap, got %d", sessResp.StatusCode)
	}

	// 5. Map listing & trigger /api/v1/sync
	mapBody, _ := json.Marshal(ledger.MappingInput{
		ProductID:         "p1",
		NormSKU:           "white-corduroy-s",
		InitialStock:      10,
		Channel:           "MEESHO",
		CatalogID:         614352999,
		ExternalProductID: 1153613647,
		VariationID:       3,
		StyleID:           "Y5e_udQU",
		SKUId:             "WHITE-CORDUROY-S",
		VariationLabel:    "S",
	})
	mapReq, _ := http.NewRequest(http.MethodPost, apiTS.URL+"/api/v1/listings/map", bytes.NewReader(mapBody))
	mapReq.Header.Set("X-API-Key", "secret-oms-key")
	mapResp, err := http.DefaultClient.Do(mapReq)
	if err != nil {
		t.Fatalf("POST listings/map: %v", err)
	}
	mapResp.Body.Close()
	if mapResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on listings/map, got %d", mapResp.StatusCode)
	}

	syncReq, _ := http.NewRequest(http.MethodPost, apiTS.URL+"/api/v1/sync", nil)
	syncReq.Header.Set("X-API-Key", "secret-oms-key")
	syncResp, err := http.DefaultClient.Do(syncReq)
	if err != nil {
		t.Fatalf("POST /api/v1/sync: %v", err)
	}
	syncResp.Body.Close()
	if syncResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on /api/v1/sync, got %d", syncResp.StatusCode)
	}

	// 6. Strict wire rejection of integer inventory on MeeshoTwin
	badPayload := []byte(`{"variation":{"inventory":4,"catalog_id":614352999,"product_id":1153613647,"variation_id":3},"supplier_id":3668114}`)
	badReq, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, twinTS.URL+"/api/services/catalogManagement/updateStock", bytes.NewReader(badPayload))
	badReq.Header.Set("client-type", "d-web")
	badReq.Header.Set("browser-id", "test")
	badReq.Header.Set("identifier", "nyxd7")
	badReq.Header.Set("client-version", "v1")
	badReq.Header.Set("cookie", twin.ValidCookieHeader())
	badResp, err := http.DefaultClient.Do(badReq)
	if err != nil {
		t.Fatalf("bad updateStock req: %v", err)
	}
	badResp.Body.Close()
	if badResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 when variation.inventory is integer, got %d", badResp.StatusCode)
	}

	// 7. One-click Meesho catalog auto-bootstrap skips already-mapped p1 and creates the second variation
	bootReq, _ := http.NewRequest(http.MethodPost, apiTS.URL+"/api/v1/channels/meesho/bootstrap", nil)
	bootReq.Header.Set("X-API-Key", "secret-oms-key")
	bootResp, err := http.DefaultClient.Do(bootReq)
	if err != nil {
		t.Fatalf("POST bootstrap: %v", err)
	}
	var bootOut ledger.BootstrapResult
	if err := json.NewDecoder(bootResp.Body).Decode(&bootOut); err != nil {
		t.Fatalf("decode bootstrap: %v", err)
	}
	bootResp.Body.Close()
	if bootResp.StatusCode != http.StatusOK || bootOut.TotalSeen != 2 || bootOut.Skipped != 1 || bootOut.Created != 1 {
		t.Fatalf("unexpected bootstrap result: status=%d res=%+v", bootResp.StatusCode, bootOut)
	}

	// 8. Idempotent inventory adjust replay
	adjBody := []byte(`{"product_id":"p1","delta":-2,"reason":"pos_sale","idempotency_key":"api-idem-1"}`)
	for i := 0; i < 3; i++ {
		adjReq, _ := http.NewRequest(http.MethodPost, apiTS.URL+"/api/v1/inventory/adjust", bytes.NewReader(adjBody))
		adjReq.Header.Set("X-API-Key", "secret-oms-key")
		adjReq.Header.Set("Content-Type", "application/json")
		adjResp, err := http.DefaultClient.Do(adjReq)
		if err != nil {
			t.Fatalf("POST adjust %d: %v", i, err)
		}
		var out struct {
			Stock    int  `json:"stock"`
			Replayed bool `json:"replayed"`
		}
		_ = json.NewDecoder(adjResp.Body).Decode(&out)
		adjResp.Body.Close()
		if adjResp.StatusCode != http.StatusOK || out.Stock != 8 {
			t.Fatalf("adjust %d: status=%d stock=%d", i, adjResp.StatusCode, out.Stock)
		}
		if i == 0 && out.Replayed {
			t.Fatalf("first adjust should not be replayed")
		}
		if i > 0 && !out.Replayed {
			t.Fatalf("replay %d should report replayed=true", i)
		}
	}
	eng.Stop()
}
