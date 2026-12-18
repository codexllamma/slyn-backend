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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"slyn-sync/internal/api"
	"slyn-sync/internal/config"
	"slyn-sync/internal/drivers"
	"slyn-sync/internal/engine"
	"slyn-sync/internal/ledger"
)

type fakeChannelDriver struct {
	name         string
	expired      atomic.Bool
	refreshDelay time.Duration
	refreshCount atomic.Int32
	pushedMu     sync.Mutex
	pushedStock  map[string]int
}

func (f *fakeChannelDriver) Name() string { return f.name }

func (f *fakeChannelDriver) CheckSession(ctx context.Context) (bool, error) {
	if f.expired.Load() {
		return false, drivers.ErrSessionExpired
	}
	return true, nil
}

func (f *fakeChannelDriver) FetchLiveCatalog(ctx context.Context) ([]drivers.CatalogVariation, error) {
	if f.expired.Load() {
		return nil, drivers.ErrSessionExpired
	}
	return nil, nil
}

func (f *fakeChannelDriver) PushStock(ctx context.Context, req drivers.StockPushRequest) error {
	if f.expired.Load() {
		return drivers.ErrSessionExpired
	}
	f.pushedMu.Lock()
	if f.pushedStock == nil {
		f.pushedStock = make(map[string]int)
	}
	f.pushedStock[req.ProductID] = req.Inventory
	f.pushedMu.Unlock()
	return nil
}

func (f *fakeChannelDriver) PollOrders(ctx context.Context, status int, orderType string) ([]drivers.ChannelOrder, error) {
	if f.expired.Load() {
		return nil, drivers.ErrSessionExpired
	}
	return nil, nil
}

func (f *fakeChannelDriver) PollReturns(ctx context.Context, shipmentStatus string) ([]drivers.ChannelReturn, error) {
	if f.expired.Load() {
		return nil, drivers.ErrSessionExpired
	}
	return nil, nil
}

func (f *fakeChannelDriver) ReloadCookiesFromHeader(raw string) error {
	f.expired.Store(false)
	return nil
}

func (f *fakeChannelDriver) ReloadCookiesFromJSON(raw []byte) error {
	f.expired.Store(false)
	return nil
}

func (f *fakeChannelDriver) RefreshSession(ctx context.Context) error {
	f.refreshCount.Add(1)
	if f.refreshDelay > 0 {
		select {
		case <-time.After(f.refreshDelay):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	f.expired.Store(false)
	return nil
}

func TestSessionExpiredOutboxRecoveryConcurrentMutexAndDualChannelFanOut(t *testing.T) {
	tmpDir := t.TempDir()
	cfg := config.Config{
		Port:                  "0",
		DBPath:                filepath.Join(tmpDir, "slyn.db"),
		OMSAPIKey:             "test-key",
		ShadowMode:            false,
		PlaywrightAutoRelogin: false, // disable Tier 1 so we test outbox preservation + Tier 2 endpoint
		PollInterval:          4 * time.Minute,
	}

	l, err := ledger.Open(cfg.DBPath, ledger.RealClock{}, 0)
	if err != nil {
		t.Fatalf("open ledger: %v", err)
	}
	defer l.Close()

	meeshoDrv := &fakeChannelDriver{name: ledger.ChannelMeesho}
	flipkartDrv := &fakeChannelDriver{name: ledger.ChannelFlipkart, refreshDelay: 120 * time.Millisecond}
	flipkartDrv.expired.Store(true) // Start Flipkart expired

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	eng := engine.New(cfg, l, []drivers.ChannelDriver{meeshoDrv, flipkartDrv}, logger)
	eng.SetPushDebounce(10 * time.Millisecond)
	defer eng.Stop()

	srv := api.NewServer(cfg, l, eng, nil, logger)
	ts := httptest.NewServer(srv)
	defer ts.Close()

	doPost := func(path string, body any) *http.Response {
		raw, _ := json.Marshal(body)
		req, _ := http.NewRequest(http.MethodPost, ts.URL+path, bytes.NewReader(raw))
		req.Header.Set("X-API-Key", "test-key")
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("POST %s: %v", path, err)
		}
		return resp
	}

	// 1. Link one product to BOTH Meesho and Flipkart
	resp := doPost("/api/v1/listings/link", map[string]any{
		"product_id":    "prod-dual-1",
		"norm_sku":      "corduroy-s",
		"initial_stock": 10,
		"meesho": map[string]any{
			"catalog_id":          101,
			"external_product_id": 202,
			"variation_id":        3,
			"sku_id":              "CORDUROY-S",
			"variation_label":     "S",
		},
		"flipkart": map[string]any{
			"sku_id":      "FK-CORDUROY-S",
			"fsn":         "FSN-CORDUROY-S",
			"location_id": "LOC-1",
		},
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on /api/v1/listings/link, got %d", resp.StatusCode)
	}

	// 2. Record one offline sale (-2 -> stock 8). Meesho succeeds; Flipkart is expired so outbox preserves it.
	resp = doPost("/api/v1/inventory/adjust", map[string]any{
		"product_id":      "prod-dual-1",
		"delta":           -2,
		"reason":          "pos_sale",
		"idempotency_key": "pos-1",
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on /api/v1/inventory/adjust, got %d", resp.StatusCode)
	}

	// Run synchronous PushOnly so we don't race the debounce timer
	_, _ = eng.PushOnly(context.Background())

	meeshoDrv.pushedMu.Lock()
	mStock := meeshoDrv.pushedStock["prod-dual-1"]
	meeshoDrv.pushedMu.Unlock()
	if mStock != 8 {
		t.Fatalf("expected Meesho to receive stock 8, got %d", mStock)
	}

	// Verify /api/v1/status reports Flipkart SESSION_EXPIRED and pending_retry_count >= 1
	stReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/api/v1/status", nil)
	stReq.Header.Set("X-API-Key", "test-key")
	stResp, err := http.DefaultClient.Do(stReq)
	if err != nil {
		t.Fatalf("GET /api/v1/status: %v", err)
	}
	var st engine.SystemStatusResponse
	_ = json.NewDecoder(stResp.Body).Decode(&st)
	stResp.Body.Close()

	if st.Channels[ledger.ChannelFlipkart].Status != ledger.HealthSessionExpired {
		t.Fatalf("expected FLIPKART SESSION_EXPIRED, got %+v", st.Channels[ledger.ChannelFlipkart])
	}
	if st.PendingRetryCount < 1 {
		t.Fatalf("expected pending_retry_count >= 1, got %d", st.PendingRetryCount)
	}

	// 3. Fire two concurrent POST /api/v1/sessions/flipkart/auto-reconnect requests:
	// one must succeed (200) and the duplicate must be blocked (409) with RefreshSession called only once.
	var wg sync.WaitGroup
	codes := make(chan int, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := doPost("/api/v1/sessions/flipkart/auto-reconnect", map[string]any{})
			codes <- r.StatusCode
			r.Body.Close()
		}()
	}
	wg.Wait()
	close(codes)

	got200, got409 := 0, 0
	for c := range codes {
		if c == http.StatusOK {
			got200++
		} else if c == http.StatusConflict {
			got409++
		}
	}
	if got200 != 1 || got409 != 1 {
		t.Fatalf("expected 1x 200 and 1x 409 for concurrent auto-reconnect, got 200=%d 409=%d", got200, got409)
	}
	if flipkartDrv.refreshCount.Load() != 1 {
		t.Fatalf("expected RefreshSession called exactly once, got %d", flipkartDrv.refreshCount.Load())
	}

	// 4. Verify Flipkart received the queued stock=8 and outbox is drained
	flipkartDrv.pushedMu.Lock()
	fStock := flipkartDrv.pushedStock["prod-dual-1"]
	flipkartDrv.pushedMu.Unlock()
	if fStock != 8 {
		t.Fatalf("expected Flipkart to receive drained stock 8, got %d", fStock)
	}

	pendingAfter, err := l.PendingOutboxCount(context.Background())
	if err != nil || pendingAfter != 0 {
		t.Fatalf("expected 0 pending outbox rows after recovery, got %d (err=%v)", pendingAfter, err)
	}
}
