package engine_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"slyn-sync/internal/config"
	"slyn-sync/internal/drivers"
	"slyn-sync/internal/drivers/meesho"
	"slyn-sync/internal/engine"
	"slyn-sync/internal/ledger"
	"slyn-sync/internal/mock"
)

type fakeClock struct {
	ms atomic.Int64
}

func newFakeClock(initialMs int64) *fakeClock {
	c := &fakeClock{}
	c.ms.Store(initialMs)
	return c
}

func (c *fakeClock) NowMs() int64 {
	return c.ms.Load()
}

func (c *fakeClock) Advance(d time.Duration) {
	c.ms.Add(d.Milliseconds())
}

type testHarness struct {
	t      *testing.T
	twin   *mock.MeeshoTwin
	srvURL string
	clock  *fakeClock
	ledger *ledger.Ledger
	client *meesho.Client
	engine *engine.Engine
	cfg    config.Config
}

func newHarness(t *testing.T, opts ...func(*config.Config)) *testHarness {
	t.Helper()
	twin := mock.NewMeeshoTwin()
	twin.SeedCatalogItem(mock.TwinCatalogItem{
		CatalogID:   614352999,
		ProductID:   1153613647,
		ProductHash: "5I5E6F3F1B",
		StyleID:     "Y5e_udQU",
		SKUId:       "WHITE-CORDUROY-S",
		Name:        "white corduroy shirt",
		VariationID: 3,
		Variation:   "S",
		Inventory:   10,
	})
	twin.SeedCatalogItem(mock.TwinCatalogItem{
		CatalogID:   614352999,
		ProductID:   1153613647,
		ProductHash: "5I5E6F3F1B",
		StyleID:     "Y5e_udQU",
		SKUId:       "WHITE-CORDUROY-M",
		Name:        "white corduroy shirt",
		VariationID: 4,
		Variation:   "M",
		Inventory:   10,
	})

	ts := twin.StartTestServer()
	t.Cleanup(ts.Close)

	tmpDir := t.TempDir()
	baseMs := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC).UnixMilli()
	clk := newFakeClock(baseMs)

	cfg := config.Config{
		Port:               "0",
		DBPath:             filepath.Join(tmpDir, "slyn.db"),
		CookieFile:         filepath.Join(tmpDir, "meesho_cookies.json"),
		OMSAPIKey:          "test-oms-key",
		AllowedOrigins:     []string{"https://slynn.vercel.app"},
		ShadowMode:         false,
		CanarySKUs:         map[string]struct{}{},
		PollInterval:       4 * time.Minute,
		MeeshoBaseURL:      ts.URL,
		MeeshoSupplierID:   3668114,
		MeeshoIdentifier:   "nyxd7",
		MeeshoSupplierName: "HIÈR",
		MeeshoPushDelayMs:  0,
		SystemLaunchAtMs:   baseMs,
	}
	for _, opt := range opts {
		opt(&cfg)
	}

	l, err := ledger.Open(cfg.DBPath, clk, cfg.SystemLaunchAtMs)
	if err != nil {
		t.Fatalf("open ledger: %v", err)
	}
	t.Cleanup(func() { _ = l.Close() })

	ctx := context.Background()
	if err := l.UpsertListingMapping(ctx, ledger.MappingInput{
		ProductID:         "prod-s",
		NormSKU:           "white-corduroy-s",
		InitialStock:      10,
		Channel:           ledger.ChannelMeesho,
		CatalogID:         614352999,
		ExternalProductID: 1153613647,
		VariationID:       3,
		StyleID:           "Y5e_udQU",
		SKUId:             "WHITE-CORDUROY-S",
		VariationLabel:    "S",
	}); err != nil {
		t.Fatalf("map prod-s: %v", err)
	}
	if err := l.UpsertListingMapping(ctx, ledger.MappingInput{
		ProductID:         "prod-m",
		NormSKU:           "white-corduroy-m",
		InitialStock:      10,
		Channel:           ledger.ChannelMeesho,
		CatalogID:         614352999,
		ExternalProductID: 1153613647,
		VariationID:       4,
		StyleID:           "Y5e_udQU",
		SKUId:             "WHITE-CORDUROY-M",
		VariationLabel:    "M",
	}); err != nil {
		t.Fatalf("map prod-m: %v", err)
	}

	mc := meesho.NewClient(cfg)
	if err := mc.ReloadCookiesFromHeader(twin.ValidCookieHeader()); err != nil {
		t.Fatalf("load cookies: %v", err)
	}

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	eng := engine.New(cfg, l, []drivers.ChannelDriver{mc}, logger)

	return &testHarness{
		t:      t,
		twin:   twin,
		srvURL: ts.URL,
		clock:  clk,
		ledger: l,
		client: mc,
		engine: eng,
		cfg:    cfg,
	}
}

func (h *testHarness) stockOf(productID string) ledger.InventoryItemView {
	h.t.Helper()
	items, err := h.ledger.ListInventory(context.Background())
	if err != nil {
		h.t.Fatalf("ListInventory: %v", err)
	}
	for _, it := range items {
		if it.ProductID == productID {
			return it
		}
	}
	h.t.Fatalf("product %q not found", productID)
	return ledger.InventoryItemView{}
}

func TestIdempotentOrderReplay(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()

	// Pre-launch order must NOT deduct stock
	preLaunchAt := time.UnixMilli(h.cfg.SystemLaunchAtMs).Add(-10 * time.Minute)
	if _, err := h.twin.SpawnOrder("WHITE-CORDUROY-S", "S", 3, preLaunchAt); err != nil {
		t.Fatalf("spawn pre-launch order: %v", err)
	}

	// Post-launch order must deduct exactly once across 10 replays
	postLaunchAt := time.UnixMilli(h.cfg.SystemLaunchAtMs).Add(1 * time.Minute)
	subOrder, err := h.twin.SpawnOrder("WHITE-CORDUROY-S", "S", 2, postLaunchAt)
	if err != nil {
		t.Fatalf("spawn post-launch order: %v", err)
	}

	for i := 0; i < 10; i++ {
		if _, err := h.engine.RunTick(ctx); err != nil {
			t.Fatalf("tick %d failed: %v", i, err)
		}
	}

	item := h.stockOf("prod-s")
	if item.Stock != 8 {
		t.Fatalf("expected stock=8 after 10 replays, got %d", item.Stock)
	}
	twinStock, _ := h.twin.GetStock(614352999, 1153613647, 3)
	if twinStock != 8 {
		t.Fatalf("expected twin stock=8, got %d", twinStock)
	}

	audit, err := h.ledger.ListAudit(ctx, 50)
	if err != nil {
		t.Fatalf("ListAudit: %v", err)
	}
	found := false
	for _, o := range audit.Orders {
		if o.OrderItemID == subOrder {
			found = true
			if o.DeductedAt == nil {
				t.Fatalf("expected deducted_at to be set on %s", subOrder)
			}
		}
	}
	if !found {
		t.Fatalf("order %s not found in channel_orders", subOrder)
	}
}

func TestReturnLifecycle(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()

	orderAt := time.UnixMilli(h.cfg.SystemLaunchAtMs).Add(1 * time.Minute)
	sub1, err := h.twin.SpawnOrder("WHITE-CORDUROY-S", "S", 2, orderAt)
	if err != nil {
		t.Fatalf("spawn order: %v", err)
	}
	if _, err := h.engine.RunTick(ctx); err != nil {
		t.Fatalf("tick 1: %v", err)
	}
	if got := h.stockOf("prod-s").Stock; got != 8 {
		t.Fatalf("expected stock=8 after order, got %d", got)
	}

	// Mark return intransit -> MUST keep stock deducted (8)
	if err := h.twin.MarkReturnInTransit(sub1); err != nil {
		t.Fatalf("mark return intransit: %v", err)
	}
	for i := 0; i < 3; i++ {
		if _, err := h.engine.RunTick(ctx); err != nil {
			t.Fatalf("intransit tick %d: %v", i, err)
		}
		if got := h.stockOf("prod-s").Stock; got != 8 {
			t.Fatalf("expected stock=8 during RETURN_IN_TRANSIT, got %d", got)
		}
	}

	// Mark return delivered -> MUST restock once (8 -> 10)
	if err := h.twin.MarkReturnDelivered(sub1, "delivered", true); err != nil {
		t.Fatalf("mark return delivered: %v", err)
	}
	if _, err := h.engine.RunTick(ctx); err != nil {
		t.Fatalf("delivered tick 1: %v", err)
	}
	if got := h.stockOf("prod-s").Stock; got != 10 {
		t.Fatalf("expected stock=10 after RETURN_DELIVERED, got %d", got)
	}

	// Re-poll delivered return -> MUST NOT double restock
	if _, err := h.engine.RunTick(ctx); err != nil {
		t.Fatalf("delivered tick 2: %v", err)
	}
	if got := h.stockOf("prod-s").Stock; got != 10 {
		t.Fatalf("expected stock=10 on re-poll, got %d", got)
	}

	// Also verify "completed" status is tolerated as RETURN_DELIVERED
	sub2, err := h.twin.SpawnOrder("WHITE-CORDUROY-M", "M", 1, orderAt)
	if err != nil {
		t.Fatalf("spawn order 2: %v", err)
	}
	if _, err := h.engine.RunTick(ctx); err != nil {
		t.Fatalf("tick order 2: %v", err)
	}
	if err := h.twin.MarkReturnDelivered(sub2, "completed", true); err != nil {
		t.Fatalf("mark return completed: %v", err)
	}
	if _, err := h.engine.RunTick(ctx); err != nil {
		t.Fatalf("tick completed return: %v", err)
	}
	if got := h.stockOf("prod-m").Stock; got != 10 {
		t.Fatalf("expected stock=10 after completed return, got %d", got)
	}
}

func TestCancellationRestockAndUnseenCancel(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()

	orderAt := time.UnixMilli(h.cfg.SystemLaunchAtMs).Add(1 * time.Minute)
	subPlaced, err := h.twin.SpawnOrder("WHITE-CORDUROY-S", "S", 2, orderAt)
	if err != nil {
		t.Fatalf("spawn placed order: %v", err)
	}
	if _, err := h.engine.RunTick(ctx); err != nil {
		t.Fatalf("tick 1: %v", err)
	}
	if got := h.stockOf("prod-s").Stock; got != 8 {
		t.Fatalf("expected stock=8, got %d", got)
	}

	// Cancel previously deducted order -> restocks once to 10
	if err := h.twin.CancelOrder(subPlaced, true); err != nil {
		t.Fatalf("cancel order: %v", err)
	}
	if _, err := h.engine.RunTick(ctx); err != nil {
		t.Fatalf("tick cancel: %v", err)
	}
	if got := h.stockOf("prod-s").Stock; got != 10 {
		t.Fatalf("expected stock=10 after cancel restock, got %d", got)
	}

	// Unseen cancelled order (never deducted) -> MUST NOT inflate stock
	if _, err := h.twin.SpawnUnseenCancelledOrder("WHITE-CORDUROY-S", "S", 4, orderAt); err != nil {
		t.Fatalf("spawn unseen cancel: %v", err)
	}
	if _, err := h.engine.RunTick(ctx); err != nil {
		t.Fatalf("tick unseen cancel: %v", err)
	}
	if got := h.stockOf("prod-s").Stock; got != 10 {
		t.Fatalf("unseen cancel must not inflate stock; expected 10, got %d", got)
	}
}

func TestConcurrentOfflineAndOnlineSale(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()

	// Initial sync
	if _, err := h.engine.RunTick(ctx); err != nil {
		t.Fatalf("initial tick: %v", err)
	}

	orderAt := time.UnixMilli(h.cfg.SystemLaunchAtMs).Add(1 * time.Minute)
	if _, err := h.twin.SpawnOrder("WHITE-CORDUROY-S", "S", 2, orderAt); err != nil {
		t.Fatalf("spawn order: %v", err)
	}

	var wg sync.WaitGroup
	errs := make(chan error, 2)

	wg.Add(1)
	go func() {
		defer wg.Done()
		delta := -3
		if _, _, err := h.ledger.ApplyOfflineDelta(ctx, "prod-s", &delta, nil, "pos_sale", ""); err != nil {
			errs <- err
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		if _, err := h.engine.RunTick(ctx); err != nil {
			errs <- err
		}
	}()

	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent execution error: %v", err)
	}

	// Settle outbound push after both mutations complete
	if _, err := h.engine.RunTick(ctx); err != nil {
		t.Fatalf("settle tick: %v", err)
	}

	if got := h.stockOf("prod-s").Stock; got != 5 {
		t.Fatalf("expected final stock=5 (10 - 3 - 2), got %d", got)
	}
	twinStock, _ := h.twin.GetStock(614352999, 1153613647, 3)
	if twinStock != 5 {
		t.Fatalf("expected twin stock=5, got %d", twinStock)
	}
}

func TestOutageRecovery(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()

	if _, err := h.engine.RunTick(ctx); err != nil {
		t.Fatalf("initial tick: %v", err)
	}

	// Simulate Meesho outage
	h.twin.SetFailMode("outage", http.StatusServiceUnavailable)
	delta := -2
	if _, _, err := h.ledger.ApplyOfflineDelta(ctx, "prod-s", &delta, nil, "offline_during_outage", ""); err != nil {
		t.Fatalf("offline delta: %v", err)
	}
	orderAt := time.UnixMilli(h.cfg.SystemLaunchAtMs).Add(1 * time.Minute)
	if _, err := h.twin.SpawnOrder("WHITE-CORDUROY-S", "S", 1, orderAt); err != nil {
		t.Fatalf("spawn order: %v", err)
	}

	if _, err := h.engine.RunTick(ctx); err == nil {
		t.Fatalf("expected RunTick error during outage")
	}
	if got := h.stockOf("prod-s").Stock; got != 8 {
		t.Fatalf("expected local stock preserved at 8 during outage, got %d", got)
	}

	// Recover from outage
	h.twin.SetFailMode("", 0)
	if _, err := h.engine.RunTick(ctx); err != nil {
		t.Fatalf("recovery tick failed: %v", err)
	}

	if got := h.stockOf("prod-s").Stock; got != 7 {
		t.Fatalf("expected stock=7 after outage recovery, got %d", got)
	}
	twinStock, _ := h.twin.GetStock(614352999, 1153613647, 3)
	if twinStock != 7 {
		t.Fatalf("expected twin stock=7 after recovery push, got %d", twinStock)
	}
}

func TestManualUIDriftSelfHealing(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()

	delta := -2
	if _, _, err := h.ledger.ApplyOfflineDelta(ctx, "prod-s", &delta, nil, "initial_set", ""); err != nil {
		t.Fatalf("offline delta: %v", err)
	}
	if _, err := h.engine.RunTick(ctx); err != nil {
		t.Fatalf("initial sync tick: %v", err)
	}
	if st := h.stockOf("prod-s").Channels[ledger.ChannelMeesho].SyncStatus; st != ledger.SyncSynced {
		t.Fatalf("expected SYNCED, got %s", st)
	}

	// Manual UI edit on Meesho creates drift
	if err := h.twin.SetManualUIStock(614352999, 1153613647, 3, 20); err != nil {
		t.Fatalf("manual UI drift: %v", err)
	}

	// Within 10-min grace window (+5m): MUST NOT flag DRIFT yet
	h.clock.Advance(5 * time.Minute)
	sumEarly, err := h.engine.RunTick(ctx)
	if err != nil {
		t.Fatalf("early drift tick: %v", err)
	}
	if sumEarly.DriftDetected != 0 {
		t.Fatalf("expected 0 drift inside 10-min grace window, got %d", sumEarly.DriftDetected)
	}

	// Past 10-min grace window (+6m more = 11m total): MUST detect DRIFT
	h.clock.Advance(6 * time.Minute)
	sumLate, err := h.engine.RunTick(ctx)
	if err != nil {
		t.Fatalf("late drift tick: %v", err)
	}
	if sumLate.DriftDetected != 1 {
		t.Fatalf("expected DriftDetected=1 after 10-min grace window, got %d", sumLate.DriftDetected)
	}
	if st := h.stockOf("prod-s").Channels[ledger.ChannelMeesho].SyncStatus; st != ledger.SyncDrift {
		t.Fatalf("expected DRIFT status, got %s", st)
	}

	// Next tick heals marketplace back to SQLite's authoritative stock (8)
	if _, err := h.engine.RunTick(ctx); err != nil {
		t.Fatalf("self-heal tick: %v", err)
	}
	twinStock, _ := h.twin.GetStock(614352999, 1153613647, 3)
	if twinStock != 8 {
		t.Fatalf("expected twin stock self-healed to 8, got %d", twinStock)
	}
	if st := h.stockOf("prod-s").Channels[ledger.ChannelMeesho].SyncStatus; st != ledger.SyncSynced {
		t.Fatalf("expected SYNCED after self-heal, got %s", st)
	}
}

func TestSessionExpiryAutoRecoveryAndShadowCanary(t *testing.T) {
	// 1. Session expiry auto-recovery via SESSION_REFRESH_CMD
	var freshCookieFile string
	var refreshCmd string
	tmpDir := t.TempDir()
	freshCookieFile = filepath.Join(tmpDir, "fresh_cookies.json")
	targetCookieFile := filepath.Join(tmpDir, "meesho_cookies.json")

	if runtime.GOOS == "windows" {
		refreshCmd = fmt.Sprintf(`copy /Y "%s" "%s"`, freshCookieFile, targetCookieFile)
	} else {
		refreshCmd = fmt.Sprintf(`cp "%s" "%s"`, freshCookieFile, targetCookieFile)
	}

	h := newHarness(t, func(c *config.Config) {
		c.CookieFile = targetCookieFile
		c.SessionRefreshCmd = refreshCmd
	})
	ctx := context.Background()

	// Expire twin session, then un-expire with a rotated SID written to freshCookieFile
	h.twin.ExpireSession(true)
	newSID := h.twin.ExpireSession(false)
	freshRecords, _ := json.Marshal([]meesho.CookieRecord{
		{Name: "connect.sid", Value: newSID},
		{Name: "current_az_identifier", Value: "nyxd7"},
		{Name: "s_id", Value: "3668114"},
	})
	if err := os.WriteFile(freshCookieFile, freshRecords, 0o600); err != nil {
		t.Fatalf("write fresh cookies: %v", err)
	}

	// Client still holds old SID -> first request gets 401 -> refresh hook runs -> retry succeeds!
	if _, err := h.engine.RunTick(ctx); err != nil {
		t.Fatalf("expected auto-recovery on session expiry, got err: %v", err)
	}

	// 2. SHADOW_MODE=true: records exact updateStock JSON payload, never sends HTTP updateStock
	beforeCalls := h.twin.UpdateStockCount()
	h.engine.SetShadowMode(true)
	delta := -1
	if _, _, err := h.ledger.ApplyOfflineDelta(ctx, "prod-s", &delta, nil, "shadow_test", ""); err != nil {
		t.Fatalf("shadow offline delta: %v", err)
	}
	if _, err := h.engine.RunTick(ctx); err != nil {
		t.Fatalf("shadow tick: %v", err)
	}
	if h.twin.UpdateStockCount() != beforeCalls {
		t.Fatalf("SHADOW_MODE=true must never call HTTP updateStock")
	}
	if st := h.stockOf("prod-s").Channels[ledger.ChannelMeesho].SyncStatus; st != ledger.SyncShadow {
		t.Fatalf("expected sync_status=SHADOW, got %s", st)
	}
	audit, err := h.ledger.ListAudit(ctx, 20)
	if err != nil {
		t.Fatalf("ListAudit: %v", err)
	}
	foundShadowPayload := false
	for _, row := range audit.AuditLogs {
		if row.EventType == "SHADOW_PUSH" && strings.Contains(row.DetailsJSON, `"inventory":"9"`) {
			foundShadowPayload = true
			break
		}
	}
	if !foundShadowPayload {
		t.Fatalf("expected SHADOW_PUSH audit log with string inventory \"9\"")
	}

	// 3. CANARY_SKUS allowlist: only canary SKU pushes live when SHADOW_MODE=false
	hCanary := newHarness(t, func(c *config.Config) {
		c.ShadowMode = false
		c.CanarySKUs = map[string]struct{}{
			"white-corduroy-s": {},
		}
	})
	if _, err := hCanary.engine.RunTick(ctx); err != nil {
		t.Fatalf("canary initial tick: %v", err)
	}
	dCanary := -3
	if _, _, err := hCanary.ledger.ApplyOfflineDelta(ctx, "prod-s", &dCanary, nil, "canary_allowed", ""); err != nil {
		t.Fatalf("canary delta s: %v", err)
	}
	if _, _, err := hCanary.ledger.ApplyOfflineDelta(ctx, "prod-m", &dCanary, nil, "canary_blocked", ""); err != nil {
		t.Fatalf("canary delta m: %v", err)
	}
	if _, err := hCanary.engine.RunTick(ctx); err != nil {
		t.Fatalf("canary push tick: %v", err)
	}

	twinS, _ := hCanary.twin.GetStock(614352999, 1153613647, 3)
	twinM, _ := hCanary.twin.GetStock(614352999, 1153613647, 4)
	if twinS != 7 {
		t.Fatalf("expected canary SKU pushed to twin=7, got %d", twinS)
	}
	if twinM != 10 {
		t.Fatalf("expected non-canary SKU untouched on twin=10, got %d", twinM)
	}
}

func TestMultiPageOrderPaginationAndStockFloorClamping(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()

	// Seed a high-stock SKU for 125-order multi-page cursor pagination (3 pages of limit=50)
	h.twin.SeedCatalogItem(mock.TwinCatalogItem{
		CatalogID:   700001,
		ProductID:   700002,
		ProductHash: "PAGINATEHASH",
		StyleID:     "STYLE-PAGE",
		SKUId:       "SKU-PAGINATE",
		Name:        "paginated tee",
		VariationID: 11,
		Variation:   "L",
		Inventory:   200,
	})
	if err := h.ledger.UpsertListingMapping(ctx, ledger.MappingInput{
		ProductID:         "prod-paginate",
		NormSKU:           "sku-paginate-l",
		InitialStock:      200,
		Channel:           ledger.ChannelMeesho,
		CatalogID:         700001,
		ExternalProductID: 700002,
		VariationID:       11,
		StyleID:           "STYLE-PAGE",
		SKUId:             "SKU-PAGINATE",
		VariationLabel:    "L",
	}); err != nil {
		t.Fatalf("map prod-paginate: %v", err)
	}

	// Seed a low-stock SKU (stock=3) for floor clamping test
	h.twin.SeedCatalogItem(mock.TwinCatalogItem{
		CatalogID:   700003,
		ProductID:   700004,
		ProductHash: "CLAMPHASH",
		StyleID:     "STYLE-CLAMP",
		SKUId:       "SKU-CLAMP",
		Name:        "clamped tee",
		VariationID: 12,
		Variation:   "XL",
		Inventory:   3,
	})
	if err := h.ledger.UpsertListingMapping(ctx, ledger.MappingInput{
		ProductID:         "prod-clamp",
		NormSKU:           "sku-clamp-xl",
		InitialStock:      3,
		Channel:           ledger.ChannelMeesho,
		CatalogID:         700003,
		ExternalProductID: 700004,
		VariationID:       12,
		StyleID:           "STYLE-CLAMP",
		SKUId:             "SKU-CLAMP",
		VariationLabel:    "XL",
	}); err != nil {
		t.Fatalf("map prod-clamp: %v", err)
	}

	orderAt := time.UnixMilli(h.cfg.SystemLaunchAtMs).Add(2 * time.Minute)
	const totalOrders = 125
	seenIDs := make(map[string]struct{}, totalOrders)
	for i := 0; i < totalOrders; i++ {
		subID, err := h.twin.SpawnOrder("SKU-PAGINATE", "L", 1, orderAt)
		if err != nil {
			t.Fatalf("spawn paginated order %d: %v", i, err)
		}
		seenIDs[subID] = struct{}{}
	}

	// Spawn 5 orders on stock=3 SKU + an offline -2 adjustment to test floor clamping at 0
	for i := 0; i < 5; i++ {
		if _, err := h.twin.SpawnOrder("SKU-CLAMP", "XL", 1, orderAt); err != nil {
			t.Fatalf("spawn clamp order %d: %v", i, err)
		}
	}
	neg2 := -2
	if _, _, err := h.ledger.ApplyOfflineDelta(ctx, "prod-clamp", &neg2, nil, "oversell_clamp", ""); err != nil {
		t.Fatalf("apply clamp delta: %v", err)
	}

	sum1, err := h.engine.RunTick(ctx)
	if err != nil {
		t.Fatalf("paginated tick 1: %v", err)
	}
	if sum1.OrdersProcessed != totalOrders+5 {
		t.Fatalf("expected %d orders processed across 3 pages, got %d", totalOrders+5, sum1.OrdersProcessed)
	}
	if got := h.stockOf("prod-paginate").Stock; got != 75 {
		t.Fatalf("expected stock=75 (200 - 125), got %d", got)
	}
	if got := h.stockOf("prod-clamp").Stock; got != 0 {
		t.Fatalf("expected stock clamped at 0, got %d", got)
	}
	if twinClamp, _ := h.twin.GetStock(700003, 700004, 12); twinClamp != 0 {
		t.Fatalf("expected twin stock clamped at 0, got %d", twinClamp)
	}

	// Verify zero duplicates or dropped items on replay tick
	sum2, err := h.engine.RunTick(ctx)
	if err != nil {
		t.Fatalf("paginated tick 2: %v", err)
	}
	if sum2.OrdersProcessed != 0 {
		t.Fatalf("expected 0 orders processed on replay, got %d", sum2.OrdersProcessed)
	}
	audit, err := h.ledger.ListAudit(ctx, 200)
	if err != nil {
		t.Fatalf("ListAudit: %v", err)
	}
	matched := 0
	for _, o := range audit.Orders {
		if _, ok := seenIDs[o.OrderItemID]; ok {
			matched++
		}
	}
	if matched != totalOrders {
		t.Fatalf("expected all %d paginated orders persisted, got %d", totalOrders, matched)
	}
}

func TestDebouncedPushCoalescingAndIdempotentAdjust(t *testing.T) {
	h := newHarness(t)
	defer h.engine.Stop()
	ctx := context.Background()

	// Initial sync so prod-s is SYNCED at 10
	if _, err := h.engine.RunTick(ctx); err != nil {
		t.Fatalf("initial tick: %v", err)
	}

	// Verify idempotent offline adjustment replay
	d1 := -2
	stock1, replayed1, err := h.ledger.ApplyOfflineDelta(ctx, "prod-s", &d1, nil, "pos_scan", "idem-key-001")
	if err != nil || replayed1 || stock1 != 8 {
		t.Fatalf("first adjust: stock=%d replayed=%v err=%v", stock1, replayed1, err)
	}
	for i := 0; i < 3; i++ {
		stockR, replayedR, errR := h.ledger.ApplyOfflineDelta(ctx, "prod-s", &d1, nil, "pos_scan", "idem-key-001")
		if errR != nil || !replayedR || stockR != 8 {
			t.Fatalf("replay %d: stock=%d replayed=%v err=%v", i, stockR, replayedR, errR)
		}
	}
	if _, err := h.engine.PushOnly(ctx); err != nil {
		t.Fatalf("push after idem: %v", err)
	}

	// Verify rapid burst of 5 POS scans coalesces into a single updateStock HTTP call
	h.engine.SetPushDebounce(300 * time.Millisecond)
	beforeCalls := h.twin.UpdateStockCount()
	minusOne := -1
	for i := 0; i < 5; i++ {
		if _, _, err := h.ledger.ApplyOfflineDelta(ctx, "prod-s", &minusOne, nil, "pos_burst", fmt.Sprintf("burst-%d", i)); err != nil {
			t.Fatalf("burst %d: %v", i, err)
		}
		h.engine.SchedulePush()
		time.Sleep(10 * time.Millisecond)
	}

	// Wait for debounce window + push completion
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if st, _ := h.twin.GetStock(614352999, 1153613647, 3); st == 3 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}

	twinStock, _ := h.twin.GetStock(614352999, 1153613647, 3)
	if twinStock != 3 {
		t.Fatalf("expected coalesced twin stock=3 (8 - 5), got %d", twinStock)
	}
	callsDelta := h.twin.UpdateStockCount() - beforeCalls
	if callsDelta != 1 {
		t.Fatalf("expected 5 rapid adjustments to coalesce into 1 updateStock call, got %d", callsDelta)
	}
}

type fakeSecondChannelDriver struct {
	mu          sync.Mutex
	pushedStock map[string]int
	pollCount   int
}

func (f *fakeSecondChannelDriver) Name() string { return ledger.ChannelFlipkart }
func (f *fakeSecondChannelDriver) CheckSession(ctx context.Context) (bool, error) {
	return true, nil
}
func (f *fakeSecondChannelDriver) FetchLiveCatalog(ctx context.Context) ([]drivers.CatalogVariation, error) {
	return nil, nil
}
func (f *fakeSecondChannelDriver) PushStock(ctx context.Context, req drivers.StockPushRequest) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.pushedStock == nil {
		f.pushedStock = make(map[string]int)
	}
	f.pushedStock[req.ProductID] = req.Inventory
	return nil
}
func (f *fakeSecondChannelDriver) PollOrders(ctx context.Context, status int, orderType string) ([]drivers.ChannelOrder, error) {
	f.mu.Lock()
	f.pollCount++
	f.mu.Unlock()
	return nil, nil
}
func (f *fakeSecondChannelDriver) PollReturns(ctx context.Context, shipmentStatus string) ([]drivers.ChannelReturn, error) {
	return nil, nil
}

func TestMultiChannelLoopAndDeduplicatedAlerts(t *testing.T) {
	var (
		alertMu sync.Mutex
		alerts  []engine.AlertPayload
	)
	webhookTS := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var p engine.AlertPayload
		if err := json.NewDecoder(r.Body).Decode(&p); err == nil {
			alertMu.Lock()
			alerts = append(alerts, p)
			alertMu.Unlock()
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer webhookTS.Close()

	countAlerts := func(alertType string) int {
		alertMu.Lock()
		defer alertMu.Unlock()
		n := 0
		for _, a := range alerts {
			if a.AlertType == alertType {
				n++
			}
		}
		return n
	}

	h := newHarness(t, func(c *config.Config) {
		c.AlertWebhookURL = webhookTS.URL
	})
	ctx := context.Background()

	// 1. Multi-channel engine loop: Meesho + fake Flipkart driver both sync in one RunTick
	fk := &fakeSecondChannelDriver{}
	if err := h.ledger.UpsertListingMapping(ctx, ledger.MappingInput{
		ProductID:         "prod-s",
		NormSKU:           "white-corduroy-s",
		InitialStock:      10,
		Channel:           ledger.ChannelFlipkart,
		SKUId:             "FK-WHITE-S",
		FSN:               "FSN123",
		ExternalListingID: "LST123",
		LocationID:        "LOC123",
		VariationLabel:    "S",
	}); err != nil {
		t.Fatalf("map flipkart listing: %v", err)
	}

	multiEng := engine.New(h.cfg, h.ledger, []drivers.ChannelDriver{h.client, fk}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	defer multiEng.Stop()

	d2 := -2
	if _, _, err := h.ledger.ApplyOfflineDelta(ctx, "prod-s", &d2, nil, "multi_channel_sale", ""); err != nil {
		t.Fatalf("offline delta: %v", err)
	}
	if _, err := multiEng.RunTick(ctx); err != nil {
		t.Fatalf("multi-channel tick: %v", err)
	}
	if twinS, _ := h.twin.GetStock(614352999, 1153613647, 3); twinS != 8 {
		t.Fatalf("expected Meesho stock=8, got %d", twinS)
	}
	fk.mu.Lock()
	fkStock := fk.pushedStock["prod-s"]
	fkPolls := fk.pollCount
	fk.mu.Unlock()
	if fkStock != 8 || fkPolls == 0 {
		t.Fatalf("expected Flipkart driver pushed=8 (got %d) and polled (got %d)", fkStock, fkPolls)
	}

	// 2. DRIFT alert fires when drift detected past 10-minute grace window
	if err := h.twin.SetManualUIStock(614352999, 1153613647, 3, 25); err != nil {
		t.Fatalf("drift twin: %v", err)
	}
	h.clock.Advance(11 * time.Minute)
	if _, err := multiEng.RunTick(ctx); err != nil {
		t.Fatalf("drift tick: %v", err)
	}
	if got := countAlerts(engine.AlertDriftDetected); got != 1 {
		t.Fatalf("expected 1 DRIFT_DETECTED alert, got %d", got)
	}

	// 3. SESSION_EXPIRED + CONSECUTIVE_TICK_FAILURES alerts with 30-min deduplication
	h.twin.ExpireSession(true)
	for i := 0; i < 4; i++ {
		if _, err := multiEng.RunTick(ctx); err == nil {
			t.Fatalf("expected error on expired session tick %d", i)
		}
	}
	if got := countAlerts(engine.AlertSessionExpired); got != 1 {
		t.Fatalf("expected SESSION_EXPIRED deduplicated to 1 within 30m, got %d", got)
	}
	if got := countAlerts(engine.AlertConsecutiveTickFailures); got != 1 {
		t.Fatalf("expected CONSECUTIVE_TICK_FAILURES deduplicated to 1 within 30m, got %d", got)
	}

	// Advance clock past 30-min cooldown -> alerts fire a second time
	h.clock.Advance(31 * time.Minute)
	if _, err := multiEng.RunTick(ctx); err == nil {
		t.Fatalf("expected error after cooldown")
	}
	if got := countAlerts(engine.AlertSessionExpired); got != 2 {
		t.Fatalf("expected SESSION_EXPIRED to fire again after 30m cooldown, got %d", got)
	}
	if got := countAlerts(engine.AlertConsecutiveTickFailures); got != 2 {
		t.Fatalf("expected CONSECUTIVE_TICK_FAILURES to fire again after 30m cooldown, got %d", got)
	}
}
