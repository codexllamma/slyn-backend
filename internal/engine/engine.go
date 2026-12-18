package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"slyn-sync/internal/config"
	"slyn-sync/internal/drivers"
	"slyn-sync/internal/drivers/meesho"
	"slyn-sync/internal/ledger"
)

// TickSummary reports the work performed in one RunTick cycle across all registered channels.
type TickSummary struct {
	OrdersProcessed int      `json:"orders_processed"`
	PushedCount     int      `json:"pushed_count"`
	DriftDetected   int      `json:"drift_detected"`
	ShadowMode      bool     `json:"shadow_mode"`
	Warnings        []string `json:"warnings,omitempty"`
}

// HealthStatus exposes engine liveness and session state for /health.
type HealthStatus struct {
	ShadowMode         bool  `json:"shadow_mode"`
	MeeshoSessionValid bool  `json:"meesho_session_valid"`
	LastSyncAt         int64 `json:"last_sync_at"`
}

// Engine serializes marketplace polling, stock pushes, and drift detection across all registered channels.
type Engine struct {
	ledger       *ledger.Ledger
	drivers      []drivers.ChannelDriver
	alerter      *Alerter
	logger       *slog.Logger
	supplierID            int64
	pollInterval          time.Duration
	canarySKUs            map[string]struct{}
	playwrightAutoRelogin bool

	mu                  sync.Mutex
	consecutiveFailures int
	shadowMode          atomic.Bool
	shadowAuditLogged   atomic.Bool
	meeshoSessionValid  atomic.Bool
	lastSyncAt          atomic.Int64

	reconnectMapMu sync.Mutex
	reconnectMu    map[string]*sync.Mutex

	debounceMu     sync.Mutex
	debounceWindow time.Duration
	debounceTimer  *time.Timer
	stopped        bool
}

// New constructs a multi-channel Engine bound to a Ledger and one or more ChannelDrivers.
func New(cfg config.Config, l *ledger.Ledger, channelDrivers []drivers.ChannelDriver, logger *slog.Logger) *Engine {
	if logger == nil {
		logger = slog.Default()
	}
	filtered := make([]drivers.ChannelDriver, 0, len(channelDrivers))
	for _, d := range channelDrivers {
		if d != nil {
			filtered = append(filtered, d)
		}
	}
	e := &Engine{
		ledger:         l,
		drivers:        filtered,
		alerter:        NewAlerter(cfg.AlertWebhookURL, l.Clock(), logger),
		logger:         logger,
		supplierID:            cfg.MeeshoSupplierID,
		pollInterval:          cfg.PollInterval,
		canarySKUs:            cfg.CanarySKUs,
		playwrightAutoRelogin: cfg.PlaywrightAutoRelogin,
		debounceWindow:        200 * time.Millisecond,
		reconnectMu:           make(map[string]*sync.Mutex),
	}
	e.shadowMode.Store(cfg.ShadowMode)
	return e
}

// SetPushDebounce overrides the debounce window used by SchedulePush.
func (e *Engine) SetPushDebounce(d time.Duration) {
	e.debounceMu.Lock()
	defer e.debounceMu.Unlock()
	e.debounceWindow = d
}

// Stop cancels any pending debounced push timer during graceful shutdown.
func (e *Engine) Stop() {
	e.debounceMu.Lock()
	defer e.debounceMu.Unlock()
	e.stopped = true
	if e.debounceTimer != nil {
		e.debounceTimer.Stop()
		e.debounceTimer = nil
	}
}

// SchedulePush coalesces rapid bursts of offline adjustments into a single serialized PushOnly call.
func (e *Engine) SchedulePush() {
	e.debounceMu.Lock()
	defer e.debounceMu.Unlock()
	if e.stopped {
		return
	}
	window := e.debounceWindow
	if window <= 0 {
		window = 200 * time.Millisecond
	}
	if e.debounceTimer != nil {
		e.debounceTimer.Reset(window)
		return
	}
	e.debounceTimer = time.AfterFunc(window, func() {
		e.debounceMu.Lock()
		e.debounceTimer = nil
		stopped := e.stopped
		e.debounceMu.Unlock()
		if stopped {
			return
		}
		pushCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if _, err := e.PushOnly(pushCtx); err != nil {
			e.logger.Warn("debounced outbound push failed", "err", err)
		}
	})
}

// SetShadowMode toggles shadow mode safely at runtime.
func (e *Engine) SetShadowMode(enabled bool) {
	e.shadowMode.Store(enabled)
}

// SetSessionValid updates the cached Meesho session health flag.
func (e *Engine) SetSessionValid(valid bool) {
	e.meeshoSessionValid.Store(valid)
}

// Status returns current health metadata for /health.
func (e *Engine) Status() HealthStatus {
	return HealthStatus{
		ShadowMode:         e.shadowMode.Load(),
		MeeshoSessionValid: e.meeshoSessionValid.Load(),
		LastSyncAt:         e.lastSyncAt.Load(),
	}
}

const (
	channelSyncTimeout = 20 * time.Second
	dbOpTimeout        = 15 * time.Second
)

func dbCtx(parent context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(parent), dbOpTimeout)
}

// StartBackground launches the 4-minute sync ticker and 20-minute session heartbeat across all drivers.
func (e *Engine) StartBackground(ctx context.Context) {
	interval := e.pollInterval
	if interval <= 0 {
		interval = 4 * time.Minute
	}

	e.checkAllSessions(ctx)

	// Run initial sync immediately on boot before entering the ticker loop.
	if _, err := e.RunTick(ctx); err != nil {
		e.logger.Error("initial startup sync tick failed", "err", err)
	}

	syncTicker := time.NewTicker(interval)
	meeshoHeartbeat := time.NewTicker(20 * time.Minute)
	flipkartHeartbeat := time.NewTicker(25 * time.Minute)
	defer syncTicker.Stop()
	defer meeshoHeartbeat.Stop()
	defer flipkartHeartbeat.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-syncTicker.C:
			if _, err := e.RunTick(ctx); err != nil {
				e.logger.Error("background sync tick failed", "err", err)
			}
		case <-meeshoHeartbeat.C:
			hbCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
			e.checkChannelSession(hbCtx, ledger.ChannelMeesho)
			cancel()
		case <-flipkartHeartbeat.C:
			hbCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
			e.checkChannelSession(hbCtx, ledger.ChannelFlipkart)
			cancel()
		}
	}
}

func (e *Engine) checkAllSessions(ctx context.Context) {
	for _, drv := range e.drivers {
		e.checkDriverSession(ctx, drv)
	}
}

func (e *Engine) checkChannelSession(ctx context.Context, channel string) {
	if drv := e.driverByName(channel); drv != nil {
		e.checkDriverSession(ctx, drv)
	}
}

func (e *Engine) checkDriverSession(ctx context.Context, drv drivers.ChannelDriver) {
	ch := drv.Name()
	ok, err := drv.CheckSession(ctx)
	if err != nil && e.tryTier1AutoHeal(ctx, ch, err) {
		ok, err = drv.CheckSession(ctx)
	}
	if ch == ledger.ChannelMeesho {
		e.meeshoSessionValid.Store(err == nil && ok)
	}
	if err != nil {
		e.logger.Warn("session heartbeat failed", "channel", ch, "err", err)
		if errors.Is(err, drivers.ErrSessionExpired) {
			_ = e.ledger.UpsertChannelHealth(ctx, ch, ledger.HealthSessionExpired, err.Error(), false)
			e.alerter.Notify(ctx, AlertSessionExpired, ch, "channel session expired and auto-refresh failed", map[string]any{
				"error": err.Error(),
			})
		} else {
			_ = e.ledger.UpsertChannelHealth(ctx, ch, ledger.HealthDegraded, err.Error(), false)
		}
	} else {
		_ = e.ledger.UpsertChannelHealth(ctx, ch, ledger.HealthActive, "", true)
		e.logger.Info("session heartbeat checked", "channel", ch, "valid", ok)
	}
}

// RunTick runs one serialized cycle across all registered channels:
// PollOrders -> PollReturns -> PushPendingStock -> VerifyLiveCatalogDrift.
func (e *Engine) RunTick(ctx context.Context) (TickSummary, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	startedAt := time.Now()
	summary := TickSummary{
		ShadowMode: e.shadowMode.Load(),
	}
	e.logger.Info("sync cycle started", "shadow_mode", summary.ShadowMode)

	channelCounts := make(map[string]int, len(e.drivers))
	var tickErrs []error
	for _, drv := range e.drivers {
		chCtx, chCancel := context.WithTimeout(ctx, channelSyncTimeout)
		n, err := e.runChannelTickLocked(ctx, chCtx, drv, &summary)
		chCancel()
		channelCounts[drv.Name()] = n
		if err != nil {
			tickErrs = append(tickErrs, fmt.Errorf("[%s] %w", drv.Name(), err))
		}
	}

	if summary.ShadowMode && !e.shadowAuditLogged.Swap(true) {
		auditCtx, auditCancel := dbCtx(ctx)
		e.auditShadowSKUDriftLocked(auditCtx, &summary)
		auditCancel()
	}

	durationMs := time.Since(startedAt).Milliseconds()
	e.logger.Info("sync cycle completed",
		"meesho_items", channelCounts[ledger.ChannelMeesho],
		"flipkart_items", channelCounts[ledger.ChannelFlipkart],
		"orders_processed", summary.OrdersProcessed,
		"pushed_count", summary.PushedCount,
		"drift_detected", summary.DriftDetected,
		"duration_ms", durationMs,
		"error_count", len(tickErrs),
	)

	if len(tickErrs) > 0 {
		e.consecutiveFailures++
		joined := errors.Join(tickErrs...)
		if e.consecutiveFailures >= 3 {
			e.alerter.Notify(ctx, AlertConsecutiveTickFailures, "", fmt.Sprintf("%d consecutive sync tick failures", e.consecutiveFailures), map[string]any{
				"consecutive_failures": e.consecutiveFailures,
				"error":                joined.Error(),
			})
		}
		return summary, joined
	}

	e.consecutiveFailures = 0
	e.lastSyncAt.Store(e.ledger.Clock().NowMs())
	return summary, nil
}

// auditShadowSKUDriftLocked logs warnings during initial SHADOW_MODE=true sync for:
// (a) unlinked single-channel SKUs with no counterpart on the other channel, and
// (b) linked cross-channel SKUs whose live starting quantities differ between Meesho and Flipkart.
func (e *Engine) auditShadowSKUDriftLocked(ctx context.Context, summary *TickSummary) {
	items, err := e.ledger.ListInventory(ctx)
	if err != nil {
		e.logger.Warn("shadow audit failed to list inventory", "error", err)
		return
	}

	meeshoEnabled := e.driverByName(ledger.ChannelMeesho) != nil
	flipkartEnabled := e.driverByName(ledger.ChannelFlipkart) != nil

	var linkedDualCount, unlinkedCount, driftCount int
	for _, it := range items {
		masterSKU := it.NormSKU
		if masterSKU == "" {
			masterSKU = it.ProductID
		}
		mStat, hasMeesho := it.Channels[ledger.ChannelMeesho]
		fStat, hasFlipkart := it.Channels[ledger.ChannelFlipkart]

		switch {
		case meeshoEnabled && flipkartEnabled && hasMeesho && !hasFlipkart:
			unlinkedCount++
			msg := fmt.Sprintf("[SHADOW_AUDIT] unlinked single-channel SKU master_sku=%s product_id=%s linked_channel=%s missing_channel=%s",
				masterSKU, it.ProductID, ledger.ChannelMeesho, ledger.ChannelFlipkart)
			e.logger.Warn(msg, "master_sku", masterSKU, "product_id", it.ProductID, "linked_channel", ledger.ChannelMeesho, "missing_channel", ledger.ChannelFlipkart)
			summary.Warnings = append(summary.Warnings, msg)
		case meeshoEnabled && flipkartEnabled && hasFlipkart && !hasMeesho:
			unlinkedCount++
			msg := fmt.Sprintf("[SHADOW_AUDIT] unlinked single-channel SKU master_sku=%s product_id=%s linked_channel=%s missing_channel=%s",
				masterSKU, it.ProductID, ledger.ChannelFlipkart, ledger.ChannelMeesho)
			e.logger.Warn(msg, "master_sku", masterSKU, "product_id", it.ProductID, "linked_channel", ledger.ChannelFlipkart, "missing_channel", ledger.ChannelMeesho)
			summary.Warnings = append(summary.Warnings, msg)
		case meeshoEnabled && flipkartEnabled && hasMeesho && hasFlipkart:
			linkedDualCount++
			if mStat.MarketplaceStock != fStat.MarketplaceStock {
				driftCount++
				msg := fmt.Sprintf("[SHADOW_AUDIT] cross-channel initial stock drift master_sku=%s product_id=%s meesho_qty=%d flipkart_qty=%d",
					masterSKU, it.ProductID, mStat.MarketplaceStock, fStat.MarketplaceStock)
				e.logger.Warn(msg, "master_sku", masterSKU, "product_id", it.ProductID, "meesho_qty", mStat.MarketplaceStock, "flipkart_qty", fStat.MarketplaceStock)
				summary.Warnings = append(summary.Warnings, msg)
			}
		}
	}

	e.logger.Info("[SHADOW_AUDIT] summary",
		"total_master_skus", len(items),
		"linked_dual_channel", linkedDualCount,
		"unlinked_single_channel", unlinkedCount,
		"quantity_drift_count", driftCount,
	)
}

func (e *Engine) runChannelTickLocked(parentCtx, chCtx context.Context, drv drivers.ChannelDriver, summary *TickSummary) (int, error) {
	ch := drv.Name()
	var channelErrs []error

	// 1. Fetch live catalog first (and in SHADOW_MODE, persist into master_inventory immediately)
	// so total_master_skus and [SHADOW_AUDIT] always populate even if order/return polling fails.
	liveCatalog, catErr := drv.FetchLiveCatalog(chCtx)
	if catErr != nil {
		e.handleAuthError(parentCtx, ch, catErr)
		channelErrs = append(channelErrs, fmt.Errorf("fetch live catalog: %w", catErr))
	} else {
		if ch == ledger.ChannelMeesho {
			e.meeshoSessionValid.Store(true)
		}
		if summary.ShadowMode {
			bootCtx, bootCancel := dbCtx(parentCtx)
			if ch == ledger.ChannelMeesho {
				bootItems := make([]ledger.BootstrapCatalogItem, 0, len(liveCatalog))
				for _, it := range liveCatalog {
					bootItems = append(bootItems, ledger.BootstrapCatalogItem{
						CatalogID:   it.CatalogID,
						ProductID:   it.ProductID,
						VariationID: it.VariationID,
						StyleID:     it.StyleID,
						SKUId:       it.SKUId,
						Variation:   it.Variation,
						Name:        it.Name,
						Inventory:   it.Inventory,
					})
				}
				if _, bootErr := e.ledger.BootstrapMeeshoCatalog(bootCtx, bootItems); bootErr != nil {
					e.logger.Warn("meesho catalog upsert warning", "err", bootErr)
				}
			} else if ch == ledger.ChannelFlipkart {
				bootItems := make([]ledger.FlipkartBootstrapItem, 0, len(liveCatalog))
				for _, it := range liveCatalog {
					bootItems = append(bootItems, ledger.FlipkartBootstrapItem{
						SKUId:      it.SKUId,
						FSN:        it.FSN,
						ListingID:  it.ListingID,
						LocationID: it.LocationID,
						Title:      it.Title,
						Inventory:  it.Inventory,
					})
				}
				if _, bootErr := e.ledger.BootstrapFlipkartCatalog(bootCtx, bootItems); bootErr != nil {
					e.logger.Warn("flipkart catalog upsert warning", "err", bootErr)
				}
			}
			bootCancel()
		}
	}

	// 2. Poll pending (deduct) and cancelled (restock) orders (isolated)
	var polledOrders []drivers.ChannelOrder
	if pendingOrders, err := drv.PollOrders(chCtx, 1, "pending"); err != nil {
		e.handleAuthError(parentCtx, ch, err)
		e.logger.Warn("poll pending orders failed", "channel", ch, "err", err)
		channelErrs = append(channelErrs, fmt.Errorf("poll pending orders: %w", err))
	} else {
		polledOrders = append(polledOrders, pendingOrders...)
	}
	if cancelledOrders, err := drv.PollOrders(chCtx, 5, "cancelled"); err != nil {
		e.handleAuthError(parentCtx, ch, err)
		e.logger.Warn("poll cancelled orders failed", "channel", ch, "err", err)
		channelErrs = append(channelErrs, fmt.Errorf("poll cancelled orders: %w", err))
	} else {
		polledOrders = append(polledOrders, cancelledOrders...)
	}

	for _, ord := range polledOrders {
		ordCtx, ordCancel := dbCtx(parentCtx)
		pid, resolveErr := e.ledger.ResolveChannelListing(ordCtx, ch, ord.ProductSKU, ord.Variation)
		if resolveErr != nil {
			ordCancel()
			summary.Warnings = append(summary.Warnings, fmt.Sprintf("unmapped order %s (%s/%s)", ord.SubOrderNum, ord.ProductSKU, ord.Variation))
			continue
		}
		res, applyErr := e.ledger.ApplyOrderEvent(ordCtx, ledger.OrderEvent{
			Channel:         ch,
			OrderItemID:     ord.SubOrderNum,
			ProductID:       pid,
			Qty:             ord.Quantity,
			Status:          ord.Status,
			OrderCreatedAt:  ord.OrderCreatedAt,
			StatusUpdatedAt: ord.StatusUpdatedAt,
		})
		ordCancel()
		if applyErr != nil {
			channelErrs = append(channelErrs, fmt.Errorf("apply order %s: %w", ord.SubOrderNum, applyErr))
			continue
		}
		if res.Deducted || res.Restocked {
			summary.OrdersProcessed++
		}
	}

	// 3. Poll returns (intransit -> hold, delivered -> restock) (isolated)
	var polledReturns []drivers.ChannelReturn
	if inTransitReturns, err := drv.PollReturns(chCtx, "intransit"); err != nil {
		e.handleAuthError(parentCtx, ch, err)
		e.logger.Warn("poll intransit returns failed", "channel", ch, "err", err)
		channelErrs = append(channelErrs, fmt.Errorf("poll intransit returns: %w", err))
	} else {
		polledReturns = append(polledReturns, inTransitReturns...)
	}
	if deliveredReturns, err := drv.PollReturns(chCtx, "delivered"); err != nil {
		e.handleAuthError(parentCtx, ch, err)
		e.logger.Warn("poll delivered returns failed", "channel", ch, "err", err)
		channelErrs = append(channelErrs, fmt.Errorf("poll delivered returns: %w", err))
	} else {
		polledReturns = append(polledReturns, deliveredReturns...)
	}

	for _, ret := range polledReturns {
		retCtx, retCancel := dbCtx(parentCtx)
		pid, resolveErr := e.ledger.ResolveChannelListing(retCtx, ch, ret.ProductSKU, ret.Variation)
		if resolveErr != nil {
			retCancel()
			summary.Warnings = append(summary.Warnings, fmt.Sprintf("unmapped return %s (%s/%s)", ret.SubOrderNum, ret.ProductSKU, ret.Variation))
			continue
		}
		res, applyErr := e.ledger.ApplyOrderEvent(retCtx, ledger.OrderEvent{
			Channel:         ch,
			OrderItemID:     ret.SubOrderNum,
			ProductID:       pid,
			Qty:             ret.Quantity,
			Status:          ret.Status,
			StatusUpdatedAt: ret.StatusUpdatedAt,
		})
		retCancel()
		if applyErr != nil {
			channelErrs = append(channelErrs, fmt.Errorf("apply return %s: %w", ret.SubOrderNum, applyErr))
			continue
		}
		if res.Deducted || res.Restocked {
			summary.OrdersProcessed++
		}
	}

	// 4. Push pending stock (respecting SHADOW_MODE & CANARY_SKUS)
	pushed, pushErr := e.pushPendingForDriverLocked(parentCtx, chCtx, drv)
	summary.PushedCount += pushed
	if pushErr != nil {
		channelErrs = append(channelErrs, pushErr)
	}

	// 5. Verify live catalog snapshot against 10-minute drift grace window
	if catErr == nil {
		snapItems := make([]ledger.LiveCatalogSnapshotItem, 0, len(liveCatalog))
		for _, c := range liveCatalog {
			snapItems = append(snapItems, ledger.LiveCatalogSnapshotItem{
				CatalogID:   c.CatalogID,
				ProductID:   c.ProductID,
				VariationID: c.VariationID,
				Inventory:   c.Inventory,
			})
		}
		snapCtx, snapCancel := dbCtx(parentCtx)
		driftCount, snapErr := e.ledger.VerifyLiveSnapshot(snapCtx, ch, snapItems)
		snapCancel()
		if snapErr != nil {
			channelErrs = append(channelErrs, fmt.Errorf("verify live snapshot: %w", snapErr))
		} else {
			summary.DriftDetected += driftCount
			if driftCount > 0 {
				e.alerter.Notify(parentCtx, AlertDriftDetected, ch, fmt.Sprintf("detected %d drifted listing(s) on %s", driftCount, ch), map[string]any{
					"drift_count": driftCount,
				})
			}
		}
	}

	return len(liveCatalog), errors.Join(channelErrs...)
}

func (e *Engine) handleAuthError(ctx context.Context, ch string, err error) {
	if !errors.Is(err, drivers.ErrSessionExpired) {
		return
	}
	if ch == ledger.ChannelMeesho {
		e.meeshoSessionValid.Store(false)
	}
	healthCtx, healthCancel := dbCtx(ctx)
	_ = e.ledger.UpsertChannelHealth(healthCtx, ch, ledger.HealthSessionExpired, err.Error(), false)
	healthCancel()
	e.alerter.Notify(ctx, AlertSessionExpired, ch, fmt.Sprintf("%s session expired (401/403) and auto-refresh failed", ch), map[string]any{
		"error": err.Error(),
	})
}

// PushOnly pushes any pending outbound stock changes immediately across all registered drivers.
func (e *Engine) PushOnly(ctx context.Context) (int, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	total := 0
	var errs []error
	for _, drv := range e.drivers {
		chCtx, chCancel := context.WithTimeout(ctx, channelSyncTimeout)
		pushed, err := e.pushPendingForDriverLocked(ctx, chCtx, drv)
		chCancel()
		total += pushed
		if err != nil {
			errs = append(errs, fmt.Errorf("[%s] %w", drv.Name(), err))
		}
	}
	return total, errors.Join(errs...)
}

func (e *Engine) pushPendingForDriverLocked(parentCtx, chCtx context.Context, drv drivers.ChannelDriver) (int, error) {
	ch := drv.Name()
	shadow := e.shadowMode.Load()
	qCtx, qCancel := dbCtx(parentCtx)
	pending, err := e.ledger.PendingPushes(qCtx, ch, shadow)
	qCancel()
	if err != nil {
		return 0, err
	}
	ctx := chCtx

	// Batched push path for drivers implementing drivers.BatchStockPusher (e.g. Flipkart).
	if batcher, ok := drv.(drivers.BatchStockPusher); ok && !shadow {
		reqs := make([]drivers.StockPushRequest, 0, len(pending))
		bySKU := make(map[string]ledger.PendingPush, len(pending))
		for _, item := range pending {
			if !e.isCanaryAllowed(item) {
				e.logger.Debug("skipping non-canary listing", "channel", ch, "product_id", item.ProductID, "norm_sku", item.NormSKU)
				continue
			}
			reqs = append(reqs, drivers.StockPushRequest{
				ProductID:           item.ProductID,
				NormSKU:             item.NormSKU,
				CatalogID:           item.ExternalCatalogID,
				ExternalProductID:   item.ExternalProductID,
				ExternalVariationID: item.ExternalVariationID,
				SKUId:               item.SKUId,
				FSN:                 item.FSN,
				LocationID:          item.LocationID,
				Inventory:           item.Stock,
			})
			bySKU[item.SKUId] = item
		}
		if len(reqs) == 0 {
			return 0, nil
		}
		batchErrs := batcher.PushStockBatch(ctx, reqs)
		// Tier 1 silent auto-heal if any error is ErrSessionExpired
		for _, bErr := range batchErrs {
			if e.tryTier1AutoHeal(ctx, ch, bErr) {
				batchErrs = batcher.PushStockBatch(ctx, reqs)
			}
			break
		}
		pushedCount := 0
		var firstErr error
		for _, r := range reqs {
			item := bySKU[r.SKUId]
			if bErr, failed := batchErrs[r.SKUId]; failed {
				_ = e.ledger.MarkOutboxFailed(ctx, ch, item.ProductID, item.Stock, bErr.Error())
				e.handleAuthError(ctx, ch, bErr)
				if firstErr == nil {
					firstErr = fmt.Errorf("push stock for %s: %w", item.ProductID, bErr)
				}
				continue
			}
			if err := e.ledger.MarkPushed(ctx, item.ProductID, ch, item.Stock); err != nil {
				return pushedCount, err
			}
			pushedCount++
		}
		return pushedCount, firstErr
	}

	pushedCount := 0
	for _, item := range pending {
		if shadow {
			payload, err := meesho.BuildUpdateStockPayload(
				e.supplierID, item.ExternalCatalogID, item.ExternalProductID, item.ExternalVariationID, item.Stock,
			)
			if err != nil {
				return pushedCount, err
			}
			if err := e.ledger.MarkShadowPushed(ctx, item.ProductID, ch, item.Stock, string(payload)); err != nil {
				return pushedCount, err
			}
			e.logger.Info("shadow push recorded", "channel", ch, "product_id", item.ProductID, "payload", string(payload))
			pushedCount++
			continue
		}

		if !e.isCanaryAllowed(item) {
			e.logger.Debug("skipping non-canary listing", "channel", ch, "product_id", item.ProductID, "norm_sku", item.NormSKU)
			continue
		}

		pushReq := drivers.StockPushRequest{
			ProductID:           item.ProductID,
			NormSKU:             item.NormSKU,
			CatalogID:           item.ExternalCatalogID,
			ExternalProductID:   item.ExternalProductID,
			ExternalVariationID: item.ExternalVariationID,
			SKUId:               item.SKUId,
			FSN:                 item.FSN,
			LocationID:          item.LocationID,
			Inventory:           item.Stock,
		}
		err := drv.PushStock(ctx, pushReq)
		if err != nil && e.tryTier1AutoHeal(ctx, ch, err) {
			err = drv.PushStock(ctx, pushReq)
		}
		if err != nil {
			_ = e.ledger.MarkOutboxFailed(ctx, ch, item.ProductID, item.Stock, err.Error())
			e.handleAuthError(ctx, ch, err)
			return pushedCount, fmt.Errorf("push stock for %s: %w", item.ProductID, err)
		}
		if err := e.ledger.MarkPushed(ctx, item.ProductID, ch, item.Stock); err != nil {
			return pushedCount, err
		}
		pushedCount++
	}
	return pushedCount, nil
}

func (e *Engine) isCanaryAllowed(item ledger.PendingPush) bool {
	if len(e.canarySKUs) == 0 {
		return true
	}
	candidates := []string{item.ProductID, item.NormSKU, item.SKUId, item.StyleID}
	for _, c := range candidates {
		if c == "" {
			continue
		}
		if _, ok := e.canarySKUs[strings.ToLower(strings.TrimSpace(c))]; ok {
			return true
		}
	}
	return false
}
