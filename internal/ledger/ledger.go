package ledger

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

const (
	ChannelMeesho   = "MEESHO"
	ChannelFlipkart = "FLIPKART"

	StatusPlaced          = "PLACED"
	StatusShipped         = "SHIPPED"
	StatusCancelled       = "CANCELLED"
	StatusReturnInTransit = "RETURN_IN_TRANSIT"
	StatusReturnDelivered = "RETURN_DELIVERED"

	SyncPending = "PENDING"
	SyncSynced  = "SYNCED"
	SyncDrift   = "DRIFT"
	SyncShadow  = "SHADOW"

	DriftGraceWindowMs int64 = 600_000 // 10 minutes
)

var (
	ErrListingNotFound = errors.New("channel listing not found")
	ErrProductNotFound = errors.New("product not found in master inventory")
)

// Clock supplies current Unix milliseconds, allowing deterministic virtual time in tests.
type Clock interface {
	NowMs() int64
}

// RealClock returns wall-clock Unix milliseconds.
type RealClock struct{}

func (RealClock) NowMs() int64 {
	return time.Now().UnixMilli()
}

// Ledger wraps the single-writer SQLite WAL state machine.
type Ledger struct {
	db               *sql.DB
	clock            Clock
	systemLaunchAtMs int64
}

// MappingInput binds an OMS product_id to a marketplace listing.
type MappingInput struct {
	ProductID         string `json:"product_id"`
	NormSKU           string `json:"norm_sku"`
	InitialStock      int    `json:"initial_stock"`
	Channel           string `json:"channel"`
	CatalogID         int64  `json:"catalog_id"`
	ExternalProductID int64  `json:"external_product_id"`
	VariationID       int64  `json:"variation_id"`
	StyleID           string `json:"style_id"`
	SKUId             string `json:"sku_id"`
	VariationLabel    string `json:"variation_label"`
	FSN               string `json:"fsn,omitempty"`
	ExternalListingID string `json:"external_listing_id,omitempty"`
	LocationID        string `json:"location_id,omitempty"`
}

// OrderEvent represents a normalized marketplace order or return state transition.
type OrderEvent struct {
	Channel         string
	OrderItemID     string
	ProductID       string
	Qty             int
	Status          string
	OrderCreatedAt  int64
	StatusUpdatedAt int64
}

// OrderApplyResult summarizes the state-machine outcome of applying an OrderEvent.
type OrderApplyResult struct {
	Deducted             bool
	Restocked            bool
	IgnoredPreLaunch     bool
	UnseenCancelOrReturn bool
	NoOp                 bool
}

// PendingPush describes a master_inventory row that needs outbound marketplace sync.
type PendingPush struct {
	ProductID           string
	NormSKU             string
	Stock               int
	Channel             string
	ExternalCatalogID   int64
	ExternalProductID   int64
	ExternalVariationID int64
	StyleID             string
	SKUId               string
	VariationLabel      string
	FSN                 string
	ExternalListingID   string
	LocationID          string
	SyncStatus          string
	MasterUpdatedAt     int64
}

// LiveCatalogSnapshotItem represents one live variation count fetched from a channel.
type LiveCatalogSnapshotItem struct {
	CatalogID   int64
	ProductID   int64
	VariationID int64
	Inventory   int
}

// ChannelStatusView represents per-channel sync snapshot status for an inventory item.
type ChannelStatusView struct {
	MarketplaceStock int    `json:"marketplace_stock"`
	LastPushedStock  int    `json:"last_pushed_stock"`
	LastPushedAt     int64  `json:"last_pushed_at"`
	ChannelUpdatedAt int64  `json:"channel_updated_at"`
	SyncStatus       string `json:"sync_status"`
}

// InventoryItemView is returned by GET /api/v1/inventory.
type InventoryItemView struct {
	ProductID string                       `json:"product_id"`
	NormSKU   string                       `json:"norm_sku"`
	Stock     int                          `json:"stock"`
	UpdatedAt int64                        `json:"updated_at"`
	Channels  map[string]ChannelStatusView `json:"channels"`
}

// AuditLogRow mirrors sync_audit_log.
type AuditLogRow struct {
	ID          int64  `json:"id"`
	TS          int64  `json:"ts"`
	Channel     string `json:"channel"`
	EventType   string `json:"event_type"`
	ProductID   string `json:"product_id"`
	DetailsJSON string `json:"details_json"`
}

// ChannelOrderRow mirrors channel_orders.
type ChannelOrderRow struct {
	Channel         string `json:"channel"`
	OrderItemID     string `json:"order_item_id"`
	ProductID       string `json:"product_id"`
	Qty             int    `json:"qty"`
	Status          string `json:"status"`
	OrderCreatedAt  int64  `json:"order_created_at"`
	StatusUpdatedAt int64  `json:"status_updated_at"`
	DeductedAt      *int64 `json:"deducted_at,omitempty"`
	RestockedAt     *int64 `json:"restocked_at,omitempty"`
}

// AuditView combines recent audit logs and order records.
type AuditView struct {
	AuditLogs []AuditLogRow     `json:"audit_logs"`
	Orders    []ChannelOrderRow `json:"orders"`
}

// BootstrapCatalogItem represents one live Meesho catalog variation for auto-bootstrap.
type BootstrapCatalogItem struct {
	CatalogID   int64
	ProductID   int64
	VariationID int64
	StyleID     string
	SKUId       string
	Name        string
	Variation   string
	Inventory   int
}

// BootstrapMappedItem describes one variation created during auto-bootstrap.
type BootstrapMappedItem struct {
	ProductID   string `json:"product_id"`
	NormSKU     string `json:"norm_sku"`
	Stock       int    `json:"stock"`
	CatalogID   int64  `json:"catalog_id"`
	ExternalID  int64  `json:"external_product_id"`
	VariationID int64  `json:"variation_id"`
}

// BootstrapResult summarizes POST /api/v1/channels/meesho/bootstrap.
type BootstrapResult struct {
	TotalSeen int                   `json:"total_seen"`
	Created   int                   `json:"created"`
	Skipped   int                   `json:"skipped"`
	Items     []BootstrapMappedItem `json:"items"`
}

// Open initializes SQLite with WAL mode, busy_timeout(5000), foreign_keys(ON), and MaxOpenConns(1).
func Open(dbPath string, clock Clock, systemLaunchAtMs int64) (*Ledger, error) {
	if clock == nil {
		clock = RealClock{}
	}
	if dbPath != ":memory:" && !strings.HasPrefix(dbPath, "file:") {
		dir := filepath.Dir(dbPath)
		if dir != "" && dir != "." {
			if err := os.MkdirAll(dir, 0o755); err != nil {
				return nil, fmt.Errorf("create db dir: %w", err)
			}
		}
	}

	dsn := dbPath
	if !strings.HasPrefix(dsn, "file:") {
		dsn = "file:" + filepath.ToSlash(dbPath)
	}
	sep := "?"
	if strings.Contains(dsn, "?") {
		sep = "&"
	}
	dsn += sep + "_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=foreign_keys(ON)"

	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	l := &Ledger{
		db:               db,
		clock:            clock,
		systemLaunchAtMs: systemLaunchAtMs,
	}
	if err := l.migrate(); err != nil {
		_ = db.Close()
		return nil, err
	}
	return l, nil
}

// Close closes the underlying SQLite connection.
func (l *Ledger) Close() error {
	return l.db.Close()
}

// Clock returns the configured Clock.
func (l *Ledger) Clock() Clock {
	return l.clock
}

func (l *Ledger) migrate() error {
	const schema = `
CREATE TABLE IF NOT EXISTS master_inventory (
	product_id TEXT PRIMARY KEY,
	norm_sku TEXT UNIQUE NOT NULL,
	stock INTEGER NOT NULL DEFAULT 0,
	updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS channel_listings (
	product_id TEXT NOT NULL,
	channel TEXT NOT NULL,
	external_catalog_id INTEGER NOT NULL DEFAULT 0,
	external_product_id INTEGER NOT NULL DEFAULT 0,
	external_variation_id INTEGER NOT NULL DEFAULT 0,
	style_id TEXT NOT NULL DEFAULT '',
	sku_id TEXT NOT NULL DEFAULT '',
	variation_label TEXT NOT NULL DEFAULT '',
	fsn TEXT NOT NULL DEFAULT '',
	external_listing_id TEXT NOT NULL DEFAULT '',
	location_id TEXT NOT NULL DEFAULT '',
	PRIMARY KEY (product_id, channel),
	FOREIGN KEY (product_id) REFERENCES master_inventory(product_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS channel_snapshot (
	product_id TEXT NOT NULL,
	channel TEXT NOT NULL,
	marketplace_stock INTEGER NOT NULL DEFAULT 0,
	last_pushed_stock INTEGER NOT NULL DEFAULT -1,
	last_pushed_at INTEGER NOT NULL DEFAULT 0,
	channel_updated_at INTEGER NOT NULL DEFAULT 0,
	sync_status TEXT NOT NULL DEFAULT 'PENDING',
	PRIMARY KEY (product_id, channel),
	FOREIGN KEY (product_id) REFERENCES master_inventory(product_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS channel_orders (
	channel TEXT NOT NULL,
	order_item_id TEXT NOT NULL,
	product_id TEXT NOT NULL,
	qty INTEGER NOT NULL,
	status TEXT NOT NULL,
	order_created_at INTEGER NOT NULL,
	status_updated_at INTEGER NOT NULL,
	deducted_at INTEGER,
	restocked_at INTEGER,
	PRIMARY KEY (channel, order_item_id)
);

CREATE TABLE IF NOT EXISTS sync_audit_log (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	ts INTEGER NOT NULL,
	channel TEXT,
	event_type TEXT,
	product_id TEXT,
	details_json TEXT
);

CREATE TABLE IF NOT EXISTS inventory_adjustments (
	idempotency_key TEXT PRIMARY KEY,
	product_id TEXT NOT NULL,
	delta INTEGER,
	set_stock INTEGER,
	created_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS sync_outbox (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	channel TEXT NOT NULL,
	product_id TEXT NOT NULL,
	target_stock INTEGER NOT NULL,
	status TEXT NOT NULL DEFAULT 'PENDING',
	attempts INTEGER NOT NULL DEFAULT 0,
	last_error TEXT NOT NULL DEFAULT '',
	next_retry_at INTEGER NOT NULL,
	created_at INTEGER NOT NULL,
	sent_at INTEGER,
	UNIQUE(channel, product_id)
);

CREATE TABLE IF NOT EXISTS channel_health (
	channel TEXT PRIMARY KEY,
	status TEXT NOT NULL,
	last_error TEXT NOT NULL DEFAULT '',
	last_verified_at INTEGER NOT NULL DEFAULT 0,
	updated_at INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_sync_outbox_status
	ON sync_outbox(channel, status, next_retry_at);

CREATE INDEX IF NOT EXISTS idx_channel_listings_lookup
	ON channel_listings(channel, external_catalog_id, external_product_id, external_variation_id);

CREATE INDEX IF NOT EXISTS idx_sync_audit_log_ts
	ON sync_audit_log(ts DESC, id DESC);
`
	if _, err := l.db.Exec(schema); err != nil {
		return fmt.Errorf("migrate sqlite schema: %w", err)
	}
	return nil
}

// UpsertListingMapping binds an OMS product_id and norm_sku to a marketplace listing tuple.
func (l *Ledger) UpsertListingMapping(ctx context.Context, in MappingInput) error {
	if strings.TrimSpace(in.ProductID) == "" || strings.TrimSpace(in.NormSKU) == "" {
		return errors.New("product_id and norm_sku are required")
	}
	channel := strings.ToUpper(strings.TrimSpace(in.Channel))
	if channel == "" {
		channel = ChannelMeesho
	}
	if in.InitialStock < 0 {
		in.InitialStock = 0
	}
	nowMs := l.clock.NowMs()

	tx, err := l.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	_, err = tx.ExecContext(ctx, `
		INSERT INTO master_inventory (product_id, norm_sku, stock, updated_at)
		VALUES (?, ?, ?, ?)
		ON CONFLICT(product_id) DO UPDATE SET
			norm_sku = excluded.norm_sku
	`, in.ProductID, in.NormSKU, in.InitialStock, nowMs)
	if err != nil {
		return fmt.Errorf("upsert master_inventory: %w", err)
	}

	_, err = tx.ExecContext(ctx, `
		INSERT INTO channel_listings (
			product_id, channel, external_catalog_id, external_product_id, external_variation_id,
			style_id, sku_id, variation_label, fsn, external_listing_id, location_id
		)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(product_id, channel) DO UPDATE SET
			external_catalog_id = excluded.external_catalog_id,
			external_product_id = excluded.external_product_id,
			external_variation_id = excluded.external_variation_id,
			style_id = excluded.style_id,
			sku_id = excluded.sku_id,
			variation_label = excluded.variation_label,
			fsn = excluded.fsn,
			external_listing_id = excluded.external_listing_id,
			location_id = excluded.location_id
	`, in.ProductID, channel, in.CatalogID, in.ExternalProductID, in.VariationID,
		strings.TrimSpace(in.StyleID), strings.TrimSpace(in.SKUId), strings.TrimSpace(in.VariationLabel),
		strings.TrimSpace(in.FSN), strings.TrimSpace(in.ExternalListingID), strings.TrimSpace(in.LocationID))
	if err != nil {
		return fmt.Errorf("upsert channel_listings: %w", err)
	}

	_, err = tx.ExecContext(ctx, `
		INSERT INTO channel_snapshot (product_id, channel, marketplace_stock, last_pushed_stock, last_pushed_at, channel_updated_at, sync_status)
		VALUES (?, ?, ?, -1, 0, 0, ?)
		ON CONFLICT(product_id, channel) DO NOTHING
	`, in.ProductID, channel, in.InitialStock, SyncPending)
	if err != nil {
		return fmt.Errorf("ensure channel_snapshot: %w", err)
	}

	if err := insertAuditTx(ctx, tx, nowMs, channel, "LISTING_MAPPED", in.ProductID, map[string]any{
		"norm_sku":            in.NormSKU,
		"catalog_id":          in.CatalogID,
		"external_product_id": in.ExternalProductID,
		"variation_id":        in.VariationID,
		"style_id":            in.StyleID,
		"sku_id":              in.SKUId,
		"variation_label":     in.VariationLabel,
	}); err != nil {
		return err
	}

	return tx.Commit()
}

// ResolveMeeshoListing resolves a Meesho fulfillment subOrder to master_inventory.product_id.
// Never joins on subOrders[].product_id (hash); uses sku_id/style_id + variation_label case-insensitively.
func (l *Ledger) ResolveMeeshoListing(ctx context.Context, productSKU, variationLabel string) (string, error) {
	return l.ResolveChannelListing(ctx, ChannelMeesho, productSKU, variationLabel)
}

// ResolveChannelListing resolves a channel order/return SKU + variation to master_inventory.product_id.
func (l *Ledger) ResolveChannelListing(ctx context.Context, channel, productSKU, variationLabel string) (string, error) {
	ch := strings.ToUpper(strings.TrimSpace(channel))
	if ch == "" {
		ch = ChannelMeesho
	}
	sku := strings.TrimSpace(productSKU)
	variation := strings.TrimSpace(variationLabel)
	if sku == "" {
		return "", ErrListingNotFound
	}

	var productID string
	var err error
	if ch == ChannelFlipkart && variation == "" {
		err = l.db.QueryRowContext(ctx, `
			SELECT product_id
			FROM channel_listings
			WHERE channel = ?
			  AND ((sku_id != '' AND LOWER(sku_id) = LOWER(?)) OR (fsn != '' AND LOWER(fsn) = LOWER(?)))
			LIMIT 1
		`, ch, sku, sku).Scan(&productID)
	} else {
		err = l.db.QueryRowContext(ctx, `
			SELECT product_id
			FROM channel_listings
			WHERE channel = ?
			  AND ((sku_id != '' AND LOWER(sku_id) = LOWER(?)) OR (style_id != '' AND LOWER(style_id) = LOWER(?)))
			  AND LOWER(variation_label) = LOWER(?)
			LIMIT 1
		`, ch, sku, sku, variation).Scan(&productID)
	}
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrListingNotFound
	}
	if err != nil {
		return "", fmt.Errorf("resolve %s listing: %w", ch, err)
	}
	return productID, nil
}

// ApplyOrderEvent applies idempotent order/return state transitions in a single transaction.
func (l *Ledger) ApplyOrderEvent(ctx context.Context, ev OrderEvent) (OrderApplyResult, error) {
	var res OrderApplyResult
	channel := strings.ToUpper(strings.TrimSpace(ev.Channel))
	if channel == "" {
		channel = ChannelMeesho
	}
	if strings.TrimSpace(ev.OrderItemID) == "" || strings.TrimSpace(ev.ProductID) == "" {
		return res, errors.New("order_item_id and product_id are required")
	}
	if ev.Qty <= 0 {
		ev.Qty = 1
	}
	nowMs := l.clock.NowMs()
	if ev.StatusUpdatedAt <= 0 {
		ev.StatusUpdatedAt = nowMs
	}

	tx, err := l.db.BeginTx(ctx, nil)
	if err != nil {
		return res, err
	}
	defer func() { _ = tx.Rollback() }()

	var (
		existingStatus    string
		existingCreatedAt int64
		existingQty       int
		existingProductID string
		deductedAt        sql.NullInt64
		restockedAt       sql.NullInt64
	)
	rowErr := tx.QueryRowContext(ctx, `
		SELECT status, order_created_at, qty, product_id, deducted_at, restocked_at
		FROM channel_orders
		WHERE channel = ? AND order_item_id = ?
	`, channel, ev.OrderItemID).Scan(
		&existingStatus, &existingCreatedAt, &existingQty, &existingProductID, &deductedAt, &restockedAt,
	)
	if rowErr != nil && !errors.Is(rowErr, sql.ErrNoRows) {
		return res, fmt.Errorf("query channel_orders: %w", rowErr)
	}

	exists := rowErr == nil
	effectiveCreatedAt := ev.OrderCreatedAt
	effectiveQty := ev.Qty
	effectiveProductID := ev.ProductID
	if exists {
		if existingCreatedAt > 0 {
			effectiveCreatedAt = existingCreatedAt
		}
		if existingQty > 0 {
			effectiveQty = existingQty
		}
		if existingProductID != "" {
			effectiveProductID = existingProductID
		}
	}

	isPreLaunch := effectiveCreatedAt < l.systemLaunchAtMs

	switch {
	case isDeductionStatus(ev.Status):
		if !deductedAt.Valid {
			if isPreLaunch {
				res.IgnoredPreLaunch = true
				if err := upsertOrderRowTx(ctx, tx, channel, ev.OrderItemID, effectiveProductID, effectiveQty,
					ev.Status, effectiveCreatedAt, ev.StatusUpdatedAt, sql.NullInt64{}, sql.NullInt64{}); err != nil {
					return res, err
				}
				if err := insertAuditTx(ctx, tx, nowMs, channel, "ORDER_IGNORED_PRELAUNCH", effectiveProductID, map[string]any{
					"order_item_id":    ev.OrderItemID,
					"status":           ev.Status,
					"order_created_at": effectiveCreatedAt,
					"system_launch_at": l.systemLaunchAtMs,
				}); err != nil {
					return res, err
				}
			} else {
				// Deduct once: stock = MAX(0, stock - qty)
				if _, err := tx.ExecContext(ctx, `
					UPDATE master_inventory
					SET stock = MAX(0, stock - ?), updated_at = ?
					WHERE product_id = ?
				`, effectiveQty, nowMs, effectiveProductID); err != nil {
					return res, fmt.Errorf("deduct master_inventory: %w", err)
				}
				newDeductedAt := sql.NullInt64{Int64: nowMs, Valid: true}
				if err := upsertOrderRowTx(ctx, tx, channel, ev.OrderItemID, effectiveProductID, effectiveQty,
					ev.Status, effectiveCreatedAt, ev.StatusUpdatedAt, newDeductedAt, restockedAt); err != nil {
					return res, err
				}
				if err := insertAuditTx(ctx, tx, nowMs, channel, "ORDER_DEDUCTED", effectiveProductID, map[string]any{
					"order_item_id": ev.OrderItemID,
					"qty":           effectiveQty,
					"status":        ev.Status,
				}); err != nil {
					return res, err
				}
				res.Deducted = true
			}
		} else {
			res.NoOp = true
			nextStatus := existingStatus
			if !isTerminalStatus(existingStatus) && ev.Status != existingStatus {
				nextStatus = ev.Status
			}
			if _, err := tx.ExecContext(ctx, `
				UPDATE channel_orders
				SET status = ?, status_updated_at = ?
				WHERE channel = ? AND order_item_id = ?
			`, nextStatus, ev.StatusUpdatedAt, channel, ev.OrderItemID); err != nil {
				return res, fmt.Errorf("update order status: %w", err)
			}
			if nextStatus != existingStatus && ev.Status == StatusReturnInTransit {
				if err := insertAuditTx(ctx, tx, nowMs, channel, "RETURN_IN_TRANSIT_HOLD", effectiveProductID, map[string]any{
					"order_item_id": ev.OrderItemID,
				}); err != nil {
					return res, err
				}
			}
		}

	case isRestockStatus(ev.Status):
		if deductedAt.Valid && !restockedAt.Valid && ev.StatusUpdatedAt >= effectiveCreatedAt {
			// Restock once: stock = stock + qty
			if _, err := tx.ExecContext(ctx, `
				UPDATE master_inventory
				SET stock = stock + ?, updated_at = ?
				WHERE product_id = ?
			`, effectiveQty, nowMs, effectiveProductID); err != nil {
				return res, fmt.Errorf("restock master_inventory: %w", err)
			}
			newRestockedAt := sql.NullInt64{Int64: nowMs, Valid: true}
			if err := upsertOrderRowTx(ctx, tx, channel, ev.OrderItemID, effectiveProductID, effectiveQty,
				ev.Status, effectiveCreatedAt, ev.StatusUpdatedAt, deductedAt, newRestockedAt); err != nil {
				return res, err
			}
			if err := insertAuditTx(ctx, tx, nowMs, channel, "ORDER_RESTOCKED", effectiveProductID, map[string]any{
				"order_item_id": ev.OrderItemID,
				"qty":           effectiveQty,
				"status":        ev.Status,
			}); err != nil {
				return res, err
			}
			res.Restocked = true
		} else if !deductedAt.Valid {
			res.UnseenCancelOrReturn = true
			if err := upsertOrderRowTx(ctx, tx, channel, ev.OrderItemID, effectiveProductID, effectiveQty,
				ev.Status, effectiveCreatedAt, ev.StatusUpdatedAt, deductedAt, restockedAt); err != nil {
				return res, err
			}
			if !exists {
				if err := insertAuditTx(ctx, tx, nowMs, channel, "ORDER_RESTOCK_SKIPPED_UNSEEN", effectiveProductID, map[string]any{
					"order_item_id": ev.OrderItemID,
					"qty":           effectiveQty,
					"status":        ev.Status,
				}); err != nil {
					return res, err
				}
			}
		} else {
			res.NoOp = true
		}

	default:
		return res, fmt.Errorf("unsupported order status: %q", ev.Status)
	}

	if err := tx.Commit(); err != nil {
		return res, err
	}
	return res, nil
}

// ApplyOfflineDelta atomically applies a delta or absolute stock update to master_inventory.
// When idempotencyKey is non-empty and already recorded in inventory_adjustments, it returns
// the current stock with replayed=true without applying the adjustment a second time.
func (l *Ledger) ApplyOfflineDelta(ctx context.Context, productID string, delta *int, setStock *int, reason string, idempotencyKey string) (int, bool, error) {
	if delta == nil && setStock == nil {
		return 0, false, errors.New("either delta or set_stock must be provided")
	}
	idemKey := strings.TrimSpace(idempotencyKey)
	nowMs := l.clock.NowMs()

	tx, err := l.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, false, err
	}
	defer func() { _ = tx.Rollback() }()

	if idemKey != "" {
		var existingPID string
		err := tx.QueryRowContext(ctx, `
			SELECT product_id FROM inventory_adjustments WHERE idempotency_key = ?
		`, idemKey).Scan(&existingPID)
		if err == nil {
			var currentStock int
			if qErr := tx.QueryRowContext(ctx, `SELECT stock FROM master_inventory WHERE product_id = ?`, productID).Scan(&currentStock); qErr != nil {
				if errors.Is(qErr, sql.ErrNoRows) {
					return 0, true, ErrProductNotFound
				}
				return 0, true, fmt.Errorf("read master_inventory on replay: %w", qErr)
			}
			return currentStock, true, nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return 0, false, fmt.Errorf("check inventory_adjustments: %w", err)
		}
	}

	var currentStock int
	err = tx.QueryRowContext(ctx, `SELECT stock FROM master_inventory WHERE product_id = ?`, productID).Scan(&currentStock)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, ErrProductNotFound
	}
	if err != nil {
		return 0, false, fmt.Errorf("read master_inventory: %w", err)
	}

	newStock := currentStock
	if setStock != nil {
		newStock = *setStock
	} else if delta != nil {
		newStock = currentStock + *delta
	}
	if newStock < 0 {
		newStock = 0
	}

	if _, err := tx.ExecContext(ctx, `
		UPDATE master_inventory
		SET stock = ?, updated_at = ?
		WHERE product_id = ?
	`, newStock, nowMs, productID); err != nil {
		return 0, false, fmt.Errorf("update master_inventory: %w", err)
	}

	if idemKey != "" {
		var deltaVal, setVal sql.NullInt64
		if delta != nil {
			deltaVal = sql.NullInt64{Int64: int64(*delta), Valid: true}
		}
		if setStock != nil {
			setVal = sql.NullInt64{Int64: int64(*setStock), Valid: true}
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO inventory_adjustments (idempotency_key, product_id, delta, set_stock, created_at)
			VALUES (?, ?, ?, ?, ?)
		`, idemKey, productID, deltaVal, setVal, nowMs); err != nil {
			return 0, false, fmt.Errorf("insert inventory_adjustments: %w", err)
		}
	}

	if err := enqueueOutboxTx(ctx, tx, productID, newStock, nowMs); err != nil {
		return 0, false, err
	}

	if err := insertAuditTx(ctx, tx, nowMs, "OMS", "OFFLINE_ADJUST", productID, map[string]any{
		"old_stock":       currentStock,
		"new_stock":       newStock,
		"delta":           delta,
		"set_stock":       setStock,
		"reason":          reason,
		"idempotency_key": idemKey,
	}); err != nil {
		return 0, false, err
	}

	if err := tx.Commit(); err != nil {
		return 0, false, err
	}
	return newStock, false, nil
}

// BootstrapMeeshoCatalog atomically seeds unmapped Meesho catalog variations into
// master_inventory, channel_listings, and channel_snapshot while skipping already-mapped listings.
func (l *Ledger) BootstrapMeeshoCatalog(ctx context.Context, items []BootstrapCatalogItem) (BootstrapResult, error) {
	res := BootstrapResult{
		TotalSeen: len(items),
		Items:     make([]BootstrapMappedItem, 0),
	}
	nowMs := l.clock.NowMs()

	tx, err := l.db.BeginTx(ctx, nil)
	if err != nil {
		return res, err
	}
	defer func() { _ = tx.Rollback() }()

	for _, it := range items {
		var existingPID string
		err := tx.QueryRowContext(ctx, `
			SELECT product_id FROM channel_listings
			WHERE channel = ?
			  AND external_catalog_id = ?
			  AND external_product_id = ?
			  AND external_variation_id = ?
			LIMIT 1
		`, ChannelMeesho, it.CatalogID, it.ProductID, it.VariationID).Scan(&existingPID)
		if err == nil {
			res.Skipped++
			continue
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return res, fmt.Errorf("check existing listing during bootstrap: %w", err)
		}

		pid := fmt.Sprintf("meesho:%d:%d:%d", it.CatalogID, it.ProductID, it.VariationID)
		normSKU := buildBootstrapNormSKU(it, pid)

		// Ensure norm_sku uniqueness if another product already claimed it.
		var clash string
		if err := tx.QueryRowContext(ctx, `SELECT product_id FROM master_inventory WHERE norm_sku = ? LIMIT 1`, normSKU).Scan(&clash); err == nil {
			normSKU = pid
		}

		inv := it.Inventory
		if inv < 0 {
			inv = 0
		}

		if _, err := tx.ExecContext(ctx, `
			INSERT INTO master_inventory (product_id, norm_sku, stock, updated_at)
			VALUES (?, ?, ?, ?)
			ON CONFLICT(product_id) DO NOTHING
		`, pid, normSKU, inv, nowMs); err != nil {
			return res, fmt.Errorf("bootstrap master_inventory %s: %w", pid, err)
		}

		if _, err := tx.ExecContext(ctx, `
			INSERT INTO channel_listings (
				product_id, channel, external_catalog_id, external_product_id, external_variation_id,
				style_id, sku_id, variation_label
			)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?)
		`, pid, ChannelMeesho, it.CatalogID, it.ProductID, it.VariationID,
			strings.TrimSpace(it.StyleID), strings.TrimSpace(it.SKUId), strings.TrimSpace(it.Variation)); err != nil {
			return res, fmt.Errorf("bootstrap channel_listings %s: %w", pid, err)
		}

		if _, err := tx.ExecContext(ctx, `
			INSERT INTO channel_snapshot (
				product_id, channel, marketplace_stock, last_pushed_stock, last_pushed_at, channel_updated_at, sync_status
			)
			VALUES (?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT(product_id, channel) DO NOTHING
		`, pid, ChannelMeesho, inv, inv, nowMs, nowMs, SyncSynced); err != nil {
			return res, fmt.Errorf("bootstrap channel_snapshot %s: %w", pid, err)
		}

		if err := insertAuditTx(ctx, tx, nowMs, ChannelMeesho, "CATALOG_BOOTSTRAPPED", pid, map[string]any{
			"norm_sku":            normSKU,
			"stock":               inv,
			"catalog_id":          it.CatalogID,
			"external_product_id": it.ProductID,
			"variation_id":        it.VariationID,
		}); err != nil {
			return res, err
		}

		res.Created++
		res.Items = append(res.Items, BootstrapMappedItem{
			ProductID:   pid,
			NormSKU:     normSKU,
			Stock:       inv,
			CatalogID:   it.CatalogID,
			ExternalID:  it.ProductID,
			VariationID: it.VariationID,
		})
	}

	if err := tx.Commit(); err != nil {
		return res, err
	}
	return res, nil
}

func buildBootstrapNormSKU(it BootstrapCatalogItem, fallback string) string {
	base := strings.TrimSpace(it.SKUId)
	if base == "" {
		base = strings.TrimSpace(it.StyleID)
	}
	if base == "" {
		return fallback
	}
	v := strings.TrimSpace(it.Variation)
	norm := strings.ToLower(base)
	if v != "" && !strings.HasSuffix(norm, "-"+strings.ToLower(v)) {
		norm = norm + "-" + strings.ToLower(v)
	}
	return norm
}

// PendingPushes returns all listings requiring an outbound stock push on the given channel.
func (l *Ledger) PendingPushes(ctx context.Context, channel string, shadowMode bool) ([]PendingPush, error) {
	channel = strings.ToUpper(strings.TrimSpace(channel))
	query := `
		SELECT
			mi.product_id, mi.norm_sku, mi.stock, cl.channel,
			cl.external_catalog_id, cl.external_product_id, cl.external_variation_id,
			cl.style_id, cl.sku_id, cl.variation_label,
			cl.fsn, cl.external_listing_id, cl.location_id,
			cs.sync_status, mi.updated_at
		FROM master_inventory mi
		JOIN channel_listings cl ON cl.product_id = mi.product_id AND cl.channel = ?
		JOIN channel_snapshot cs ON cs.product_id = mi.product_id AND cs.channel = cl.channel
		WHERE (
			cs.last_pushed_at = 0
			OR mi.updated_at > cs.last_pushed_at
			OR mi.stock != cs.last_pushed_stock
			OR cs.sync_status = ?
	`
	args := []any{channel, SyncDrift}
	if !shadowMode {
		query += ` OR cs.sync_status = ?`
		args = append(args, SyncShadow)
	}
	query += ` ) ORDER BY mi.product_id ASC`

	rows, err := l.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("query pending pushes: %w", err)
	}
	defer rows.Close()

	var out []PendingPush
	for rows.Next() {
		var p PendingPush
		if err := rows.Scan(
			&p.ProductID, &p.NormSKU, &p.Stock, &p.Channel,
			&p.ExternalCatalogID, &p.ExternalProductID, &p.ExternalVariationID,
			&p.StyleID, &p.SKUId, &p.VariationLabel,
			&p.FSN, &p.ExternalListingID, &p.LocationID,
			&p.SyncStatus, &p.MasterUpdatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan pending push: %w", err)
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

// MarkPushed records a successful live stock push in channel_snapshot and sync_audit_log.
func (l *Ledger) MarkPushed(ctx context.Context, productID, channel string, pushedStock int) error {
	nowMs := l.clock.NowMs()
	channel = strings.ToUpper(strings.TrimSpace(channel))

	tx, err := l.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx, `
		UPDATE channel_snapshot
		SET marketplace_stock = ?,
		    last_pushed_stock = ?,
		    last_pushed_at = ?,
		    channel_updated_at = ?,
		    sync_status = ?
		WHERE product_id = ? AND channel = ?
	`, pushedStock, pushedStock, nowMs, nowMs, SyncSynced, productID, channel); err != nil {
		return fmt.Errorf("mark pushed: %w", err)
	}

	if err := markOutboxSentTx(ctx, tx, channel, productID, nowMs); err != nil {
		return err
	}

	if err := insertAuditTx(ctx, tx, nowMs, channel, "STOCK_PUSHED", productID, map[string]any{
		"pushed_stock": pushedStock,
	}); err != nil {
		return err
	}

	return tx.Commit()
}

// MarkShadowPushed records a dry-run stock push without mutating marketplace_stock.
func (l *Ledger) MarkShadowPushed(ctx context.Context, productID, channel string, wouldPushStock int, payloadJSON string) error {
	nowMs := l.clock.NowMs()
	channel = strings.ToUpper(strings.TrimSpace(channel))

	tx, err := l.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx, `
		UPDATE channel_snapshot
		SET last_pushed_stock = ?,
		    last_pushed_at = ?,
		    sync_status = ?
		WHERE product_id = ? AND channel = ?
	`, wouldPushStock, nowMs, SyncShadow, productID, channel); err != nil {
		return fmt.Errorf("mark shadow pushed: %w", err)
	}

	if err := insertAuditTx(ctx, tx, nowMs, channel, "SHADOW_PUSH", productID, map[string]any{
		"would_push_stock": wouldPushStock,
		"payload":          json.RawMessage(payloadJSON),
	}); err != nil {
		return err
	}

	return tx.Commit()
}

// VerifyLiveSnapshot compares live channel inventory against master_inventory, applying the 10-minute drift grace window.
func (l *Ledger) VerifyLiveSnapshot(ctx context.Context, channel string, items []LiveCatalogSnapshotItem) (int, error) {
	nowMs := l.clock.NowMs()
	channel = strings.ToUpper(strings.TrimSpace(channel))

	tx, err := l.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback() }()

	driftCount := 0
	for _, item := range items {
		var (
			productID      string
			masterStock    int
			lastPushedAt   int64
			currentStatus  string
		)
		err := tx.QueryRowContext(ctx, `
			SELECT cl.product_id, mi.stock, cs.last_pushed_at, cs.sync_status
			FROM channel_listings cl
			JOIN master_inventory mi ON mi.product_id = cl.product_id
			JOIN channel_snapshot cs ON cs.product_id = cl.product_id AND cs.channel = cl.channel
			WHERE cl.channel = ?
			  AND cl.external_catalog_id = ?
			  AND cl.external_product_id = ?
			  AND cl.external_variation_id = ?
			LIMIT 1
		`, channel, item.CatalogID, item.ProductID, item.VariationID).Scan(
			&productID, &masterStock, &lastPushedAt, &currentStatus,
		)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return 0, fmt.Errorf("verify snapshot lookup: %w", err)
		}

		nextStatus := currentStatus
		newlyDrifted := false

		if currentStatus != SyncShadow &&
			lastPushedAt > 0 &&
			(nowMs-lastPushedAt) >= DriftGraceWindowMs &&
			item.Inventory != masterStock {
			nextStatus = SyncDrift
			driftCount++
			if currentStatus != SyncDrift {
				newlyDrifted = true
			}
		} else if item.Inventory == masterStock && currentStatus == SyncDrift {
			nextStatus = SyncSynced
		}

		if _, err := tx.ExecContext(ctx, `
			UPDATE channel_snapshot
			SET marketplace_stock = ?,
			    channel_updated_at = ?,
			    sync_status = ?
			WHERE product_id = ? AND channel = ?
		`, item.Inventory, nowMs, nextStatus, productID, channel); err != nil {
			return 0, fmt.Errorf("update snapshot during verify: %w", err)
		}

		if newlyDrifted {
			if err := insertAuditTx(ctx, tx, nowMs, channel, "DRIFT_DETECTED", productID, map[string]any{
				"master_stock":      masterStock,
				"marketplace_stock": item.Inventory,
				"last_pushed_at":    lastPushedAt,
				"now_ms":            nowMs,
			}); err != nil {
				return 0, err
			}
		}
	}

	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return driftCount, nil
}

// ListInventory returns all master_inventory items with per-channel snapshot metadata.
func (l *Ledger) ListInventory(ctx context.Context) ([]InventoryItemView, error) {
	rows, err := l.db.QueryContext(ctx, `
		SELECT
			mi.product_id, mi.norm_sku, mi.stock, mi.updated_at,
			COALESCE(cs.channel, ''), COALESCE(cs.marketplace_stock, 0),
			COALESCE(cs.last_pushed_stock, -1), COALESCE(cs.last_pushed_at, 0),
			COALESCE(cs.channel_updated_at, 0), COALESCE(cs.sync_status, '')
		FROM master_inventory mi
		LEFT JOIN channel_snapshot cs ON cs.product_id = mi.product_id
		ORDER BY mi.product_id ASC, cs.channel ASC
	`)
	if err != nil {
		return nil, fmt.Errorf("list inventory: %w", err)
	}
	defer rows.Close()

	byID := make(map[string]*InventoryItemView)
	order := make([]string, 0)

	for rows.Next() {
		var (
			pid, sku, ch, syncStatus            string
			stock, mktStock, pushedStock        int
			updatedAt, pushedAt, chUpdatedAt    int64
		)
		if err := rows.Scan(&pid, &sku, &stock, &updatedAt, &ch, &mktStock, &pushedStock, &pushedAt, &chUpdatedAt, &syncStatus); err != nil {
			return nil, fmt.Errorf("scan inventory row: %w", err)
		}
		item, ok := byID[pid]
		if !ok {
			item = &InventoryItemView{
				ProductID: pid,
				NormSKU:   sku,
				Stock:     stock,
				UpdatedAt: updatedAt,
				Channels:  make(map[string]ChannelStatusView),
			}
			byID[pid] = item
			order = append(order, pid)
		}
		if ch != "" {
			item.Channels[ch] = ChannelStatusView{
				MarketplaceStock: mktStock,
				LastPushedStock:  pushedStock,
				LastPushedAt:     pushedAt,
				ChannelUpdatedAt: chUpdatedAt,
				SyncStatus:       syncStatus,
			}
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	out := make([]InventoryItemView, 0, len(order))
	for _, pid := range order {
		out = append(out, *byID[pid])
	}
	return out, nil
}

// ListAudit returns the latest N rows from sync_audit_log and channel_orders.
func (l *Ledger) ListAudit(ctx context.Context, limit int) (AuditView, error) {
	if limit <= 0 {
		limit = 100
	}
	view := AuditView{
		AuditLogs: make([]AuditLogRow, 0),
		Orders:    make([]ChannelOrderRow, 0),
	}

	logRows, err := l.db.QueryContext(ctx, `
		SELECT id, ts, COALESCE(channel, ''), COALESCE(event_type, ''), COALESCE(product_id, ''), COALESCE(details_json, '{}')
		FROM sync_audit_log
		ORDER BY id DESC
		LIMIT ?
	`, limit)
	if err != nil {
		return view, fmt.Errorf("list audit logs: %w", err)
	}
	defer logRows.Close()

	for logRows.Next() {
		var r AuditLogRow
		if err := logRows.Scan(&r.ID, &r.TS, &r.Channel, &r.EventType, &r.ProductID, &r.DetailsJSON); err != nil {
			return view, err
		}
		view.AuditLogs = append(view.AuditLogs, r)
	}
	if err := logRows.Err(); err != nil {
		return view, err
	}

	ordRows, err := l.db.QueryContext(ctx, `
		SELECT channel, order_item_id, product_id, qty, status, order_created_at, status_updated_at, deducted_at, restocked_at
		FROM channel_orders
		ORDER BY status_updated_at DESC, order_item_id DESC
		LIMIT ?
	`, limit)
	if err != nil {
		return view, fmt.Errorf("list channel orders: %w", err)
	}
	defer ordRows.Close()

	for ordRows.Next() {
		var r ChannelOrderRow
		var ded, res sql.NullInt64
		if err := ordRows.Scan(&r.Channel, &r.OrderItemID, &r.ProductID, &r.Qty, &r.Status,
			&r.OrderCreatedAt, &r.StatusUpdatedAt, &ded, &res); err != nil {
			return view, err
		}
		if ded.Valid {
			v := ded.Int64
			r.DeductedAt = &v
		}
		if res.Valid {
			v := res.Int64
			r.RestockedAt = &v
		}
		view.Orders = append(view.Orders, r)
	}
	if err := ordRows.Err(); err != nil {
		return view, err
	}

	return view, nil
}

func upsertOrderRowTx(
	ctx context.Context,
	tx *sql.Tx,
	channel, orderItemID, productID string,
	qty int,
	status string,
	orderCreatedAt, statusUpdatedAt int64,
	deductedAt, restockedAt sql.NullInt64,
) error {
	_, err := tx.ExecContext(ctx, `
		INSERT INTO channel_orders (
			channel, order_item_id, product_id, qty, status,
			order_created_at, status_updated_at, deducted_at, restocked_at
		)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(channel, order_item_id) DO UPDATE SET
			status = excluded.status,
			status_updated_at = excluded.status_updated_at,
			deducted_at = COALESCE(channel_orders.deducted_at, excluded.deducted_at),
			restocked_at = COALESCE(channel_orders.restocked_at, excluded.restocked_at)
	`, channel, orderItemID, productID, qty, status, orderCreatedAt, statusUpdatedAt, deductedAt, restockedAt)
	if err != nil {
		return fmt.Errorf("upsert channel_orders: %w", err)
	}
	return nil
}

func insertAuditTx(ctx context.Context, tx *sql.Tx, ts int64, channel, eventType, productID string, details any) error {
	raw, err := json.Marshal(details)
	if err != nil {
		raw = []byte("{}")
	}
	_, err = tx.ExecContext(ctx, `
		INSERT INTO sync_audit_log (ts, channel, event_type, product_id, details_json)
		VALUES (?, ?, ?, ?, ?)
	`, ts, channel, eventType, productID, string(raw))
	if err != nil {
		return fmt.Errorf("insert sync_audit_log: %w", err)
	}
	return nil
}

func isDeductionStatus(status string) bool {
	return status == StatusPlaced || status == StatusShipped || status == StatusReturnInTransit
}

func isRestockStatus(status string) bool {
	return status == StatusCancelled || status == StatusReturnDelivered
}

func isTerminalStatus(status string) bool {
	return status == StatusCancelled || status == StatusReturnDelivered
}
