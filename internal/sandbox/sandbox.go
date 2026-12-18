package sandbox

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

const DefaultGraceWindowMs int64 = 5000

// SeedItem defines one of the 5 baseline SKUs seeded into both Postgres DBs.
type SeedItem struct {
	SKU       string
	Title     string
	Variation string
	Stock     int
}

var BaselineSKUs = []SeedItem{
	{SKU: "brown-shirt-l", Title: "Brown Oxford Shirt", Variation: "L", Stock: 5},
	{SKU: "white-corduroy-s", Title: "White Corduroy Shirt", Variation: "S", Stock: 5},
	{SKU: "white-corduroy-m", Title: "White Corduroy Shirt", Variation: "M", Stock: 5},
	{SKU: "d-green-trouser-32", Title: "Dark Green Trouser", Variation: "32", Stock: 5},
	{SKU: "beige-linen-34", Title: "Beige Linen Trouser", Variation: "34", Stock: 5},
}

// MeeshoStockRow mirrors meesho_db.meesho_stock.
type MeeshoStockRow struct {
	SKU       string `json:"sku"`
	Title     string `json:"title"`
	Variation string `json:"variation"`
	Stock     int    `json:"stock"`
	UpdatedAt int64  `json:"updated_at"`
}

// MeeshoOrderRow mirrors meesho_db.meesho_orders.
type MeeshoOrderRow struct {
	OrderID   string `json:"order_id"`
	SKU       string `json:"sku"`
	Qty       int    `json:"qty"`
	Status    string `json:"status"`
	CreatedAt int64  `json:"created_at"`
	UpdatedAt int64  `json:"updated_at"`
}

// MeeshoReturnRow mirrors meesho_db.meesho_returns.
type MeeshoReturnRow struct {
	ReturnID  string `json:"return_id"`
	OrderID   string `json:"order_id"`
	SKU       string `json:"sku"`
	Qty       int    `json:"qty"`
	Status    string `json:"status"`
	CreatedAt int64  `json:"created_at"`
	UpdatedAt int64  `json:"updated_at"`
}

// InternalStockRow mirrors internal_db.internal_stock.
type InternalStockRow struct {
	SKU       string `json:"sku"`
	Title     string `json:"title"`
	Variation string `json:"variation"`
	Stock     int    `json:"stock"`
	UpdatedAt int64  `json:"updated_at"`
}

// ChannelSnapshotRow mirrors internal_db.channel_snapshots.
type ChannelSnapshotRow struct {
	SKU                string `json:"sku"`
	SnapshotStock      int    `json:"snapshot_stock"`
	SnapshotUpdatedAt  int64  `json:"snapshot_updated_at"`
	LastPushedStock    int    `json:"last_pushed_stock"`
	LastPushedAt       int64  `json:"last_pushed_at"`
	VerificationStatus string `json:"verification_status"`
	VerificationReason string `json:"verification_reason"`
}

// ProcessedEventRow mirrors internal_db.processed_events.
type ProcessedEventRow struct {
	EventID     string `json:"event_id"`
	EventType   string `json:"event_type"`
	SKU         string `json:"sku"`
	Qty         int    `json:"qty"`
	EventTS     int64  `json:"event_ts"`
	ProcessedAt int64  `json:"processed_at"`
}

// SyncOutboxRow mirrors internal_db.sync_outbox.
type SyncOutboxRow struct {
	ID          int64  `json:"id"`
	SKU         string `json:"sku"`
	TargetStock int    `json:"target_stock"`
	Status      string `json:"status"`
	Attempts    int    `json:"attempts"`
	NextRetryAt int64  `json:"next_retry_at"`
	LastError   string `json:"last_error"`
	CreatedAt   int64  `json:"created_at"`
	SentAt      int64  `json:"sent_at"`
}

// AuditTrailRow mirrors internal_db.audit_trail.
type AuditTrailRow struct {
	ID          int64  `json:"id"`
	TS          int64  `json:"ts"`
	SKU         string `json:"sku"`
	Action      string `json:"action"`
	BeforeStock int    `json:"before_stock"`
	AfterStock  int    `json:"after_stock"`
	RefID       string `json:"ref_id"`
	Error       string `json:"error"`
}

// StateSnapshot is returned by GET /api/sandbox/state.
type StateSnapshot struct {
	NowMs            int64                `json:"now_ms"`
	GraceWindowMs    int64                `json:"grace_window_ms"`
	MeeshoOutage     bool                 `json:"meesho_outage"`
	MeeshoStock      []MeeshoStockRow     `json:"meesho_stock"`
	MeeshoOrders     []MeeshoOrderRow     `json:"meesho_orders"`
	MeeshoReturns    []MeeshoReturnRow    `json:"meesho_returns"`
	InternalStock    []InternalStockRow   `json:"internal_stock"`
	ChannelSnapshots []ChannelSnapshotRow `json:"channel_snapshots"`
	ProcessedEvents  []ProcessedEventRow  `json:"processed_events"`
	SyncOutbox       []SyncOutboxRow      `json:"sync_outbox"`
	AuditTrail       []AuditTrailRow      `json:"audit_trail"`
}

// SyncResult summarizes POST /api/sandbox/sync.
type SyncResult struct {
	NowMs          int64            `json:"now_ms"`
	AutoPush       bool             `json:"auto_push"`
	GraceWindowMs  int64            `json:"grace_window_ms"`
	OrdersApplied  int              `json:"orders_applied"`
	CancelsApplied int              `json:"cancels_applied"`
	ReturnsApplied int              `json:"returns_applied"`
	PushedSKUs     []string         `json:"pushed_skus"`
	StatusCounts   map[string]int   `json:"status_counts"`
}

// Engine coordinates both isolated Postgres databases for the sandbox.
type Engine struct {
	meeshoDB     *sql.DB
	internalDB   *sql.DB
	syncMu       sync.Mutex
	meeshoOutage atomic.Bool
}

// NewEngine constructs the dual-Postgres sandbox engine.
func NewEngine(meeshoDB, internalDB *sql.DB) *Engine {
	return &Engine{
		meeshoDB:   meeshoDB,
		internalDB: internalDB,
	}
}

// InitSchemas creates all 6 tables across both Postgres instances and seeds if empty.
func (e *Engine) InitSchemas(ctx context.Context) error {
	meeshoDDL := `
CREATE TABLE IF NOT EXISTS meesho_stock (
	sku TEXT PRIMARY KEY,
	title TEXT NOT NULL,
	variation TEXT NOT NULL,
	stock INT NOT NULL,
	updated_at BIGINT NOT NULL
);
CREATE TABLE IF NOT EXISTS meesho_orders (
	order_id TEXT PRIMARY KEY,
	sku TEXT NOT NULL,
	qty INT NOT NULL,
	status TEXT NOT NULL,
	created_at BIGINT NOT NULL,
	updated_at BIGINT NOT NULL
);
CREATE TABLE IF NOT EXISTS meesho_returns (
	return_id TEXT PRIMARY KEY,
	order_id TEXT NOT NULL,
	sku TEXT NOT NULL,
	qty INT NOT NULL,
	status TEXT NOT NULL,
	created_at BIGINT NOT NULL,
	updated_at BIGINT NOT NULL
);`
	if _, err := e.meeshoDB.ExecContext(ctx, meeshoDDL); err != nil {
		return fmt.Errorf("init meesho_db schema: %w", err)
	}

	internalDDL := `
CREATE TABLE IF NOT EXISTS internal_stock (
	sku TEXT PRIMARY KEY,
	title TEXT NOT NULL,
	variation TEXT NOT NULL,
	stock INT NOT NULL,
	updated_at BIGINT NOT NULL
);
CREATE TABLE IF NOT EXISTS channel_snapshots (
	sku TEXT PRIMARY KEY,
	snapshot_stock INT NOT NULL,
	snapshot_updated_at BIGINT NOT NULL,
	last_pushed_stock INT NOT NULL,
	last_pushed_at BIGINT NOT NULL,
	verification_status TEXT NOT NULL,
	verification_reason TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS processed_events (
	event_id TEXT PRIMARY KEY,
	event_type TEXT NOT NULL,
	sku TEXT NOT NULL,
	qty INT NOT NULL,
	event_ts BIGINT NOT NULL,
	processed_at BIGINT NOT NULL
);
CREATE TABLE IF NOT EXISTS sync_outbox (
	id BIGSERIAL PRIMARY KEY,
	sku TEXT NOT NULL,
	target_stock INT NOT NULL,
	status TEXT NOT NULL,
	attempts INT NOT NULL DEFAULT 0,
	next_retry_at BIGINT NOT NULL,
	last_error TEXT NOT NULL DEFAULT '',
	created_at BIGINT NOT NULL,
	sent_at BIGINT NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS audit_trail (
	id BIGSERIAL PRIMARY KEY,
	ts BIGINT NOT NULL,
	sku TEXT NOT NULL,
	action TEXT NOT NULL,
	before_stock INT NOT NULL,
	after_stock INT NOT NULL,
	ref_id TEXT NOT NULL DEFAULT '',
	error TEXT NOT NULL DEFAULT ''
);`
	if _, err := e.internalDB.ExecContext(ctx, internalDDL); err != nil {
		return fmt.Errorf("init internal_db schema: %w", err)
	}

	var count int
	if err := e.meeshoDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM meesho_stock`).Scan(&count); err != nil {
		return err
	}
	if count == 0 {
		return e.Reset(ctx)
	}
	return nil
}

// Reset truncates all 6 tables and re-seeds the 5 baseline SKUs.
func (e *Engine) Reset(ctx context.Context) error {
	nowMs := time.Now().UnixMilli()

	if _, err := e.meeshoDB.ExecContext(ctx, `TRUNCATE TABLE meesho_stock, meesho_orders, meesho_returns`); err != nil {
		return fmt.Errorf("truncate meesho_db: %w", err)
	}
	if _, err := e.internalDB.ExecContext(ctx, `TRUNCATE TABLE internal_stock, channel_snapshots, processed_events, sync_outbox, audit_trail RESTART IDENTITY`); err != nil {
		return fmt.Errorf("truncate internal_db: %w", err)
	}
	e.meeshoOutage.Store(false)

	for _, item := range BaselineSKUs {
		if _, err := e.meeshoDB.ExecContext(ctx, `
			INSERT INTO meesho_stock (sku, title, variation, stock, updated_at)
			VALUES ($1, $2, $3, $4, $5)
		`, item.SKU, item.Title, item.Variation, item.Stock, nowMs); err != nil {
			return err
		}
		if _, err := e.internalDB.ExecContext(ctx, `
			INSERT INTO internal_stock (sku, title, variation, stock, updated_at)
			VALUES ($1, $2, $3, $4, $5)
		`, item.SKU, item.Title, item.Variation, item.Stock, nowMs); err != nil {
			return err
		}
		if _, err := e.internalDB.ExecContext(ctx, `
			INSERT INTO channel_snapshots (
				sku, snapshot_stock, snapshot_updated_at, last_pushed_stock, last_pushed_at,
				verification_status, verification_reason
			) VALUES ($1, $2, $3, $4, $5, 'SYNCED', 'initial 5-SKU seed')
		`, item.SKU, item.Stock, nowMs, item.Stock, nowMs); err != nil {
			return err
		}
	}
	return nil
}

// State returns a full snapshot of all 6 tables across both DBs.
func (e *Engine) State(ctx context.Context, graceWindowMs int64) (StateSnapshot, error) {
	if graceWindowMs <= 0 {
		graceWindowMs = DefaultGraceWindowMs
	}
	snap := StateSnapshot{
		NowMs:            time.Now().UnixMilli(),
		GraceWindowMs:    graceWindowMs,
		MeeshoOutage:     e.meeshoOutage.Load(),
		MeeshoStock:      []MeeshoStockRow{},
		MeeshoOrders:     []MeeshoOrderRow{},
		MeeshoReturns:    []MeeshoReturnRow{},
		InternalStock:    []InternalStockRow{},
		ChannelSnapshots: []ChannelSnapshotRow{},
		ProcessedEvents:  []ProcessedEventRow{},
		SyncOutbox:       []SyncOutboxRow{},
		AuditTrail:       []AuditTrailRow{},
	}

	rows, err := e.meeshoDB.QueryContext(ctx, `SELECT sku, title, variation, stock, updated_at FROM meesho_stock ORDER BY sku ASC`)
	if err != nil {
		return snap, err
	}
	for rows.Next() {
		var r MeeshoStockRow
		if err := rows.Scan(&r.SKU, &r.Title, &r.Variation, &r.Stock, &r.UpdatedAt); err != nil {
			rows.Close()
			return snap, err
		}
		snap.MeeshoStock = append(snap.MeeshoStock, r)
	}
	rows.Close()

	rows, err = e.meeshoDB.QueryContext(ctx, `SELECT order_id, sku, qty, status, created_at, updated_at FROM meesho_orders ORDER BY created_at DESC, order_id DESC`)
	if err != nil {
		return snap, err
	}
	for rows.Next() {
		var r MeeshoOrderRow
		if err := rows.Scan(&r.OrderID, &r.SKU, &r.Qty, &r.Status, &r.CreatedAt, &r.UpdatedAt); err != nil {
			rows.Close()
			return snap, err
		}
		snap.MeeshoOrders = append(snap.MeeshoOrders, r)
	}
	rows.Close()

	rows, err = e.meeshoDB.QueryContext(ctx, `SELECT return_id, order_id, sku, qty, status, created_at, updated_at FROM meesho_returns ORDER BY created_at DESC, return_id DESC`)
	if err != nil {
		return snap, err
	}
	for rows.Next() {
		var r MeeshoReturnRow
		if err := rows.Scan(&r.ReturnID, &r.OrderID, &r.SKU, &r.Qty, &r.Status, &r.CreatedAt, &r.UpdatedAt); err != nil {
			rows.Close()
			return snap, err
		}
		snap.MeeshoReturns = append(snap.MeeshoReturns, r)
	}
	rows.Close()

	rows, err = e.internalDB.QueryContext(ctx, `SELECT sku, title, variation, stock, updated_at FROM internal_stock ORDER BY sku ASC`)
	if err != nil {
		return snap, err
	}
	for rows.Next() {
		var r InternalStockRow
		if err := rows.Scan(&r.SKU, &r.Title, &r.Variation, &r.Stock, &r.UpdatedAt); err != nil {
			rows.Close()
			return snap, err
		}
		snap.InternalStock = append(snap.InternalStock, r)
	}
	rows.Close()

	rows, err = e.internalDB.QueryContext(ctx, `SELECT sku, snapshot_stock, snapshot_updated_at, last_pushed_stock, last_pushed_at, verification_status, verification_reason FROM channel_snapshots ORDER BY sku ASC`)
	if err != nil {
		return snap, err
	}
	for rows.Next() {
		var r ChannelSnapshotRow
		if err := rows.Scan(&r.SKU, &r.SnapshotStock, &r.SnapshotUpdatedAt, &r.LastPushedStock, &r.LastPushedAt, &r.VerificationStatus, &r.VerificationReason); err != nil {
			rows.Close()
			return snap, err
		}
		snap.ChannelSnapshots = append(snap.ChannelSnapshots, r)
	}
	rows.Close()

	rows, err = e.internalDB.QueryContext(ctx, `SELECT event_id, event_type, sku, qty, event_ts, processed_at FROM processed_events ORDER BY processed_at DESC, event_id DESC LIMIT 100`)
	if err != nil {
		return snap, err
	}
	for rows.Next() {
		var r ProcessedEventRow
		if err := rows.Scan(&r.EventID, &r.EventType, &r.SKU, &r.Qty, &r.EventTS, &r.ProcessedAt); err != nil {
			rows.Close()
			return snap, err
		}
		snap.ProcessedEvents = append(snap.ProcessedEvents, r)
	}
	rows.Close()

	rows, err = e.internalDB.QueryContext(ctx, `SELECT id, sku, target_stock, status, attempts, next_retry_at, last_error, created_at, sent_at FROM sync_outbox ORDER BY id DESC LIMIT 100`)
	if err != nil {
		return snap, err
	}
	for rows.Next() {
		var r SyncOutboxRow
		if err := rows.Scan(&r.ID, &r.SKU, &r.TargetStock, &r.Status, &r.Attempts, &r.NextRetryAt, &r.LastError, &r.CreatedAt, &r.SentAt); err != nil {
			rows.Close()
			return snap, err
		}
		snap.SyncOutbox = append(snap.SyncOutbox, r)
	}
	rows.Close()

	rows, err = e.internalDB.QueryContext(ctx, `SELECT id, ts, sku, action, before_stock, after_stock, ref_id, error FROM audit_trail ORDER BY id DESC LIMIT 100`)
	if err != nil {
		return snap, err
	}
	for rows.Next() {
		var r AuditTrailRow
		if err := rows.Scan(&r.ID, &r.TS, &r.SKU, &r.Action, &r.BeforeStock, &r.AfterStock, &r.RefID, &r.Error); err != nil {
			rows.Close()
			return snap, err
		}
		snap.AuditTrail = append(snap.AuditTrail, r)
	}
	rows.Close()

	return snap, nil
}

// SetMeeshoStock performs a direct edit on meesho_db.meesho_stock (manual drift simulation).
func (e *Engine) SetMeeshoStock(ctx context.Context, sku string, stock int) (int, error) {
	if stock < 0 {
		stock = 0
	}
	nowMs := time.Now().UnixMilli()
	var updated int
	err := e.meeshoDB.QueryRowContext(ctx, `
		UPDATE meesho_stock
		SET stock = $1, updated_at = $2
		WHERE sku = $3
		RETURNING stock
	`, stock, nowMs, sku).Scan(&updated)
	if err != nil {
		return 0, fmt.Errorf("update meesho_stock %s: %w", sku, err)
	}
	return updated, nil
}

// CreateMeeshoOrder inserts a PLACED order and decrements meesho_stock atomically with FOR UPDATE.
func (e *Engine) CreateMeeshoOrder(ctx context.Context, sku string, qty int) (MeeshoOrderRow, error) {
	if qty <= 0 {
		qty = 1
	}
	nowMs := time.Now().UnixMilli()
	orderID := fmt.Sprintf("ORD-%d", time.Now().UnixNano())

	tx, err := e.meeshoDB.BeginTx(ctx, nil)
	if err != nil {
		return MeeshoOrderRow{}, err
	}
	defer func() { _ = tx.Rollback() }()

	var current int
	if err := tx.QueryRowContext(ctx, `SELECT stock FROM meesho_stock WHERE sku = $1 FOR UPDATE`, sku).Scan(&current); err != nil {
		return MeeshoOrderRow{}, fmt.Errorf("lock meesho_stock %s: %w", sku, err)
	}
	next := current - qty
	if next < 0 {
		next = 0
	}
	if _, err := tx.ExecContext(ctx, `UPDATE meesho_stock SET stock = $1, updated_at = $2 WHERE sku = $3`, next, nowMs, sku); err != nil {
		return MeeshoOrderRow{}, err
	}

	ord := MeeshoOrderRow{
		OrderID:   orderID,
		SKU:       sku,
		Qty:       qty,
		Status:    "PLACED",
		CreatedAt: nowMs,
		UpdatedAt: nowMs,
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO meesho_orders (order_id, sku, qty, status, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6)
	`, ord.OrderID, ord.SKU, ord.Qty, ord.Status, ord.CreatedAt, ord.UpdatedAt); err != nil {
		return MeeshoOrderRow{}, err
	}
	if err := tx.Commit(); err != nil {
		return MeeshoOrderRow{}, err
	}
	return ord, nil
}

// CancelMeeshoOrder marks an order CANCELLED and increments meesho_stock atomically.
func (e *Engine) CancelMeeshoOrder(ctx context.Context, orderID string) error {
	nowMs := time.Now().UnixMilli()
	tx, err := e.meeshoDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	var sku string
	var qty int
	var status string
	if err := tx.QueryRowContext(ctx, `SELECT sku, qty, status FROM meesho_orders WHERE order_id = $1 FOR UPDATE`, orderID).Scan(&sku, &qty, &status); err != nil {
		return fmt.Errorf("order %s not found: %w", orderID, err)
	}
	if status == "CANCELLED" {
		return nil
	}
	if _, err := tx.ExecContext(ctx, `UPDATE meesho_orders SET status = 'CANCELLED', updated_at = $1 WHERE order_id = $2`, nowMs, orderID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE meesho_stock SET stock = stock + $1, updated_at = $2 WHERE sku = $3`, qty, nowMs, sku); err != nil {
		return err
	}
	return tx.Commit()
}

// CreateMeeshoReturn creates a return row (default IN_TRANSIT) for an existing order.
func (e *Engine) CreateMeeshoReturn(ctx context.Context, orderID, status string) (MeeshoReturnRow, error) {
	if status == "" {
		status = "IN_TRANSIT"
	}
	nowMs := time.Now().UnixMilli()
	returnID := fmt.Sprintf("RET-%d", time.Now().UnixNano())

	tx, err := e.meeshoDB.BeginTx(ctx, nil)
	if err != nil {
		return MeeshoReturnRow{}, err
	}
	defer func() { _ = tx.Rollback() }()

	var sku string
	var qty int
	if err := tx.QueryRowContext(ctx, `SELECT sku, qty FROM meesho_orders WHERE order_id = $1`, orderID).Scan(&sku, &qty); err != nil {
		return MeeshoReturnRow{}, fmt.Errorf("order %s not found: %w", orderID, err)
	}

	ret := MeeshoReturnRow{
		ReturnID:  returnID,
		OrderID:   orderID,
		SKU:       sku,
		Qty:       qty,
		Status:    status,
		CreatedAt: nowMs,
		UpdatedAt: nowMs,
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO meesho_returns (return_id, order_id, sku, qty, status, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
	`, ret.ReturnID, ret.OrderID, ret.SKU, ret.Qty, ret.Status, ret.CreatedAt, ret.UpdatedAt); err != nil {
		return MeeshoReturnRow{}, err
	}
	if status == "DELIVERED" {
		if _, err := tx.ExecContext(ctx, `UPDATE meesho_stock SET stock = stock + $1, updated_at = $2 WHERE sku = $3`, qty, nowMs, sku); err != nil {
			return MeeshoReturnRow{}, err
		}
	}
	if err := tx.Commit(); err != nil {
		return MeeshoReturnRow{}, err
	}
	return ret, nil
}

// DeliverMeeshoReturn marks a return DELIVERED and increments meesho_stock atomically.
func (e *Engine) DeliverMeeshoReturn(ctx context.Context, returnID string) error {
	nowMs := time.Now().UnixMilli()
	tx, err := e.meeshoDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	var sku string
	var qty int
	var status string
	if err := tx.QueryRowContext(ctx, `SELECT sku, qty, status FROM meesho_returns WHERE return_id = $1 FOR UPDATE`, returnID).Scan(&sku, &qty, &status); err != nil {
		return fmt.Errorf("return %s not found: %w", returnID, err)
	}
	if status == "DELIVERED" {
		return nil
	}
	if _, err := tx.ExecContext(ctx, `UPDATE meesho_returns SET status = 'DELIVERED', updated_at = $1 WHERE return_id = $2`, nowMs, returnID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE meesho_stock SET stock = stock + $1, updated_at = $2 WHERE sku = $3`, qty, nowMs, sku); err != nil {
		return err
	}
	return tx.Commit()
}

// AdjustInternalStock updates internal_stock using SELECT ... FOR UPDATE row locking.
func (e *Engine) AdjustInternalStock(ctx context.Context, sku string, delta *int, setStock *int) (int, error) {
	nowMs := time.Now().UnixMilli()
	tx, err := e.internalDB.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback() }()

	var current int
	if err := tx.QueryRowContext(ctx, `SELECT stock FROM internal_stock WHERE sku = $1 FOR UPDATE`, sku).Scan(&current); err != nil {
		return 0, fmt.Errorf("lock internal_stock %s: %w", sku, err)
	}

	next := current
	switch {
	case setStock != nil:
		next = *setStock
	case delta != nil:
		next = current + *delta
	default:
		return 0, fmt.Errorf("provide delta or set_stock")
	}
	if next < 0 {
		next = 0
	}

	if _, err := tx.ExecContext(ctx, `UPDATE internal_stock SET stock = $1, updated_at = $2 WHERE sku = $3`, next, nowMs, sku); err != nil {
		return 0, err
	}
	if err := recordMutationTx(ctx, tx, nowMs, sku, "OFFLINE_ADJUST", current, next, ""); err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return next, nil
}

// Sync runs one full timestamp-ordered ingestion + snapshot verification + optional push cycle.
func (e *Engine) Sync(ctx context.Context, autoPush bool, graceWindowMs int64) (SyncResult, error) {
	e.syncMu.Lock()
	defer e.syncMu.Unlock()

	if graceWindowMs <= 0 {
		graceWindowMs = DefaultGraceWindowMs
	}
	nowMs := time.Now().UnixMilli()
	res := SyncResult{
		NowMs:         nowMs,
		AutoPush:      autoPush,
		GraceWindowMs: graceWindowMs,
		PushedSKUs:    []string{},
		StatusCounts:  map[string]int{},
	}

	// 1. Read marketplace state from meesho_db.
	meeshoStocks := make(map[string]MeeshoStockRow)
	rows, err := e.meeshoDB.QueryContext(ctx, `SELECT sku, title, variation, stock, updated_at FROM meesho_stock`)
	if err != nil {
		return res, err
	}
	for rows.Next() {
		var r MeeshoStockRow
		if err := rows.Scan(&r.SKU, &r.Title, &r.Variation, &r.Stock, &r.UpdatedAt); err != nil {
			rows.Close()
			return res, err
		}
		meeshoStocks[r.SKU] = r
	}
	rows.Close()

	var orders []MeeshoOrderRow
	orderCreatedMap := make(map[string]int64)
	rows, err = e.meeshoDB.QueryContext(ctx, `SELECT order_id, sku, qty, status, created_at, updated_at FROM meesho_orders ORDER BY created_at ASC, order_id ASC`)
	if err != nil {
		return res, err
	}
	for rows.Next() {
		var r MeeshoOrderRow
		if err := rows.Scan(&r.OrderID, &r.SKU, &r.Qty, &r.Status, &r.CreatedAt, &r.UpdatedAt); err != nil {
			rows.Close()
			return res, err
		}
		orders = append(orders, r)
		orderCreatedMap[r.OrderID] = r.CreatedAt
	}
	rows.Close()

	var returns []MeeshoReturnRow
	rows, err = e.meeshoDB.QueryContext(ctx, `SELECT return_id, order_id, sku, qty, status, created_at, updated_at FROM meesho_returns ORDER BY created_at ASC, return_id ASC`)
	if err != nil {
		return res, err
	}
	for rows.Next() {
		var r MeeshoReturnRow
		if err := rows.Scan(&r.ReturnID, &r.OrderID, &r.SKU, &r.Qty, &r.Status, &r.CreatedAt, &r.UpdatedAt); err != nil {
			rows.Close()
			return res, err
		}
		returns = append(returns, r)
	}
	rows.Close()

	// 2. Lock internal_db rows with FOR UPDATE and apply events + snapshot verification.
	tx, err := e.internalDB.BeginTx(ctx, nil)
	if err != nil {
		return res, err
	}
	defer func() { _ = tx.Rollback() }()

	internalMap := make(map[string]*InternalStockRow)
	rows, err = tx.QueryContext(ctx, `SELECT sku, title, variation, stock, updated_at FROM internal_stock ORDER BY sku ASC FOR UPDATE`)
	if err != nil {
		return res, err
	}
	for rows.Next() {
		var r InternalStockRow
		if err := rows.Scan(&r.SKU, &r.Title, &r.Variation, &r.Stock, &r.UpdatedAt); err != nil {
			rows.Close()
			return res, err
		}
		cp := r
		internalMap[r.SKU] = &cp
	}
	rows.Close()

	snapMap := make(map[string]*ChannelSnapshotRow)
	rows, err = tx.QueryContext(ctx, `SELECT sku, snapshot_stock, snapshot_updated_at, last_pushed_stock, last_pushed_at, verification_status, verification_reason FROM channel_snapshots ORDER BY sku ASC FOR UPDATE`)
	if err != nil {
		return res, err
	}
	for rows.Next() {
		var r ChannelSnapshotRow
		if err := rows.Scan(&r.SKU, &r.SnapshotStock, &r.SnapshotUpdatedAt, &r.LastPushedStock, &r.LastPushedAt, &r.VerificationStatus, &r.VerificationReason); err != nil {
			rows.Close()
			return res, err
		}
		cp := r
		snapMap[r.SKU] = &cp
	}
	rows.Close()

	// Apply orders in timestamp order.
	for _, ord := range orders {
		intRow, ok := internalMap[ord.SKU]
		if !ok {
			continue
		}
		if ord.Status == "PLACED" {
			tag, err := tx.ExecContext(ctx, `
				INSERT INTO processed_events (event_id, event_type, sku, qty, event_ts, processed_at)
				VALUES ($1, 'ORDER', $2, $3, $4, $5)
				ON CONFLICT (event_id) DO NOTHING
			`, "ORDER:"+ord.OrderID, ord.SKU, ord.Qty, ord.CreatedAt, nowMs)
			if err != nil {
				return res, err
			}
			if aff, _ := tag.RowsAffected(); aff == 1 {
				before := intRow.Stock
				next := before - ord.Qty
				if next < 0 {
					next = 0
				}
				intRow.Stock = next
				intRow.UpdatedAt = nowMs
				if _, err := tx.ExecContext(ctx, `UPDATE internal_stock SET stock = $1, updated_at = $2 WHERE sku = $3`, intRow.Stock, nowMs, ord.SKU); err != nil {
					return res, err
				}
				if err := recordMutationTx(ctx, tx, nowMs, ord.SKU, "ORDER", before, intRow.Stock, ord.OrderID); err != nil {
					return res, err
				}
				res.OrdersApplied++
			}
		} else if ord.Status == "CANCELLED" && ord.UpdatedAt >= ord.CreatedAt {
			var orderDeducted int
			_ = tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM processed_events WHERE event_id = $1`, "ORDER:"+ord.OrderID).Scan(&orderDeducted)
			if orderDeducted > 0 {
				tag, err := tx.ExecContext(ctx, `
					INSERT INTO processed_events (event_id, event_type, sku, qty, event_ts, processed_at)
					VALUES ($1, 'CANCEL', $2, $3, $4, $5)
					ON CONFLICT (event_id) DO NOTHING
				`, "RESTORE_CANCEL:"+ord.OrderID, ord.SKU, ord.Qty, ord.UpdatedAt, nowMs)
				if err != nil {
					return res, err
				}
				if aff, _ := tag.RowsAffected(); aff == 1 {
					before := intRow.Stock
					intRow.Stock += ord.Qty
					intRow.UpdatedAt = nowMs
					if _, err := tx.ExecContext(ctx, `UPDATE internal_stock SET stock = $1, updated_at = $2 WHERE sku = $3`, intRow.Stock, nowMs, ord.SKU); err != nil {
						return res, err
					}
					if err := recordMutationTx(ctx, tx, nowMs, ord.SKU, "CANCEL", before, intRow.Stock, ord.OrderID); err != nil {
						return res, err
					}
					res.CancelsApplied++
				}
			}
		}
	}

	// Apply returns in timestamp order.
	for _, ret := range returns {
		intRow, ok := internalMap[ret.SKU]
		if !ok {
			continue
		}
		if ret.Status == "IN_TRANSIT" {
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO processed_events (event_id, event_type, sku, qty, event_ts, processed_at)
				VALUES ($1, 'RETURN_IN_TRANSIT', $2, $3, $4, $5)
				ON CONFLICT (event_id) DO NOTHING
			`, "RETURN_IN_TRANSIT:"+ret.ReturnID, ret.SKU, ret.Qty, ret.UpdatedAt, nowMs); err != nil {
				return res, err
			}
		} else if ret.Status == "DELIVERED" {
			origCreated := orderCreatedMap[ret.OrderID]
			if ret.UpdatedAt >= origCreated {
				var orderDeducted int
				_ = tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM processed_events WHERE event_id = $1`, "ORDER:"+ret.OrderID).Scan(&orderDeducted)
				if orderDeducted > 0 {
					tag, err := tx.ExecContext(ctx, `
						INSERT INTO processed_events (event_id, event_type, sku, qty, event_ts, processed_at)
						VALUES ($1, 'RETURN_DELIVERED', $2, $3, $4, $5)
						ON CONFLICT (event_id) DO NOTHING
					`, "RESTORE_RETURN:"+ret.ReturnID, ret.SKU, ret.Qty, ret.UpdatedAt, nowMs)
					if err != nil {
						return res, err
					}
					if aff, _ := tag.RowsAffected(); aff == 1 {
						before := intRow.Stock
						intRow.Stock += ret.Qty
						intRow.UpdatedAt = nowMs
						if _, err := tx.ExecContext(ctx, `UPDATE internal_stock SET stock = $1, updated_at = $2 WHERE sku = $3`, intRow.Stock, nowMs, ret.SKU); err != nil {
							return res, err
						}
						if err := recordMutationTx(ctx, tx, nowMs, ret.SKU, "RETURN_DELIVERED", before, intRow.Stock, ret.ReturnID); err != nil {
							return res, err
						}
						res.ReturnsApplied++
					}
				}
			}
		}
	}

	for sku, intRow := range internalMap {
		ms, hasMeesho := meeshoStocks[sku]
		snap, hasSnap := snapMap[sku]
		if !hasSnap {
			snap = &ChannelSnapshotRow{SKU: sku}
		}
		if hasMeesho {
			snap.SnapshotStock = ms.Stock
		}
		snap.SnapshotUpdatedAt = nowMs

		localChanged := intRow.UpdatedAt > snap.LastPushedAt || intRow.Stock != snap.LastPushedStock
		switch {
		case hasMeesho && snap.SnapshotStock == intRow.Stock:
			snap.VerificationStatus = "SYNCED"
			snap.VerificationReason = "snapshot matches internal truth"
		case localChanged:
			snap.VerificationStatus = "PENDING_PUSH"
			snap.VerificationReason = fmt.Sprintf("internal=%d changed after last_pushed=%d", intRow.Stock, snap.LastPushedStock)
		case (nowMs - snap.LastPushedAt) < graceWindowMs:
			snap.VerificationStatus = "PROPAGATION_WAIT"
			snap.VerificationReason = fmt.Sprintf("snapshot=%d vs internal=%d within %dms grace window", snap.SnapshotStock, intRow.Stock, graceWindowMs)
		default:
			snap.VerificationStatus = "DRIFT_DETECTED"
			snap.VerificationReason = fmt.Sprintf("marketplace=%d drifted from internal=%d past grace window", snap.SnapshotStock, intRow.Stock)
			if autoPush {
				if err := recordMutationTx(ctx, tx, nowMs, sku, "DRIFT_HEAL", snap.SnapshotStock, intRow.Stock, "drift"); err != nil {
					return res, err
				}
			}
		}
		res.StatusCounts[snap.VerificationStatus]++

		if _, err := tx.ExecContext(ctx, `
			INSERT INTO channel_snapshots (
				sku, snapshot_stock, snapshot_updated_at, last_pushed_stock, last_pushed_at,
				verification_status, verification_reason
			) VALUES ($1, $2, $3, $4, $5, $6, $7)
			ON CONFLICT (sku) DO UPDATE SET
				snapshot_stock = EXCLUDED.snapshot_stock,
				snapshot_updated_at = EXCLUDED.snapshot_updated_at,
				verification_status = EXCLUDED.verification_status,
				verification_reason = EXCLUDED.verification_reason
		`, sku, snap.SnapshotStock, snap.SnapshotUpdatedAt, snap.LastPushedStock, snap.LastPushedAt, snap.VerificationStatus, snap.VerificationReason); err != nil {
			return res, err
		}
	}

	if err := tx.Commit(); err != nil {
		return res, err
	}

	// 3. Claim due sync_outbox rows using FOR UPDATE SKIP LOCKED when autoPush is enabled.
	if autoPush {
		if err := e.processOutbox(ctx, nowMs, &res); err != nil {
			return res, err
		}
	}

	return res, nil
}

func (e *Engine) processOutbox(ctx context.Context, nowMs int64, res *SyncResult) error {
	tx, err := e.internalDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	type outboxJob struct {
		id          int64
		sku         string
		targetStock int
		attempts    int
	}
	rows, err := tx.QueryContext(ctx, `
		SELECT id, sku, target_stock, attempts
		FROM sync_outbox
		WHERE status IN ('PENDING', 'FAILED') AND next_retry_at <= $1
		ORDER BY id ASC
		FOR UPDATE SKIP LOCKED
	`, nowMs)
	if err != nil {
		return err
	}
	var jobs []outboxJob
	for rows.Next() {
		var j outboxJob
		if err := rows.Scan(&j.id, &j.sku, &j.targetStock, &j.attempts); err != nil {
			rows.Close()
			return err
		}
		jobs = append(jobs, j)
	}
	rows.Close()

	for _, j := range jobs {
		var pushErr error
		if e.meeshoOutage.Load() {
			pushErr = errors.New("simulated meesho outage (500)")
		} else {
			_, pushErr = e.SetMeeshoStock(ctx, j.sku, j.targetStock)
		}

		refID := "outbox:" + strconv.FormatInt(j.id, 10)
		if pushErr == nil {
			if _, err := tx.ExecContext(ctx, `
				UPDATE sync_outbox
				SET status = 'SENT', sent_at = $1, last_error = ''
				WHERE id = $2
			`, nowMs, j.id); err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO audit_trail (ts, sku, action, before_stock, after_stock, ref_id, error)
				VALUES ($1, $2, 'PUSH_OK', $3, $3, $4, '')
			`, nowMs, j.sku, j.targetStock, refID); err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, `
				UPDATE channel_snapshots
				SET snapshot_stock = $1,
					snapshot_updated_at = $2,
					last_pushed_stock = $1,
					last_pushed_at = $2,
					verification_status = 'SYNCED',
					verification_reason = 'outbox push succeeded'
				WHERE sku = $3
			`, j.targetStock, nowMs, j.sku); err != nil {
				return err
			}
			res.PushedSKUs = append(res.PushedSKUs, j.sku)
		} else {
			attempts := j.attempts + 1
			status := "FAILED"
			nextRetry := nowMs + int64(attempts*2000)
			if attempts >= 3 {
				status = "DEAD_LETTER"
				nextRetry = nowMs
			}
			if _, err := tx.ExecContext(ctx, `
				UPDATE sync_outbox
				SET status = $1, attempts = $2, next_retry_at = $3, last_error = $4
				WHERE id = $5
			`, status, attempts, nextRetry, pushErr.Error(), j.id); err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO audit_trail (ts, sku, action, before_stock, after_stock, ref_id, error)
				VALUES ($1, $2, 'PUSH_FAILED', $3, $3, $4, $5)
			`, nowMs, j.sku, j.targetStock, refID, pushErr.Error()); err != nil {
				return err
			}
		}
	}

	return tx.Commit()
}

// SetMeeshoOutage toggles simulated Meesho push failures.
func (e *Engine) SetMeeshoOutage(enabled bool) bool {
	e.meeshoOutage.Store(enabled)
	return enabled
}

// RetryOutboxJob resets a FAILED or DEAD_LETTER outbox job back to PENDING and logs RECOVERY_RETRY.
func (e *Engine) RetryOutboxJob(ctx context.Context, id int64) error {
	nowMs := time.Now().UnixMilli()
	tx, err := e.internalDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	var sku string
	var targetStock int
	var status string
	if err := tx.QueryRowContext(ctx, `
		SELECT sku, target_stock, status
		FROM sync_outbox
		WHERE id = $1
		FOR UPDATE
	`, id).Scan(&sku, &targetStock, &status); err != nil {
		return fmt.Errorf("outbox job %d not found: %w", id, err)
	}
	if status != "FAILED" && status != "DEAD_LETTER" {
		return fmt.Errorf("outbox job %d status is %s, not FAILED or DEAD_LETTER", id, status)
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE sync_outbox
		SET status = 'PENDING', attempts = 0, next_retry_at = $1, last_error = ''
		WHERE id = $2
	`, nowMs, id); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO audit_trail (ts, sku, action, before_stock, after_stock, ref_id, error)
		VALUES ($1, $2, 'RECOVERY_RETRY', $3, $3, $4, '')
	`, nowMs, sku, targetStock, "outbox:"+strconv.FormatInt(id, 10)); err != nil {
		return err
	}
	return tx.Commit()
}

func recordMutationTx(ctx context.Context, tx *sql.Tx, nowMs int64, sku, action string, beforeStock, afterStock int, refID string) error {
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO audit_trail (ts, sku, action, before_stock, after_stock, ref_id, error)
		VALUES ($1, $2, $3, $4, $5, $6, '')
	`, nowMs, sku, action, beforeStock, afterStock, refID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO sync_outbox (sku, target_stock, status, attempts, next_retry_at, last_error, created_at, sent_at)
		VALUES ($1, $2, 'PENDING', 0, $3, '', $3, 0)
	`, sku, afterStock, nowMs); err != nil {
		return err
	}
	return nil
}

// RaceTest fires 10 concurrent goroutines (5 internal -1 deltas + 5 Meesho orders) against one SKU.
func (e *Engine) RaceTest(ctx context.Context, sku string) (map[string]any, error) {
	if sku == "" {
		sku = BaselineSKUs[0].SKU
	}
	var beforeInternal, beforeMeesho int
	if err := e.internalDB.QueryRowContext(ctx, `SELECT stock FROM internal_stock WHERE sku = $1`, sku).Scan(&beforeInternal); err != nil {
		return nil, err
	}
	if err := e.meeshoDB.QueryRowContext(ctx, `SELECT stock FROM meesho_stock WHERE sku = $1`, sku).Scan(&beforeMeesho); err != nil {
		return nil, err
	}

	// Ensure enough stock for 10 clean deductions if starting low, or just run and report exact math.
	var wg sync.WaitGroup
	errCh := make(chan error, 10)
	delta := -1

	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := e.AdjustInternalStock(ctx, sku, &delta, nil); err != nil {
				errCh <- err
			}
		}()
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := e.CreateMeeshoOrder(ctx, sku, 1); err != nil {
				errCh <- err
			}
		}()
	}
	wg.Wait()
	close(errCh)

	var errs []string
	for err := range errCh {
		errs = append(errs, err.Error())
	}

	syncRes, err := e.Sync(ctx, true, DefaultGraceWindowMs)
	if err != nil {
		return nil, err
	}

	var afterInternal, afterMeesho int
	_ = e.internalDB.QueryRowContext(ctx, `SELECT stock FROM internal_stock WHERE sku = $1`, sku).Scan(&afterInternal)
	_ = e.meeshoDB.QueryRowContext(ctx, `SELECT stock FROM meesho_stock WHERE sku = $1`, sku).Scan(&afterMeesho)

	return map[string]any{
		"sku":             sku,
		"before_internal": beforeInternal,
		"before_meesho":   beforeMeesho,
		"after_internal":  afterInternal,
		"after_meesho":    afterMeesho,
		"errors":          errs,
		"sync_result":     syncRes,
	}, nil
}
