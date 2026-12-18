package meeshomock

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

const (
	DefaultSKU   = "white-corduroy-s"
	DefaultTitle = "White Corduroy Shirt (S)"
	DefaultStock = 5
)

var (
	ErrOutage      = errors.New("meesho simulated 500 outage")
	ErrNotFound    = errors.New("record not found")
	ErrInvalidArg  = errors.New("invalid argument")
	ErrBadState    = errors.New("invalid state transition")
)

// StockRow mirrors meesho_db.meesho_stock.
type StockRow struct {
	SKU       string `json:"sku"`
	Title     string `json:"title"`
	Stock     int    `json:"stock"`
	UpdatedAt int64  `json:"updated_at"`
}

// OrderRow mirrors meesho_db.meesho_orders.
type OrderRow struct {
	OrderID    string `json:"order_id"`
	SKU        string `json:"sku"`
	Qty        int    `json:"qty"`
	Status     string `json:"status"`
	CreatedAt  int64  `json:"created_at"`
	ApprovedAt *int64 `json:"approved_at,omitempty"`
	UpdatedAt  int64  `json:"updated_at"`
}

// ReturnRow mirrors meesho_db.meesho_returns.
type ReturnRow struct {
	ReturnID    string `json:"return_id"`
	OrderID     string `json:"order_id"`
	SKU         string `json:"sku"`
	Qty         int    `json:"qty"`
	Status      string `json:"status"`
	CreatedAt   int64  `json:"created_at"`
	ProcessedAt *int64 `json:"processed_at,omitempty"`
	UpdatedAt   int64  `json:"updated_at"`
}

// StateResponse is returned by GET /meesho/state.
type StateResponse struct {
	NowMs        int64       `json:"now_ms"`
	MeeshoOutage bool        `json:"meesho_outage"`
	Stock        StockRow    `json:"stock"`
	Orders       []OrderRow  `json:"orders"`
	Returns      []ReturnRow `json:"returns"`
}

// Store owns all operations against meesho_db.
type Store struct {
	db     *sql.DB
	outage atomic.Bool

	tsMu   sync.Mutex
	lastTS int64

	seqMu    sync.Mutex
	orderSeq int
	retSeq   int
}

// NewStore creates a new Store backed by meesho_db.
func NewStore(db *sql.DB) *Store {
	return &Store{db: db}
}

func (s *Store) nextTS() int64 {
	s.tsMu.Lock()
	defer s.tsMu.Unlock()
	now := time.Now().UnixMilli()
	if now <= s.lastTS {
		now = s.lastTS + 1
	}
	s.lastTS = now
	return now
}

// InitSchema creates the meesho_db tables and seeds white-corduroy-s if empty.
func (s *Store) InitSchema(ctx context.Context) error {
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS meesho_stock (
			sku TEXT PRIMARY KEY,
			title TEXT NOT NULL,
			stock INT NOT NULL,
			updated_at BIGINT NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS meesho_orders (
			order_id TEXT PRIMARY KEY,
			sku TEXT NOT NULL,
			qty INT NOT NULL,
			status TEXT NOT NULL,
			created_at BIGINT NOT NULL,
			approved_at BIGINT,
			updated_at BIGINT NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS meesho_returns (
			return_id TEXT PRIMARY KEY,
			order_id TEXT NOT NULL,
			sku TEXT NOT NULL,
			qty INT NOT NULL,
			status TEXT NOT NULL,
			created_at BIGINT NOT NULL,
			processed_at BIGINT,
			updated_at BIGINT NOT NULL
		)`,
	}
	for _, stmt := range stmts {
		if _, err := s.db.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("init meesho schema: %w", err)
		}
	}

	var count int
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM meesho_stock WHERE sku = $1`, DefaultSKU).Scan(&count); err != nil {
		return fmt.Errorf("check meesho seed: %w", err)
	}
	if count == 0 {
		return s.Reset(ctx, DefaultStock)
	}
	return nil
}

// Reset truncates meesho tables, clears outage, and seeds white-corduroy-s with initialStock.
func (s *Store) Reset(ctx context.Context, initialStock int) error {
	if initialStock < 0 {
		initialStock = DefaultStock
	}
	s.outage.Store(false)
	s.seqMu.Lock()
	s.orderSeq = 0
	s.retSeq = 0
	s.seqMu.Unlock()

	now := s.nextTS()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx, `TRUNCATE meesho_orders, meesho_returns, meesho_stock`); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO meesho_stock (sku, title, stock, updated_at) VALUES ($1, $2, $3, $4)`,
		DefaultSKU, DefaultTitle, initialStock, now,
	); err != nil {
		return err
	}
	return tx.Commit()
}

// SetOutage sets the simulated HTTP 500 outage flag.
func (s *Store) SetOutage(enabled bool) bool {
	s.outage.Store(enabled)
	return enabled
}

// Outage returns whether simulated HTTP 500 outage is active.
func (s *Store) Outage() bool {
	return s.outage.Load()
}

// State returns the full live state of meesho_db.
func (s *Store) State(ctx context.Context) (*StateResponse, error) {
	now := s.nextTS()
	var st StockRow
	err := s.db.QueryRowContext(ctx,
		`SELECT sku, title, stock, updated_at FROM meesho_stock WHERE sku = $1`,
		DefaultSKU,
	).Scan(&st.SKU, &st.Title, &st.Stock, &st.UpdatedAt)
	if err != nil {
		return nil, fmt.Errorf("read meesho_stock: %w", err)
	}

	orders := make([]OrderRow, 0)
	oRows, err := s.db.QueryContext(ctx,
		`SELECT order_id, sku, qty, status, created_at, approved_at, updated_at
		 FROM meesho_orders WHERE sku = $1 ORDER BY created_at ASC, order_id ASC`,
		DefaultSKU,
	)
	if err != nil {
		return nil, fmt.Errorf("read meesho_orders: %w", err)
	}
	defer oRows.Close()
	for oRows.Next() {
		var o OrderRow
		var approvedAt sql.NullInt64
		if err := oRows.Scan(&o.OrderID, &o.SKU, &o.Qty, &o.Status, &o.CreatedAt, &approvedAt, &o.UpdatedAt); err != nil {
			return nil, err
		}
		if approvedAt.Valid {
			v := approvedAt.Int64
			o.ApprovedAt = &v
		}
		orders = append(orders, o)
	}
	if err := oRows.Err(); err != nil {
		return nil, err
	}

	returns := make([]ReturnRow, 0)
	rRows, err := s.db.QueryContext(ctx,
		`SELECT return_id, order_id, sku, qty, status, created_at, processed_at, updated_at
		 FROM meesho_returns WHERE sku = $1 ORDER BY created_at ASC, return_id ASC`,
		DefaultSKU,
	)
	if err != nil {
		return nil, fmt.Errorf("read meesho_returns: %w", err)
	}
	defer rRows.Close()
	for rRows.Next() {
		var r ReturnRow
		var processedAt sql.NullInt64
		if err := rRows.Scan(&r.ReturnID, &r.OrderID, &r.SKU, &r.Qty, &r.Status, &r.CreatedAt, &processedAt, &r.UpdatedAt); err != nil {
			return nil, err
		}
		if processedAt.Valid {
			v := processedAt.Int64
			r.ProcessedAt = &v
		}
		returns = append(returns, r)
	}
	if err := rRows.Err(); err != nil {
		return nil, err
	}

	return &StateResponse{
		NowMs:        now,
		MeeshoOutage: s.outage.Load(),
		Stock:        st,
		Orders:       orders,
		Returns:      returns,
	}, nil
}

// SetStock updates meesho_stock. Returns ErrOutage if outage is active.
func (s *Store) SetStock(ctx context.Context, sku string, stock int) (StockRow, error) {
	if s.outage.Load() {
		return StockRow{}, ErrOutage
	}
	if sku == "" {
		sku = DefaultSKU
	}
	if stock < 0 {
		return StockRow{}, fmt.Errorf("%w: stock cannot be negative", ErrInvalidArg)
	}
	now := s.nextTS()
	var out StockRow
	err := s.db.QueryRowContext(ctx,
		`UPDATE meesho_stock SET stock = $2, updated_at = $3 WHERE sku = $1
		 RETURNING sku, title, stock, updated_at`,
		sku, stock, now,
	).Scan(&out.SKU, &out.Title, &out.Stock, &out.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return StockRow{}, ErrNotFound
	}
	return out, err
}

// CreateOrder creates a new Meesho order (PENDING or APPROVED).
func (s *Store) CreateOrder(ctx context.Context, sku string, qty int, status string) (OrderRow, error) {
	if sku == "" {
		sku = DefaultSKU
	}
	if qty <= 0 {
		qty = 1
	}
	if status == "" {
		status = "PENDING"
	}
	if status != "PENDING" && status != "APPROVED" {
		return OrderRow{}, fmt.Errorf("%w: order status must be PENDING or APPROVED", ErrInvalidArg)
	}

	s.seqMu.Lock()
	s.orderSeq++
	orderID := fmt.Sprintf("MSH-ORD-%d", s.orderSeq)
	s.seqMu.Unlock()

	now := s.nextTS()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return OrderRow{}, err
	}
	defer func() { _ = tx.Rollback() }()

	var currentStock int
	if err := tx.QueryRowContext(ctx,
		`SELECT stock FROM meesho_stock WHERE sku = $1 FOR UPDATE`, sku,
	).Scan(&currentStock); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return OrderRow{}, ErrNotFound
		}
		return OrderRow{}, err
	}

	var approvedAt *int64
	if status == "APPROVED" {
		v := now
		approvedAt = &v
		if _, err := tx.ExecContext(ctx,
			`UPDATE meesho_stock SET stock = stock - $2, updated_at = $3 WHERE sku = $1`,
			sku, qty, now,
		); err != nil {
			return OrderRow{}, err
		}
	}

	if _, err := tx.ExecContext(ctx,
		`INSERT INTO meesho_orders (order_id, sku, qty, status, created_at, approved_at, updated_at)
		 VALUES ($1, $2, $3, $4, $5, $6, $7)`,
		orderID, sku, qty, status, now, approvedAt, now,
	); err != nil {
		return OrderRow{}, err
	}

	if err := tx.Commit(); err != nil {
		return OrderRow{}, err
	}
	return OrderRow{
		OrderID:    orderID,
		SKU:        sku,
		Qty:        qty,
		Status:     status,
		CreatedAt:  now,
		ApprovedAt: approvedAt,
		UpdatedAt:  now,
	}, nil
}

// ApproveOrder transitions a PENDING order to APPROVED and decrements meesho_stock.
func (s *Store) ApproveOrder(ctx context.Context, orderID string) (OrderRow, error) {
	now := s.nextTS()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return OrderRow{}, err
	}
	defer func() { _ = tx.Rollback() }()

	var o OrderRow
	var approvedAt sql.NullInt64
	err = tx.QueryRowContext(ctx,
		`SELECT order_id, sku, qty, status, created_at, approved_at, updated_at
		 FROM meesho_orders WHERE order_id = $1 FOR UPDATE`,
		orderID,
	).Scan(&o.OrderID, &o.SKU, &o.Qty, &o.Status, &o.CreatedAt, &approvedAt, &o.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return OrderRow{}, ErrNotFound
	}
	if err != nil {
		return OrderRow{}, err
	}
	if o.Status != "PENDING" {
		return OrderRow{}, fmt.Errorf("%w: order %s is %s, cannot approve", ErrBadState, orderID, o.Status)
	}

	if _, err := tx.ExecContext(ctx,
		`UPDATE meesho_stock SET stock = stock - $2, updated_at = $3 WHERE sku = $1`,
		o.SKU, o.Qty, now,
	); err != nil {
		return OrderRow{}, err
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE meesho_orders SET status = 'APPROVED', approved_at = $2, updated_at = $2 WHERE order_id = $1`,
		orderID, now,
	); err != nil {
		return OrderRow{}, err
	}
	if err := tx.Commit(); err != nil {
		return OrderRow{}, err
	}
	o.Status = "APPROVED"
	o.ApprovedAt = &now
	o.UpdatedAt = now
	return o, nil
}

// CancelOrder cancels an order and restocks meesho_stock if it was previously APPROVED.
func (s *Store) CancelOrder(ctx context.Context, orderID string) (OrderRow, error) {
	now := s.nextTS()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return OrderRow{}, err
	}
	defer func() { _ = tx.Rollback() }()

	var o OrderRow
	var approvedAt sql.NullInt64
	err = tx.QueryRowContext(ctx,
		`SELECT order_id, sku, qty, status, created_at, approved_at, updated_at
		 FROM meesho_orders WHERE order_id = $1 FOR UPDATE`,
		orderID,
	).Scan(&o.OrderID, &o.SKU, &o.Qty, &o.Status, &o.CreatedAt, &approvedAt, &o.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return OrderRow{}, ErrNotFound
	}
	if err != nil {
		return OrderRow{}, err
	}
	if o.Status == "CANCELLED" {
		return OrderRow{}, fmt.Errorf("%w: order %s already cancelled", ErrBadState, orderID)
	}

	if o.Status == "APPROVED" {
		if _, err := tx.ExecContext(ctx,
			`UPDATE meesho_stock SET stock = stock + $2, updated_at = $3 WHERE sku = $1`,
			o.SKU, o.Qty, now,
		); err != nil {
			return OrderRow{}, err
		}
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE meesho_orders SET status = 'CANCELLED', updated_at = $2 WHERE order_id = $1`,
		orderID, now,
	); err != nil {
		return OrderRow{}, err
	}
	if err := tx.Commit(); err != nil {
		return OrderRow{}, err
	}
	o.Status = "CANCELLED"
	if approvedAt.Valid {
		v := approvedAt.Int64
		o.ApprovedAt = &v
	}
	o.UpdatedAt = now
	return o, nil
}

// CreateReturn creates a return for an order (or standalone if orderID is "MANUAL").
func (s *Store) CreateReturn(ctx context.Context, orderID string, qty int, status string) (ReturnRow, error) {
	if status == "" {
		status = "CLAIM"
	}
	if status != "CLAIM" && status != "IN_TRANSIT" && status != "PROCESSED" {
		return ReturnRow{}, fmt.Errorf("%w: return status must be CLAIM, IN_TRANSIT, or PROCESSED", ErrInvalidArg)
	}

	s.seqMu.Lock()
	s.retSeq++
	retID := fmt.Sprintf("MSH-RET-%d", s.retSeq)
	s.seqMu.Unlock()

	now := s.nextTS()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return ReturnRow{}, err
	}
	defer func() { _ = tx.Rollback() }()

	sku := DefaultSKU
	if orderID != "" && orderID != "MANUAL" {
		var oSKU string
		var oQty int
		err := tx.QueryRowContext(ctx,
			`SELECT sku, qty FROM meesho_orders WHERE order_id = $1`, orderID,
		).Scan(&oSKU, &oQty)
		if err == nil {
			sku = oSKU
			if qty <= 0 {
				qty = oQty
			}
		} else if !errors.Is(err, sql.ErrNoRows) {
			return ReturnRow{}, err
		}
	} else if orderID == "" {
		orderID = "MSH-ORD-PRIOR"
	}
	if qty <= 0 {
		qty = 1
	}

	var processedAt *int64
	if status == "PROCESSED" {
		v := now
		processedAt = &v
		if _, err := tx.ExecContext(ctx,
			`UPDATE meesho_stock SET stock = stock + $2, updated_at = $3 WHERE sku = $1`,
			sku, qty, now,
		); err != nil {
			return ReturnRow{}, err
		}
	}

	if _, err := tx.ExecContext(ctx,
		`INSERT INTO meesho_returns (return_id, order_id, sku, qty, status, created_at, processed_at, updated_at)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
		retID, orderID, sku, qty, status, now, processedAt, now,
	); err != nil {
		return ReturnRow{}, err
	}

	if err := tx.Commit(); err != nil {
		return ReturnRow{}, err
	}
	return ReturnRow{
		ReturnID:    retID,
		OrderID:     orderID,
		SKU:         sku,
		Qty:         qty,
		Status:      status,
		CreatedAt:   now,
		ProcessedAt: processedAt,
		UpdatedAt:   now,
	}, nil
}

// UpdateReturnStatus transitions a return to IN_TRANSIT or PROCESSED.
func (s *Store) UpdateReturnStatus(ctx context.Context, returnID string, status string) (ReturnRow, error) {
	if status != "CLAIM" && status != "IN_TRANSIT" && status != "PROCESSED" {
		return ReturnRow{}, fmt.Errorf("%w: return status must be CLAIM, IN_TRANSIT, or PROCESSED", ErrInvalidArg)
	}
	now := s.nextTS()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return ReturnRow{}, err
	}
	defer func() { _ = tx.Rollback() }()

	var r ReturnRow
	var processedAt sql.NullInt64
	err = tx.QueryRowContext(ctx,
		`SELECT return_id, order_id, sku, qty, status, created_at, processed_at, updated_at
		 FROM meesho_returns WHERE return_id = $1 FOR UPDATE`,
		returnID,
	).Scan(&r.ReturnID, &r.OrderID, &r.SKU, &r.Qty, &r.Status, &r.CreatedAt, &processedAt, &r.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return ReturnRow{}, ErrNotFound
	}
	if err != nil {
		return ReturnRow{}, err
	}
	if r.Status == "PROCESSED" {
		return ReturnRow{}, fmt.Errorf("%w: return %s already PROCESSED", ErrBadState, returnID)
	}

	var newProcessedAt *int64
	if status == "PROCESSED" {
		v := now
		newProcessedAt = &v
		if _, err := tx.ExecContext(ctx,
			`UPDATE meesho_stock SET stock = stock + $2, updated_at = $3 WHERE sku = $1`,
			r.SKU, r.Qty, now,
		); err != nil {
			return ReturnRow{}, err
		}
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE meesho_returns SET status = $2, processed_at = $3, updated_at = $4 WHERE return_id = $1`,
		returnID, status, newProcessedAt, now,
	); err != nil {
		return ReturnRow{}, err
	}
	if err := tx.Commit(); err != nil {
		return ReturnRow{}, err
	}
	r.Status = status
	r.ProcessedAt = newProcessedAt
	r.UpdatedAt = now
	return r, nil
}
