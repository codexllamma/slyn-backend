package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	_ "github.com/lib/pq"
)

// ErrDatabaseUnavailable is returned when the Postgres pool is not connected.
var ErrDatabaseUnavailable = errors.New("DATABASE_UNAVAILABLE")

// DBStatus describes the current Postgres connection state for /api/v1/health.
type DBStatus struct {
	Connected bool   `json:"connected"`
	LatencyMs int64  `json:"latency_ms"`
	Error     string `json:"error"`
}

// ProbeResult is returned by POST /api/v1/health/db-probe.
type ProbeResult struct {
	Connected bool   `json:"connected"`
	LatencyMs int64  `json:"latency_ms"`
	Recovered bool   `json:"recovered"`
	Error     string `json:"error"`
}

// Store manages the resilient Supabase Postgres connection pool for all ERP and sync records.
type Store struct {
	dsn    string
	logger *slog.Logger

	mu            sync.RWMutex
	db            *sql.DB
	connected     bool
	schemaReady   bool
	lastLatencyMs int64
	lastErr       string
}

// Open initializes the Postgres store without ever panicking or exiting if Supabase is unreachable.
func Open(ctx context.Context, dsn string, logger *slog.Logger) *Store {
	if logger == nil {
		logger = slog.Default()
	}
	s := &Store{
		dsn:    strings.TrimSpace(dsn),
		logger: logger,
	}
	if s.dsn == "" {
		s.lastErr = "DATABASE_URL is not configured"
		return s
	}
	_ = s.Probe(ctx)
	return s
}

// Close closes the underlying Postgres pool if open.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db != nil {
		err := s.db.Close()
		s.db = nil
		s.connected = false
		return err
	}
	return nil
}

// Status returns a snapshot of the current database connection status.
func (s *Store) Status() DBStatus {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return DBStatus{
		Connected: s.connected,
		LatencyMs: s.lastLatencyMs,
		Error:     s.lastErr,
	}
}

// IsConnected returns true when the Postgres pool is healthy.
func (s *Store) IsConnected() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.connected && s.db != nil
}

func (s *Store) getDB() (*sql.DB, error) {
	s.mu.RLock()
	db := s.db
	ok := s.connected
	s.mu.RUnlock()
	if !ok || db == nil {
		return nil, ErrDatabaseUnavailable
	}
	return db, nil
}

func (s *Store) markError(err error) {
	if err == nil {
		return
	}
	msg := err.Error()
	if strings.Contains(msg, "connection refused") ||
		strings.Contains(msg, "EOF") ||
		strings.Contains(msg, "broken pipe") ||
		strings.Contains(msg, "i/o timeout") ||
		strings.Contains(msg, "no such host") ||
		strings.Contains(msg, "driver: bad connection") {
		s.mu.Lock()
		s.connected = false
		s.lastErr = msg
		s.mu.Unlock()
	}
}

// Probe actively re-initializes/pings the Postgres pool (SELECT 1 with 10s timeout)
// and runs pending idempotent schema init if boot happened in degraded mode.
func (s *Store) Probe(ctx context.Context) ProbeResult {
	s.mu.Lock()
	wasConnected := s.connected
	dsn := s.dsn
	db := s.db
	s.mu.Unlock()

	if dsn == "" {
		return ProbeResult{Connected: false, Error: "DATABASE_URL is not configured"}
	}

	probeCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	if db == nil {
		opened, err := sql.Open("postgres", dsn)
		if err != nil {
			s.mu.Lock()
			s.connected = false
			s.lastErr = err.Error()
			s.mu.Unlock()
			return ProbeResult{Connected: false, Error: err.Error()}
		}
		opened.SetMaxOpenConns(10)
		opened.SetMaxIdleConns(2)
		opened.SetConnMaxLifetime(30 * time.Minute)
		db = opened
		s.mu.Lock()
		s.db = db
		s.mu.Unlock()
	}

	start := time.Now()
	var one int
	err := db.QueryRowContext(probeCtx, "SELECT 1").Scan(&one)
	latency := time.Since(start).Milliseconds()
	if err != nil {
		s.mu.Lock()
		s.connected = false
		s.lastLatencyMs = latency
		s.lastErr = err.Error()
		s.mu.Unlock()
		return ProbeResult{
			Connected: false,
			LatencyMs: latency,
			Recovered: false,
			Error:     err.Error(),
		}
	}

	s.mu.RLock()
	needSchema := !s.schemaReady
	s.mu.RUnlock()

	if needSchema {
		if schemaErr := s.EnsureSchema(probeCtx); schemaErr != nil {
			s.mu.Lock()
			s.connected = false
			s.lastLatencyMs = latency
			s.lastErr = schemaErr.Error()
			s.mu.Unlock()
			return ProbeResult{
				Connected: false,
				LatencyMs: latency,
				Recovered: false,
				Error:     schemaErr.Error(),
			}
		}
	}

	s.mu.Lock()
	s.connected = true
	s.schemaReady = true
	s.lastLatencyMs = latency
	s.lastErr = ""
	s.mu.Unlock()

	return ProbeResult{
		Connected: true,
		LatencyMs: latency,
		Recovered: !wasConnected,
	}
}

// StartKeepAlive executes SELECT 1 every 6 hours so Supabase Free tier stays active 24/7.
func (s *Store) StartKeepAlive(ctx context.Context) {
	ticker := time.NewTicker(6 * time.Hour)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			res := s.Probe(ctx)
			if res.Connected {
				s.logger.Info("supabase keep-alive ping ok", "latency_ms", res.LatencyMs)
			} else {
				s.logger.Warn("supabase keep-alive ping failed", "error", res.Error)
			}
		}
	}
}

// EnsureSchema runs idempotent CREATE TABLE IF NOT EXISTS migrations for both ERP and sync tables
// without clobbering existing Prisma-managed tables.
func (s *Store) EnsureSchema(ctx context.Context) error {
	s.mu.RLock()
	db := s.db
	s.mu.RUnlock()
	if db == nil {
		return ErrDatabaseUnavailable
	}

	stmts := []string{
		`DO $$ BEGIN
			CREATE TYPE "Channel" AS ENUM ('ONLINE_RETAIL', 'OFFLINE_RETAIL', 'WHOLESALE');
		EXCEPTION
			WHEN duplicate_object THEN NULL;
		END $$;`,

		`CREATE TABLE IF NOT EXISTS "Product" (
			"id" UUID PRIMARY KEY,
			"sku" TEXT UNIQUE,
			"name" TEXT NOT NULL,
			"description" TEXT,
			"category" TEXT,
			"salesCategory" "Channel" NOT NULL DEFAULT 'OFFLINE_RETAIL',
			"color" TEXT,
			"printName" TEXT,
			"imageUrl" TEXT,
			"basePrice" DOUBLE PRECISION,
			"createdAt" TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,
			"updatedAt" TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP
		);`,

		`CREATE TABLE IF NOT EXISTS "ProductVariant" (
			"id" UUID PRIMARY KEY,
			"productId" UUID NOT NULL REFERENCES "Product"("id") ON DELETE CASCADE,
			"size" TEXT NOT NULL,
			"stock" INTEGER NOT NULL DEFAULT 0,
			"price" DOUBLE PRECISION,
			UNIQUE ("productId", "size")
		);`,

		`CREATE TABLE IF NOT EXISTS "ProductImage" (
			"id" UUID PRIMARY KEY,
			"productId" UUID NOT NULL REFERENCES "Product"("id") ON DELETE CASCADE,
			"url" TEXT NOT NULL,
			"isPrimary" BOOLEAN NOT NULL DEFAULT FALSE
		);`,

		`CREATE TABLE IF NOT EXISTS "Customer" (
			"id" UUID PRIMARY KEY,
			"name" TEXT NOT NULL,
			"email" TEXT,
			"phone" TEXT,
			"address" TEXT,
			"createdAt" TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP
		);`,

		`CREATE TABLE IF NOT EXISTS "Order" (
			"id" UUID PRIMARY KEY,
			"channel" "Channel" NOT NULL,
			"subTotal" DOUBLE PRECISION NOT NULL,
			"discount" DOUBLE PRECISION NOT NULL DEFAULT 0,
			"taxRate" DOUBLE PRECISION NOT NULL DEFAULT 5.0,
			"taxAmount" DOUBLE PRECISION NOT NULL,
			"totalAmount" DOUBLE PRECISION NOT NULL,
			"receivedAmount" DOUBLE PRECISION NOT NULL DEFAULT 0,
			"balance" DOUBLE PRECISION NOT NULL,
			"customerDetails" TEXT,
			"orderDate" TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP
		);`,

		`CREATE TABLE IF NOT EXISTS "OrderItem" (
			"id" UUID PRIMARY KEY,
			"orderId" UUID NOT NULL REFERENCES "Order"("id") ON DELETE CASCADE,
			"productId" UUID NOT NULL REFERENCES "Product"("id"),
			"hsnSac" TEXT,
			"quantity" INTEGER NOT NULL,
			"unit" TEXT NOT NULL DEFAULT 'Pcs',
			"pricePerUnit" DOUBLE PRECISION NOT NULL,
			"totalPrice" DOUBLE PRECISION NOT NULL
		);`,

		`CREATE TABLE IF NOT EXISTS "Invoice" (
			"id" UUID PRIMARY KEY,
			"orderId" UUID NOT NULL UNIQUE REFERENCES "Order"("id") ON DELETE CASCADE,
			"invoiceNumber" TEXT NOT NULL UNIQUE,
			"issuedAt" TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP
		);`,

		`CREATE TABLE IF NOT EXISTS master_inventory (
			master_sku TEXT PRIMARY KEY,
			product_id UUID,
			variant_id UUID,
			title TEXT NOT NULL DEFAULT '',
			stock_qty INTEGER NOT NULL DEFAULT 0,
			reorder_level INTEGER NOT NULL DEFAULT 10,
			updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		);`,

		`CREATE TABLE IF NOT EXISTS channel_listings (
			id SERIAL PRIMARY KEY,
			master_sku TEXT NOT NULL,
			channel TEXT NOT NULL,
			channel_sku TEXT NOT NULL,
			external_id TEXT NOT NULL DEFAULT '',
			location_id TEXT NOT NULL DEFAULT '',
			live_stock INTEGER NOT NULL DEFAULT 0,
			last_pushed_stock INTEGER NOT NULL DEFAULT -1,
			sync_status TEXT NOT NULL DEFAULT 'SYNCED',
			updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			UNIQUE (channel, channel_sku)
		);`,

		`CREATE TABLE IF NOT EXISTS sku_aliases (
			alias_sku TEXT PRIMARY KEY,
			master_sku TEXT NOT NULL,
			channel TEXT NOT NULL DEFAULT '',
			created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		);`,

		`CREATE TABLE IF NOT EXISTS marketplace_orders (
			channel TEXT NOT NULL,
			order_item_id TEXT NOT NULL,
			master_sku TEXT NOT NULL DEFAULT '',
			quantity INTEGER NOT NULL DEFAULT 1,
			status TEXT NOT NULL,
			updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			PRIMARY KEY (channel, order_item_id)
		);`,

		`CREATE TABLE IF NOT EXISTS marketplace_returns (
			channel TEXT NOT NULL,
			return_id TEXT NOT NULL,
			master_sku TEXT NOT NULL DEFAULT '',
			quantity INTEGER NOT NULL DEFAULT 1,
			status TEXT NOT NULL,
			updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			PRIMARY KEY (channel, return_id)
		);`,

		`CREATE TABLE IF NOT EXISTS audit_log (
			id BIGSERIAL PRIMARY KEY,
			event_type TEXT NOT NULL,
			actor TEXT NOT NULL DEFAULT '',
			details TEXT NOT NULL DEFAULT '',
			created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		);`,
	}

	for _, stmt := range stmts {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("ensure schema: %w", err)
		}
	}
	return nil
}
