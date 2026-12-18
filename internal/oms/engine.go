package oms

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"
)

// Engine owns internal_db and orchestrates dynamic explainable syncs with meesho-mock.
type Engine struct {
	db     *sql.DB
	meesho *MeeshoClient

	tsMu   sync.Mutex
	lastTS int64
}

// NewEngine creates a new OMS Engine.
func NewEngine(db *sql.DB, meesho *MeeshoClient) *Engine {
	return &Engine{
		db:     db,
		meesho: meesho,
	}
}

func (e *Engine) nextTS() int64 {
	e.tsMu.Lock()
	defer e.tsMu.Unlock()
	now := time.Now().UnixMilli()
	if now <= e.lastTS {
		now = e.lastTS + 1
	}
	e.lastTS = now
	return now
}

// InitSchema creates all 7 internal_db tables and seeds white-corduroy-s if empty.
func (e *Engine) InitSchema(ctx context.Context) error {
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS internal_stock (
			sku TEXT PRIMARY KEY,
			title TEXT NOT NULL,
			stock INT NOT NULL,
			updated_at BIGINT NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS current_snapshots (
			sku TEXT PRIMARY KEY,
			internal_snap_stock INT NOT NULL,
			internal_snap_at BIGINT NOT NULL,
			meesho_snap_stock INT NOT NULL,
			meesho_snap_at BIGINT NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS snapshot_history (
			id BIGSERIAL PRIMARY KEY,
			sync_seq INT NOT NULL,
			ts BIGINT NOT NULL,
			sku TEXT NOT NULL,
			internal_snap_stock INT NOT NULL,
			meesho_snap_stock INT NOT NULL,
			trigger_label TEXT NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS internal_transactions (
			id BIGSERIAL PRIMARY KEY,
			ts BIGINT NOT NULL,
			sku TEXT NOT NULL,
			source TEXT NOT NULL,
			ref_id TEXT NOT NULL,
			delta INT NOT NULL,
			before_stock INT NOT NULL,
			after_stock INT NOT NULL,
			note TEXT NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS processed_events (
			event_key TEXT PRIMARY KEY,
			sku TEXT NOT NULL,
			event_type TEXT NOT NULL,
			delta INT NOT NULL,
			event_ts BIGINT NOT NULL,
			processed_at BIGINT NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS sync_outbox (
			id BIGSERIAL PRIMARY KEY,
			sku TEXT NOT NULL,
			target_stock INT NOT NULL,
			status TEXT NOT NULL,
			attempts INT NOT NULL DEFAULT 0,
			last_error TEXT NOT NULL DEFAULT '',
			next_retry_at BIGINT NOT NULL,
			created_at BIGINT NOT NULL,
			sent_at BIGINT
		)`,
		`CREATE TABLE IF NOT EXISTS sync_reports (
			id BIGSERIAL PRIMARY KEY,
			sync_seq INT NOT NULL,
			ts BIGINT NOT NULL,
			sku TEXT NOT NULL,
			step_label TEXT NOT NULL,
			status TEXT NOT NULL,
			proof_json JSONB NOT NULL
		)`,
	}
	for _, stmt := range stmts {
		if _, err := e.db.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("init internal schema: %w", err)
		}
	}

	var count int
	if err := e.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM internal_stock WHERE sku = $1`, DefaultSKU).Scan(&count); err != nil {
		return fmt.Errorf("check internal seed: %w", err)
	}
	if count == 0 {
		return e.resetInternalOnly(ctx, DefaultStock)
	}
	return nil
}

// Reset resets both meesho-mock (via HTTP) and internal_db to initialStock.
func (e *Engine) Reset(ctx context.Context, initialStock int) error {
	if initialStock <= 0 {
		initialStock = DefaultStock
	}
	if err := e.meesho.Reset(ctx, initialStock); err != nil {
		return fmt.Errorf("reset meesho-mock: %w", err)
	}
	return e.resetInternalOnly(ctx, initialStock)
}

func (e *Engine) resetInternalOnly(ctx context.Context, initialStock int) error {
	now := e.nextTS()
	tx, err := e.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx,
		`TRUNCATE internal_stock, current_snapshots, snapshot_history, internal_transactions, processed_events, sync_outbox, sync_reports RESTART IDENTITY`,
	); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO internal_stock (sku, title, stock, updated_at) VALUES ($1, $2, $3, $4)`,
		DefaultSKU, DefaultTitle, initialStock, now,
	); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO current_snapshots (sku, internal_snap_stock, internal_snap_at, meesho_snap_stock, meesho_snap_at)
		 VALUES ($1, $2, $3, $2, $3)`,
		DefaultSKU, initialStock, now,
	); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO snapshot_history (sync_seq, ts, sku, internal_snap_stock, meesho_snap_stock, trigger_label)
		 VALUES (0, $1, $2, $3, $3, 'T0 Initial Seed')`,
		now, DefaultSKU, initialStock,
	); err != nil {
		return err
	}
	return tx.Commit()
}

// AdjustInternalStock records an offline sale or manual restock in internal_db.
func (e *Engine) AdjustInternalStock(ctx context.Context, sku string, delta int, source, refID, note string) (InternalStockRow, error) {
	if sku == "" {
		sku = DefaultSKU
	}
	if delta == 0 {
		return InternalStockRow{}, errors.New("delta cannot be zero")
	}
	if source == "" {
		if delta < 0 {
			source = "OFFLINE_SALE"
		} else {
			source = "MANUAL_RESTOCK"
		}
	}
	if refID == "" {
		refID = fmt.Sprintf("INT-%d", e.nextTS())
	}
	if note == "" {
		note = fmt.Sprintf("%s (%+d)", source, delta)
	}

	now := e.nextTS()
	tx, err := e.db.BeginTx(ctx, nil)
	if err != nil {
		return InternalStockRow{}, err
	}
	defer func() { _ = tx.Rollback() }()

	var st InternalStockRow
	err = tx.QueryRowContext(ctx,
		`SELECT sku, title, stock, updated_at FROM internal_stock WHERE sku = $1 FOR UPDATE`,
		sku,
	).Scan(&st.SKU, &st.Title, &st.Stock, &st.UpdatedAt)
	if err != nil {
		return InternalStockRow{}, err
	}

	before := st.Stock
	after := before + delta
	if after < 0 {
		return InternalStockRow{}, fmt.Errorf("insufficient internal stock (%d + %d < 0)", before, delta)
	}

	if _, err := tx.ExecContext(ctx,
		`UPDATE internal_stock SET stock = $2, updated_at = $3 WHERE sku = $1`,
		sku, after, now,
	); err != nil {
		return InternalStockRow{}, err
	}
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO internal_transactions (ts, sku, source, ref_id, delta, before_stock, after_stock, note)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
		now, sku, source, refID, delta, before, after, note,
	); err != nil {
		return InternalStockRow{}, err
	}

	if err := tx.Commit(); err != nil {
		return InternalStockRow{}, err
	}
	st.Stock = after
	st.UpdatedAt = now
	return st, nil
}

// Sync executes the dynamic 4-equation sync & proof engine inside a FOR UPDATE transaction.
func (e *Engine) Sync(ctx context.Context, stepLabel string) (SyncProof, error) {
	if stepLabel == "" {
		stepLabel = "Manual Sync"
	}
	now := e.nextTS()

	tx, err := e.db.BeginTx(ctx, nil)
	if err != nil {
		return SyncProof{}, err
	}
	defer func() { _ = tx.Rollback() }()

	// Step 1: Read current_snapshots FOR UPDATE and internal_stock.
	var snap CurrentSnapshotRow
	err = tx.QueryRowContext(ctx,
		`SELECT sku, internal_snap_stock, internal_snap_at, meesho_snap_stock, meesho_snap_at
		 FROM current_snapshots WHERE sku = $1 FOR UPDATE`,
		DefaultSKU,
	).Scan(&snap.SKU, &snap.InternalSnapStock, &snap.InternalSnapAt, &snap.MeeshoSnapStock, &snap.MeeshoSnapAt)
	if err != nil {
		return SyncProof{}, fmt.Errorf("read current_snapshots: %w", err)
	}

	var liveInt int
	if err := tx.QueryRowContext(ctx,
		`SELECT stock FROM internal_stock WHERE sku = $1 FOR UPDATE`,
		DefaultSKU,
	).Scan(&liveInt); err != nil {
		return SyncProof{}, fmt.Errorf("read internal_stock: %w", err)
	}

	// Step 2: Query all internal_transactions with ts > T_int,0.
	txRows, err := tx.QueryContext(ctx,
		`SELECT id, ts, sku, source, ref_id, delta, before_stock, after_stock, note
		 FROM internal_transactions
		 WHERE sku = $1 AND ts > $2
		 ORDER BY ts ASC, id ASC`,
		DefaultSKU, snap.InternalSnapAt,
	)
	if err != nil {
		return SyncProof{}, fmt.Errorf("query internal_transactions: %w", err)
	}
	internalTxs := make([]InternalTransactionRow, 0)
	deltaInt := 0
	for txRows.Next() {
		var r InternalTransactionRow
		if err := txRows.Scan(&r.ID, &r.TS, &r.SKU, &r.Source, &r.RefID, &r.Delta, &r.BeforeStock, &r.AfterStock, &r.Note); err != nil {
			txRows.Close()
			return SyncProof{}, err
		}
		deltaInt += r.Delta
		internalTxs = append(internalTxs, r)
	}
	txRows.Close()
	if err := txRows.Err(); err != nil {
		return SyncProof{}, err
	}

	expectedInt := snap.InternalSnapStock + deltaInt
	intCheckStatus := "VERIFIED"
	if expectedInt != liveInt {
		intCheckStatus = "MISMATCH"
	}

	// Step 3: Fetch /meesho/state via HTTP from meesho-mock and evaluate every order & return.
	mshState, err := e.meesho.GetState(ctx)
	if err != nil {
		return SyncProof{}, fmt.Errorf("fetch meesho state: %w", err)
	}

	processed := make(map[string]bool)
	peRows, err := tx.QueryContext(ctx,
		`SELECT event_key FROM processed_events WHERE sku = $1`,
		DefaultSKU,
	)
	if err != nil {
		return SyncProof{}, fmt.Errorf("query processed_events: %w", err)
	}
	for peRows.Next() {
		var k string
		if err := peRows.Scan(&k); err != nil {
			peRows.Close()
			return SyncProof{}, err
		}
		processed[k] = true
	}
	peRows.Close()
	if err := peRows.Err(); err != nil {
		return SyncProof{}, err
	}

	type pendingPE struct {
		key       string
		eventType string
		delta     int
		eventTS   int64
	}
	var toInsertPE []pendingPE
	evaluated := make([]EvaluatedEvent, 0, len(mshState.Orders)+len(mshState.Returns))
	deltaMsh := 0

	for _, o := range mshState.Orders {
		orderKey := "ORDER:" + o.OrderID
		cancelKey := "CANCEL:" + o.OrderID
		switch o.Status {
		case "APPROVED":
			if !processed[orderKey] {
				d := -o.Qty
				deltaMsh += d
				evaluated = append(evaluated, EvaluatedEvent{
					ID:        o.OrderID,
					Kind:      "ORDER",
					RawStatus: o.Status,
					Qty:       o.Qty,
					Decision:  "INCLUDED",
					Delta:     d,
					Reason:    fmt.Sprintf("APPROVED order not yet processed (%d)", d),
				})
				toInsertPE = append(toInsertPE, pendingPE{key: orderKey, eventType: "ORDER_APPROVED", delta: d, eventTS: o.UpdatedAt})
			} else {
				evaluated = append(evaluated, EvaluatedEvent{
					ID:        o.OrderID,
					Kind:      "ORDER",
					RawStatus: o.Status,
					Qty:       o.Qty,
					Decision:  "IGNORED",
					Delta:     0,
					Reason:    "Order already processed (idempotent)",
				})
			}
		case "PENDING":
			evaluated = append(evaluated, EvaluatedEvent{
				ID:        o.OrderID,
				Kind:      "ORDER",
				RawStatus: o.Status,
				Qty:       o.Qty,
				Decision:  "IGNORED",
				Delta:     0,
				Reason:    "Order is PENDING (not yet approved by seller)",
			})
		case "CANCELLED":
			if processed[orderKey] && !processed[cancelKey] {
				d := o.Qty
				deltaMsh += d
				evaluated = append(evaluated, EvaluatedEvent{
					ID:        o.OrderID,
					Kind:      "ORDER",
					RawStatus: o.Status,
					Qty:       o.Qty,
					Decision:  "INCLUDED",
					Delta:     d,
					Reason:    fmt.Sprintf("CANCELLED after prior APPROVED deduction (+%d)", d),
				})
				toInsertPE = append(toInsertPE, pendingPE{key: cancelKey, eventType: "ORDER_CANCELLED", delta: d, eventTS: o.UpdatedAt})
			} else if processed[cancelKey] {
				evaluated = append(evaluated, EvaluatedEvent{
					ID:        o.OrderID,
					Kind:      "ORDER",
					RawStatus: o.Status,
					Qty:       o.Qty,
					Decision:  "IGNORED",
					Delta:     0,
					Reason:    "Order cancellation already processed (idempotent)",
				})
			} else {
				evaluated = append(evaluated, EvaluatedEvent{
					ID:        o.OrderID,
					Kind:      "ORDER",
					RawStatus: o.Status,
					Qty:       o.Qty,
					Decision:  "IGNORED",
					Delta:     0,
					Reason:    "Order CANCELLED without prior APPROVED deduction",
				})
			}
		}
	}

	for _, r := range mshState.Returns {
		retKey := "RETURN:" + r.ReturnID
		switch r.Status {
		case "CLAIM", "IN_TRANSIT":
			evaluated = append(evaluated, EvaluatedEvent{
				ID:        r.ReturnID,
				Kind:      "RETURN",
				RawStatus: r.Status,
				Qty:       r.Qty,
				Decision:  "IGNORED",
				Delta:     0,
				Reason:    fmt.Sprintf("Return status is %s (only PROCESSED returns restock)", r.Status),
			})
		case "PROCESSED":
			if !processed[retKey] {
				d := r.Qty
				deltaMsh += d
				evaluated = append(evaluated, EvaluatedEvent{
					ID:        r.ReturnID,
					Kind:      "RETURN",
					RawStatus: r.Status,
					Qty:       r.Qty,
					Decision:  "INCLUDED",
					Delta:     d,
					Reason:    fmt.Sprintf("PROCESSED return not yet restocked (+%d)", d),
				})
				toInsertPE = append(toInsertPE, pendingPE{key: retKey, eventType: "RETURN_PROCESSED", delta: d, eventTS: r.UpdatedAt})
			} else {
				evaluated = append(evaluated, EvaluatedEvent{
					ID:        r.ReturnID,
					Kind:      "RETURN",
					RawStatus: r.Status,
					Qty:       r.Qty,
					Decision:  "IGNORED",
					Delta:     0,
					Reason:    "Return already processed (idempotent)",
				})
			}
		}
	}

	// Step 4: Meesho inbound check.
	liveMsh := mshState.Stock.Stock
	expectedMsh := snap.MeeshoSnapStock + deltaMsh
	mshCheckStatus := "VERIFIED"
	if expectedMsh != liveMsh {
		mshCheckStatus = "DRIFT_DETECTED"
	}

	// Step 5: Compute final_stock = S_int(T0) + delta_int + delta_msh.
	finalStock := snap.InternalSnapStock + deltaInt + deltaMsh
	if deltaMsh != 0 || len(toInsertPE) > 0 {
		if deltaMsh != 0 {
			if _, err := tx.ExecContext(ctx,
				`UPDATE internal_stock SET stock = $2, updated_at = $3 WHERE sku = $1`,
				DefaultSKU, finalStock, now,
			); err != nil {
				return SyncProof{}, err
			}
			if _, err := tx.ExecContext(ctx,
				`INSERT INTO internal_transactions (ts, sku, source, ref_id, delta, before_stock, after_stock, note)
				 VALUES ($1, $2, 'MEESHO_SYNC', $3, $4, $5, $6, $7)`,
				now, DefaultSKU, stepLabel, deltaMsh, liveInt, finalStock,
				fmt.Sprintf("Applied Meesho net delta (%+d) during %s", deltaMsh, stepLabel),
			); err != nil {
				return SyncProof{}, err
			}
		}
		for _, pe := range toInsertPE {
			if _, err := tx.ExecContext(ctx,
				`INSERT INTO processed_events (event_key, sku, event_type, delta, event_ts, processed_at)
				 VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT (event_key) DO NOTHING`,
				pe.key, DefaultSKU, pe.eventType, pe.delta, pe.eventTS, now,
			); err != nil {
				return SyncProof{}, err
			}
		}
	}

	var pendingOutboxCount int
	if err := tx.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM sync_outbox WHERE sku = $1 AND status IN ('PENDING', 'FAILED')`,
		DefaultSKU,
	).Scan(&pendingOutboxCount); err != nil {
		return SyncProof{}, err
	}

	var syncSeq int
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(sync_seq), 0) + 1 FROM sync_reports`).Scan(&syncSeq); err != nil {
		return SyncProof{}, err
	}

	pushNeeded := finalStock != liveMsh || pendingOutboxCount > 0
	if pushNeeded && pendingOutboxCount == 0 {
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO sync_outbox (sku, target_stock, status, attempts, last_error, next_retry_at, created_at)
			 VALUES ($1, $2, 'PENDING', 0, '', $3, $3)`,
			DefaultSKU, finalStock, now,
		); err != nil {
			return SyncProof{}, err
		}
	}

	proof := SyncProof{
		SyncSeq:              syncSeq,
		TS:                   now,
		SKU:                  DefaultSKU,
		StepLabel:            stepLabel,
		SnapIntT0:            snap.InternalSnapStock,
		SnapIntAt0:           snap.InternalSnapAt,
		DeltaInt:             deltaInt,
		ExpectedInternal:     expectedInt,
		LiveInternal:         liveInt,
		InternalCheckStatus:  intCheckStatus,
		InternalEquation:     fmt.Sprintf("%d + (%+d) = %d (Live: %d)", snap.InternalSnapStock, deltaInt, expectedInt, liveInt),
		InternalTransactions: internalTxs,
		SnapMshT0:            snap.MeeshoSnapStock,
		SnapMshAt0:           snap.MeeshoSnapAt,
		DeltaMsh:             deltaMsh,
		ExpectedMeesho:       expectedMsh,
		LiveMeesho:           liveMsh,
		MeeshoCheckStatus:    mshCheckStatus,
		MeeshoEquation:       fmt.Sprintf("%d + (%+d) = %d (Live: %d)", snap.MeeshoSnapStock, deltaMsh, expectedMsh, liveMsh),
		EvaluatedEvents:      evaluated,
		FinalStock:           finalStock,
		ResolutionEquation:   fmt.Sprintf("%d + (%+d) + (%+d) = %d", snap.InternalSnapStock, deltaInt, deltaMsh, finalStock),
		PushNeeded:           pushNeeded,
	}

	// Step 6: Outbound push & snapshot roll-forward.
	if pushNeeded {
		httpStatus, pushErr := e.meesho.PushStock(ctx, DefaultSKU, finalStock)
		proof.PushHTTPStatus = httpStatus
		if pushErr != nil {
			proof.Status = "PUSH_FAILED_QUEUED_FOR_RETRY"
			proof.PushAction = "PUSH_FAILED_QUEUED_FOR_RETRY"
			proof.PushError = pushErr.Error()
			proof.NewSnapInt = snap.InternalSnapStock
			proof.NewSnapMsh = snap.MeeshoSnapStock

			if _, err := tx.ExecContext(ctx,
				`UPDATE sync_outbox
				 SET status = 'FAILED', target_stock = $2, attempts = attempts + 1, last_error = $3, next_retry_at = $4
				 WHERE sku = $1 AND status IN ('PENDING', 'FAILED')`,
				DefaultSKU, finalStock, pushErr.Error(), now+5000,
			); err != nil {
				return SyncProof{}, err
			}
		} else {
			proof.Status = "SYNCED"
			if mshCheckStatus == "DRIFT_DETECTED" {
				proof.PushAction = fmt.Sprintf("OVERWROTE_DRIFT_%d_TO_%d", liveMsh, finalStock)
			} else {
				proof.PushAction = fmt.Sprintf("PUSHED_%d_TO_MEESHO", finalStock)
			}
			proof.NewSnapInt = finalStock
			proof.NewSnapMsh = finalStock

			if _, err := tx.ExecContext(ctx,
				`UPDATE sync_outbox
				 SET status = 'SENT', target_stock = $2, attempts = attempts + 1, last_error = '', sent_at = $3
				 WHERE sku = $1 AND status IN ('PENDING', 'FAILED')`,
				DefaultSKU, finalStock, now,
			); err != nil {
				return SyncProof{}, err
			}
			if err := e.rollForwardSnapshots(ctx, tx, syncSeq, now, finalStock, stepLabel); err != nil {
				return SyncProof{}, err
			}
		}
	} else {
		proof.Status = "SYNCED"
		proof.PushAction = "NO_PUSH_NEEDED"
		proof.PushHTTPStatus = 200
		proof.NewSnapInt = finalStock
		proof.NewSnapMsh = finalStock
		if err := e.rollForwardSnapshots(ctx, tx, syncSeq, now, finalStock, stepLabel); err != nil {
			return SyncProof{}, err
		}
	}

	proofBytes, err := json.Marshal(proof)
	if err != nil {
		return SyncProof{}, err
	}
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO sync_reports (sync_seq, ts, sku, step_label, status, proof_json)
		 VALUES ($1, $2, $3, $4, $5, $6)`,
		syncSeq, now, DefaultSKU, stepLabel, proof.Status, proofBytes,
	); err != nil {
		return SyncProof{}, fmt.Errorf("insert sync_reports: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return SyncProof{}, err
	}
	return proof, nil
}

func (e *Engine) rollForwardSnapshots(ctx context.Context, tx *sql.Tx, syncSeq int, now int64, finalStock int, label string) error {
	if _, err := tx.ExecContext(ctx,
		`UPDATE current_snapshots
		 SET internal_snap_stock = $2, internal_snap_at = $3, meesho_snap_stock = $2, meesho_snap_at = $3
		 WHERE sku = $1`,
		DefaultSKU, finalStock, now,
	); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx,
		`INSERT INTO snapshot_history (sync_seq, ts, sku, internal_snap_stock, meesho_snap_stock, trigger_label)
		 VALUES ($1, $2, $3, $4, $4, $5)`,
		syncSeq, now, DefaultSKU, finalStock, label,
	)
	return err
}

// State returns all 7 tables from internal_db for the UI inspector.
func (e *Engine) State(ctx context.Context) (*InternalStateResponse, error) {
	now := e.nextTS()
	var st InternalStockRow
	if err := e.db.QueryRowContext(ctx,
		`SELECT sku, title, stock, updated_at FROM internal_stock WHERE sku = $1`, DefaultSKU,
	).Scan(&st.SKU, &st.Title, &st.Stock, &st.UpdatedAt); err != nil {
		return nil, fmt.Errorf("read internal_stock: %w", err)
	}

	var snap CurrentSnapshotRow
	if err := e.db.QueryRowContext(ctx,
		`SELECT sku, internal_snap_stock, internal_snap_at, meesho_snap_stock, meesho_snap_at
		 FROM current_snapshots WHERE sku = $1`, DefaultSKU,
	).Scan(&snap.SKU, &snap.InternalSnapStock, &snap.InternalSnapAt, &snap.MeeshoSnapStock, &snap.MeeshoSnapAt); err != nil {
		return nil, fmt.Errorf("read current_snapshots: %w", err)
	}

	hist := make([]SnapshotHistoryRow, 0)
	hRows, err := e.db.QueryContext(ctx,
		`SELECT id, sync_seq, ts, sku, internal_snap_stock, meesho_snap_stock, trigger_label
		 FROM snapshot_history WHERE sku = $1 ORDER BY id ASC`, DefaultSKU)
	if err != nil {
		return nil, err
	}
	for hRows.Next() {
		var r SnapshotHistoryRow
		if err := hRows.Scan(&r.ID, &r.SyncSeq, &r.TS, &r.SKU, &r.InternalSnapStock, &r.MeeshoSnapStock, &r.TriggerLabel); err != nil {
			hRows.Close()
			return nil, err
		}
		hist = append(hist, r)
	}
	hRows.Close()

	txs := make([]InternalTransactionRow, 0)
	tRows, err := e.db.QueryContext(ctx,
		`SELECT id, ts, sku, source, ref_id, delta, before_stock, after_stock, note
		 FROM internal_transactions WHERE sku = $1 ORDER BY id DESC`, DefaultSKU)
	if err != nil {
		return nil, err
	}
	for tRows.Next() {
		var r InternalTransactionRow
		if err := tRows.Scan(&r.ID, &r.TS, &r.SKU, &r.Source, &r.RefID, &r.Delta, &r.BeforeStock, &r.AfterStock, &r.Note); err != nil {
			tRows.Close()
			return nil, err
		}
		txs = append(txs, r)
	}
	tRows.Close()

	pes := make([]ProcessedEventRow, 0)
	pRows, err := e.db.QueryContext(ctx,
		`SELECT event_key, sku, event_type, delta, event_ts, processed_at
		 FROM processed_events WHERE sku = $1 ORDER BY processed_at DESC`, DefaultSKU)
	if err != nil {
		return nil, err
	}
	for pRows.Next() {
		var r ProcessedEventRow
		if err := pRows.Scan(&r.EventKey, &r.SKU, &r.EventType, &r.Delta, &r.EventTS, &r.ProcessedAt); err != nil {
			pRows.Close()
			return nil, err
		}
		pes = append(pes, r)
	}
	pRows.Close()

	outbox := make([]SyncOutboxRow, 0)
	oRows, err := e.db.QueryContext(ctx,
		`SELECT id, sku, target_stock, status, attempts, last_error, next_retry_at, created_at, sent_at
		 FROM sync_outbox WHERE sku = $1 ORDER BY id DESC`, DefaultSKU)
	if err != nil {
		return nil, err
	}
	for oRows.Next() {
		var r SyncOutboxRow
		var sentAt sql.NullInt64
		if err := oRows.Scan(&r.ID, &r.SKU, &r.TargetStock, &r.Status, &r.Attempts, &r.LastError, &r.NextRetryAt, &r.CreatedAt, &sentAt); err != nil {
			oRows.Close()
			return nil, err
		}
		if sentAt.Valid {
			v := sentAt.Int64
			r.SentAt = &v
		}
		outbox = append(outbox, r)
	}
	oRows.Close()

	reports := make([]SyncReportRow, 0)
	rRows, err := e.db.QueryContext(ctx,
		`SELECT id, sync_seq, ts, sku, step_label, status, proof_json
		 FROM sync_reports WHERE sku = $1 ORDER BY id DESC`, DefaultSKU)
	if err != nil {
		return nil, err
	}
	for rRows.Next() {
		var r SyncReportRow
		var raw []byte
		if err := rRows.Scan(&r.ID, &r.SyncSeq, &r.TS, &r.SKU, &r.StepLabel, &r.Status, &raw); err != nil {
			rRows.Close()
			return nil, err
		}
		if err := json.Unmarshal(raw, &r.Proof); err != nil {
			rRows.Close()
			return nil, err
		}
		reports = append(reports, r)
	}
	rRows.Close()

	return &InternalStateResponse{
		NowMs:                now,
		Stock:                st,
		CurrentSnapshot:      snap,
		SnapshotHistory:      hist,
		InternalTransactions: txs,
		ProcessedEvents:      pes,
		SyncOutbox:           outbox,
		SyncReports:          reports,
	}, nil
}
