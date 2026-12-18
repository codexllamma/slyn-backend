package ledger

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
)

const (
	OutboxPending    = "PENDING"
	OutboxSent       = "SENT"
	OutboxFailed     = "FAILED"
	OutboxDeadLetter = "DEAD_LETTER"

	HealthActive         = "ACTIVE"
	HealthSessionExpired = "SESSION_EXPIRED"
	HealthDegraded       = "DEGRADED"

	MaxOutboxAttempts = 3
)

// OutboxRow mirrors one row in sync_outbox.
type OutboxRow struct {
	ID          int64  `json:"id"`
	Channel     string `json:"channel"`
	ProductID   string `json:"product_id"`
	TargetStock int    `json:"target_stock"`
	Status      string `json:"status"`
	Attempts    int    `json:"attempts"`
	LastError   string `json:"last_error"`
	NextRetryAt int64  `json:"next_retry_at"`
	CreatedAt   int64  `json:"created_at"`
	SentAt      *int64 `json:"sent_at,omitempty"`
}

// ChannelHealthRow mirrors one row in channel_health.
type ChannelHealthRow struct {
	Channel        string `json:"channel,omitempty"`
	Status         string `json:"status"`
	LastError      string `json:"last_error"`
	LastVerifiedAt int64  `json:"last_verified_at"`
	UpdatedAt      int64  `json:"updated_at,omitempty"`
}

// FlipkartBootstrapItem represents one live Flipkart catalog item for auto-bootstrap.
type FlipkartBootstrapItem struct {
	SKUId      string
	FSN        string
	ListingID  string
	LocationID string
	Title      string
	Inventory  int
}

// MultiChannelLinkInput binds a single OMS product_id to Meesho and/or Flipkart listings.
type MultiChannelLinkInput struct {
	ProductID    string `json:"product_id"`
	NormSKU      string `json:"norm_sku"`
	InitialStock int    `json:"initial_stock"`
	Meesho       *struct {
		CatalogID         int64  `json:"catalog_id"`
		ExternalProductID int64  `json:"external_product_id"`
		VariationID       int64  `json:"variation_id"`
		StyleID           string `json:"style_id"`
		SKUId             string `json:"sku_id"`
		VariationLabel    string `json:"variation_label"`
	} `json:"meesho,omitempty"`
	Flipkart *struct {
		SKUId             string `json:"sku_id"`
		FSN               string `json:"fsn"`
		ExternalListingID string `json:"external_listing_id"`
		LocationID        string `json:"location_id"`
	} `json:"flipkart,omitempty"`
}

// enqueueOutboxTx upserts a PENDING sync_outbox row for every channel mapped to productID.
func enqueueOutboxTx(ctx context.Context, tx *sql.Tx, productID string, targetStock int, nowMs int64) error {
	rows, err := tx.QueryContext(ctx, `SELECT channel FROM channel_listings WHERE product_id = ?`, productID)
	if err != nil {
		return fmt.Errorf("query mapped channels for outbox: %w", err)
	}
	var channels []string
	for rows.Next() {
		var ch string
		if err := rows.Scan(&ch); err != nil {
			rows.Close()
			return err
		}
		channels = append(channels, ch)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}

	for _, ch := range channels {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO sync_outbox (channel, product_id, target_stock, status, attempts, last_error, next_retry_at, created_at, sent_at)
			VALUES (?, ?, ?, ?, 0, '', ?, ?, NULL)
			ON CONFLICT(channel, product_id) DO UPDATE SET
				target_stock = excluded.target_stock,
				status = ?,
				attempts = 0,
				last_error = '',
				next_retry_at = excluded.next_retry_at,
				sent_at = NULL
		`, ch, productID, targetStock, OutboxPending, nowMs, nowMs, OutboxPending); err != nil {
			return fmt.Errorf("upsert sync_outbox(%s,%s): %w", ch, productID, err)
		}
	}
	return nil
}

func markOutboxSentTx(ctx context.Context, tx *sql.Tx, channel, productID string, nowMs int64) error {
	_, err := tx.ExecContext(ctx, `
		UPDATE sync_outbox
		SET status = ?, last_error = '', sent_at = ?
		WHERE channel = ? AND product_id = ?
	`, OutboxSent, nowMs, strings.ToUpper(strings.TrimSpace(channel)), productID)
	return err
}

// EnqueueOutbox explicitly enqueues a PENDING outbox row for a product across all mapped channels.
func (l *Ledger) EnqueueOutbox(ctx context.Context, productID string, targetStock int) error {
	tx, err := l.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if err := enqueueOutboxTx(ctx, tx, productID, targetStock, l.clock.NowMs()); err != nil {
		return err
	}
	return tx.Commit()
}

// MarkOutboxFailed records a push failure with exponential backoff; transitions to DEAD_LETTER after 3 attempts.
func (l *Ledger) MarkOutboxFailed(ctx context.Context, channel, productID string, targetStock int, errMsg string) error {
	nowMs := l.clock.NowMs()
	ch := strings.ToUpper(strings.TrimSpace(channel))

	var attempts int
	err := l.db.QueryRowContext(ctx, `
		SELECT attempts FROM sync_outbox WHERE channel = ? AND product_id = ?
	`, ch, productID).Scan(&attempts)
	if errors.Is(err, sql.ErrNoRows) {
		attempts = 0
	} else if err != nil {
		return err
	}

	attempts++
	status := OutboxFailed
	backoffMs := int64(30_000) * int64(1<<(attempts-1))
	if attempts >= MaxOutboxAttempts {
		status = OutboxDeadLetter
	}

	_, err = l.db.ExecContext(ctx, `
		INSERT INTO sync_outbox (channel, product_id, target_stock, status, attempts, last_error, next_retry_at, created_at, sent_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, NULL)
		ON CONFLICT(channel, product_id) DO UPDATE SET
			target_stock = excluded.target_stock,
			status = excluded.status,
			attempts = excluded.attempts,
			last_error = excluded.last_error,
			next_retry_at = excluded.next_retry_at
	`, ch, productID, targetStock, status, attempts, errMsg, nowMs+backoffMs, nowMs)
	return err
}

// ResetOutboxForChannel resets FAILED/DEAD_LETTER rows for channel (or all channels if empty) to PENDING.
func (l *Ledger) ResetOutboxForChannel(ctx context.Context, channel string) (int, error) {
	nowMs := l.clock.NowMs()
	ch := strings.ToUpper(strings.TrimSpace(channel))

	var res sql.Result
	var err error
	if ch == "" {
		res, err = l.db.ExecContext(ctx, `
			UPDATE sync_outbox
			SET status = ?, attempts = 0, last_error = '', next_retry_at = ?
			WHERE status IN (?, ?)
		`, OutboxPending, nowMs, OutboxFailed, OutboxDeadLetter)
	} else {
		res, err = l.db.ExecContext(ctx, `
			UPDATE sync_outbox
			SET status = ?, attempts = 0, last_error = '', next_retry_at = ?
			WHERE channel = ? AND status IN (?, ?)
		`, OutboxPending, nowMs, ch, OutboxFailed, OutboxDeadLetter)
	}
	if err != nil {
		return 0, err
	}
	n, _ := res.RowsAffected()
	return int(n), nil
}

// PendingOutboxCount returns the count of PENDING, FAILED, and DEAD_LETTER rows in sync_outbox.
func (l *Ledger) PendingOutboxCount(ctx context.Context) (int, error) {
	var count int
	err := l.db.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM sync_outbox WHERE status IN (?, ?, ?)
	`, OutboxPending, OutboxFailed, OutboxDeadLetter).Scan(&count)
	return count, err
}

// UpsertChannelHealth updates channel_health for a channel.
func (l *Ledger) UpsertChannelHealth(ctx context.Context, channel, status, lastErr string, verified bool) error {
	nowMs := l.clock.NowMs()
	ch := strings.ToUpper(strings.TrimSpace(channel))
	verifiedAt := int64(0)
	if verified {
		verifiedAt = nowMs
	}
	_, err := l.db.ExecContext(ctx, `
		INSERT INTO channel_health (channel, status, last_error, last_verified_at, updated_at)
		VALUES (?, ?, ?, ?, ?)
		ON CONFLICT(channel) DO UPDATE SET
			status = excluded.status,
			last_error = excluded.last_error,
			last_verified_at = CASE WHEN excluded.last_verified_at > 0 THEN excluded.last_verified_at ELSE channel_health.last_verified_at END,
			updated_at = excluded.updated_at
	`, ch, status, lastErr, verifiedAt, nowMs)
	return err
}

// ListChannelHealth returns all rows from channel_health keyed by uppercase channel name.
func (l *Ledger) ListChannelHealth(ctx context.Context) (map[string]ChannelHealthRow, error) {
	rows, err := l.db.QueryContext(ctx, `
		SELECT channel, status, last_error, last_verified_at, updated_at
		FROM channel_health
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make(map[string]ChannelHealthRow)
	for rows.Next() {
		var r ChannelHealthRow
		if err := rows.Scan(&r.Channel, &r.Status, &r.LastError, &r.LastVerifiedAt, &r.UpdatedAt); err != nil {
			return nil, err
		}
		out[r.Channel] = r
	}
	return out, rows.Err()
}

// BootstrapFlipkartCatalog seeds unmapped live Flipkart listings into master_inventory, channel_listings, and channel_snapshot.
func (l *Ledger) BootstrapFlipkartCatalog(ctx context.Context, items []FlipkartBootstrapItem) (BootstrapResult, error) {
	nowMs := l.clock.NowMs()
	res := BootstrapResult{
		TotalSeen: len(items),
		Items:     make([]BootstrapMappedItem, 0),
	}

	tx, err := l.db.BeginTx(ctx, nil)
	if err != nil {
		return res, err
	}
	defer func() { _ = tx.Rollback() }()

	for _, it := range items {
		sku := strings.TrimSpace(it.SKUId)
		if sku == "" {
			res.Skipped++
			continue
		}
		var exists int
		err := tx.QueryRowContext(ctx, `
			SELECT 1 FROM channel_listings WHERE channel = ? AND LOWER(sku_id) = LOWER(?) LIMIT 1
		`, ChannelFlipkart, sku).Scan(&exists)
		if err == nil {
			res.Skipped++
			continue
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return res, err
		}

		stock := it.Inventory
		if stock < 0 {
			stock = 0
		}
		normSKU := strings.ToLower(sku)
		productID := "fk-" + normSKU

		if _, err := tx.ExecContext(ctx, `
			INSERT INTO master_inventory (product_id, norm_sku, stock, updated_at)
			VALUES (?, ?, ?, ?)
			ON CONFLICT(product_id) DO NOTHING
		`, productID, normSKU, stock, nowMs); err != nil {
			return res, err
		}

		if _, err := tx.ExecContext(ctx, `
			INSERT INTO channel_listings (
				product_id, channel, sku_id, fsn, external_listing_id, location_id
			) VALUES (?, ?, ?, ?, ?, ?)
			ON CONFLICT(product_id, channel) DO NOTHING
		`, productID, ChannelFlipkart, sku, strings.TrimSpace(it.FSN), strings.TrimSpace(it.ListingID), strings.TrimSpace(it.LocationID)); err != nil {
			return res, err
		}

		if _, err := tx.ExecContext(ctx, `
			INSERT INTO channel_snapshot (
				product_id, channel, marketplace_stock, last_pushed_stock, last_pushed_at, channel_updated_at, sync_status
			) VALUES (?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT(product_id, channel) DO NOTHING
		`, productID, ChannelFlipkart, stock, stock, nowMs, nowMs, SyncSynced); err != nil {
			return res, err
		}

		res.Created++
		res.Items = append(res.Items, BootstrapMappedItem{
			ProductID: productID,
			NormSKU:   normSKU,
			Stock:     stock,
		})
	}

	if err := tx.Commit(); err != nil {
		return res, err
	}
	return res, nil
}

// LinkMultiChannelListing maps one OMS product_id to Meesho and/or Flipkart listings atomically.
func (l *Ledger) LinkMultiChannelListing(ctx context.Context, in MultiChannelLinkInput) error {
	if strings.TrimSpace(in.ProductID) == "" || strings.TrimSpace(in.NormSKU) == "" {
		return errors.New("product_id and norm_sku are required")
	}
	if in.Meesho == nil && in.Flipkart == nil {
		return errors.New("at least one of meesho or flipkart mapping is required")
	}
	if in.Meesho != nil {
		if err := l.UpsertListingMapping(ctx, MappingInput{
			ProductID:         in.ProductID,
			NormSKU:           in.NormSKU,
			InitialStock:      in.InitialStock,
			Channel:           ChannelMeesho,
			CatalogID:         in.Meesho.CatalogID,
			ExternalProductID: in.Meesho.ExternalProductID,
			VariationID:       in.Meesho.VariationID,
			StyleID:           in.Meesho.StyleID,
			SKUId:             in.Meesho.SKUId,
			VariationLabel:    in.Meesho.VariationLabel,
		}); err != nil {
			return err
		}
	}
	if in.Flipkart != nil {
		if err := l.UpsertListingMapping(ctx, MappingInput{
			ProductID:         in.ProductID,
			NormSKU:           in.NormSKU,
			InitialStock:      in.InitialStock,
			Channel:           ChannelFlipkart,
			SKUId:             in.Flipkart.SKUId,
			FSN:               in.Flipkart.FSN,
			ExternalListingID: in.Flipkart.ExternalListingID,
			LocationID:        in.Flipkart.LocationID,
		}); err != nil {
			return err
		}
	}
	return nil
}
