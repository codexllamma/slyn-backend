package store

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
)

// CSVRowError describes a single validation error in an uploaded CSV.
type CSVRowError struct {
	Row     int    `json:"row"`
	SKU     string `json:"sku"`
	Message string `json:"message"`
}

// CSVIngestResult is returned by POST /api/v1/inventory/ingest-csv.
type CSVIngestResult struct {
	DryRun      bool          `json:"dry_run"`
	TotalRows   int           `json:"total_rows"`
	ValidRows   int           `json:"valid_rows"`
	ErrorRows   int           `json:"error_rows"`
	Errors      []CSVRowError `json:"errors"`
	Upserted    int           `json:"upserted"`
	QueuedSyncs int           `json:"queued_syncs"`
}

// ParsedCSVRow represents one validated inventory row ready for Postgres upsert.
type ParsedCSVRow struct {
	MasterSKU     string
	Title         string
	StockQty      int
	Size          string
	BasePrice     float64
	Category      string
	Color         string
	SalesCategory string
	FlipkartSKU   string
	MeeshoSKU     string
	ReorderLevel  int
}

// CSVTemplateContent is returned by GET /api/v1/inventory/ingest-csv/template.
const CSVTemplateContent = "master_sku,title,stock_qty,size,base_price,category,color,sales_category,flipkart_sku,meesho_sku,reorder_level\n" +
	"SHIRT-BLK-M,Classic Black Cotton Shirt,25,M,599,Shirt,Black,ONLINE_RETAIL,SHIRT-BLK-M,SHIRT-BLK-M,10\n" +
	"SHIRT-WHT-L,Classic White Cotton Shirt,18,L,649,Shirt,White,ONLINE_RETAIL,SHIRT-WHT-L,SHIRT-WHT-L,10\n"

// ParseAndValidateCSV strips UTF-8 BOM, ignores blank trailing rows and unknown columns,
// normalizes master_sku, and validates every row before any database write.
func ParseAndValidateCSV(raw []byte) ([]ParsedCSVRow, []CSVRowError) {
	// Strip Excel UTF-8 BOM (\xef\xbb\xbf)
	raw = bytes.TrimPrefix(raw, []byte{0xEF, 0xBB, 0xBF})

	r := csv.NewReader(bytes.NewReader(raw))
	r.FieldsPerRecord = -1
	r.TrimLeadingSpace = true

	headerRow, err := r.Read()
	if err != nil {
		return nil, []CSVRowError{{Row: 1, Message: "empty or unreadable CSV header"}}
	}

	colIdx := make(map[string]int, len(headerRow))
	for i, h := range headerRow {
		key := strings.ToLower(strings.TrimSpace(h))
		if key != "" {
			colIdx[key] = i
		}
	}

	for _, req := range []string{"master_sku", "title", "stock_qty"} {
		if _, ok := colIdx[req]; !ok {
			return nil, []CSVRowError{{Row: 1, Message: fmt.Sprintf("missing required header %q", req)}}
		}
	}

	get := func(rec []string, key string) string {
		idx, ok := colIdx[key]
		if !ok || idx < 0 || idx >= len(rec) {
			return ""
		}
		return strings.TrimSpace(rec[idx])
	}

	isBlankRow := func(rec []string) bool {
		for _, cell := range rec {
			if strings.TrimSpace(cell) != "" {
				return false
			}
		}
		return true
	}

	var valid []ParsedCSVRow
	var errs []CSVRowError
	seenSKUs := make(map[string]int)

	rowNum := 1
	for {
		rec, readErr := r.Read()
		if readErr == io.EOF {
			break
		}
		rowNum++
		if readErr != nil {
			errs = append(errs, CSVRowError{Row: rowNum, Message: readErr.Error()})
			continue
		}
		if isBlankRow(rec) {
			continue
		}

		sku := NormalizeSKU(get(rec, "master_sku"))
		title := get(rec, "title")
		rawStock := get(rec, "stock_qty")

		if sku == "" {
			errs = append(errs, CSVRowError{Row: rowNum, SKU: "", Message: "master_sku is required"})
			continue
		}
		if firstRow, dup := seenSKUs[sku]; dup {
			errs = append(errs, CSVRowError{Row: rowNum, SKU: sku, Message: fmt.Sprintf("duplicate master_sku (first seen on row %d)", firstRow)})
			continue
		}
		seenSKUs[sku] = rowNum

		if title == "" {
			errs = append(errs, CSVRowError{Row: rowNum, SKU: sku, Message: "title is required"})
			continue
		}

		stockQty, convErr := strconv.Atoi(strings.ReplaceAll(rawStock, ",", ""))
		if convErr != nil || stockQty < 0 {
			errs = append(errs, CSVRowError{Row: rowNum, SKU: sku, Message: fmt.Sprintf("invalid stock_qty %q: must be a non-negative integer", rawStock)})
			continue
		}

		size := get(rec, "size")
		if size == "" {
			size = "Free"
		}

		var basePrice float64
		if rawPrice := get(rec, "base_price"); rawPrice != "" {
			p, pErr := strconv.ParseFloat(strings.ReplaceAll(rawPrice, ",", ""), 64)
			if pErr != nil || math.IsNaN(p) || math.IsInf(p, 0) || p < 0 {
				errs = append(errs, CSVRowError{Row: rowNum, SKU: sku, Message: fmt.Sprintf("invalid base_price %q: must be a non-negative number", rawPrice)})
				continue
			}
			basePrice = p
		}

		salesCategory := "OFFLINE_RETAIL"
		if rawSC := get(rec, "sales_category"); rawSC != "" {
			upperSC := strings.ToUpper(strings.TrimSpace(rawSC))
			switch upperSC {
			case "ONLINE_RETAIL", "OFFLINE_RETAIL", "WHOLESALE":
				salesCategory = upperSC
			default:
				errs = append(errs, CSVRowError{Row: rowNum, SKU: sku, Message: fmt.Sprintf("invalid sales_category %q: must be ONLINE_RETAIL, OFFLINE_RETAIL, or WHOLESALE", rawSC)})
				continue
			}
		}

		reorderLevel := 10
		if rawRL := get(rec, "reorder_level"); rawRL != "" {
			parsedRL, rlErr := strconv.Atoi(strings.ReplaceAll(rawRL, ",", ""))
			if rlErr != nil || parsedRL < 0 {
				errs = append(errs, CSVRowError{Row: rowNum, SKU: sku, Message: fmt.Sprintf("invalid reorder_level %q: must be a non-negative integer", rawRL)})
				continue
			}
			reorderLevel = parsedRL
		}

		valid = append(valid, ParsedCSVRow{
			MasterSKU:     sku,
			Title:         title,
			StockQty:      stockQty,
			Size:          size,
			BasePrice:     basePrice,
			Category:      get(rec, "category"),
			Color:         get(rec, "color"),
			SalesCategory: salesCategory,
			FlipkartSKU:   NormalizeSKU(get(rec, "flipkart_sku")),
			MeeshoSKU:     NormalizeSKU(get(rec, "meesho_sku")),
			ReorderLevel:  reorderLevel,
		})
	}

	return valid, errs
}

// IngestCSV validates the CSV and, when dryRun is false and error_rows == 0,
// upserts all rows in a single Postgres transaction and writes AUDIT_CSV_INGEST.
func (s *Store) IngestCSV(ctx context.Context, raw []byte, dryRun bool, actor string) (CSVIngestResult, []ParsedCSVRow, error) {
	rows, rowErrs := ParseAndValidateCSV(raw)
	res := CSVIngestResult{
		DryRun:    dryRun,
		TotalRows: len(rows) + len(rowErrs),
		ValidRows: len(rows),
		ErrorRows: len(rowErrs),
		Errors:    rowErrs,
	}
	if res.Errors == nil {
		res.Errors = []CSVRowError{}
	}
	if dryRun || len(rowErrs) > 0 || len(rows) == 0 {
		return res, rows, nil
	}

	db, err := s.getDB()
	if err != nil {
		return res, rows, err
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		s.markError(err)
		return res, rows, err
	}
	defer func() { _ = tx.Rollback() }()

	now := time.Now().UTC()
	for _, row := range rows {
		var pid string
		err := tx.QueryRowContext(ctx, `SELECT "id" FROM "Product" WHERE "sku" = $1 LIMIT 1`, row.MasterSKU).Scan(&pid)
		if err != nil {
			pid = uuid.NewString()
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO "Product" ("id", "sku", "name", "category", "salesCategory", "color", "basePrice", "createdAt", "updatedAt")
				VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
			`, pid, row.MasterSKU, row.Title, nullStr(row.Category), row.SalesCategory, nullStr(row.Color), row.BasePrice, now, now); err != nil {
				return res, rows, err
			}
		} else {
			if _, err := tx.ExecContext(ctx, `
				UPDATE "Product"
				SET "name" = $2, "category" = COALESCE($3, "category"), "color" = COALESCE($4, "color"),
				    "basePrice" = CASE WHEN $5 > 0 THEN $5 ELSE "basePrice" END, "updatedAt" = NOW()
				WHERE "id" = $1
			`, pid, row.Title, nullStr(row.Category), nullStr(row.Color), row.BasePrice); err != nil {
				return res, rows, err
			}
		}

		vid := uuid.NewString()
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO "ProductVariant" ("id", "productId", "size", "stock", "price")
			VALUES ($1, $2, $3, $4, $5)
			ON CONFLICT ("productId", "size") DO UPDATE SET "stock" = EXCLUDED."stock", "price" = CASE WHEN EXCLUDED."price" > 0 THEN EXCLUDED."price" ELSE "ProductVariant"."price" END
		`, vid, pid, row.Size, row.StockQty, row.BasePrice); err != nil {
			return res, rows, err
		}

		if _, err := tx.ExecContext(ctx, `
			INSERT INTO master_inventory (master_sku, product_id, variant_id, title, stock_qty, reorder_level, updated_at)
			VALUES ($1, $2, $3, $4, $5, $6, NOW())
			ON CONFLICT (master_sku) DO UPDATE SET
				product_id = EXCLUDED.product_id,
				title = EXCLUDED.title,
				stock_qty = EXCLUDED.stock_qty,
				reorder_level = EXCLUDED.reorder_level,
				updated_at = NOW()
		`, row.MasterSKU, pid, vid, row.Title, row.StockQty, row.ReorderLevel); err != nil {
			return res, rows, err
		}

		_, _ = tx.ExecContext(ctx, `INSERT INTO sku_aliases (alias_sku, master_sku, channel) VALUES ($1, $1, 'ERP') ON CONFLICT (alias_sku) DO NOTHING`, row.MasterSKU)
		if row.FlipkartSKU != "" {
			_, _ = tx.ExecContext(ctx, `INSERT INTO sku_aliases (alias_sku, master_sku, channel) VALUES ($1, $2, 'FLIPKART') ON CONFLICT (alias_sku) DO UPDATE SET master_sku = EXCLUDED.master_sku`, row.FlipkartSKU, row.MasterSKU)
		}
		if row.MeeshoSKU != "" {
			_, _ = tx.ExecContext(ctx, `INSERT INTO sku_aliases (alias_sku, master_sku, channel) VALUES ($1, $2, 'MEESHO') ON CONFLICT (alias_sku) DO UPDATE SET master_sku = EXCLUDED.master_sku`, row.MeeshoSKU, row.MasterSKU)
		}
		res.Upserted++
	}

	details, _ := json.Marshal(map[string]any{
		"upserted": res.Upserted,
		"dry_run":  false,
	})
	_, _ = tx.ExecContext(ctx, `INSERT INTO audit_log (event_type, actor, details) VALUES ('AUDIT_CSV_INGEST', $1, $2)`, actor, string(details))

	if err := tx.Commit(); err != nil {
		return res, rows, err
	}
	return res, rows, nil
}
