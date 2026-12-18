package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"log/slog"
	"net/http"
	"os"
	"time"

	_ "github.com/lib/pq"

	"slyn-sync/web"
)

type inventoryRow struct {
	SKU       string    `json:"sku"`
	Name      string    `json:"name"`
	Variation string    `json:"variation"`
	Stock     int       `json:"stock"`
	UpdatedAt time.Time `json:"updated_at"`
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	port := envOr("PLAYGROUND_PORT", "8088")
	meeshoDSN := envOr("MEESHO_DB_DSN", "postgres://slyn:slyn@127.0.0.1:5433/meesho_db?sslmode=disable")
	internalDSN := envOr("INTERNAL_DB_DSN", "postgres://slyn:slyn@127.0.0.1:5434/internal_db?sslmode=disable")

	meeshoDB, err := sql.Open("postgres", meeshoDSN)
	if err != nil {
		logger.Error("open meesho db failed", "err", err)
		os.Exit(1)
	}
	defer meeshoDB.Close()

	internalDB, err := sql.Open("postgres", internalDSN)
	if err != nil {
		logger.Error("open internal db failed", "err", err)
		os.Exit(1)
	}
	defer internalDB.Close()

	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(web.PlaygroundHTML)
	})

	mux.HandleFunc("GET /api/state", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()

		mRows, mErr := queryInventory(ctx, meeshoDB)
		iRows, iErr := queryInventory(ctx, internalDB)

		resp := map[string]any{
			"meesho":   mRows,
			"internal": iRows,
		}
		if mErr != nil {
			resp["meesho_error"] = mErr.Error()
		}
		if iErr != nil {
			resp["internal_error"] = iErr.Error()
		}
		writeJSON(w, http.StatusOK, resp)
	})

	mux.HandleFunc("POST /api/adjust", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Target string `json:"target"`
			SKU    string `json:"sku"`
			Delta  int    `json:"delta"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json"})
			return
		}
		db := internalDB
		if req.Target == "meesho" {
			db = meeshoDB
		}
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()

		var newStock int
		err := db.QueryRowContext(ctx, `
			UPDATE inventory
			SET stock = GREATEST(0, stock + $1), updated_at = NOW()
			WHERE sku = $2
			RETURNING stock
		`, req.Delta, req.SKU).Scan(&newStock)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"sku": req.SKU, "stock": newStock})
	})

	srv := &http.Server{
		Addr:              ":" + port,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}
	logger.Info("playground listening", "addr", "http://127.0.0.1:"+port)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		logger.Error("server error", "err", err)
		os.Exit(1)
	}
}

func queryInventory(ctx context.Context, db *sql.DB) ([]inventoryRow, error) {
	rows, err := db.QueryContext(ctx, `
		SELECT sku, name, variation, stock, updated_at
		FROM inventory
		ORDER BY sku ASC
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []inventoryRow
	for rows.Next() {
		var item inventoryRow
		if err := rows.Scan(&item.SKU, &item.Name, &item.Variation, &item.Stock, &item.UpdatedAt); err != nil {
			return nil, err
		}
		out = append(out, item)
	}
	return out, rows.Err()
}

func envOr(k, fallback string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return fallback
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
