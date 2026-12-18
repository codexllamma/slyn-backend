package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	_ "github.com/lib/pq"

	"slyn-sync/internal/meeshomock"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	port := envOr("PORT", "9090")
	meeshoURL := envOr("MEESHO_DB_URL", "postgres://postgres:postgres@127.0.0.1:5433/meesho_db?sslmode=disable")

	db, err := openWithRetry(meeshoURL, "meesho_db", logger)
	if err != nil {
		logger.Error("failed to connect to meesho_db", "err", err)
		os.Exit(1)
	}
	defer db.Close()

	store := meeshomock.NewStore(db)
	initCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	if err := store.InitSchema(initCtx); err != nil {
		cancel()
		logger.Error("init meesho schema failed", "err", err)
		os.Exit(1)
	}
	cancel()

	mux := NewHandler(store)

	srv := &http.Server{
		Addr:              ":" + port,
		Handler:           corsMiddleware(mux),
		ReadHeaderTimeout: 10 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go func() {
		logger.Info("meesho-mock listening", "url", "http://127.0.0.1:"+port)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("server error", "err", err)
			os.Exit(1)
		}
	}()

	<-ctx.Done()
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()
	_ = srv.Shutdown(shutdownCtx)
}

// NewHandler constructs the HTTP mux for meesho-mock (reusable in tests).
func NewHandler(store *meeshomock.Store) http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok", "service": "meesho-mock"})
	})

	mux.HandleFunc("GET /meesho/state", func(w http.ResponseWriter, r *http.Request) {
		st, err := store.State(r.Context())
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, st)
	})

	mux.HandleFunc("POST /meesho/stock", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			SKU   string `json:"sku"`
			Stock int    `json:"stock"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON"})
			return
		}
		row, err := store.SetStock(r.Context(), req.SKU, req.Stock)
		if err != nil {
			if errors.Is(err, meeshomock.ErrOutage) {
				writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
				return
			}
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, row)
	})

	mux.HandleFunc("POST /meesho/orders", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			SKU    string `json:"sku"`
			Qty    int    `json:"qty"`
			Status string `json:"status"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON"})
			return
		}
		ord, err := store.CreateOrder(r.Context(), req.SKU, req.Qty, req.Status)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, ord)
	})

	mux.HandleFunc("POST /meesho/orders/{order_id}/approve", func(w http.ResponseWriter, r *http.Request) {
		orderID := r.PathValue("order_id")
		ord, err := store.ApproveOrder(r.Context(), orderID)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, ord)
	})

	mux.HandleFunc("POST /meesho/orders/{order_id}/cancel", func(w http.ResponseWriter, r *http.Request) {
		orderID := r.PathValue("order_id")
		ord, err := store.CancelOrder(r.Context(), orderID)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, ord)
	})

	mux.HandleFunc("POST /meesho/returns", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			OrderID string `json:"order_id"`
			Qty     int    `json:"qty"`
			Status  string `json:"status"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON"})
			return
		}
		ret, err := store.CreateReturn(r.Context(), req.OrderID, req.Qty, req.Status)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, ret)
	})

	mux.HandleFunc("POST /meesho/returns/{return_id}/status", func(w http.ResponseWriter, r *http.Request) {
		returnID := r.PathValue("return_id")
		var req struct {
			Status string `json:"status"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON"})
			return
		}
		ret, err := store.UpdateReturnStatus(r.Context(), returnID, req.Status)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, ret)
	})

	mux.HandleFunc("GET /meesho/outage", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]bool{"meesho_outage": store.Outage()})
	})

	mux.HandleFunc("POST /meesho/outage", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Enabled bool `json:"enabled"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON"})
			return
		}
		writeJSON(w, http.StatusOK, map[string]bool{"meesho_outage": store.SetOutage(req.Enabled)})
	})

	mux.HandleFunc("POST /meesho/reset", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Stock int `json:"stock"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req.Stock <= 0 {
			req.Stock = meeshomock.DefaultStock
		}
		if err := store.Reset(r.Context(), req.Stock); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"status": "reset", "stock": req.Stock})
	})

	return mux
}

func openWithRetry(dsn, name string, logger *slog.Logger) (*sql.DB, error) {
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, err
	}
	for i := 0; i < 20; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		err = db.PingContext(ctx)
		cancel()
		if err == nil {
			return db, nil
		}
		logger.Info("waiting for postgres", "db", name, "attempt", i+1)
		time.Sleep(1 * time.Second)
	}
	return nil, err
}

func corsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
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
