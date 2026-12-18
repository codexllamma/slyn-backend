package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	_ "github.com/lib/pq"

	"slyn-sync/internal/sandbox"
	"slyn-sync/web"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	port := envOr("PORT", "8085")
	meeshoURL := envOr("MEESHO_DB_URL", "postgres://postgres:postgres@127.0.0.1:5433/meesho_db?sslmode=disable")
	internalURL := envOr("INTERNAL_DB_URL", "postgres://postgres:postgres@127.0.0.1:5434/internal_db?sslmode=disable")

	meeshoDB, err := openWithRetry(meeshoURL, "meesho_db", logger)
	if err != nil {
		logger.Error("failed to connect to meesho_db", "err", err)
		os.Exit(1)
	}
	defer meeshoDB.Close()

	internalDB, err := openWithRetry(internalURL, "internal_db", logger)
	if err != nil {
		logger.Error("failed to connect to internal_db", "err", err)
		os.Exit(1)
	}
	defer internalDB.Close()

	eng := sandbox.NewEngine(meeshoDB, internalDB)
	initCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	if err := eng.InitSchemas(initCtx); err != nil {
		cancel()
		logger.Error("init schemas failed", "err", err)
		os.Exit(1)
	}
	cancel()

	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(web.SandboxHTML)
	})

	mux.HandleFunc("GET /api/sandbox/state", func(w http.ResponseWriter, r *http.Request) {
		grace := parseInt64(r.URL.Query().Get("grace_window_ms"), sandbox.DefaultGraceWindowMs)
		snap, err := eng.State(r.Context(), grace)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, snap)
	})

	mux.HandleFunc("POST /api/sandbox/meesho/stock", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			SKU   string `json:"sku"`
			Stock int    `json:"stock"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON"})
			return
		}
		stock, err := eng.SetMeeshoStock(r.Context(), req.SKU, req.Stock)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"sku": req.SKU, "stock": stock})
	})

	mux.HandleFunc("POST /api/sandbox/meesho/orders", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			SKU string `json:"sku"`
			Qty int    `json:"qty"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON"})
			return
		}
		ord, err := eng.CreateMeeshoOrder(r.Context(), req.SKU, req.Qty)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, ord)
	})

	mux.HandleFunc("POST /api/sandbox/meesho/orders/{order_id}/cancel", func(w http.ResponseWriter, r *http.Request) {
		orderID := r.PathValue("order_id")
		if err := eng.CancelMeeshoOrder(r.Context(), orderID); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "CANCELLED", "order_id": orderID})
	})

	mux.HandleFunc("POST /api/sandbox/meesho/returns", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			OrderID string `json:"order_id"`
			Status  string `json:"status"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON"})
			return
		}
		ret, err := eng.CreateMeeshoReturn(r.Context(), req.OrderID, req.Status)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, ret)
	})

	mux.HandleFunc("POST /api/sandbox/meesho/returns/{return_id}/deliver", func(w http.ResponseWriter, r *http.Request) {
		returnID := r.PathValue("return_id")
		if err := eng.DeliverMeeshoReturn(r.Context(), returnID); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "DELIVERED", "return_id": returnID})
	})

	mux.HandleFunc("POST /api/sandbox/internal/stock", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			SKU      string `json:"sku"`
			Delta    *int   `json:"delta"`
			SetStock *int   `json:"set_stock"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON"})
			return
		}
		stock, err := eng.AdjustInternalStock(r.Context(), req.SKU, req.Delta, req.SetStock)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"sku": req.SKU, "stock": stock})
	})

	mux.HandleFunc("POST /api/sandbox/sync", func(w http.ResponseWriter, r *http.Request) {
		autoPush := r.URL.Query().Get("auto_push") != "false"
		grace := parseInt64(r.URL.Query().Get("grace_window_ms"), sandbox.DefaultGraceWindowMs)
		res, err := eng.Sync(r.Context(), autoPush, grace)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, res)
	})

	mux.HandleFunc("POST /api/sandbox/race-test", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			SKU string `json:"sku"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		res, err := eng.RaceTest(r.Context(), req.SKU)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, res)
	})

	mux.HandleFunc("POST /api/sandbox/reset", func(w http.ResponseWriter, r *http.Request) {
		if err := eng.Reset(r.Context()); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "reset"})
	})

	mux.HandleFunc("POST /api/sandbox/meesho/outage", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Enabled bool `json:"enabled"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON"})
			return
		}
		outage := eng.SetMeeshoOutage(req.Enabled)
		writeJSON(w, http.StatusOK, map[string]bool{"meesho_outage": outage})
	})

	mux.HandleFunc("POST /api/sandbox/outbox/{id}/retry", func(w http.ResponseWriter, r *http.Request) {
		id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
		if err != nil || id <= 0 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid outbox id"})
			return
		}
		if err := eng.RetryOutboxJob(r.Context(), id); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"status": "PENDING", "id": id})
	})

	srv := &http.Server{
		Addr:              ":" + port,
		Handler:           corsMiddleware(mux),
		ReadHeaderTimeout: 10 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go func() {
		logger.Info("sandbox-app listening", "url", "http://127.0.0.1:"+port)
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

func parseInt64(raw string, fallback int64) int64 {
	if raw == "" {
		return fallback
	}
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || v <= 0 {
		return fallback
	}
	return v
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
