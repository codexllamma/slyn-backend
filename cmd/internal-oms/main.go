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

	"slyn-sync/internal/oms"
	"slyn-sync/web"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	port := envOr("PORT", "8085")
	internalURL := envOr("INTERNAL_DB_URL", "postgres://postgres:postgres@127.0.0.1:5434/internal_db?sslmode=disable")
	meeshoMockURL := envOr("MEESHO_MOCK_URL", "http://127.0.0.1:9090")

	db, err := openWithRetry(internalURL, "internal_db", logger)
	if err != nil {
		logger.Error("failed to connect to internal_db", "err", err)
		os.Exit(1)
	}
	defer db.Close()

	meeshoClient := oms.NewMeeshoClient(meeshoMockURL)
	eng := oms.NewEngine(db, meeshoClient)

	initCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	if err := eng.InitSchema(initCtx); err != nil {
		cancel()
		logger.Error("init internal schema failed", "err", err)
		os.Exit(1)
	}
	cancel()

	mux := NewHandler(eng, meeshoMockURL)

	srv := &http.Server{
		Addr:              ":" + port,
		Handler:           corsMiddleware(mux),
		ReadHeaderTimeout: 10 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go func() {
		logger.Info("internal-oms listening", "url", "http://127.0.0.1:"+port, "meesho_mock", meeshoMockURL)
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

// NewHandler constructs the HTTP mux for internal-oms (reusable in tests).
func NewHandler(eng *oms.Engine, meeshoMockURL string) http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(web.SandboxHTML)
	})

	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{
			"status":      "ok",
			"service":     "internal-oms",
			"meesho_mock": meeshoMockURL,
		})
	})

	mux.HandleFunc("GET /internal/state", func(w http.ResponseWriter, r *http.Request) {
		st, err := eng.State(r.Context())
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, st)
	})

	mux.HandleFunc("POST /internal/stock", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			SKU    string `json:"sku"`
			Delta  int    `json:"delta"`
			Source string `json:"source"`
			RefID  string `json:"ref_id"`
			Note   string `json:"note"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON"})
			return
		}
		row, err := eng.AdjustInternalStock(r.Context(), req.SKU, req.Delta, req.Source, req.RefID, req.Note)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, row)
	})

	mux.HandleFunc("POST /internal/sync", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			StepLabel string `json:"step_label"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		proof, err := eng.Sync(r.Context(), req.StepLabel)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, proof)
	})

	mux.HandleFunc("POST /internal/reset", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Stock int `json:"stock"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req.Stock <= 0 {
			req.Stock = oms.DefaultStock
		}
		if err := eng.Reset(r.Context(), req.Stock); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"status": "reset", "stock": req.Stock})
	})

	mux.HandleFunc("GET /api/scenarios", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"scenarios": oms.Scenarios()})
	})

	mux.HandleFunc("POST /api/scenarios/{id}/load", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		sc, err := eng.LoadScenario(r.Context(), id)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, sc)
	})

	mux.HandleFunc("POST /api/scenarios/{id}/step/{step_index}", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		idx, err := strconv.Atoi(r.PathValue("step_index"))
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid step_index"})
			return
		}
		res, err := eng.RunScenarioStep(r.Context(), id, idx)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, res)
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
