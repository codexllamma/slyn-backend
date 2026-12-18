package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"slyn-sync/internal/api"
	"slyn-sync/internal/config"
	"slyn-sync/internal/drivers"
	"slyn-sync/internal/drivers/flipkart"
	"slyn-sync/internal/drivers/meesho"
	"slyn-sync/internal/engine"
	"slyn-sync/internal/ledger"
	"slyn-sync/internal/store"
)

func main() {
	dotenvPath := config.LoadDotEnv(".env")
	cfg := config.LoadFromEnv()
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	logger.Info("configuration loaded",
		"dotenv_file", dotenvPath,
		"oms_api_key_configured", cfg.OMSAPIKey != "",
		"oms_api_key_len", len(cfg.OMSAPIKey),
		"shadow_mode", cfg.ShadowMode,
		"meesho_enabled", cfg.MeeshoEnabled,
		"flipkart_enabled", cfg.FlipkartEnabled,
	)

	dbLedger, err := ledger.Open(cfg.DBPath, ledger.RealClock{}, cfg.SystemLaunchAtMs)
	if err != nil {
		logger.Error("failed to open sqlite ledger", "err", err)
		os.Exit(1)
	}
	defer dbLedger.Close()

	var activeDrivers []drivers.ChannelDriver
	var meeshoDriver *meesho.Client
	var flipkartDriver *flipkart.Client

	if cfg.MeeshoEnabled {
		meeshoDriver = meesho.NewClient(cfg)
		activeDrivers = append(activeDrivers, meeshoDriver)
	}
	if cfg.FlipkartEnabled {
		flipkartDriver = flipkart.NewClient(cfg)
		activeDrivers = append(activeDrivers, flipkartDriver)
	}

	syncEngine := engine.New(cfg, dbLedger, activeDrivers, logger)
	defer syncEngine.Stop()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// Resilient Supabase Postgres store (never panics or exits on startup if paused/unreachable)
	pgStore := store.Open(ctx, cfg.DatabaseURL, logger)
	defer pgStore.Close()
	if st := pgStore.Status(); st.Connected {
		logger.Info("supabase postgres connected", "latency_ms", st.LatencyMs)
	} else {
		logger.Warn("starting in degraded mode: supabase postgres unavailable", "error", st.Error)
	}
	go pgStore.StartKeepAlive(ctx)

	apiServer := api.NewServer(cfg, dbLedger, syncEngine, meeshoDriver, logger)
	apiServer.SetPGStore(pgStore)
	if flipkartDriver != nil {
		apiServer.SetFlipkartClient(flipkartDriver)
	}

	go syncEngine.StartBackground(ctx)

	httpSrv := &http.Server{
		Addr:              ":" + cfg.Port,
		Handler:           apiServer,
		ReadHeaderTimeout: 10 * time.Second,
	}

	go func() {
		logger.Info("slyn-sync listening",
			"addr", httpSrv.Addr,
			"shadow_mode", cfg.ShadowMode,
			"dev_mode", cfg.DevMode,
			"meesho_base_url", cfg.MeeshoBaseURL,
		)
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("http server error", "err", err)
			os.Exit(1)
		}
	}()

	<-ctx.Done()
	logger.Info("shutdown signal received")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(shutdownCtx)
	logger.Info("slyn-sync stopped cleanly")
}
