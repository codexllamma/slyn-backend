package api

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"

	"slyn-sync/internal/config"
	"slyn-sync/internal/drivers"
	"slyn-sync/internal/drivers/flipkart"
	"slyn-sync/internal/drivers/meesho"
	"slyn-sync/internal/engine"
	"slyn-sync/internal/ledger"
	"slyn-sync/internal/store"
	"slyn-sync/web"
)

// Server exposes the OMS <-> slyn-sync REST API with CORS and X-API-Key / Bearer JWT authentication.
type Server struct {
	cfg            config.Config
	ledger         *ledger.Ledger
	pgStore        *store.Store
	engine         *engine.Engine
	meeshoClient   *meesho.Client
	flipkartClient *flipkart.Client
	logger         *slog.Logger
	allowedMap     map[string]struct{}
	handler        http.Handler
}

// SetPGStore attaches the resilient Supabase Postgres store for all ERP & sync endpoints.
func (s *Server) SetPGStore(pg *store.Store) {
	s.pgStore = pg
}

// SetFlipkartClient attaches an optional live Flipkart driver for catalog/bootstrap endpoints.
func (s *Server) SetFlipkartClient(fc *flipkart.Client) {
	s.flipkartClient = fc
}

// NewServer constructs the HTTP API router.
func NewServer(cfg config.Config, l *ledger.Ledger, e *engine.Engine, mc *meesho.Client, logger *slog.Logger) *Server {
	if logger == nil {
		logger = slog.Default()
	}
	allowed := make(map[string]struct{}, len(cfg.AllowedOrigins))
	for _, o := range cfg.AllowedOrigins {
		allowed[o] = struct{}{}
	}
	s := &Server{
		cfg:          cfg,
		ledger:       l,
		engine:       e,
		meeshoClient: mc,
		logger:       logger,
		allowedMap:   allowed,
	}
	s.handler = s.corsMiddleware(s.routes())
	return s
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.handler.ServeHTTP(w, r)
}

func (s *Server) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", s.handleIndex)
	mux.HandleFunc("GET /health", s.handleHealth)
	mux.HandleFunc("GET /api/v1/health", s.handleHealth)
	mux.HandleFunc("POST /api/v1/health/db-probe", s.handleDBProbe)
	mux.HandleFunc("POST /api/v1/auth/login", s.handleAuthLogin)

	// ERP Products, Variants, Images & Media
	mux.Handle("GET /api/v1/products", s.requireAPIKey(http.HandlerFunc(s.handleListProducts)))
	mux.Handle("POST /api/v1/products", s.requireAPIKey(http.HandlerFunc(s.handleCreateProduct)))
	mux.Handle("PATCH /api/v1/products/{id}", s.requireAPIKey(http.HandlerFunc(s.handleUpdateProduct)))
	mux.Handle("DELETE /api/v1/products/{id}", s.requireAPIKey(http.HandlerFunc(s.handleDeleteProduct)))
	mux.Handle("PATCH /api/v1/variants/{id}/stock", s.requireAPIKey(http.HandlerFunc(s.handleUpdateVariantStock)))
	mux.Handle("POST /api/v1/products/{id}/images", s.requireAPIKey(http.HandlerFunc(s.handleAddProductImage)))
	mux.Handle("DELETE /api/v1/products/{id}/images/{imageId}", s.requireAPIKey(http.HandlerFunc(s.handleDeleteProductImage)))
	mux.Handle("POST /api/v1/media/upload", s.requireAPIKey(http.HandlerFunc(s.handleMediaUpload)))

	// ERP Orders, Invoices, Dashboard & Customers
	mux.Handle("GET /api/v1/orders", s.requireAPIKey(http.HandlerFunc(s.handleListOrders)))
	mux.Handle("POST /api/v1/orders", s.requireAPIKey(http.HandlerFunc(s.handleCreateOrder)))
	mux.Handle("GET /api/v1/dashboard/summary", s.requireAPIKey(http.HandlerFunc(s.handleDashboardSummary)))
	mux.Handle("GET /api/v1/invoices/{id}", s.requireAPIKey(http.HandlerFunc(s.handleGetInvoice)))
	mux.Handle("GET /api/v1/customers", s.requireAPIKey(http.HandlerFunc(s.handleListCustomers)))
	mux.Handle("POST /api/v1/customers", s.requireAPIKey(http.HandlerFunc(s.handleCreateCustomer)))

	// CSV Inventory Ingest & Real Marketplace Sync
	mux.Handle("POST /api/v1/inventory/ingest-csv", s.requireAPIKey(http.HandlerFunc(s.handleCSVIngest)))
	mux.Handle("GET /api/v1/inventory/ingest-csv/template", s.requireAPIKey(http.HandlerFunc(s.handleCSVIngestTemplate)))
	mux.Handle("POST /api/v1/sync/trigger", s.requireAPIKey(http.HandlerFunc(s.handleSync)))
	mux.Handle("POST /api/v1/sync/sku/{sku}", s.requireAPIKey(http.HandlerFunc(s.handleSyncSKU)))

	mux.Handle("GET /api/v1/status", s.requireAPIKey(http.HandlerFunc(s.handleStatus)))
	mux.Handle("GET /api/v1/inventory", s.requireAPIKey(http.HandlerFunc(s.handleGetInventory)))
	mux.Handle("POST /api/v1/inventory/adjust", s.requireAPIKey(http.HandlerFunc(s.handleAdjustInventory)))
	mux.Handle("POST /api/v1/sync", s.requireAPIKey(http.HandlerFunc(s.handleSync)))
	mux.Handle("GET /api/v1/channels/meesho/catalog", s.requireAPIKey(http.HandlerFunc(s.handleMeeshoCatalog)))
	mux.Handle("POST /api/v1/channels/meesho/bootstrap", s.requireAPIKey(http.HandlerFunc(s.handleMeeshoBootstrap)))
	mux.Handle("GET /api/v1/channels/flipkart/catalog", s.requireAPIKey(http.HandlerFunc(s.handleFlipkartCatalog)))
	mux.Handle("POST /api/v1/channels/flipkart/bootstrap", s.requireAPIKey(http.HandlerFunc(s.handleFlipkartBootstrap)))
	mux.Handle("POST /api/v1/listings/map", s.requireAPIKey(http.HandlerFunc(s.handleMapListing)))
	mux.Handle("POST /api/v1/listings/link", s.requireAPIKey(http.HandlerFunc(s.handleLinkListing)))
	mux.Handle("POST /api/v1/channels/meesho/session", s.requireAPIKey(http.HandlerFunc(s.handleUpdateSession)))
	mux.Handle("POST /api/v1/sessions/{channel}/auto-reconnect", s.requireAPIKey(http.HandlerFunc(s.handleAutoReconnect)))
	mux.Handle("POST /api/v1/sessions/{channel}", s.requireAPIKey(http.HandlerFunc(s.handleSessionOverride)))
	mux.Handle("POST /api/v1/recovery/retrigger-all", s.requireAPIKey(http.HandlerFunc(s.handleRetriggerAll)))
	mux.Handle("GET /api/v1/audit", s.requireAPIKey(http.HandlerFunc(s.handleAudit)))
	return mux
}

func (s *Server) corsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		origin := r.Header.Get("Origin")
		if origin != "" {
			if _, ok := s.allowedMap[origin]; ok {
				w.Header().Set("Access-Control-Allow-Origin", origin)
				w.Header().Set("Vary", "Origin")
			}
		}
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, PATCH, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, X-API-Key, Authorization")

		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) requireAPIKey(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// 1. Check Authorization: Bearer <jwt>
		if authz := strings.TrimSpace(r.Header.Get("Authorization")); strings.HasPrefix(strings.ToLower(authz), "bearer ") {
			tok := strings.TrimSpace(authz[7:])
			secret := s.cfg.JWTSecret
			if secret == "" {
				secret = s.cfg.OMSAPIKey
			}
			if _, err := verifyHS256JWT(secret, tok); err == nil {
				next.ServeHTTP(w, r)
				return
			}
		}

		// 2. Check X-API-Key: <OMS_API_KEY>
		expected := s.cfg.OMSAPIKey
		if expected == "" {
			if !s.cfg.DevMode {
				writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "OMS_API_KEY not configured"})
				return
			}
			next.ServeHTTP(w, r)
			return
		}
		provided := r.Header.Get("X-API-Key")
		if len(provided) != len(expected) || subtle.ConstantTimeCompare([]byte(provided), []byte(expected)) != 1 {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "invalid or missing X-API-Key or Bearer token"})
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) handleIndex(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(web.IndexHTML)
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	st := s.engine.Status()
	dbStatus := store.DBStatus{Connected: false, Error: "DATABASE_URL is not configured"}
	if s.pgStore != nil {
		dbStatus = s.pgStore.Status()
	}

	overall := "ok"
	if s.pgStore != nil && !dbStatus.Connected {
		overall = "degraded"
	}

	flipkartValid := false
	if s.cfg.FlipkartEnabled && s.flipkartClient != nil {
		flipkartValid = s.flipkartClient.CSRFToken() != ""
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"status":               overall,
		"shadow_mode":          st.ShadowMode,
		"db":                   dbStatus,
		"flipkart":             map[string]any{"enabled": s.cfg.FlipkartEnabled, "valid": flipkartValid},
		"meesho":               map[string]any{"enabled": s.cfg.MeeshoEnabled, "valid": s.cfg.MeeshoEnabled && st.MeeshoSessionValid},
		"meesho_session_valid": st.MeeshoSessionValid,
		"last_sync_at":         st.LastSyncAt,
	})
}

func (s *Server) handleGetInventory(w http.ResponseWriter, r *http.Request) {
	items, err := s.ledger.ListInventory(r.Context())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

func (s *Server) handleAdjustInventory(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ProductID      string `json:"product_id"`
		Delta          *int   `json:"delta"`
		SetStock       *int   `json:"set_stock"`
		Reason         string `json:"reason"`
		IdempotencyKey string `json:"idempotency_key"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON body"})
		return
	}
	if strings.TrimSpace(req.ProductID) == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "product_id is required"})
		return
	}
	newStock, replayed, err := s.ledger.ApplyOfflineDelta(r.Context(), req.ProductID, req.Delta, req.SetStock, req.Reason, req.IdempotencyKey)
	if errors.Is(err, ledger.ErrProductNotFound) {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
		return
	}
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}

	// Coalesce rapid POS bursts into a single serialized outbound push.
	if !replayed {
		s.engine.SchedulePush()
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"product_id": req.ProductID,
		"stock":      newStock,
		"replayed":   replayed,
	})
}

func (s *Server) handleSync(w http.ResponseWriter, r *http.Request) {
	summary, err := s.engine.RunTick(r.Context())
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]any{
			"error":   err.Error(),
			"summary": summary,
		})
		return
	}
	writeJSON(w, http.StatusOK, summary)
}

func (s *Server) handleMeeshoCatalog(w http.ResponseWriter, r *http.Request) {
	items, err := s.meeshoClient.FetchLiveCatalog(r.Context())
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

func (s *Server) handleMeeshoBootstrap(w http.ResponseWriter, r *http.Request) {
	liveItems, err := s.meeshoClient.FetchLiveCatalog(r.Context())
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
		return
	}
	bootItems := make([]ledger.BootstrapCatalogItem, 0, len(liveItems))
	for _, it := range liveItems {
		bootItems = append(bootItems, ledger.BootstrapCatalogItem{
			CatalogID:   it.CatalogID,
			ProductID:   it.ProductID,
			VariationID: it.VariationID,
			StyleID:     it.StyleID,
			SKUId:       it.SKUId,
			Name:        it.Name,
			Variation:   it.Variation,
			Inventory:   it.Inventory,
		})
	}
	res, err := s.ledger.BootstrapMeeshoCatalog(r.Context(), bootItems)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleMapListing(w http.ResponseWriter, r *http.Request) {
	var in ledger.MappingInput
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON body"})
		return
	}
	if err := s.ledger.UpsertListingMapping(r.Context(), in); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "mapped"})
}

func (s *Server) handleUpdateSession(w http.ResponseWriter, r *http.Request) {
	raw, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "read body failed"})
		return
	}

	trimmed := strings.TrimSpace(string(raw))
	if strings.HasPrefix(trimmed, "[") {
		if err := s.meeshoClient.ReloadCookiesFromJSON(raw); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
	} else {
		var req struct {
			CookieHeader string          `json:"cookie_header"`
			Cookies      json.RawMessage `json:"cookies"`
		}
		if err := json.Unmarshal(raw, &req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON body"})
			return
		}
		switch {
		case strings.TrimSpace(req.CookieHeader) != "":
			if err := s.meeshoClient.ReloadCookiesFromHeader(req.CookieHeader); err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
				return
			}
		case len(req.Cookies) > 0:
			if err := s.meeshoClient.ReloadCookiesFromJSON(req.Cookies); err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
				return
			}
		default:
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "provide cookie_header or cookies array"})
			return
		}
	}

	valid, err := s.meeshoClient.CheckSession(r.Context())
	s.engine.SetSessionValid(valid)
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]any{
			"meesho_session_valid": false,
			"error":                err.Error(),
		})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"meesho_session_valid": valid,
	})
}

func (s *Server) handleAudit(w http.ResponseWriter, r *http.Request) {
	view, err := s.ledger.ListAudit(r.Context(), 100)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, view)
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	st, err := s.engine.SystemStatus(r.Context())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, st)
}

func (s *Server) handleAutoReconnect(w http.ResponseWriter, r *http.Request) {
	channel := strings.ToUpper(strings.TrimSpace(r.PathValue("channel")))
	if channel == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "channel path parameter is required"})
		return
	}
	res, err := s.engine.AutoReconnectAndRetrigger(r.Context(), channel)
	if err != nil {
		status := http.StatusBadGateway
		if errors.Is(err, engine.ErrReconnectInProgress) {
			status = http.StatusConflict
		}
		writeJSON(w, status, map[string]any{
			"status":  "error",
			"channel": channel,
			"error":   err.Error(),
		})
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleSessionOverride(w http.ResponseWriter, r *http.Request) {
	channel := strings.ToUpper(strings.TrimSpace(r.PathValue("channel")))
	if channel == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "channel path parameter is required"})
		return
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "read body failed"})
		return
	}

	var cookieHeader string
	var cookiesJSON []byte
	retrigger := true

	trimmed := strings.TrimSpace(string(raw))
	if strings.HasPrefix(trimmed, "[") {
		cookiesJSON = raw
	} else {
		var req struct {
			CookieHeader string          `json:"cookie_header"`
			Cookies      json.RawMessage `json:"cookies"`
			Retrigger    *bool           `json:"retrigger"`
		}
		if err := json.Unmarshal(raw, &req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON body"})
			return
		}
		cookieHeader = req.CookieHeader
		cookiesJSON = req.Cookies
		if req.Retrigger != nil {
			retrigger = *req.Retrigger
		}
	}

	res, err := s.engine.ReloadCookiesAndRetrigger(r.Context(), channel, cookieHeader, cookiesJSON, retrigger)
	if err != nil {
		status := http.StatusBadGateway
		if errors.Is(err, drivers.ErrSessionExpired) {
			status = http.StatusUnauthorized
		}
		writeJSON(w, status, map[string]any{
			"status":  "error",
			"channel": channel,
			"error":   err.Error(),
		})
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleRetriggerAll(w http.ResponseWriter, r *http.Request) {
	res, err := s.engine.RetriggerAll(r.Context())
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]any{
			"status":               "error",
			"error":                err.Error(),
			"retried_outbox_count": res.RetriedOutboxCount,
			"sync_summary":         res.SyncSummary,
		})
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleFlipkartCatalog(w http.ResponseWriter, r *http.Request) {
	if s.flipkartClient == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "flipkart driver not enabled"})
		return
	}
	items, err := s.flipkartClient.FetchLiveCatalog(r.Context())
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

func (s *Server) handleFlipkartBootstrap(w http.ResponseWriter, r *http.Request) {
	if s.flipkartClient == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "flipkart driver not enabled"})
		return
	}
	liveItems, err := s.flipkartClient.FetchLiveCatalog(r.Context())
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
		return
	}
	bootItems := make([]ledger.FlipkartBootstrapItem, 0, len(liveItems))
	for _, it := range liveItems {
		bootItems = append(bootItems, ledger.FlipkartBootstrapItem{
			SKUId:      it.SKUId,
			FSN:        it.FSN,
			ListingID:  it.ListingID,
			LocationID: it.LocationID,
			Title:      it.Title,
			Inventory:  it.Inventory,
		})
	}
	res, err := s.ledger.BootstrapFlipkartCatalog(r.Context(), bootItems)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleLinkListing(w http.ResponseWriter, r *http.Request) {
	var in ledger.MultiChannelLinkInput
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON body"})
		return
	}
	if err := s.ledger.LinkMultiChannelListing(r.Context(), in); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "linked"})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
