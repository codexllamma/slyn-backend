package api

import (
	"bytes"
	"crypto/rand"
	"crypto/subtle"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"time"

	"slyn-sync/internal/drivers"
	"slyn-sync/internal/store"
)

func writeDBUnavailable(w http.ResponseWriter) {
	writeJSON(w, http.StatusServiceUnavailable, map[string]any{
		"error":     "DATABASE_UNAVAILABLE",
		"message":   "Database connection failed. Supabase may be paused or unreachable.",
		"can_probe": true,
	})
}

func (s *Server) requirePG(w http.ResponseWriter) bool {
	if s.pgStore == nil || !s.pgStore.IsConnected() {
		writeDBUnavailable(w)
		return false
	}
	return true
}

func handlePGError(w http.ResponseWriter, err error) {
	if errors.Is(err, store.ErrDatabaseUnavailable) {
		writeDBUnavailable(w)
		return
	}
	if errors.Is(err, sql.ErrNoRows) {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "record not found"})
		return
	}
	writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
}

func (s *Server) handleDBProbe(w http.ResponseWriter, r *http.Request) {
	if s.pgStore == nil {
		writeJSON(w, http.StatusOK, store.ProbeResult{
			Connected: false,
			Error:     "DATABASE_URL is not configured",
		})
		return
	}
	res := s.pgStore.Probe(r.Context())
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleAuthLogin(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Email    string `json:"email"`
		Password string `json:"password"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON body"})
		return
	}

	email := strings.ToLower(strings.TrimSpace(req.Email))
	if email == "" || req.Password == "" {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "invalid credentials"})
		return
	}

	emailAllowed := false
	for _, allowed := range s.cfg.AdminEmails {
		if allowed == email {
			emailAllowed = true
			break
		}
	}
	passOK := s.cfg.AdminPassword != "" &&
		len(req.Password) == len(s.cfg.AdminPassword) &&
		subtle.ConstantTimeCompare([]byte(req.Password), []byte(s.cfg.AdminPassword)) == 1

	if !emailAllowed || !passOK {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "invalid email or password"})
		return
	}

	secret := s.cfg.JWTSecret
	if secret == "" {
		secret = s.cfg.OMSAPIKey
	}
	token, err := signHS256JWT(secret, email, 7*24*time.Hour)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"token": token,
		"user":  map[string]string{"email": email, "name": "Admin"},
	})
}

func (s *Server) handleListProducts(w http.ResponseWriter, r *http.Request) {
	if !s.requirePG(w) {
		return
	}
	sc := r.URL.Query().Get("salesCategory")
	search := r.URL.Query().Get("search")
	products, err := s.pgStore.ListProducts(r.Context(), sc, search)
	if err != nil {
		handlePGError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"products": products})
}

func (s *Server) handleCreateProduct(w http.ResponseWriter, r *http.Request) {
	if !s.requirePG(w) {
		return
	}
	var in store.CreateProductInput
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON body"})
		return
	}
	prod, err := s.pgStore.CreateProduct(r.Context(), in)
	if err != nil {
		handlePGError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, prod)
}

func (s *Server) handleUpdateProduct(w http.ResponseWriter, r *http.Request) {
	if !s.requirePG(w) {
		return
	}
	id := r.PathValue("id")
	var in store.UpdateProductInput
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON body"})
		return
	}
	if err := s.pgStore.UpdateProduct(r.Context(), id, in); err != nil {
		handlePGError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "updated", "id": id})
}

func (s *Server) handleDeleteProduct(w http.ResponseWriter, r *http.Request) {
	if !s.requirePG(w) {
		return
	}
	id := r.PathValue("id")
	if err := s.pgStore.DeleteProduct(r.Context(), id); err != nil {
		handlePGError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "deleted", "id": id})
}

func (s *Server) handleUpdateVariantStock(w http.ResponseWriter, r *http.Request) {
	if !s.requirePG(w) {
		return
	}
	vid := r.PathValue("id")
	var req struct {
		Stock int `json:"stock"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON body"})
		return
	}
	sku, pid, err := s.pgStore.UpdateVariantStock(r.Context(), vid, req.Stock)
	if err != nil {
		handlePGError(w, err)
		return
	}
	pushed := false
	if !s.cfg.ShadowMode && sku != "" && s.flipkartClient != nil && s.cfg.FlipkartEnabled {
		if pushErr := s.flipkartClient.PushStock(r.Context(), drivers.StockPushRequest{
			ProductID: pid,
			SKUId:     sku,
			Inventory: req.Stock,
		}); pushErr == nil {
			pushed = true
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status": "updated",
		"id":     vid,
		"stock":  req.Stock,
		"sku":    sku,
		"pushed": pushed,
	})
}

func (s *Server) handleAddProductImage(w http.ResponseWriter, r *http.Request) {
	if !s.requirePG(w) {
		return
	}
	pid := r.PathValue("id")
	var req struct {
		URL string `json:"url"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || strings.TrimSpace(req.URL) == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "url is required"})
		return
	}
	img, err := s.pgStore.AddProductImage(r.Context(), pid, strings.TrimSpace(req.URL))
	if err != nil {
		handlePGError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, img)
}

func (s *Server) handleDeleteProductImage(w http.ResponseWriter, r *http.Request) {
	if !s.requirePG(w) {
		return
	}
	pid := r.PathValue("id")
	iid := r.PathValue("imageId")
	if err := s.pgStore.DeleteProductImage(r.Context(), pid, iid); err != nil {
		handlePGError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "deleted", "id": iid})
}

func (s *Server) handleMediaUpload(w http.ResponseWriter, r *http.Request) {
	if s.cfg.SupabaseURL == "" || s.cfg.SupabaseServiceRoleKey == "" {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "Supabase storage is not configured"})
		return
	}
	if err := r.ParseMultipartForm(16 << 20); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid multipart form"})
		return
	}
	file, header, err := r.FormFile("file")
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "missing file field"})
		return
	}
	defer file.Close()

	data, err := io.ReadAll(io.LimitReader(file, 16<<20))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "failed to read file"})
		return
	}

	ext := strings.TrimPrefix(filepath.Ext(header.Filename), ".")
	if ext == "" {
		ext = "bin"
	}
	randBytes := make([]byte, 6)
	_, _ = rand.Read(randBytes)
	objectPath := fmt.Sprintf("%s_%d.%s", hex.EncodeToString(randBytes), time.Now().UnixMilli(), ext)

	uploadURL := fmt.Sprintf("%s/storage/v1/object/product-images/%s", s.cfg.SupabaseURL, objectPath)
	req, err := http.NewRequestWithContext(r.Context(), http.MethodPost, uploadURL, bytes.NewReader(data))
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	ct := header.Header.Get("Content-Type")
	if ct == "" {
		ct = http.DetectContentType(data)
	}
	req.Header.Set("Authorization", "Bearer "+s.cfg.SupabaseServiceRoleKey)
	req.Header.Set("apikey", s.cfg.SupabaseServiceRoleKey)
	req.Header.Set("Content-Type", ct)

	resp, err := (&http.Client{Timeout: 30 * time.Second}).Do(req)
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": fmt.Sprintf("supabase upload HTTP %d: %s", resp.StatusCode, string(body))})
		return
	}

	publicURL := fmt.Sprintf("%s/storage/v1/object/public/product-images/%s", s.cfg.SupabaseURL, objectPath)
	writeJSON(w, http.StatusOK, map[string]string{"url": publicURL, "path": objectPath})
}

func (s *Server) handleListOrders(w http.ResponseWriter, r *http.Request) {
	if !s.requirePG(w) {
		return
	}
	search := r.URL.Query().Get("search")
	channel := r.URL.Query().Get("channel")
	orders, err := s.pgStore.ListOrders(r.Context(), search, channel)
	if err != nil {
		handlePGError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"orders": orders})
}

func (s *Server) handleDashboardSummary(w http.ResponseWriter, r *http.Request) {
	if !s.requirePG(w) {
		return
	}
	summary, err := s.pgStore.DashboardSummary(r.Context())
	if err != nil {
		handlePGError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, summary)
}

func (s *Server) handleCreateOrder(w http.ResponseWriter, r *http.Request) {
	if !s.requirePG(w) {
		return
	}
	var in store.CreateOrderInput
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON body"})
		return
	}
	order, deltas, err := s.pgStore.CreateOrder(r.Context(), in)
	if err != nil {
		handlePGError(w, err)
		return
	}
	if !s.cfg.ShadowMode && s.flipkartClient != nil && s.cfg.FlipkartEnabled {
		for _, d := range deltas {
			_ = s.flipkartClient.PushStock(r.Context(), drivers.StockPushRequest{
				SKUId:     d.SKU,
				Inventory: d.NewStock,
			})
		}
	}
	writeJSON(w, http.StatusCreated, map[string]any{
		"success": true,
		"orderId": order.ID,
		"order":   order,
	})
}

func (s *Server) handleGetInvoice(w http.ResponseWriter, r *http.Request) {
	if !s.requirePG(w) {
		return
	}
	id := r.PathValue("id")
	detail, err := s.pgStore.GetInvoice(r.Context(), id)
	if err != nil {
		handlePGError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, detail)
}

func (s *Server) handleListCustomers(w http.ResponseWriter, r *http.Request) {
	if !s.requirePG(w) {
		return
	}
	customers, err := s.pgStore.ListCustomers(r.Context())
	if err != nil {
		handlePGError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"customers": customers})
}

func (s *Server) handleCreateCustomer(w http.ResponseWriter, r *http.Request) {
	if !s.requirePG(w) {
		return
	}
	var in store.CustomerInput
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON body"})
		return
	}
	c, err := s.pgStore.CreateCustomer(r.Context(), in)
	if err != nil {
		handlePGError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, c)
}

func (s *Server) handleCSVIngestTemplate(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/csv; charset=utf-8")
	w.Header().Set("Content-Disposition", `attachment; filename="master_inventory_template.csv"`)
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(store.CSVTemplateContent))
}

func (s *Server) handleCSVIngest(w http.ResponseWriter, r *http.Request) {
	dryRun := strings.EqualFold(r.URL.Query().Get("dry_run"), "true")
	if !dryRun && !s.requirePG(w) {
		return
	}
	if err := r.ParseMultipartForm(16 << 20); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid multipart form"})
		return
	}
	file, _, err := r.FormFile("file")
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "missing file field"})
		return
	}
	defer file.Close()

	raw, err := io.ReadAll(io.LimitReader(file, 16<<20))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "failed to read file"})
		return
	}

	if dryRun && s.pgStore == nil {
		rows, rowErrs := store.ParseAndValidateCSV(raw)
		if rowErrs == nil {
			rowErrs = []store.CSVRowError{}
		}
		writeJSON(w, http.StatusOK, store.CSVIngestResult{
			DryRun:    true,
			TotalRows: len(rows) + len(rowErrs),
			ValidRows: len(rows),
			ErrorRows: len(rowErrs),
			Errors:    rowErrs,
		})
		return
	}

	res, rows, err := s.pgStore.IngestCSV(r.Context(), raw, dryRun, "admin")
	if err != nil {
		handlePGError(w, err)
		return
	}

	if !dryRun && res.ErrorRows == 0 && !s.cfg.ShadowMode && s.flipkartClient != nil && s.cfg.FlipkartEnabled {
		for _, row := range rows {
			targetSKU := row.FlipkartSKU
			if targetSKU == "" {
				targetSKU = row.MasterSKU
			}
			if pushErr := s.flipkartClient.PushStock(r.Context(), drivers.StockPushRequest{
				SKUId:     targetSKU,
				Inventory: row.StockQty,
			}); pushErr == nil {
				res.QueuedSyncs++
			}
		}
	}

	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleSyncSKU(w http.ResponseWriter, r *http.Request) {
	sku := store.NormalizeSKU(r.PathValue("sku"))
	if sku == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "sku is required"})
		return
	}
	var req struct {
		Stock int `json:"stock"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)

	if s.cfg.ShadowMode {
		writeJSON(w, http.StatusOK, map[string]any{
			"sku":         sku,
			"shadow_mode": true,
			"pushed":      false,
			"message":     "SHADOW_MODE=true: marketplace stock push skipped",
		})
		return
	}

	results := make(map[string]any)
	if s.cfg.FlipkartEnabled && s.flipkartClient != nil {
		if err := s.flipkartClient.PushStock(r.Context(), drivers.StockPushRequest{
			SKUId:     sku,
			Inventory: req.Stock,
		}); err != nil {
			results["flipkart"] = map[string]any{"pushed": false, "error": err.Error()}
		} else {
			results["flipkart"] = map[string]any{"pushed": true}
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"sku":         sku,
		"shadow_mode": false,
		"results":     results,
	})
}
