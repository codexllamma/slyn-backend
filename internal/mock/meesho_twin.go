package mock

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const meeshoTimeLayout = "2006-01-02T15:04:05-0700"

// TwinCatalogItem represents a variation stored inside MeeshoTwin.
type TwinCatalogItem struct {
	CatalogID   int64  `json:"catalog_id"`
	CatalogName string `json:"catalog_name"`
	Category    string `json:"category"`
	ProductID   int64  `json:"product_id"`
	ProductHash string `json:"product_hash"`
	StyleID     string `json:"style_id"`
	SKUId       string `json:"sku_id"`
	Name        string `json:"name"`
	VariationID int64  `json:"variation_id"`
	Variation   string `json:"variation"`
	Inventory   int    `json:"inventory"`
}

// TwinOrder represents an order stored inside MeeshoTwin.
type TwinOrder struct {
	OrderNum         string `json:"order_num"`
	SubOrderNum      string `json:"sub_order_num"`
	CreatedISO       string `json:"created_iso"`
	UpdatedISO       string `json:"updated_iso"`
	CancelledMessage string `json:"cancelled_message"`
	Name             string `json:"name"`
	Quantity         int    `json:"quantity"`
	Variation        string `json:"variation"`
	ProductSKU       string `json:"product_sku"`
	ProductIDHash    string `json:"product_id"`
	TabType          string `json:"tab_type"` // "pending" | "cancelled"
}

// TwinReturn represents a return tracking row stored inside MeeshoTwin.
type TwinReturn struct {
	SubOrderNum    string `json:"sub_order_num"`
	ProductSKU     string `json:"product_sku"`
	Variation      string `json:"variation"`
	Quantity       int    `json:"quantity"`
	ShipmentStatus string `json:"shipment_status"` // "intransit" | "delivered" | "completed"
	UpdatedISO     string `json:"updated_iso"`
}

// TwinStateSnapshot is returned by GET /twin/state and State().
type TwinStateSnapshot struct {
	SessionExpired   bool              `json:"session_expired"`
	ActiveSessionID  string            `json:"active_session_id"`
	FailMode         string            `json:"fail_mode"`
	FailStatusCode   int               `json:"fail_status_code"`
	UpdateStockCalls int64             `json:"update_stock_calls"`
	Catalog          []TwinCatalogItem `json:"catalog"`
	Orders           []TwinOrder       `json:"orders"`
	Returns          []TwinReturn      `json:"returns"`
}

// MeeshoTwin simulates the Meesho Supplier Panel and exposes /twin/* chaos controls.
type MeeshoTwin struct {
	supplierID   int64
	identifier   string
	supplierName string

	mu               sync.RWMutex
	sessionExpired   bool
	activeSessionID  string
	failMode         string
	failStatusCode   int
	catalog          map[string]*TwinCatalogItem // key: cat:prod:var
	orders           map[string]*TwinOrder       // key: sub_order_num
	returns          map[string]*TwinReturn      // key: sub_order_num
	seq              int64
	updateStockCalls atomic.Int64
	mux              *http.ServeMux
}

// NewMeeshoTwin constructs a new MeeshoTwin with an initial valid session token.
func NewMeeshoTwin() *MeeshoTwin {
	t := &MeeshoTwin{
		supplierID:      3668114,
		identifier:      "nyxd7",
		supplierName:    "HIÈR",
		activeSessionID: "twin-sid-initial-001",
		catalog:         make(map[string]*TwinCatalogItem),
		orders:          make(map[string]*TwinOrder),
		returns:         make(map[string]*TwinReturn),
	}
	t.mux = t.routes()
	return t
}

// StartTestServer launches an in-memory httptest.Server backed by this MeeshoTwin.
func (t *MeeshoTwin) StartTestServer() *httptest.Server {
	return httptest.NewServer(t)
}

func (t *MeeshoTwin) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	t.mux.ServeHTTP(w, r)
}

// ValidCookieHeader returns a Cookie header string accepted by this MeeshoTwin.
func (t *MeeshoTwin) ValidCookieHeader() string {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return fmt.Sprintf("connect.sid=%s; current_az_identifier=%s; s_id=%d", t.activeSessionID, t.identifier, t.supplierID)
}

// UpdateStockCount returns the total number of successful updateStock calls observed.
func (t *MeeshoTwin) UpdateStockCount() int64 {
	return t.updateStockCalls.Load()
}

// SeedDefaultCatalog populates sample Meesho catalog variations for local Docker/manual testing.
func (t *MeeshoTwin) SeedDefaultCatalog() {
	t.SeedCatalogItem(TwinCatalogItem{
		CatalogID:   614352999,
		CatalogName: "Fancy Modern Men Shirts",
		Category:    "Shirts",
		ProductID:   1153613647,
		ProductHash: "5I5E6F3F1B",
		StyleID:     "Y5e_udQU",
		SKUId:       "WHITE-CORDUROY-S",
		Name:        "white corduroy shirt",
		VariationID: 3,
		Variation:   "S",
		Inventory:   10,
	})
	t.SeedCatalogItem(TwinCatalogItem{
		CatalogID:   614352999,
		CatalogName: "Fancy Modern Men Shirts",
		Category:    "Shirts",
		ProductID:   1153613647,
		ProductHash: "5I5E6F3F1B",
		StyleID:     "Y5e_udQU",
		SKUId:       "WHITE-CORDUROY-M",
		Name:        "white corduroy shirt",
		VariationID: 4,
		Variation:   "M",
		Inventory:   8,
	})
}

// SeedCatalogItem adds or replaces a catalog item in the twin.
func (t *MeeshoTwin) SeedCatalogItem(item TwinCatalogItem) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if item.CatalogName == "" {
		item.CatalogName = "Slyn Catalog"
	}
	if item.Category == "" {
		item.Category = "Apparel"
	}
	if item.ProductHash == "" {
		item.ProductHash = fmt.Sprintf("HASH%d", item.ProductID)
	}
	cp := item
	t.catalog[catalogKey(item.CatalogID, item.ProductID, item.VariationID)] = &cp
}

// GetStock returns the current twin stock for a variation.
func (t *MeeshoTwin) GetStock(catalogID, productID, variationID int64) (int, bool) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	item, ok := t.catalog[catalogKey(catalogID, productID, variationID)]
	if !ok {
		return 0, false
	}
	return item.Inventory, true
}

// SetManualUIStock simulates a seller manually changing stock directly on Meesho's UI.
func (t *MeeshoTwin) SetManualUIStock(catalogID, productID, variationID int64, qty int) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	item, ok := t.catalog[catalogKey(catalogID, productID, variationID)]
	if !ok {
		return fmt.Errorf("catalog item (%d,%d,%d) not found", catalogID, productID, variationID)
	}
	if qty < 0 {
		qty = 0
	}
	item.Inventory = qty
	return nil
}

// SetFailMode configures simulated outages (e.g. "outage", 503) or clears with ""/0.
func (t *MeeshoTwin) SetFailMode(mode string, code int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.failMode = strings.TrimSpace(mode)
	t.failStatusCode = code
}

// ExpireSession toggles session expiration and rotates session ID when un-expired.
func (t *MeeshoTwin) ExpireSession(expired bool) string {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.sessionExpired = expired
	if !expired {
		t.seq++
		t.activeSessionID = fmt.Sprintf("twin-sid-refreshed-%d", t.seq)
	}
	return t.activeSessionID
}

// SpawnOrder creates a pending forward order and automatically decrements twin stock.
func (t *MeeshoTwin) SpawnOrder(sku, variation string, qty int, createdAt time.Time) (string, error) {
	if qty <= 0 {
		qty = 1
	}
	if createdAt.IsZero() {
		createdAt = time.Now()
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	item := t.findCatalogBySKULocked(sku, variation)
	if item == nil {
		return "", fmt.Errorf("catalog item not found for sku=%q variation=%q", sku, variation)
	}
	if item.Inventory >= qty {
		item.Inventory -= qty
	} else {
		item.Inventory = 0
	}

	t.seq++
	orderNum := fmt.Sprintf("36192129955808%04d", t.seq)
	subOrderNum := orderNum + "_1"
	iso := createdAt.Format(meeshoTimeLayout)

	t.orders[subOrderNum] = &TwinOrder{
		OrderNum:      orderNum,
		SubOrderNum:   subOrderNum,
		CreatedISO:    iso,
		UpdatedISO:    iso,
		Name:          item.Name,
		Quantity:      qty,
		Variation:     item.Variation,
		ProductSKU:    sku,
		ProductIDHash: item.ProductHash,
		TabType:       "pending",
	}
	return subOrderNum, nil
}

// SpawnUnseenCancelledOrder creates a cancelled order that was never seen in pending (for invariant testing).
func (t *MeeshoTwin) SpawnUnseenCancelledOrder(sku, variation string, qty int, createdAt time.Time) (string, error) {
	if qty <= 0 {
		qty = 1
	}
	if createdAt.IsZero() {
		createdAt = time.Now()
	}
	t.mu.Lock()
	defer t.mu.Unlock()

	item := t.findCatalogBySKULocked(sku, variation)
	if item == nil {
		return "", fmt.Errorf("catalog item not found for sku=%q variation=%q", sku, variation)
	}

	t.seq++
	orderNum := fmt.Sprintf("36192129955809%04d", t.seq)
	subOrderNum := orderNum + "_1"
	iso := createdAt.Format(meeshoTimeLayout)

	t.orders[subOrderNum] = &TwinOrder{
		OrderNum:         orderNum,
		SubOrderNum:      subOrderNum,
		CreatedISO:       iso,
		UpdatedISO:       iso,
		CancelledMessage: "Order Cancelled Before Poll",
		Name:             item.Name,
		Quantity:         qty,
		Variation:        item.Variation,
		ProductSKU:       sku,
		ProductIDHash:    item.ProductHash,
		TabType:          "cancelled",
	}
	return subOrderNum, nil
}

// CancelOrder transitions an existing pending order to cancelled and optionally restocks twin stock.
func (t *MeeshoTwin) CancelOrder(subOrderNum string, restockTwin bool) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	ord, ok := t.orders[subOrderNum]
	if !ok {
		return fmt.Errorf("order %q not found", subOrderNum)
	}
	ord.TabType = "cancelled"
	ord.CancelledMessage = "Order Cancelled"
	ord.UpdatedISO = time.Now().Format(meeshoTimeLayout)
	if restockTwin {
		if item := t.findCatalogBySKULocked(ord.ProductSKU, ord.Variation); item != nil {
			item.Inventory += ord.Quantity
		}
	}
	return nil
}

// MarkReturnInTransit creates or updates a return row as intransit (keeps stock deducted).
func (t *MeeshoTwin) MarkReturnInTransit(subOrderNum string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	ord, ok := t.orders[subOrderNum]
	if !ok {
		return fmt.Errorf("order %q not found", subOrderNum)
	}
	t.returns[subOrderNum] = &TwinReturn{
		SubOrderNum:    subOrderNum,
		ProductSKU:     ord.ProductSKU,
		Variation:      ord.Variation,
		Quantity:       ord.Quantity,
		ShipmentStatus: "intransit",
		UpdatedISO:     time.Now().Format(meeshoTimeLayout),
	}
	return nil
}

// MarkReturnDelivered marks a return as delivered (or "completed") and optionally restocks twin stock.
func (t *MeeshoTwin) MarkReturnDelivered(subOrderNum, statusValue string, restockTwin bool) error {
	if statusValue == "" {
		statusValue = "delivered"
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	ord, ok := t.orders[subOrderNum]
	if !ok {
		return fmt.Errorf("order %q not found", subOrderNum)
	}
	t.returns[subOrderNum] = &TwinReturn{
		SubOrderNum:    subOrderNum,
		ProductSKU:     ord.ProductSKU,
		Variation:      ord.Variation,
		Quantity:       ord.Quantity,
		ShipmentStatus: statusValue,
		UpdatedISO:     time.Now().Format(meeshoTimeLayout),
	}
	if restockTwin {
		if item := t.findCatalogBySKULocked(ord.ProductSKU, ord.Variation); item != nil {
			item.Inventory += ord.Quantity
		}
	}
	return nil
}

// State returns a snapshot of all MeeshoTwin state.
func (t *MeeshoTwin) State() TwinStateSnapshot {
	t.mu.RLock()
	defer t.mu.RUnlock()

	snap := TwinStateSnapshot{
		SessionExpired:   t.sessionExpired,
		ActiveSessionID:  t.activeSessionID,
		FailMode:         t.failMode,
		FailStatusCode:   t.failStatusCode,
		UpdateStockCalls: t.updateStockCalls.Load(),
		Catalog:          make([]TwinCatalogItem, 0, len(t.catalog)),
		Orders:           make([]TwinOrder, 0, len(t.orders)),
		Returns:          make([]TwinReturn, 0, len(t.returns)),
	}
	for _, c := range t.catalog {
		snap.Catalog = append(snap.Catalog, *c)
	}
	sort.Slice(snap.Catalog, func(i, j int) bool {
		if snap.Catalog[i].CatalogID != snap.Catalog[j].CatalogID {
			return snap.Catalog[i].CatalogID < snap.Catalog[j].CatalogID
		}
		if snap.Catalog[i].ProductID != snap.Catalog[j].ProductID {
			return snap.Catalog[i].ProductID < snap.Catalog[j].ProductID
		}
		return snap.Catalog[i].VariationID < snap.Catalog[j].VariationID
	})
	for _, o := range t.orders {
		snap.Orders = append(snap.Orders, *o)
	}
	sort.Slice(snap.Orders, func(i, j int) bool {
		return snap.Orders[i].SubOrderNum < snap.Orders[j].SubOrderNum
	})
	for _, r := range t.returns {
		snap.Returns = append(snap.Returns, *r)
	}
	sort.Slice(snap.Returns, func(i, j int) bool {
		return snap.Returns[i].SubOrderNum < snap.Returns[j].SubOrderNum
	})
	return snap
}

func (t *MeeshoTwin) routes() *http.ServeMux {
	mux := http.NewServeMux()

	// Meesho Seller Panel routes
	mux.HandleFunc("POST /api/container/user/v2-login", t.handleLogin)
	mux.HandleFunc("POST /api/container/supplier/fetch-registration-status", t.handleRegistrationStatus)
	mux.HandleFunc("POST /api/services/catalogManagement/fetchAllStockV2Catalogs", t.handleFetchCatalogs)
	mux.HandleFunc("POST /api/services/catalogManagement/updateStock", t.handleUpdateStock)
	mux.HandleFunc("POST /api/fulfillment/orders", t.handleOrders)
	mux.HandleFunc("POST /api/fulfillment/returnRto/fetchReturnClaims", t.handleReturnClaims)

	// Twin chaos control & inspection routes
	mux.HandleFunc("GET /health", t.handleTwinHealth)
	mux.HandleFunc("GET /twin/state", t.handleTwinState)
	mux.HandleFunc("POST /twin/seed", t.handleTwinSeed)
	mux.HandleFunc("POST /twin/orders/spawn", t.handleTwinSpawnOrder)
	mux.HandleFunc("POST /twin/orders/cancel", t.handleTwinCancelOrder)
	mux.HandleFunc("POST /twin/returns/intransit", t.handleTwinReturnInTransit)
	mux.HandleFunc("POST /twin/returns/deliver", t.handleTwinReturnDeliver)
	mux.HandleFunc("POST /twin/drift", t.handleTwinDrift)
	mux.HandleFunc("POST /twin/outage", t.handleTwinOutage)
	mux.HandleFunc("POST /twin/expire-session", t.handleTwinExpireSession)

	return mux
}

func (t *MeeshoTwin) validateMeeshoRequest(w http.ResponseWriter, r *http.Request, group string, requireAuth bool) bool {
	t.mu.RLock()
	failMode := t.failMode
	failCode := t.failStatusCode
	expired := t.sessionExpired
	expectedSID := t.activeSessionID
	t.mu.RUnlock()

	if failMode != "" && failMode != "none" {
		if failCode <= 0 {
			failCode = http.StatusServiceUnavailable
		}
		writeJSON(w, failCode, map[string]string{"error": "simulated twin outage: " + failMode})
		return false
	}

	if r.Header.Get("client-type") != "d-web" || strings.TrimSpace(r.Header.Get("browser-id")) == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "missing required common meesho headers"})
		return false
	}

	switch group {
	case "container":
		if r.Header.Get("identifier") != "login" || r.Header.Get("client-package-version") != "1.2.0" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid container headers"})
			return false
		}
	case "catalog":
		if r.Header.Get("identifier") != t.identifier || r.Header.Get("client-version") != "v1" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid catalogManagement headers"})
			return false
		}
	case "fulfillment":
		if r.Header.Get("identifier") != t.identifier || r.Header.Get("client-package-version") != "1.0.9" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid fulfillment headers"})
			return false
		}
	}

	if requireAuth {
		if expired {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "session expired"})
			return false
		}
		ck, err := r.Cookie("connect.sid")
		if err != nil || ck.Value == "" || ck.Value != expectedSID {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "invalid or missing connect.sid cookie"})
			return false
		}
	}
	return true
}

func (t *MeeshoTwin) handleLogin(w http.ResponseWriter, r *http.Request) {
	if !t.validateMeeshoRequest(w, r, "container", false) {
		return
	}
	newSID := t.ExpireSession(false)
	http.SetCookie(w, &http.Cookie{
		Name:     "connect.sid",
		Value:    newSID,
		Path:     "/",
		HttpOnly: true,
	})
	w.WriteHeader(http.StatusOK)
}

func (t *MeeshoTwin) handleRegistrationStatus(w http.ResponseWriter, r *http.Request) {
	if !t.validateMeeshoRequest(w, r, "container", true) {
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"decodedToken": map[string]any{
			"email":                "kamalthakur1005@gmail.com",
			"role":                 "user",
			"user_id":              "cbd69638-e8ed-4675-8794-bf20adec7b0a",
			"valid":                1,
			"supplier_identifiers": []string{t.identifier},
			"supplier_identifier_to_id_mapping": map[string]int64{
				t.identifier: t.supplierID,
			},
			"registration_status": "SUPPLIER_CREATED",
		},
	})
}

func (t *MeeshoTwin) handleFetchCatalogs(w http.ResponseWriter, r *http.Request) {
	if !t.validateMeeshoRequest(w, r, "catalog", true) {
		return
	}
	var req struct {
		Limit  int `json:"limit"`
		Offset int `json:"offset"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)
	if req.Limit <= 0 {
		req.Limit = 50
	}

	snap := t.State()
	type prodJSON struct {
		ID                int64   `json:"id"`
		ProductIdentifier string  `json:"product_identifier"`
		PsmID             int64   `json:"psm_id"`
		StyleID           string  `json:"style_id"`
		SKUId             *string `json:"sku_id"`
		Name              string  `json:"name"`
		VariationID       int64   `json:"variation_id"`
		Variation         string  `json:"variation"`
		Inventory         int     `json:"inventory"`
		L2Status          string  `json:"l2_status"`
	}
	type catJSON struct {
		ID       int64      `json:"id"`
		Category string     `json:"category"`
		Name     string     `json:"name"`
		Products []prodJSON `json:"products"`
	}

	catMap := make(map[int64]*catJSON)
	catOrder := make([]int64, 0)
	for _, it := range snap.Catalog {
		c, ok := catMap[it.CatalogID]
		if !ok {
			c = &catJSON{
				ID:       it.CatalogID,
				Category: it.Category,
				Name:     it.CatalogName,
			}
			catMap[it.CatalogID] = c
			catOrder = append(catOrder, it.CatalogID)
		}
		var skuPtr *string
		if it.SKUId != "" {
			s := it.SKUId
			skuPtr = &s
		}
		c.Products = append(c.Products, prodJSON{
			ID:                it.ProductID,
			ProductIdentifier: "twin",
			PsmID:             it.ProductID,
			StyleID:           it.StyleID,
			SKUId:             skuPtr,
			Name:              it.Name,
			VariationID:       it.VariationID,
			Variation:         it.Variation,
			Inventory:         it.Inventory,
			L2Status:          "all_stock",
		})
	}

	allCats := make([]catJSON, 0, len(catOrder))
	for _, id := range catOrder {
		allCats = append(allCats, *catMap[id])
	}

	start := req.Offset
	if start > len(allCats) {
		start = len(allCats)
	}
	end := start + req.Limit
	if end > len(allCats) {
		end = len(allCats)
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"catalogs": allCats[start:end],
	})
}

func (t *MeeshoTwin) handleUpdateStock(w http.ResponseWriter, r *http.Request) {
	if !t.validateMeeshoRequest(w, r, "catalog", true) {
		return
	}
	rawBody, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "read body failed"})
		return
	}

	var req struct {
		Variation struct {
			Inventory   json.RawMessage `json:"inventory"`
			CatalogID   int64           `json:"catalog_id"`
			ProductID   int64           `json:"product_id"`
			VariationID int64           `json:"variation_id"`
		} `json:"variation"`
		SupplierID int64 `json:"supplier_id"`
	}
	if err := json.Unmarshal(rawBody, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON"})
		return
	}

	// STRICT WIRE CHECK: variation.inventory MUST be a JSON string (e.g. "4"), NOT an integer!
	trimmedInv := bytes.TrimSpace(req.Variation.Inventory)
	if len(trimmedInv) < 2 || trimmedInv[0] != '"' {
		writeJSON(w, http.StatusBadRequest, map[string]string{
			"error": "variation.inventory MUST be a JSON string (e.g. \"4\"), not an integer",
		})
		return
	}
	var invStr string
	if err := json.Unmarshal(trimmedInv, &invStr); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "variation.inventory invalid string"})
		return
	}
	invInt, err := strconv.Atoi(invStr)
	if err != nil || invInt < 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "variation.inventory must parse as non-negative integer"})
		return
	}

	t.mu.Lock()
	item, ok := t.catalog[catalogKey(req.Variation.CatalogID, req.Variation.ProductID, req.Variation.VariationID)]
	if ok {
		item.Inventory = invInt
	}
	t.mu.Unlock()

	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "variation not found"})
		return
	}

	t.updateStockCalls.Add(1)
	writeJSON(w, http.StatusOK, map[string]any{
		"data": map[string]any{
			"product_id":   req.Variation.ProductID,
			"variation_id": req.Variation.VariationID,
			"l2_status":    "all_stock",
		},
	})
}

func (t *MeeshoTwin) handleOrders(w http.ResponseWriter, r *http.Request) {
	if !t.validateMeeshoRequest(w, r, "fulfillment", true) {
		return
	}
	var req struct {
		Cursor *string `json:"cursor"`
		Limit  int     `json:"limit"`
		Status int     `json:"status"`
		Type   string  `json:"type"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json"})
		return
	}
	if req.Limit <= 0 {
		req.Limit = 50
	}

	wantTab := strings.ToLower(strings.TrimSpace(req.Type))
	if wantTab == "" {
		if req.Status == 5 {
			wantTab = "cancelled"
		} else {
			wantTab = "pending"
		}
	}

	snap := t.State()
	var filtered []map[string]any
	for _, o := range snap.Orders {
		if o.TabType != wantTab {
			continue
		}
		filtered = append(filtered, map[string]any{
			"shipment_type":     "forward",
			"order_num":         o.OrderNum,
			"sub_order_num":     o.SubOrderNum,
			"created_iso":       o.CreatedISO,
			"updated_iso":       o.UpdatedISO,
			"cancelled_message": o.CancelledMessage,
			"name":              o.Name,
			"quantity":          o.Quantity,
			"variation":         o.Variation,
			"product_sku":       o.ProductSKU,
			"product_id":        o.ProductIDHash,
		})
	}

	offset := 0
	if req.Cursor != nil && *req.Cursor != "" {
		if parsed, err := strconv.Atoi(*req.Cursor); err == nil && parsed >= 0 {
			offset = parsed
		}
	}
	if offset > len(filtered) {
		offset = len(filtered)
	}
	end := offset + req.Limit
	nextCursor := ""
	if end < len(filtered) {
		nextCursor = strconv.Itoa(end)
	} else {
		end = len(filtered)
	}

	page := filtered[offset:end]
	writeJSON(w, http.StatusOK, map[string]any{
		"total_count": len(filtered),
		"cursor":      nextCursor,
		"data": map[string]any{
			"count":     len(page),
			"subOrders": page,
		},
	})
}

func (t *MeeshoTwin) handleReturnClaims(w http.ResponseWriter, r *http.Request) {
	if !t.validateMeeshoRequest(w, r, "fulfillment", true) {
		return
	}
	var req struct {
		ScreenType string `json:"screenType"`
		Size       int    `json:"size"`
		Cursor     *string `json:"cursor"`
		Filters    struct {
			ShipmentStatus string `json:"shipment_status"`
		} `json:"filters"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json"})
		return
	}
	if req.ScreenType != "returns" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "screenType must be returns"})
		return
	}
	if req.Size <= 0 {
		req.Size = 50
	}

	wantStatus := strings.ToLower(strings.TrimSpace(req.Filters.ShipmentStatus))
	snap := t.State()
	var rows []map[string]any
	for _, ret := range snap.Returns {
		st := strings.ToLower(ret.ShipmentStatus)
		match := st == wantStatus || (wantStatus == "delivered" && st == "completed")
		if !match {
			continue
		}
		rows = append(rows, map[string]any{
			"sub_order_num":   ret.SubOrderNum,
			"shipment_status": ret.ShipmentStatus,
			"updated_iso":     ret.UpdatedISO,
			"product": map[string]any{
				"sku":       ret.ProductSKU,
				"variation": ret.Variation,
				"quantity":  ret.Quantity,
			},
		})
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"cursor": "",
		"data": map[string]any{
			"returns": rows,
		},
	})
}

func (t *MeeshoTwin) handleTwinHealth(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "service": "meesho-twin"})
}

func (t *MeeshoTwin) handleTwinState(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, t.State())
}

func (t *MeeshoTwin) handleTwinSeed(w http.ResponseWriter, r *http.Request) {
	var item TwinCatalogItem
	if err := json.NewDecoder(r.Body).Decode(&item); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	t.SeedCatalogItem(item)
	writeJSON(w, http.StatusOK, map[string]string{"status": "seeded"})
}

func (t *MeeshoTwin) handleTwinSpawnOrder(w http.ResponseWriter, r *http.Request) {
	var req struct {
		SKU       string `json:"sku"`
		Variation string `json:"variation"`
		Qty       int    `json:"qty"`
		CreatedAt string `json:"created_at,omitempty"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	ts := time.Now()
	if req.CreatedAt != "" {
		if parsed, err := time.Parse(time.RFC3339, req.CreatedAt); err == nil {
			ts = parsed
		}
	}
	subOrderNum, err := t.SpawnOrder(req.SKU, req.Variation, req.Qty, ts)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"sub_order_num": subOrderNum})
}

func (t *MeeshoTwin) handleTwinCancelOrder(w http.ResponseWriter, r *http.Request) {
	var req struct {
		SubOrderNum string `json:"sub_order_num"`
		RestockTwin bool   `json:"restock_twin"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if err := t.CancelOrder(req.SubOrderNum, req.RestockTwin); err != nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "cancelled"})
}

func (t *MeeshoTwin) handleTwinReturnInTransit(w http.ResponseWriter, r *http.Request) {
	var req struct {
		SubOrderNum string `json:"sub_order_num"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if err := t.MarkReturnInTransit(req.SubOrderNum); err != nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "intransit"})
}

func (t *MeeshoTwin) handleTwinReturnDeliver(w http.ResponseWriter, r *http.Request) {
	var req struct {
		SubOrderNum string `json:"sub_order_num"`
		Status      string `json:"status"`
		RestockTwin bool   `json:"restock_twin"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if err := t.MarkReturnDelivered(req.SubOrderNum, req.Status, req.RestockTwin); err != nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "delivered"})
}

func (t *MeeshoTwin) handleTwinDrift(w http.ResponseWriter, r *http.Request) {
	var req struct {
		CatalogID   int64 `json:"catalog_id"`
		ProductID   int64 `json:"product_id"`
		VariationID int64 `json:"variation_id"`
		Inventory   int   `json:"inventory"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if err := t.SetManualUIStock(req.CatalogID, req.ProductID, req.VariationID, req.Inventory); err != nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "drifted"})
}

func (t *MeeshoTwin) handleTwinOutage(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Mode       string `json:"mode"`
		StatusCode int    `json:"status_code"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	t.SetFailMode(req.Mode, req.StatusCode)
	writeJSON(w, http.StatusOK, map[string]any{"fail_mode": req.Mode, "status_code": req.StatusCode})
}

func (t *MeeshoTwin) handleTwinExpireSession(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Expired bool `json:"expired"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	sid := t.ExpireSession(req.Expired)
	writeJSON(w, http.StatusOK, map[string]any{"expired": req.Expired, "active_session_id": sid})
}

func (t *MeeshoTwin) findCatalogBySKULocked(sku, variation string) *TwinCatalogItem {
	for _, item := range t.catalog {
		skuMatch := (item.SKUId != "" && strings.EqualFold(item.SKUId, sku)) ||
			(item.StyleID != "" && strings.EqualFold(item.StyleID, sku))
		if skuMatch && strings.EqualFold(item.Variation, variation) {
			return item
		}
	}
	return nil
}

func catalogKey(catID, prodID, varID int64) string {
	return fmt.Sprintf("%d:%d:%d", catID, prodID, varID)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
