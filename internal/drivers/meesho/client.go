package meesho

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"slyn-sync/internal/config"
	"slyn-sync/internal/drivers"
	"slyn-sync/internal/ledger"
)

const (
	browserIDHeader     = "NnkgKyAyM2ggKyAxNm9vMDE2b21vbw=="
	chromeUserAgent     = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
	meeshoTimeLayout    = "2006-01-02T15:04:05-0700"
	defaultPageSize     = 50
	maxPaginationRounds = 200
)

type endpointKind int

const (
	endpointContainer endpointKind = iota
	endpointCatalog
	endpointFulfillment
)

// CookieRecord persists one HTTP cookie in COOKIE_FILE (compatible with Playwright cookie JSON).
type CookieRecord struct {
	Name    string  `json:"name"`
	Value   string  `json:"value"`
	Domain  string  `json:"domain,omitempty"`
	Path    string  `json:"path,omitempty"`
	Expires float64 `json:"expires,omitempty"`
}

// Client implements drivers.ChannelDriver for Meesho Supplier Panel.
type Client struct {
	baseURL           string
	supplierID        int64
	identifier        string
	supplierName      string
	cookieFile        string
	pushDelay         time.Duration
	sessionRefreshCmd string
	httpClient        *http.Client

	mu      sync.RWMutex
	cookies map[string]string
}

// NewClient constructs a Meesho Client and loads any persisted cookies from cfg.CookieFile.
func NewClient(cfg config.Config) *Client {
	refreshCmd := cfg.SessionRefreshCmd
	if refreshCmd == "" {
		refreshCmd = cfg.MeeshoRefreshCmd
	}
	c := &Client{
		baseURL:           strings.TrimRight(cfg.MeeshoBaseURL, "/"),
		supplierID:        cfg.MeeshoSupplierID,
		identifier:        cfg.MeeshoIdentifier,
		supplierName:      cfg.MeeshoSupplierName,
		cookieFile:        cfg.CookieFile,
		pushDelay:         time.Duration(cfg.MeeshoPushDelayMs) * time.Millisecond,
		sessionRefreshCmd: refreshCmd,
		httpClient:        &http.Client{Timeout: 20 * time.Second},
		cookies:           make(map[string]string),
	}
	_ = c.loadCookiesFromFile()
	return c
}

func (c *Client) Name() string {
	return ledger.ChannelMeesho
}

// ReloadCookiesFromHeader parses a raw Cookie header string, stores it in memory, and persists to COOKIE_FILE.
func (c *Client) ReloadCookiesFromHeader(rawHeader string) error {
	parsed := make(map[string]string)
	for _, part := range strings.Split(rawHeader, ";") {
		kv := strings.SplitN(strings.TrimSpace(part), "=", 2)
		if len(kv) != 2 {
			continue
		}
		name := strings.TrimSpace(kv[0])
		val := strings.TrimSpace(kv[1])
		if name != "" {
			parsed[name] = val
		}
	}
	if len(parsed) == 0 {
		return errors.New("no valid cookies found in cookie header")
	}
	c.mu.Lock()
	for k, v := range parsed {
		c.cookies[k] = v
	}
	c.mu.Unlock()
	return c.saveCookiesToFile()
}

// ReloadCookiesFromJSON parses a JSON cookie array ([{"name":"...","value":"..."}]), stores it, and persists to COOKIE_FILE.
func (c *Client) ReloadCookiesFromJSON(raw []byte) error {
	var records []CookieRecord
	if err := json.Unmarshal(raw, &records); err != nil {
		return fmt.Errorf("decode cookie json: %w", err)
	}
	if len(records) == 0 {
		return errors.New("empty cookie array")
	}
	c.mu.Lock()
	for _, r := range records {
		if strings.TrimSpace(r.Name) != "" {
			c.cookies[strings.TrimSpace(r.Name)] = r.Value
		}
	}
	c.mu.Unlock()
	return c.saveCookiesToFile()
}

// Login authenticates via /api/container/user/v2-login and captures Set-Cookie headers.
func (c *Client) Login(ctx context.Context, email, password, instance string) error {
	if instance == "" {
		instance = "slynsyncinstance00001"
	}
	payload := map[string]string{
		"email":     email,
		"password":  password,
		"device_id": email,
		"instance":  instance,
	}
	_, status, err := c.doJSON(ctx, endpointContainer, "/api/container/user/v2-login", "/panel/v3/new/root/login", payload, false)
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return fmt.Errorf("meesho login failed with status %d", status)
	}
	return c.saveCookiesToFile()
}

// CheckSession calls POST /api/container/supplier/fetch-registration-status and validates decodedToken.valid == 1.
// If fetch-registration-status does not confirm a dashboard session, it also checks a lightweight
// fetchAllStockV2Catalogs (limit=1, offset=0) probe and surfaces exact HTTP status + body snippet on failure.
func (c *Client) CheckSession(ctx context.Context) (bool, error) {
	body, status, err := c.doJSON(ctx, endpointContainer, "/api/container/supplier/fetch-registration-status", "/panel/v3/new/root/login", []any{}, true)
	if err != nil {
		return false, err
	}
	if status == http.StatusOK {
		var resp struct {
			DecodedToken struct {
				Valid int `json:"valid"`
			} `json:"decodedToken"`
		}
		if err := json.Unmarshal(body, &resp); err == nil && resp.DecodedToken.Valid == 1 {
			return true, nil
		}
	}

	// Fallback probe: verify dashboard session via lightweight fetchAllStockV2Catalogs (limit=1, offset=0).
	catReferer := fmt.Sprintf("%s/panel/v3/new/services/%s/inventory", c.baseURL, c.identifier)
	catReq := map[string]any{
		"limit":                1,
		"offset":               0,
		"old_category_id":      []any{},
		"sort_by":              "ORDERS_PER_DAY",
		"fetch_price_reco":     false,
		"fetch_transfer_price": true,
		"is_hasp_seller":       false,
		"supplier_id":          c.supplierID,
		"gst_type":             "GSTIN",
	}
	catBody, catStatus, catErr := c.doJSON(ctx, endpointCatalog, "/api/services/catalogManagement/fetchAllStockV2Catalogs", catReferer, catReq, false)
	if catErr == nil && catStatus == http.StatusOK {
		return true, nil
	}

	// Surface exact HTTP status and truncated response snippet for immediate diagnostics.
	if status == http.StatusUnauthorized || status == http.StatusForbidden {
		return false, fmt.Errorf("%w: fetch-registration-status status=%d body=%q (catalog fallback status=%d body=%q)",
			drivers.ErrUnauthorized, status, truncateBody(body, 240), catStatus, truncateBody(catBody, 240))
	}
	if status != http.StatusOK {
		return false, fmt.Errorf("fetch-registration-status status=%d body=%q (catalog fallback status=%d body=%q)",
			status, truncateBody(body, 240), catStatus, truncateBody(catBody, 240))
	}
	return false, fmt.Errorf("fetch-registration-status decodedToken.valid!=1 status=%d body=%q (catalog fallback status=%d body=%q)",
		status, truncateBody(body, 240), catStatus, truncateBody(catBody, 240))
}

func truncateBody(b []byte, max int) string {
	s := strings.TrimSpace(string(b))
	if len(s) <= max {
		return s
	}
	return s[:max] + "..."
}

// FetchLiveCatalog paginates POST /api/services/catalogManagement/fetchAllStockV2Catalogs until len(catalogs) < limit.
func (c *Client) FetchLiveCatalog(ctx context.Context) ([]drivers.CatalogVariation, error) {
	referer := fmt.Sprintf("%s/panel/v3/new/services/%s/inventory", c.baseURL, c.identifier)
	offset := 0
	var out []drivers.CatalogVariation

	for round := 0; round < maxPaginationRounds; round++ {
		reqBody := map[string]any{
			"limit":               defaultPageSize,
			"offset":              offset,
			"old_category_id":     []any{},
			"sort_by":             "ORDERS_PER_DAY",
			"fetch_price_reco":    false,
			"fetch_transfer_price": true,
			"is_hasp_seller":      false,
			"supplier_id":         c.supplierID,
			"gst_type":            "GSTIN",
		}
		body, status, err := c.doJSON(ctx, endpointCatalog, "/api/services/catalogManagement/fetchAllStockV2Catalogs", referer, reqBody, true)
		if err != nil {
			return nil, err
		}
		if status == http.StatusUnauthorized || status == http.StatusForbidden {
			return nil, fmt.Errorf("%w: fetchAllStockV2Catalogs status=%d body=%q", drivers.ErrUnauthorized, status, truncateBody(body, 200))
		}
		if status != http.StatusOK {
			return nil, fmt.Errorf("fetchAllStockV2Catalogs returned HTTP %d: %s", status, truncateBody(body, 200))
		}

		var resp struct {
			Catalogs []struct {
				ID       int64  `json:"id"`
				Category string `json:"category"`
				Name     string `json:"name"`
				Products []struct {
					ID          int64   `json:"id"`
					StyleID     string  `json:"style_id"`
					SKUId       *string `json:"sku_id"`
					Name        string  `json:"name"`
					VariationID int64   `json:"variation_id"`
					Variation   string  `json:"variation"`
					Inventory   int     `json:"inventory"`
					L2Status    string  `json:"l2_status"`
				} `json:"products"`
			} `json:"catalogs"`
		}
		if err := json.Unmarshal(body, &resp); err != nil {
			return nil, fmt.Errorf("decode fetchAllStockV2Catalogs: %w", err)
		}

		for _, cat := range resp.Catalogs {
			for _, p := range cat.Products {
				skuID := ""
				if p.SKUId != nil {
					skuID = *p.SKUId
				}
				out = append(out, drivers.CatalogVariation{
					CatalogID:   cat.ID,
					ProductID:   p.ID,
					VariationID: p.VariationID,
					StyleID:     p.StyleID,
					SKUId:       skuID,
					Name:        p.Name,
					Variation:   p.Variation,
					Inventory:   p.Inventory,
					L2Status:    p.L2Status,
				})
			}
		}

		if len(resp.Catalogs) < defaultPageSize {
			break
		}
		offset += defaultPageSize
	}

	return out, nil
}

// BuildUpdateStockPayload builds the exact JSON payload where variation.inventory is serialized as a string.
func BuildUpdateStockPayload(supplierID, catalogID, productID, variationID int64, inventory int) ([]byte, error) {
	if inventory < 0 {
		inventory = 0
	}
	payload := struct {
		Variation struct {
			Inventory   string `json:"inventory"`
			CatalogID   int64  `json:"catalog_id"`
			ProductID   int64  `json:"product_id"`
			VariationID int64  `json:"variation_id"`
		} `json:"variation"`
		SupplierID int64 `json:"supplier_id"`
	}{
		SupplierID: supplierID,
	}
	payload.Variation.Inventory = strconv.Itoa(inventory)
	payload.Variation.CatalogID = catalogID
	payload.Variation.ProductID = productID
	payload.Variation.VariationID = variationID
	return json.Marshal(payload)
}

// PushStock sends POST /api/services/catalogManagement/updateStock for one variation and applies push pacing.
func (c *Client) PushStock(ctx context.Context, req drivers.StockPushRequest) error {
	rawPayload, err := BuildUpdateStockPayload(c.supplierID, req.CatalogID, req.ExternalProductID, req.ExternalVariationID, req.Inventory)
	if err != nil {
		return err
	}
	referer := fmt.Sprintf("%s/panel/v3/new/services/%s/inventory", c.baseURL, c.identifier)
	body, status, err := c.doRawJSON(ctx, endpointCatalog, "/api/services/catalogManagement/updateStock", referer, rawPayload, true)
	if err != nil {
		return err
	}
	if status == http.StatusUnauthorized || status == http.StatusForbidden {
		return fmt.Errorf("%w: updateStock status=%d body=%q", drivers.ErrUnauthorized, status, truncateBody(body, 200))
	}
	if status != http.StatusOK {
		return fmt.Errorf("updateStock returned HTTP %d: %s", status, truncateBody(body, 200))
	}
	if c.pushDelay > 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(c.pushDelay):
		}
	}
	return nil
}

// PollOrders paginates POST /api/fulfillment/orders for status=1/pending or status=5/cancelled.
func (c *Client) PollOrders(ctx context.Context, status int, orderType string) ([]drivers.ChannelOrder, error) {
	referer := fmt.Sprintf("%s/panel/v3/new/fulfillment/%s/orders/%s", c.baseURL, c.identifier, orderType)
	var cursor *string
	var out []drivers.ChannelOrder

	normStatus := ledger.StatusPlaced
	if status == 5 || strings.EqualFold(orderType, "cancelled") {
		normStatus = ledger.StatusCancelled
	}

	for round := 0; round < maxPaginationRounds; round++ {
		reqBody := map[string]any{
			"enable_hold": true,
			"supplier_details": map[string]any{
				"id":         c.supplierID,
				"identifier": c.identifier,
				"name":       c.supplierName,
			},
			"cursor":                    cursor,
			"limit":                     defaultPageSize,
			"status":                    status,
			"type":                      orderType,
			"identifier":                c.identifier,
			"child_supplier_identifier": nil,
			"child_supplier_id":         nil,
		}
		body, httpStatus, err := c.doJSON(ctx, endpointFulfillment, "/api/fulfillment/orders", referer, reqBody, true)
		if err != nil {
			return nil, err
		}
		if httpStatus == http.StatusUnauthorized || httpStatus == http.StatusForbidden {
			return nil, fmt.Errorf("%w: fulfillment/orders status=%d body=%q", drivers.ErrUnauthorized, httpStatus, truncateBody(body, 200))
		}
		if httpStatus != http.StatusOK {
			return nil, fmt.Errorf("fulfillment/orders returned HTTP %d: %s", httpStatus, truncateBody(body, 200))
		}

		var resp struct {
			TotalCount int    `json:"total_count"`
			Cursor     string `json:"cursor"`
			Data       struct {
				Count     int `json:"count"`
				SubOrders []struct {
					ShipmentType     string `json:"shipment_type"`
					OrderNum         string `json:"order_num"`
					SubOrderNum      string `json:"sub_order_num"`
					CreatedISO       string `json:"created_iso"`
					UpdatedISO       string `json:"updated_iso"`
					CancelledMessage string `json:"cancelled_message"`
					Name             string `json:"name"`
					Quantity         int    `json:"quantity"`
					Variation        string `json:"variation"`
					ProductSKU       string `json:"product_sku"`
					ProductID        string `json:"product_id"`
				} `json:"subOrders"`
			} `json:"data"`
		}
		if err := json.Unmarshal(body, &resp); err != nil {
			return nil, fmt.Errorf("decode fulfillment/orders: %w", err)
		}

		for _, sub := range resp.Data.SubOrders {
			createdMs := parseMeeshoTimestamp(sub.CreatedISO)
			updatedMs := createdMs
			if sub.UpdatedISO != "" {
				if parsed := parseMeeshoTimestamp(sub.UpdatedISO); parsed > 0 {
					updatedMs = parsed
				}
			}
			qty := sub.Quantity
			if qty <= 0 {
				qty = 1
			}
			out = append(out, drivers.ChannelOrder{
				OrderNum:        sub.OrderNum,
				SubOrderNum:     sub.SubOrderNum,
				ProductSKU:      sub.ProductSKU,
				Variation:       sub.Variation,
				Quantity:        qty,
				Status:          normStatus,
				OrderCreatedAt:  createdMs,
				StatusUpdatedAt: updatedMs,
			})
		}

		if len(resp.Data.SubOrders) < defaultPageSize || strings.TrimSpace(resp.Cursor) == "" {
			break
		}
		next := resp.Cursor
		cursor = &next
	}

	return out, nil
}

// PollReturns polls POST /api/fulfillment/returnRto/fetchReturnClaims with screenType="returns" only.
func (c *Client) PollReturns(ctx context.Context, shipmentStatus string) ([]drivers.ChannelReturn, error) {
	status := strings.TrimSpace(strings.ToLower(shipmentStatus))
	referer := fmt.Sprintf("%s/panel/v3/new/fulfillment/%s/returns/returnTracking-%s", c.baseURL, c.identifier, status)
	var cursor *string
	var pagePointer *string
	var out []drivers.ChannelReturn

	for round := 0; round < maxPaginationRounds; round++ {
		reqBody := map[string]any{
			"screenType":   "returns",
			"size":         defaultPageSize,
			"page_pointer": pagePointer,
			"cursor":       cursor,
			"filter_cursor": nil,
			"filters": map[string]any{
				"shipment_status": status,
			},
			"supplier_details": map[string]any{
				"identifier": c.identifier,
				"id":         c.supplierID,
			},
			"identifier":                c.identifier,
			"child_supplier_identifier": nil,
			"child_supplier_id":         nil,
		}
		body, httpStatus, err := c.doJSON(ctx, endpointFulfillment, "/api/fulfillment/returnRto/fetchReturnClaims", referer, reqBody, true)
		if err != nil {
			return nil, err
		}
		if httpStatus == http.StatusUnauthorized || httpStatus == http.StatusForbidden {
			return nil, fmt.Errorf("%w: fetchReturnClaims status=%d body=%q", drivers.ErrUnauthorized, httpStatus, truncateBody(body, 200))
		}
		if httpStatus == http.StatusBadRequest && strings.Contains(string(body), "Incorrect Shipment status") {
			// Skip unrecognized return status bucket rather than failing the whole PollReturns call.
			return out, nil
		}
		if httpStatus != http.StatusOK {
			return nil, fmt.Errorf("fetchReturnClaims returned HTTP %d: %s", httpStatus, truncateBody(body, 200))
		}

		parsed, nextCursor, nextPointer, rawCount, err := decodeReturnsPayload(body, status)
		if err != nil {
			return nil, err
		}
		out = append(out, parsed...)

		if rawCount < defaultPageSize || (strings.TrimSpace(nextCursor) == "" && strings.TrimSpace(nextPointer) == "") {
			break
		}
		if strings.TrimSpace(nextCursor) != "" {
			nc := nextCursor
			cursor = &nc
		}
		if strings.TrimSpace(nextPointer) != "" {
			np := nextPointer
			pagePointer = &np
		}
	}

	return out, nil
}

type returnItemRaw struct {
	SubOrderNum     string `json:"sub_order_num"`
	SKU             string `json:"sku"`
	ProductSKU      string `json:"product_sku"`
	Variation       string `json:"variation"`
	Quantity        int    `json:"quantity"`
	ShipmentStatus  string `json:"shipment_status"`
	Status          string `json:"status"`
	DeliveredDate   string `json:"delivered_date"`
	UpdatedISO      string `json:"updated_iso"`
	UpdatedAt       string `json:"updated_at"`
	CreatedISO      string `json:"created_iso"`
	CreatedAt       string `json:"created_at"`
	ReturnCreatedAt string `json:"return_created_at"`
	Product         *struct {
		SKU        string `json:"sku"`
		ProductSKU string `json:"product_sku"`
		Variation  string `json:"variation"`
		Quantity   int    `json:"quantity"`
	} `json:"product"`
}

func decodeReturnsPayload(body []byte, requestedStatus string) ([]drivers.ChannelReturn, string, string, int, error) {
	var envelope struct {
		Cursor      string          `json:"cursor"`
		PagePointer string          `json:"page_pointer"`
		Returns     []returnItemRaw `json:"returns"`
		Results     []returnItemRaw `json:"results"`
		Data        json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		return nil, "", "", 0, fmt.Errorf("decode fetchReturnClaims: %w", err)
	}

	var rows []returnItemRaw
	nextCursor := envelope.Cursor
	nextPointer := envelope.PagePointer

	trimmedData := bytes.TrimSpace(envelope.Data)
	if len(trimmedData) > 0 && trimmedData[0] == '[' {
		if err := json.Unmarshal(trimmedData, &rows); err != nil {
			return nil, "", "", 0, fmt.Errorf("decode fetchReturnClaims data array: %w", err)
		}
	} else if len(trimmedData) > 0 && trimmedData[0] == '{' {
		var dataObj struct {
			Cursor      string          `json:"cursor"`
			PagePointer string          `json:"page_pointer"`
			Returns     []returnItemRaw `json:"returns"`
			SubOrders   []returnItemRaw `json:"subOrders"`
			Results     []returnItemRaw `json:"results"`
			Items       []returnItemRaw `json:"items"`
		}
		if err := json.Unmarshal(trimmedData, &dataObj); err != nil {
			return nil, "", "", 0, fmt.Errorf("decode fetchReturnClaims data object: %w", err)
		}
		switch {
		case len(dataObj.Returns) > 0:
			rows = dataObj.Returns
		case len(dataObj.SubOrders) > 0:
			rows = dataObj.SubOrders
		case len(dataObj.Results) > 0:
			rows = dataObj.Results
		case len(dataObj.Items) > 0:
			rows = dataObj.Items
		}
		if nextCursor == "" {
			nextCursor = dataObj.Cursor
		}
		if nextPointer == "" {
			nextPointer = dataObj.PagePointer
		}
	}

	if len(rows) == 0 {
		switch {
		case len(envelope.Returns) > 0:
			rows = envelope.Returns
		case len(envelope.Results) > 0:
			rows = envelope.Results
		}
	}

	out := make([]drivers.ChannelReturn, 0, len(rows))
	for _, r := range rows {
		sku := firstNonEmpty(r.ProductSKU, r.SKU)
		variation := r.Variation
		qty := r.Quantity
		if r.Product != nil {
			sku = firstNonEmpty(r.Product.ProductSKU, r.Product.SKU, sku)
			variation = firstNonEmpty(r.Product.Variation, variation)
			if r.Product.Quantity > 0 {
				qty = r.Product.Quantity
			}
		}
		if qty <= 0 {
			qty = 1
		}

		rawStatus := strings.ToLower(strings.TrimSpace(firstNonEmpty(r.ShipmentStatus, r.Status, requestedStatus)))
		normStatus := ledger.StatusReturnInTransit
		if rawStatus == "delivered" || rawStatus == "completed" {
			normStatus = ledger.StatusReturnDelivered
		} else if rawStatus == "intransit" || rawStatus == "in_transit" {
			normStatus = ledger.StatusReturnInTransit
		} else if strings.EqualFold(requestedStatus, "delivered") {
			normStatus = ledger.StatusReturnDelivered
		}

		ts := parseMeeshoTimestamp(firstNonEmpty(
			r.DeliveredDate,
			r.UpdatedISO,
			r.UpdatedAt,
			r.CreatedISO,
			r.CreatedAt,
			r.ReturnCreatedAt,
		))
		if ts == 0 {
			ts = time.Now().UnixMilli()
		}
		out = append(out, drivers.ChannelReturn{
			SubOrderNum:     r.SubOrderNum,
			ProductSKU:      sku,
			Variation:       variation,
			Quantity:        qty,
			Status:          normStatus,
			StatusUpdatedAt: ts,
		})
	}

	return out, nextCursor, nextPointer, len(rows), nil
}

func (c *Client) doJSON(ctx context.Context, kind endpointKind, path, refererPath string, payload any, allowRefresh bool) ([]byte, int, error) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, 0, err
	}
	return c.doRawJSON(ctx, kind, path, refererPath, raw, allowRefresh)
}

func (c *Client) doRawJSON(ctx context.Context, kind endpointKind, path, refererPath string, rawPayload []byte, allowRefresh bool) ([]byte, int, error) {
	body, status, err := c.sendOnce(ctx, kind, path, refererPath, rawPayload)
	if err != nil {
		return nil, 0, err
	}
	if (status == http.StatusUnauthorized || status == http.StatusForbidden) && allowRefresh && c.sessionRefreshCmd != "" {
		if refreshErr := c.runSessionRefresh(ctx); refreshErr == nil {
			_ = c.loadCookiesFromFile()
			return c.sendOnce(ctx, kind, path, refererPath, rawPayload)
		}
	}
	return body, status, nil
}

func (c *Client) sendOnce(ctx context.Context, kind endpointKind, path, refererPath string, rawPayload []byte) ([]byte, int, error) {
	reqCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()

	targetURL := c.baseURL + path
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, targetURL, bytes.NewReader(rawPayload))
	if err != nil {
		return nil, 0, err
	}

	req.Header.Set("user-agent", chromeUserAgent)
	req.Header.Set("accept", "application/json, text/plain, */*")
	req.Header.Set("accept-language", "en-US,en;q=0.9,en-IN;q=0.8")
	req.Header.Set("browser-id", browserIDHeader)
	req.Header.Set("client-type", "d-web")
	req.Header.Set("origin", "https://supplier.meesho.com")

	if refererPath != "" {
		if strings.HasPrefix(refererPath, "http://") || strings.HasPrefix(refererPath, "https://") {
			req.Header.Set("referer", refererPath)
		} else {
			req.Header.Set("referer", c.baseURL+refererPath)
		}
	}

	switch kind {
	case endpointContainer:
		id := c.identifier
		if id == "" {
			id = "login"
		}
		req.Header.Set("identifier", id)
		req.Header.Set("client-package-version", "1.2.0")
		req.Header.Set("content-type", "application/json;charset=UTF-8")
	case endpointCatalog:
		req.Header.Set("identifier", c.identifier)
		req.Header.Set("client-version", "v1")
		req.Header.Set("content-type", "application/json;charset=UTF-8")
	case endpointFulfillment:
		req.Header.Set("identifier", c.identifier)
		req.Header.Set("client-package-version", "1.0.9")
		req.Header.Set("content-type", "application/json")
	}

	if cookieHeader := c.buildCookieHeader(); cookieHeader != "" {
		req.Header.Set("cookie", cookieHeader)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()

	c.captureSetCookies(resp.Cookies())

	respBytes, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return nil, resp.StatusCode, err
	}
	return respBytes, resp.StatusCode, nil
}

// RefreshSession runs the configured Playwright refresh command and reloads cookies from disk.
func (c *Client) RefreshSession(ctx context.Context) error {
	if err := c.runSessionRefresh(ctx); err != nil {
		return err
	}
	return c.loadCookiesFromFile()
}

func (c *Client) runSessionRefresh(ctx context.Context) error {
	if c.sessionRefreshCmd == "" {
		return errors.New("no SESSION_REFRESH_CMD configured")
	}
	out, err := runShellCommand(ctx, c.sessionRefreshCmd)
	if err != nil {
		return fmt.Errorf("session refresh command failed: %w (%s)", err, strings.TrimSpace(string(out)))
	}
	return nil
}

func (c *Client) captureSetCookies(cookies []*http.Cookie) {
	if len(cookies) == 0 {
		return
	}
	c.mu.Lock()
	for _, ck := range cookies {
		if ck.Name != "" {
			c.cookies[ck.Name] = ck.Value
		}
	}
	c.mu.Unlock()
}

func (c *Client) buildCookieHeader() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if len(c.cookies) == 0 {
		return ""
	}
	parts := make([]string, 0, len(c.cookies))
	for k, v := range c.cookies {
		parts = append(parts, k+"="+v)
	}
	return strings.Join(parts, "; ")
}

func (c *Client) loadCookiesFromFile() error {
	if c.cookieFile == "" {
		return nil
	}
	data, err := os.ReadFile(c.cookieFile)
	if err != nil {
		return err
	}
	var records []CookieRecord
	if err := json.Unmarshal(data, &records); err != nil {
		return err
	}
	c.mu.Lock()
	for _, r := range records {
		if strings.TrimSpace(r.Name) != "" {
			// Normalize leading dot on Playwright cookie domains (.meesho.com -> meesho.com)
			_ = strings.TrimPrefix(strings.TrimSpace(r.Domain), ".")
			c.cookies[strings.TrimSpace(r.Name)] = r.Value
		}
	}
	c.mu.Unlock()
	return nil
}

func (c *Client) saveCookiesToFile() error {
	if c.cookieFile == "" {
		return nil
	}
	dir := filepath.Dir(c.cookieFile)
	if dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	c.mu.RLock()
	records := make([]CookieRecord, 0, len(c.cookies))
	for k, v := range c.cookies {
		records = append(records, CookieRecord{Name: k, Value: v})
	}
	c.mu.RUnlock()

	raw, err := json.MarshalIndent(records, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(c.cookieFile, raw, 0o600)
}

func parseMeeshoTimestamp(raw string) int64 {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0
	}
	if t, err := time.Parse(meeshoTimeLayout, s); err == nil {
		return t.UnixMilli()
	}
	if t, err := time.Parse(time.RFC3339, s); err == nil {
		return t.UnixMilli()
	}
	return 0
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}
