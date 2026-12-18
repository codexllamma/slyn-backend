package flipkart

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"slyn-sync/internal/config"
	"slyn-sync/internal/drivers"
	"slyn-sync/internal/ledger"
)

const (
	CSRFCookieName = "XyZ7pQ9rS2T1uV8wA3bC6dE4fG0h"

	flipkartOrigin  = "https://seller.flipkart.com"
	flipkartReferer = "https://seller.flipkart.com/index.html"
	kolkataLayout   = "2006-01-02T15:04:05"
)

var kolkataLoc = func() *time.Location {
	loc, err := time.LoadLocation("Asia/Kolkata")
	if err != nil {
		return time.FixedZone("IST", 5*3600+30*60)
	}
	return loc
}()

// CookieRecord persists one HTTP cookie in FLIPKART_COOKIE_FILE.
type CookieRecord struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

// BatchPushError lists per-SKU failures from updateListingsInventoryViaSigs.
type BatchPushError struct {
	Failed map[string]string
}

func (e *BatchPushError) Error() string {
	skus := make([]string, 0, len(e.Failed))
	for k := range e.Failed {
		skus = append(skus, k)
	}
	sort.Strings(skus)
	parts := make([]string, 0, len(skus))
	for _, k := range skus {
		parts = append(parts, fmt.Sprintf("%s=%s", k, e.Failed[k]))
	}
	return "flipkart batch stock update failed: " + strings.Join(parts, ", ")
}

// Client implements drivers.ChannelDriver, drivers.SessionManager, and drivers.BatchStockPusher for Flipkart Seller Hub.
type Client struct {
	baseURL    string
	baseParsed *url.URL
	sellerID   string
	cookieFile string
	refreshCmd string
	httpClient *http.Client
	jar        http.CookieJar

	mu         sync.RWMutex
	cookies    map[string]string
	locationID string
}

// NewClient constructs a live Flipkart Seller Hub client and loads any persisted cookies.
func NewClient(cfg config.Config) *Client {
	base := strings.TrimRight(cfg.FlipkartBaseURL, "/")
	if base == "" {
		base = flipkartOrigin
	}
	parsed, err := url.Parse(base)
	if err != nil {
		parsed, _ = url.Parse(flipkartOrigin)
	}
	jar, _ := cookiejar.New(nil)
	c := &Client{
		baseURL:    base,
		baseParsed: parsed,
		sellerID:   strings.TrimSpace(cfg.FlipkartSellerID),
		cookieFile: cfg.FlipkartCookieFile,
		refreshCmd: strings.TrimSpace(cfg.FlipkartRefreshCmd),
		jar:        jar,
		httpClient: &http.Client{
			Timeout: 20 * time.Second,
			Jar:     jar,
		},
		cookies:    make(map[string]string),
		locationID: strings.TrimSpace(cfg.FlipkartLocationID),
	}
	_ = c.loadCookiesFromFile()
	return c
}

func (c *Client) Name() string {
	return ledger.ChannelFlipkart
}

// SellerID returns the configured Flipkart seller ID.
func (c *Client) SellerID() string {
	return c.sellerID
}

// LocationID returns the discovered (or fallback configured) NON_FBF location ID.
func (c *Client) LocationID() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.locationID
}

// BaseURL returns the configured Flipkart base URL.
func (c *Client) BaseURL() string {
	return c.baseURL
}

// CSRFToken returns the current XyZ7pQ9rS2T1uV8wA3bC6dE4fG0h cookie value from the jar.
func (c *Client) CSRFToken() string {
	for _, ck := range c.jar.Cookies(c.baseParsed) {
		if ck.Name == CSRFCookieName && strings.TrimSpace(ck.Value) != "" {
			return strings.TrimSpace(ck.Value)
		}
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	return strings.TrimSpace(c.cookies[CSRFCookieName])
}

// ReloadCookiesFromHeader parses a raw Cookie header string, updates the jar, and persists to disk.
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
	c.setCookies(parsed)
	return c.saveCookiesToFile()
}

// ReloadCookiesFromJSON parses a JSON cookie array, updates the jar, and persists to disk.
func (c *Client) ReloadCookiesFromJSON(raw []byte) error {
	var records []CookieRecord
	if err := json.Unmarshal(raw, &records); err != nil {
		return fmt.Errorf("decode flipkart cookie json: %w", err)
	}
	if len(records) == 0 {
		return errors.New("empty cookie array")
	}
	parsed := make(map[string]string, len(records))
	for _, r := range records {
		if strings.TrimSpace(r.Name) != "" {
			parsed[strings.TrimSpace(r.Name)] = r.Value
		}
	}
	c.setCookies(parsed)
	return c.saveCookiesToFile()
}

// RefreshSession runs FLIPKART_REFRESH_CMD and reloads cookies from FLIPKART_COOKIE_FILE.
func (c *Client) RefreshSession(ctx context.Context) error {
	if c.refreshCmd == "" {
		return errors.New("no FLIPKART_REFRESH_CMD configured")
	}
	out, err := runShellCommand(ctx, c.refreshCmd)
	if err != nil {
		return fmt.Errorf("flipkart session refresh command failed: %w (%s)", err, strings.TrimSpace(string(out)))
	}
	return c.loadCookiesFromFile()
}

func (c *Client) setCookies(vals map[string]string) {
	c.mu.Lock()
	httpCookies := make([]*http.Cookie, 0, len(vals))
	for k, v := range vals {
		c.cookies[k] = v
		httpCookies = append(httpCookies, &http.Cookie{
			Name:  k,
			Value: v,
			Path:  "/",
		})
	}
	c.mu.Unlock()
	if len(httpCookies) > 0 {
		c.jar.SetCookies(c.baseParsed, httpCookies)
	}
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
	_ = c.saveCookiesToFile()
}

func (c *Client) loadCookiesFromFile() error {
	if c.cookieFile == "" {
		return nil
	}
	raw, err := os.ReadFile(c.cookieFile)
	if err != nil {
		return err
	}
	return c.ReloadCookiesFromJSON(raw)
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
	sort.Slice(records, func(i, j int) bool { return records[i].Name < records[j].Name })

	raw, err := json.MarshalIndent(records, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(c.cookieFile, raw, 0o600)
}

// doRequest injects CSRF token headers (REST or GraphQL), executes the request, flushes Set-Cookie to disk,
// and returns drivers.ErrSessionExpired on 401/403 or missing CSRF cookie.
func (c *Client) doRequest(ctx context.Context, method, path string, body []byte, isGraphQL bool, extraHeaders map[string]string) ([]byte, int, error) {
	csrf := c.CSRFToken()
	if csrf == "" {
		return nil, http.StatusUnauthorized, fmt.Errorf("%w: missing %s cookie", drivers.ErrSessionExpired, CSRFCookieName)
	}

	reqCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()

	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(reqCtx, method, c.baseURL+path, reader)
	if err != nil {
		return nil, 0, err
	}

	req.Header.Set("Accept", "*/*")
	req.Header.Set("Origin", flipkartOrigin)
	req.Header.Set("Referer", flipkartReferer)
	if isGraphQL {
		req.Header.Set("content-type", "application/json")
		req.Header.Set("fk-csrf-token", csrf)
		req.Header.Set("x-internal-env-type", "WEB")
		req.Header.Set("x-requested-with", "XMLHttpRequest")
		if loc := c.LocationID(); loc != "" {
			req.Header.Set("x-location-id", loc)
		}
	} else {
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		req.Header.Set("FK-CSRF-TOKEN", csrf)
	}
	for k, v := range extraHeaders {
		req.Header.Set(k, v)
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
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return respBytes, resp.StatusCode, fmt.Errorf("%w: flipkart %s HTTP %d body=%q", drivers.ErrSessionExpired, path, resp.StatusCode, truncateBody(respBytes, 200))
	}
	if isLoginRedirectHTML(resp.StatusCode, resp.Header.Get("Content-Type"), respBytes) {
		return respBytes, resp.StatusCode, fmt.Errorf("%w: flipkart login HTML redirect (HTTP %d) body=%q", drivers.ErrSessionExpired, resp.StatusCode, truncateBody(respBytes, 200))
	}
	return respBytes, resp.StatusCode, nil
}

func truncateBody(b []byte, max int) string {
	s := strings.TrimSpace(string(b))
	if len(s) <= max {
		return s
	}
	return s[:max] + "..."
}

// isLoginRedirectHTML only classifies HTTP 200/302 text/html responses containing login/signin
// markers as expired sessions. HTTP 404 (even with an HTML error page) is never treated as expired.
func isLoginRedirectHTML(status int, contentType string, body []byte) bool {
	if status != http.StatusOK && status != http.StatusFound {
		return false
	}
	if !strings.Contains(strings.ToLower(contentType), "text/html") {
		return false
	}
	lower := strings.ToLower(string(body))
	return strings.Contains(lower, "login") ||
		strings.Contains(lower, "signin") ||
		strings.Contains(lower, "sign in") ||
		strings.Contains(lower, "sign-in")
}

// CheckSession validates the Flipkart session by calling the authenticated listings endpoint
// (limit 1) and caches locationId from the returned listing if FLIPKART_LOCATION_ID is not set.
func (c *Client) CheckSession(ctx context.Context) (bool, error) {
	items, err := c.fetchListings(ctx, 1)
	if err != nil {
		return false, err
	}
	if c.LocationID() == "" {
		c.cacheLocationFromCatalog(items)
	}
	return true, nil
}

func (c *Client) cacheLocationFromCatalog(items []drivers.CatalogVariation) {
	for _, it := range items {
		if loc := strings.TrimSpace(it.LocationID); loc != "" {
			c.mu.Lock()
			if c.locationID == "" {
				c.locationID = loc
			}
			c.mu.Unlock()
			return
		}
	}
}

// FetchLiveCatalog fetches active NON_FBF listings and live stock from Flipkart Seller Hub.
func (c *Client) FetchLiveCatalog(ctx context.Context) ([]drivers.CatalogVariation, error) {
	return c.fetchListings(ctx, 0)
}

func (c *Client) fetchListings(ctx context.Context, limit int) ([]drivers.CatalogVariation, error) {
	locID := c.LocationID()
	batchSize := 50
	if limit > 0 && limit < batchSize {
		batchSize = limit
	}

	type rawListing struct {
		SKUId               string `json:"sku_id"`
		SellerSKU           string `json:"sellerSkuId"`
		SKU                 string `json:"sku"`
		FSN                 string `json:"fsn"`
		ProductID           string `json:"product_id"`
		ListingID           string `json:"listing_id"`
		ListingID2          string `json:"listingId"`
		ServiceProfile      string `json:"service_profile"`
		LocationID          string `json:"location_id"`
		LocationID2         string `json:"locationId"`
		Title               string `json:"title"`
		Name                string `json:"name"`
		VerticalDisplayName string `json:"vertical_display_name"`
	}

	var allRaw []rawListing
	for batchNo := 0; ; batchNo++ {
		reqPayload := map[string]any{
			"search_text": "",
			"search_filters": map[string]any{
				"internal_state": "ACTIVE",
			},
			"column": map[string]any{
				"sort": map[string]any{
					"column_name": "demand_weight",
					"sort_by":     "DESC",
				},
				"pagination": map[string]any{
					"batch_no":   batchNo,
					"batch_size": batchSize,
				},
			},
		}
		rawReq, _ := json.Marshal(reqPayload)

		body, status, err := c.doRequest(ctx, http.MethodPost, "/napi/listing/listingsDataForStates", rawReq, false, nil)
		if err != nil {
			return nil, err
		}
		if status != http.StatusOK {
			return nil, fmt.Errorf("flipkart catalog HTTP %d: %s", status, string(body))
		}

		var parsed struct {
			Count               int          `json:"count"`
			ListingDataResponse []rawListing `json:"listing_data_response"`
		}
		if err := json.Unmarshal(body, &parsed); err != nil {
			return nil, fmt.Errorf("decode flipkart catalog: %w", err)
		}

		allRaw = append(allRaw, parsed.ListingDataResponse...)
		if limit > 0 || len(parsed.ListingDataResponse) == 0 || (parsed.Count > 0 && len(allRaw) >= parsed.Count) || len(parsed.ListingDataResponse) < batchSize {
			break
		}
	}

	if limit > 0 && len(allRaw) > limit {
		allRaw = allRaw[:limit]
	}

	// Fetch live NON_FBF stock counts & locationIds via /napi/listing/listingsStockCount
	type stockEntry struct {
		Quantity   int    `json:"quantity"`
		Reserved   int    `json:"reserved"`
		LocationID string `json:"locationId"`
	}
	stockMap := make(map[string]map[string][]stockEntry)
	const stockChunkSize = 50
	for i := 0; i < len(allRaw); i += stockChunkSize {
		end := i + stockChunkSize
		if end > len(allRaw) {
			end = len(allRaw)
		}
		stockReq := make([]map[string]string, 0, end-i)
		for _, it := range allRaw[i:end] {
			lid := firstNonEmpty(it.ListingID, it.ListingID2)
			if lid == "" {
				continue
			}
			sp := firstNonEmpty(it.ServiceProfile, "NON_FBF")
			stockReq = append(stockReq, map[string]string{
				"listing_id":      lid,
				"service_profile": sp,
			})
		}
		if len(stockReq) == 0 {
			continue
		}
		rawStockReq, _ := json.Marshal(stockReq)
		sBody, sStatus, sErr := c.doRequest(ctx, http.MethodPost, "/napi/listing/listingsStockCount", rawStockReq, false, nil)
		if sErr != nil {
			return nil, sErr
		}
		if sStatus == http.StatusOK {
			var chunk map[string]map[string][]stockEntry
			if err := json.Unmarshal(sBody, &chunk); err == nil {
				for k, v := range chunk {
					stockMap[k] = v
				}
			}
		}
	}

	out := make([]drivers.CatalogVariation, 0, len(allRaw))
	for _, it := range allRaw {
		sku := firstNonEmpty(it.SKUId, it.SellerSKU, it.SKU)
		if sku == "" {
			continue
		}
		fsn := firstNonEmpty(it.ProductID, it.FSN)
		listingID := firstNonEmpty(it.ListingID, it.ListingID2)
		itemLoc := firstNonEmpty(it.LocationID, it.LocationID2, locID)
		title := firstNonEmpty(it.Title, it.Name, it.VerticalDisplayName)
		inv := 0

		if profiles, ok := stockMap[listingID]; ok {
			entries := profiles["NON_FBF"]
			if len(entries) == 0 {
				for _, e := range profiles {
					entries = e
					break
				}
			}
			for _, se := range entries {
				if itemLoc == "" || se.LocationID == itemLoc || se.LocationID == "" {
					inv = se.Quantity
					if itemLoc == "" && se.LocationID != "" {
						itemLoc = se.LocationID
					}
					break
				}
			}
			if inv == 0 && len(entries) > 0 && itemLoc != "" {
				inv = entries[0].Quantity
			}
		}

		out = append(out, drivers.CatalogVariation{
			SKUId:      sku,
			FSN:        fsn,
			ListingID:  listingID,
			LocationID: itemLoc,
			Title:      title,
			Name:       title,
			Inventory:  inv,
		})
	}
	return out, nil
}

// BuildPushStockPayload builds the exact JSON body for updateListingsInventoryViaSigs.
func (c *Client) BuildPushStockPayload(reqs []drivers.StockPushRequest) ([]byte, error) {
	defaultLoc := c.LocationID()
	payload := make(map[string]any, len(reqs))
	for _, req := range reqs {
		sku := strings.TrimSpace(req.SKUId)
		if sku == "" {
			return nil, fmt.Errorf("missing exact Seller SKU Id for product %s", req.ProductID)
		}
		loc := strings.TrimSpace(req.LocationID)
		if loc == "" {
			loc = defaultLoc
		}
		payload[sku] = map[string]any{
			"product_id": strings.TrimSpace(req.FSN),
			"locations": []map[string]any{
				{
					"id":        loc,
					"inventory": req.Inventory,
				},
			},
		}
	}
	return json.Marshal(payload)
}

// PushStock pushes a single SKU via PushStockBatch.
func (c *Client) PushStock(ctx context.Context, req drivers.StockPushRequest) error {
	errs := c.PushStockBatch(ctx, []drivers.StockPushRequest{req})
	if len(errs) == 0 {
		return nil
	}
	if err, ok := errs[req.SKUId]; ok {
		return err
	}
	for _, err := range errs {
		return err
	}
	return nil
}

// PushStockBatch pushes multiple SKUs in one POST to updateListingsInventoryViaSigs and returns per-SKU errors.
func (c *Client) PushStockBatch(ctx context.Context, reqs []drivers.StockPushRequest) map[string]error {
	resultErrs := make(map[string]error)
	if len(reqs) == 0 {
		return resultErrs
	}

	rawBody, err := c.BuildPushStockPayload(reqs)
	if err != nil {
		for _, r := range reqs {
			resultErrs[r.SKUId] = err
		}
		return resultErrs
	}

	const endpoint = "/napi/sfx/updateListingsInventoryViaSigs?inventoryUpdateSource=SD_listings_update_inventory"
	respBody, status, err := c.doRequest(ctx, http.MethodPost, endpoint, rawBody, false, nil)
	if err != nil {
		for _, r := range reqs {
			resultErrs[r.SKUId] = err
		}
		return resultErrs
	}
	if status != http.StatusOK {
		httpErr := fmt.Errorf("flipkart updateListingsInventoryViaSigs HTTP %d: %s", status, string(respBody))
		for _, r := range reqs {
			resultErrs[r.SKUId] = httpErr
		}
		return resultErrs
	}

	var parsed map[string]struct {
		Status  string `json:"status"`
		Message string `json:"message"`
		Errors  any    `json:"errors"`
	}
	if err := json.Unmarshal(respBody, &parsed); err != nil {
		parseErr := fmt.Errorf("decode flipkart stock response: %w", err)
		for _, r := range reqs {
			resultErrs[r.SKUId] = parseErr
		}
		return resultErrs
	}

	failed := make(map[string]string)
	for _, r := range reqs {
		entry, ok := parsed[r.SKUId]
		if !ok {
			msg := "missing SKU in response"
			failed[r.SKUId] = msg
			resultErrs[r.SKUId] = fmt.Errorf("flipkart SKU %s: %s", r.SKUId, msg)
			continue
		}
		if !strings.EqualFold(entry.Status, "SUCCESS") {
			msg := entry.Status
			if entry.Message != "" {
				msg += ": " + entry.Message
			}
			failed[r.SKUId] = msg
			resultErrs[r.SKUId] = fmt.Errorf("flipkart SKU %s: %s", r.SKUId, msg)
		}
	}
	if len(failed) > 0 {
		batchErr := &BatchPushError{Failed: failed}
		for sku := range failed {
			resultErrs[sku] = fmt.Errorf("%w (%s)", batchErr, failed[sku])
		}
	}
	return resultErrs
}

var flipkartOrderBuckets = []string{
	"pendingToAccept",
	"pendingToPack",
	"pendingRTD",
	"inTransit",
	"completed",
	"cancelled",
}

// PollOrders queries /orchestrator/graphql (GetShipmentListByOrderId) across Flipkart shipment buckets.
func (c *Client) PollOrders(ctx context.Context, status int, orderType string) ([]drivers.ChannelOrder, error) {
	buckets := flipkartOrderBuckets
	switch strings.ToLower(strings.TrimSpace(orderType)) {
	case "cancelled":
		buckets = []string{"cancelled"}
	case "pending":
		buckets = []string{"pendingToAccept", "pendingToPack", "pendingRTD", "inTransit", "completed"}
	}

	var allOrders []drivers.ChannelOrder
	seen := make(map[string]struct{})

	for _, bucket := range buckets {
		gqlPayload := map[string]any{
			"operationName": "GetShipmentListByOrderId",
			"variables": map[string]any{
				"bucket":     bucket,
				"pageSize":   20,
				"locationId": c.LocationID(),
				"sellerId":   c.sellerID,
			},
			"query": `query GetShipmentListByOrderId($bucket: String!, $pageSize: Int!, $locationId: String, $sellerId: String) {
				filteredShipmentGroups(bucket: $bucket, pageSize: $pageSize, locationId: $locationId, sellerId: $sellerId) {
					shipmentGroups {
						shipments {
							orderId
							orderItemId
							sku
							quantity
							status
							creationTime
							updatedTime
						}
					}
				}
			}`,
		}
		rawReq, _ := json.Marshal(gqlPayload)

		extra := map[string]string{
			"operation":      "query",
			"operation-name": "GetShipmentListByOrderId",
			"x-client-id":    "SD",
			"x-user-id":      c.sellerID,
		}
		respBody, httpStatus, err := c.doRequest(ctx, http.MethodPost, "/orchestrator/graphql", rawReq, true, extra)
		if err != nil {
			return nil, err
		}
		if httpStatus != http.StatusOK {
			return nil, fmt.Errorf("flipkart PollOrders(%s) HTTP %d: %s", bucket, httpStatus, string(respBody))
		}

		var parsed struct {
			Data struct {
				FilteredShipmentGroups struct {
					ShipmentGroups []struct {
						Shipments []struct {
							OrderID      string `json:"orderId"`
							OrderItemID  string `json:"orderItemId"`
							SKU          string `json:"sku"`
							Quantity     int    `json:"quantity"`
							Status       string `json:"status"`
							CreationTime string `json:"creationTime"`
							UpdatedTime  string `json:"updatedTime"`
						} `json:"shipments"`
					} `json:"shipmentGroups"`
				} `json:"filteredShipmentGroups"`
			} `json:"data"`
		}
		if err := json.Unmarshal(respBody, &parsed); err != nil {
			return nil, fmt.Errorf("decode flipkart orders(%s): %w", bucket, err)
		}

		for _, grp := range parsed.Data.FilteredShipmentGroups.ShipmentGroups {
			for _, sh := range grp.Shipments {
				itemID := strings.TrimPrefix(strings.TrimSpace(sh.OrderItemID), "OI:")
				if itemID == "" {
					continue
				}
				if _, dup := seen[itemID]; dup {
					continue
				}
				seen[itemID] = struct{}{}

				qty := sh.Quantity
				if qty <= 0 {
					qty = 1
				}
				createdMs := ParseKolkataTimestamp(sh.CreationTime)
				updatedMs := ParseKolkataTimestamp(sh.UpdatedTime)
				if updatedMs == 0 {
					updatedMs = createdMs
				}

				mappedStatus := mapFlipkartOrderStatus(sh.Status, bucket)
				allOrders = append(allOrders, drivers.ChannelOrder{
					OrderNum:        sh.OrderID,
					SubOrderNum:     itemID,
					ProductSKU:      strings.TrimSpace(sh.SKU),
					Quantity:        qty,
					Status:          mappedStatus,
					OrderCreatedAt:  createdMs,
					StatusUpdatedAt: updatedMs,
				})
			}
		}
	}

	return allOrders, nil
}

// PollReturns queries /napi/graphql (returns_WEB_SelfShip_Returns / returns_getSelfShipReturns)
// matching the live Flipkart Seller Hub Returns page.
func (c *Client) PollReturns(ctx context.Context, shipmentStatus string) ([]drivers.ChannelReturn, error) {
	states := []string{"return_request", "completed"}
	switch strings.ToLower(strings.TrimSpace(shipmentStatus)) {
	case "intransit", "created", "return_request":
		states = []string{"return_request"}
	case "delivered", "completed":
		states = []string{"completed"}
	}

	var out []drivers.ChannelReturn
	seen := make(map[string]struct{})

	for _, state := range states {
		gqlPayload := map[string]any{
			"operationName": "returns_WEB_SelfShip_Returns",
			"variables": map[string]any{
				"state":          state,
				"shipment_types": []string{"DROP"},
				"locationId":     c.LocationID(),
				"nextPage":       1,
				"pageSize":       50,
			},
			"query": `query returns_WEB_SelfShip_Returns($nextPage: Float!, $pageSize: Float!, $state: String!, $shipment_types: [String]!, $locationId: String!, $filterByReturnType: String) {
				returns_getSelfShipReturns(
					nextPage: $nextPage
					pageSize: $pageSize
					state: $state
					shipment_types: $shipment_types
					locationId: $locationId
					filterByReturnType: $filterByReturnType
				) {
					hasMore
					nextPage
					items {
						returnId
						orderItemId
						orderId
						sku
						title
						fsn
						status
						returnRequestedDate
						returnCreatedOn
						returnCompletedDate
						requestedOn
						deliveryDate
						created_time
					}
				}
			}`,
		}
		rawReq, _ := json.Marshal(gqlPayload)

		extra := map[string]string{
			"operation":      "query",
			"operation-name": "returns_WEB_SelfShip_Returns",
		}
		respBody, httpStatus, err := c.doRequest(ctx, http.MethodPost, "/napi/graphql", rawReq, true, extra)
		if err != nil {
			return nil, err
		}
		if httpStatus != http.StatusOK {
			return nil, fmt.Errorf("flipkart PollReturns(%s) HTTP %d: %s", state, httpStatus, string(respBody))
		}

		var parsed struct {
			Data struct {
				ReturnsGetSelfShipReturns struct {
					HasMore  bool `json:"hasMore"`
					NextPage int  `json:"nextPage"`
					Items    []struct {
						ReturnID            string `json:"returnId"`
						OrderItemID         string `json:"orderItemId"`
						OrderID             string `json:"orderId"`
						SKU                 string `json:"sku"`
						Title               string `json:"title"`
						FSN                 string `json:"fsn"`
						Status              string `json:"status"`
						ReturnRequestedDate string `json:"returnRequestedDate"`
						ReturnCreatedOn     string `json:"returnCreatedOn"`
						ReturnCompletedDate string `json:"returnCompletedDate"`
						RequestedOn         string `json:"requestedOn"`
						DeliveryDate        string `json:"deliveryDate"`
						CreatedTime         string `json:"created_time"`
					} `json:"items"`
				} `json:"returns_getSelfShipReturns"`
			} `json:"data"`
		}
		if err := json.Unmarshal(respBody, &parsed); err != nil {
			return nil, fmt.Errorf("decode flipkart returns(%s): %w", state, err)
		}

		for _, r := range parsed.Data.ReturnsGetSelfShipReturns.Items {
			itemID := strings.TrimSpace(r.OrderItemID)
			itemID = strings.TrimPrefix(itemID, "OI:")
			itemID = strings.TrimPrefix(itemID, "RI:")
			if itemID == "" {
				itemID = strings.TrimPrefix(strings.TrimSpace(r.ReturnID), "RI:")
			}
			if itemID == "" {
				continue
			}
			if _, dup := seen[itemID]; dup {
				continue
			}
			seen[itemID] = struct{}{}

			st := strings.ToLower(strings.TrimSpace(r.Status))
			mappedStatus := ledger.StatusReturnInTransit
			if st == "completed" || st == "delivered" || strings.TrimSpace(r.ReturnCompletedDate) != "" || state == "completed" {
				mappedStatus = ledger.StatusReturnDelivered
			}

			updatedMs := ParseKolkataTimestamp(firstNonEmpty(r.ReturnCompletedDate, r.DeliveryDate, r.ReturnCreatedOn, r.ReturnRequestedDate, r.RequestedOn, r.CreatedTime))
			if updatedMs == 0 {
				updatedMs = time.Now().UnixMilli()
			}

			out = append(out, drivers.ChannelReturn{
				SubOrderNum:     itemID,
				ProductSKU:      strings.TrimSpace(r.SKU),
				Quantity:        1,
				Status:          mappedStatus,
				StatusUpdatedAt: updatedMs,
			})
		}
	}
	return out, nil
}

// ParseKolkataTimestamp parses Flipkart's "2006-01-02T15:04:05" in Asia/Kolkata (with RFC3339 fallback) to Unix ms.
func ParseKolkataTimestamp(raw string) int64 {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0
	}
	if t, err := time.ParseInLocation(kolkataLayout, s, kolkataLoc); err == nil {
		return t.UnixMilli()
	}
	if t, err := time.Parse(time.RFC3339, s); err == nil {
		return t.UnixMilli()
	}
	return 0
}

func mapFlipkartOrderStatus(rawStatus, bucket string) string {
	st := strings.ToLower(strings.TrimSpace(rawStatus))
	b := strings.ToLower(strings.TrimSpace(bucket))
	if st == "cancelled" || st == "canceled" || b == "cancelled" {
		return ledger.StatusCancelled
	}
	if st == "shipped" || st == "in_transit" || st == "intransit" || st == "delivered" || st == "completed" || b == "intransit" || b == "completed" {
		return ledger.StatusShipped
	}
	return ledger.StatusPlaced
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}
