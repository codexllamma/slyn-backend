package oms

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"slyn-sync/internal/meeshomock"
)

// MeeshoClient communicates with meesho-mock over HTTP.
type MeeshoClient struct {
	baseURL    string
	httpClient *http.Client
}

// NewMeeshoClient creates an HTTP client for meesho-mock.
func NewMeeshoClient(baseURL string) *MeeshoClient {
	return &MeeshoClient{
		baseURL: strings.TrimRight(baseURL, "/"),
		httpClient: &http.Client{
			Timeout: 10 * time.Second,
		},
	}
}

func (c *MeeshoClient) doJSON(ctx context.Context, method, path string, body any, out any) (int, error) {
	var rdr io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return 0, err
		}
		rdr = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, rdr)
	if err != nil {
		return 0, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return resp.StatusCode, err
	}
	if resp.StatusCode >= 400 {
		return resp.StatusCode, fmt.Errorf("meesho-mock %s %s returned HTTP %d: %s", method, path, resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	if out != nil && len(raw) > 0 {
		if err := json.Unmarshal(raw, out); err != nil {
			return resp.StatusCode, err
		}
	}
	return resp.StatusCode, nil
}

// GetState fetches GET /meesho/state.
func (c *MeeshoClient) GetState(ctx context.Context) (*meeshomock.StateResponse, error) {
	var out meeshomock.StateResponse
	_, err := c.doJSON(ctx, http.MethodGet, "/meesho/state", nil, &out)
	if err != nil {
		return nil, err
	}
	return &out, nil
}

// PushStock calls POST /meesho/stock and returns the HTTP status code and any error.
func (c *MeeshoClient) PushStock(ctx context.Context, sku string, stock int) (int, error) {
	return c.doJSON(ctx, http.MethodPost, "/meesho/stock", map[string]any{
		"sku":   sku,
		"stock": stock,
	}, nil)
}

// Reset calls POST /meesho/reset.
func (c *MeeshoClient) Reset(ctx context.Context, stock int) error {
	_, err := c.doJSON(ctx, http.MethodPost, "/meesho/reset", map[string]any{"stock": stock}, nil)
	return err
}

// SetOutage calls POST /meesho/outage.
func (c *MeeshoClient) SetOutage(ctx context.Context, enabled bool) error {
	_, err := c.doJSON(ctx, http.MethodPost, "/meesho/outage", map[string]any{"enabled": enabled}, nil)
	return err
}

// CreateOrder calls POST /meesho/orders.
func (c *MeeshoClient) CreateOrder(ctx context.Context, sku string, qty int, status string) (meeshomock.OrderRow, error) {
	var out meeshomock.OrderRow
	_, err := c.doJSON(ctx, http.MethodPost, "/meesho/orders", map[string]any{
		"sku":    sku,
		"qty":    qty,
		"status": status,
	}, &out)
	return out, err
}

// ApproveOrder calls POST /meesho/orders/{order_id}/approve.
func (c *MeeshoClient) ApproveOrder(ctx context.Context, orderID string) (meeshomock.OrderRow, error) {
	var out meeshomock.OrderRow
	_, err := c.doJSON(ctx, http.MethodPost, "/meesho/orders/"+orderID+"/approve", nil, &out)
	return out, err
}

// CancelOrder calls POST /meesho/orders/{order_id}/cancel.
func (c *MeeshoClient) CancelOrder(ctx context.Context, orderID string) (meeshomock.OrderRow, error) {
	var out meeshomock.OrderRow
	_, err := c.doJSON(ctx, http.MethodPost, "/meesho/orders/"+orderID+"/cancel", nil, &out)
	return out, err
}

// CreateReturn calls POST /meesho/returns.
func (c *MeeshoClient) CreateReturn(ctx context.Context, orderID string, qty int, status string) (meeshomock.ReturnRow, error) {
	var out meeshomock.ReturnRow
	_, err := c.doJSON(ctx, http.MethodPost, "/meesho/returns", map[string]any{
		"order_id": orderID,
		"qty":      qty,
		"status":   status,
	}, &out)
	return out, err
}

// UpdateReturnStatus calls POST /meesho/returns/{return_id}/status.
func (c *MeeshoClient) UpdateReturnStatus(ctx context.Context, returnID string, status string) (meeshomock.ReturnRow, error) {
	var out meeshomock.ReturnRow
	_, err := c.doJSON(ctx, http.MethodPost, "/meesho/returns/"+returnID+"/status", map[string]any{
		"status": status,
	}, &out)
	return out, err
}
