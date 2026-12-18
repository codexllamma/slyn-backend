package drivers

import (
	"context"
	"errors"
)

var (
	ErrNotImplemented = errors.New("channel driver method not implemented")
	ErrUnauthorized   = errors.New("channel session unauthorized or expired")
	ErrSessionExpired = ErrUnauthorized
)

// CatalogVariation represents one live marketplace SKU/variation row.
type CatalogVariation struct {
	CatalogID   int64  `json:"catalog_id,omitempty"`
	ProductID   int64  `json:"product_id,omitempty"`
	VariationID int64  `json:"variation_id,omitempty"`
	StyleID     string `json:"style_id,omitempty"`
	SKUId       string `json:"sku_id"`
	Name        string `json:"name,omitempty"`
	Title       string `json:"title,omitempty"`
	Variation   string `json:"variation,omitempty"`
	FSN         string `json:"fsn,omitempty"`
	ListingID   string `json:"listing_id,omitempty"`
	LocationID  string `json:"location_id,omitempty"`
	Inventory   int    `json:"inventory"`
	L2Status    string `json:"l2_status,omitempty"`
}

// CatalogItem is an alias for CatalogVariation for multi-channel compatibility.
type CatalogItem = CatalogVariation

// StockPushRequest carries the channel-specific identifiers needed to push inventory.
type StockPushRequest struct {
	ProductID           string
	NormSKU             string
	CatalogID           int64
	ExternalProductID   int64
	ExternalVariationID int64
	SKUId               string
	FSN                 string
	LocationID          string
	Inventory           int
}

// ChannelOrder represents one normalized forward or cancelled sub-order item.
type ChannelOrder struct {
	OrderNum        string
	SubOrderNum     string
	ProductSKU      string
	Variation       string
	Quantity        int
	Status          string // PLACED, CANCELLED
	OrderCreatedAt  int64
	StatusUpdatedAt int64
}

// ChannelReturn represents one normalized return tracking item.
type ChannelReturn struct {
	SubOrderNum     string
	ProductSKU      string
	Variation       string
	Quantity        int
	Status          string // RETURN_IN_TRANSIT, RETURN_DELIVERED
	StatusUpdatedAt int64
}

// ChannelDriver abstracts marketplace integrations (Meesho V1, Flipkart V2).
type ChannelDriver interface {
	Name() string
	CheckSession(ctx context.Context) (bool, error)
	FetchLiveCatalog(ctx context.Context) ([]CatalogVariation, error)
	PushStock(ctx context.Context, req StockPushRequest) error
	PollOrders(ctx context.Context, status int, orderType string) ([]ChannelOrder, error)
	PollReturns(ctx context.Context, shipmentStatus string) ([]ChannelReturn, error)
}

// SessionManager is optionally implemented by drivers supporting cookie hot-reload and Playwright auto-refresh.
type SessionManager interface {
	ReloadCookiesFromHeader(rawHeader string) error
	ReloadCookiesFromJSON(raw []byte) error
	RefreshSession(ctx context.Context) error
}

// BatchStockPusher is optionally implemented by drivers that support batched inventory updates (e.g. Flipkart).
type BatchStockPusher interface {
	PushStockBatch(ctx context.Context, reqs []StockPushRequest) map[string]error
}
