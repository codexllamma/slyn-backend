package store

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/google/uuid"
)

// NormalizeSKU normalizes a SKU for cross-channel matching.
func NormalizeSKU(raw string) string {
	return strings.ToUpper(strings.TrimSpace(raw))
}

type ProductImage struct {
	ID        string `json:"id"`
	ProductID string `json:"productId"`
	URL       string `json:"url"`
	IsPrimary bool   `json:"isPrimary"`
}

type ProductVariant struct {
	ID        string   `json:"id"`
	ProductID string   `json:"productId"`
	Size      string   `json:"size"`
	Stock     int      `json:"stock"`
	Price     *float64 `json:"price"`
}

type Product struct {
	ID            string           `json:"id"`
	SKU           *string          `json:"sku"`
	Name          string           `json:"name"`
	Description   *string          `json:"description"`
	Category      *string          `json:"category"`
	SalesCategory string           `json:"salesCategory"`
	Color         *string          `json:"color"`
	PrintName     *string          `json:"printName"`
	ImageURL      *string          `json:"imageUrl"`
	BasePrice     *float64         `json:"basePrice"`
	CreatedAt     time.Time        `json:"createdAt"`
	UpdatedAt     time.Time        `json:"updatedAt"`
	Variants      []ProductVariant `json:"variants"`
	Images        []ProductImage   `json:"images"`
}

type CreateProductInput struct {
	Name          string   `json:"name"`
	SKU           string   `json:"sku"`
	Description   string   `json:"description"`
	Category      string   `json:"category"`
	SalesCategory string   `json:"salesCategory"`
	Color         string   `json:"color"`
	PrintName     string   `json:"printName"`
	ImageURLs     []string `json:"imageUrls"`
	BasePrice     any      `json:"basePrice"`
	Variants      []struct {
		Size  string `json:"size"`
		Stock any    `json:"stock"`
		Price any    `json:"price"`
	} `json:"variants"`
}

type UpdateProductInput struct {
	Name          string `json:"name"`
	SKU           string `json:"sku"`
	Description   string `json:"description"`
	Category      string `json:"category"`
	SalesCategory string `json:"salesCategory"`
	Color         string `json:"color"`
	PrintName     string `json:"printName"`
	BasePrice     any    `json:"basePrice"`
}

type Customer struct {
	ID        string    `json:"id"`
	Name      string    `json:"name"`
	Email     *string   `json:"email"`
	Phone     *string   `json:"phone"`
	Address   *string   `json:"address"`
	CreatedAt time.Time `json:"createdAt"`
}

type CustomerInput struct {
	Name    string `json:"name"`
	Email   string `json:"email"`
	Phone   string `json:"phone"`
	Address string `json:"address"`
}

type Invoice struct {
	ID            string    `json:"id"`
	OrderID       string    `json:"orderId"`
	InvoiceNumber string    `json:"invoiceNumber"`
	IssuedAt      time.Time `json:"issuedAt"`
}

type OrderItem struct {
	ID           string   `json:"id"`
	OrderID      string   `json:"orderId"`
	ProductID    string   `json:"productId"`
	HSNSAC       *string  `json:"hsnSac"`
	Quantity     int      `json:"quantity"`
	Unit         string   `json:"unit"`
	PricePerUnit float64  `json:"pricePerUnit"`
	TotalPrice   float64  `json:"totalPrice"`
	Product      *Product `json:"product,omitempty"`
}

type Order struct {
	ID              string      `json:"id"`
	Channel         string      `json:"channel"`
	SubTotal        float64     `json:"subTotal"`
	Discount        float64     `json:"discount"`
	TaxRate         float64     `json:"taxRate"`
	TaxAmount       float64     `json:"taxAmount"`
	CGST            float64     `json:"cgst"`
	SGST            float64     `json:"sgst"`
	TotalAmount     float64     `json:"totalAmount"`
	ReceivedAmount  float64     `json:"receivedAmount"`
	Balance         float64     `json:"balance"`
	CustomerDetails *string     `json:"customerDetails"`
	OrderDate       time.Time   `json:"orderDate"`
	Items           []OrderItem `json:"items"`
	Invoice         *Invoice    `json:"invoice,omitempty"`
}

type CreateOrderItemInput struct {
	IsNew        bool     `json:"isNew"`
	ProductID    string   `json:"productId"`
	VariantID    string   `json:"variantId"`
	Name         string   `json:"name"`
	SKU          string   `json:"sku"`
	Description  string   `json:"description"`
	Category     string   `json:"category"`
	Color        string   `json:"color"`
	PrintName    string   `json:"printName"`
	ImageURLs    []string `json:"imageUrls"`
	BasePrice    any      `json:"basePrice"`
	HSNSAC       string   `json:"hsnSac"`
	Quantity     any      `json:"quantity"`
	Unit         string   `json:"unit"`
	PricePerUnit any      `json:"pricePerUnit"`
	Price        any      `json:"price"`
	Variants     []struct {
		Size     string `json:"size"`
		Quantity any    `json:"quantity"`
		Price    any    `json:"price"`
	} `json:"variants"`
}

type CreateOrderInput struct {
	Channel         string                 `json:"channel"`
	CustomerDetails string                 `json:"customerDetails"`
	ReceivedAmount  any                    `json:"receivedAmount"`
	Discount        any                    `json:"discount"`
	TaxRate         any                    `json:"taxRate"`
	Items           []CreateOrderItemInput `json:"items"`
}

type StockDelta struct {
	SKU      string
	NewStock int
}

type DashboardSummary struct {
	ItemsSold     int     `json:"itemsSold"`
	TotalRevenue  float64 `json:"totalRevenue"`
	LowStockCount int     `json:"lowStockCount"`
}

type InvoiceDetail struct {
	Invoice Invoice     `json:"invoice"`
	Order   Order       `json:"order"`
	Items   []OrderItem `json:"items"`
	CGST    float64     `json:"cgst"`
	SGST    float64     `json:"sgst"`
}

func nullStr(s string) any {
	t := strings.TrimSpace(s)
	if t == "" {
		return nil
	}
	return t
}

func validChannel(ch string) string {
	switch strings.ToUpper(strings.TrimSpace(ch)) {
	case "ONLINE_RETAIL", "OFFLINE_RETAIL", "WHOLESALE":
		return strings.ToUpper(strings.TrimSpace(ch))
	default:
		return "OFFLINE_RETAIL"
	}
}

func (s *Store) ListProducts(ctx context.Context, salesCategory, search string) ([]Product, error) {
	db, err := s.getDB()
	if err != nil {
		return nil, err
	}

	where := []string{"1=1"}
	args := []any{}
	idx := 1

	if sc := strings.ToUpper(strings.TrimSpace(salesCategory)); sc != "" && sc != "ALL" {
		where = append(where, fmt.Sprintf(`"salesCategory" = $%d`, idx))
		args = append(args, sc)
		idx++
	}
	if q := strings.TrimSpace(search); q != "" {
		like := "%" + q + "%"
		where = append(where, fmt.Sprintf(`("name" ILIKE $%d OR COALESCE("sku",'') ILIKE $%d OR COALESCE("color",'') ILIKE $%d OR COALESCE("printName",'') ILIKE $%d OR COALESCE("category",'') ILIKE $%d)`, idx, idx, idx, idx, idx))
		args = append(args, like)
		idx++
	}

	query := fmt.Sprintf(`
		SELECT "id", "sku", "name", "description", "category", "salesCategory"::text,
		       "color", "printName", "imageUrl", "basePrice", "createdAt", "updatedAt"
		FROM "Product"
		WHERE %s
		ORDER BY "createdAt" DESC
	`, strings.Join(where, " AND "))

	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		s.markError(err)
		return nil, err
	}
	defer rows.Close()

	products := make([]Product, 0)
	byID := make(map[string]int)
	for rows.Next() {
		var p Product
		if err := rows.Scan(&p.ID, &p.SKU, &p.Name, &p.Description, &p.Category, &p.SalesCategory,
			&p.Color, &p.PrintName, &p.ImageURL, &p.BasePrice, &p.CreatedAt, &p.UpdatedAt); err != nil {
			return nil, err
		}
		p.Variants = []ProductVariant{}
		p.Images = []ProductImage{}
		byID[p.ID] = len(products)
		products = append(products, p)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(products) == 0 {
		return products, nil
	}

	vRows, err := db.QueryContext(ctx, `SELECT "id", "productId", "size", "stock", "price" FROM "ProductVariant" ORDER BY "size" ASC`)
	if err == nil {
		defer vRows.Close()
		for vRows.Next() {
			var v ProductVariant
			if err := vRows.Scan(&v.ID, &v.ProductID, &v.Size, &v.Stock, &v.Price); err == nil {
				if pos, ok := byID[v.ProductID]; ok {
					products[pos].Variants = append(products[pos].Variants, v)
				}
			}
		}
	}

	iRows, err := db.QueryContext(ctx, `SELECT "id", "productId", "url", "isPrimary" FROM "ProductImage" ORDER BY "isPrimary" DESC`)
	if err == nil {
		defer iRows.Close()
		for iRows.Next() {
			var img ProductImage
			if err := iRows.Scan(&img.ID, &img.ProductID, &img.URL, &img.IsPrimary); err == nil {
				if pos, ok := byID[img.ProductID]; ok {
					products[pos].Images = append(products[pos].Images, img)
				}
			}
		}
	}

	return products, nil
}

func (s *Store) CreateProduct(ctx context.Context, in CreateProductInput) (*Product, error) {
	db, err := s.getDB()
	if err != nil {
		return nil, err
	}
	name := strings.TrimSpace(in.Name)
	if name == "" {
		return nil, errors.New("product name is required")
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		s.markError(err)
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	pid := uuid.NewString()
	now := time.Now().UTC()
	basePrice := math.Max(0, ParseNumber(in.BasePrice, 0))
	sc := validChannel(in.SalesCategory)
	skuNorm := NormalizeSKU(in.SKU)
	var firstImg string
	if len(in.ImageURLs) > 0 {
		firstImg = strings.TrimSpace(in.ImageURLs[0])
	}

	if _, err := tx.ExecContext(ctx, `
		INSERT INTO "Product" ("id", "sku", "name", "description", "category", "salesCategory", "color", "printName", "imageUrl", "basePrice", "createdAt", "updatedAt")
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
	`, pid, nullStr(skuNorm), name, nullStr(in.Description), nullStr(in.Category), sc,
		nullStr(in.Color), nullStr(in.PrintName), nullStr(firstImg), basePrice, now, now); err != nil {
		return nil, err
	}

	variants := make([]ProductVariant, 0, len(in.Variants))
	totalStock := 0
	var firstVariantID string
	for _, v := range in.Variants {
		vid := uuid.NewString()
		if firstVariantID == "" {
			firstVariantID = vid
		}
		sz := strings.TrimSpace(v.Size)
		if sz == "" {
			sz = "Free"
		}
		stk := int(math.Max(0, math.Trunc(ParseNumber(v.Stock, 0))))
		vp := math.Max(0, ParseNumber(v.Price, 0))
		if vp == 0 {
			vp = basePrice
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO "ProductVariant" ("id", "productId", "size", "stock", "price")
			VALUES ($1, $2, $3, $4, $5)
		`, vid, pid, sz, stk, vp); err != nil {
			return nil, err
		}
		pCopy := vp
		variants = append(variants, ProductVariant{ID: vid, ProductID: pid, Size: sz, Stock: stk, Price: &pCopy})
		totalStock += stk
	}

	images := make([]ProductImage, 0, len(in.ImageURLs))
	for i, u := range in.ImageURLs {
		u = strings.TrimSpace(u)
		if u == "" {
			continue
		}
		iid := uuid.NewString()
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO "ProductImage" ("id", "productId", "url", "isPrimary")
			VALUES ($1, $2, $3, $4)
		`, iid, pid, u, i == 0); err != nil {
			return nil, err
		}
		images = append(images, ProductImage{ID: iid, ProductID: pid, URL: u, IsPrimary: i == 0})
	}

	if skuNorm != "" {
		_, _ = tx.ExecContext(ctx, `
			INSERT INTO master_inventory (master_sku, product_id, variant_id, title, stock_qty, updated_at)
			VALUES ($1, $2, $3, $4, $5, NOW())
			ON CONFLICT (master_sku) DO UPDATE SET product_id = EXCLUDED.product_id, title = EXCLUDED.title, stock_qty = EXCLUDED.stock_qty, updated_at = NOW()
		`, skuNorm, pid, nullStr(firstVariantID), name, totalStock)
		_, _ = tx.ExecContext(ctx, `
			INSERT INTO sku_aliases (alias_sku, master_sku, channel)
			VALUES ($1, $1, 'ERP')
			ON CONFLICT (alias_sku) DO NOTHING
		`, skuNorm)
	}

	if err := tx.Commit(); err != nil {
		return nil, err
	}

	var skuPtr *string
	if skuNorm != "" {
		skuPtr = &skuNorm
	}
	return &Product{
		ID:            pid,
		SKU:           skuPtr,
		Name:          name,
		SalesCategory: sc,
		BasePrice:     &basePrice,
		CreatedAt:     now,
		UpdatedAt:     now,
		Variants:      variants,
		Images:        images,
	}, nil
}

func (s *Store) UpdateProduct(ctx context.Context, id string, in UpdateProductInput) error {
	db, err := s.getDB()
	if err != nil {
		return err
	}
	basePrice := math.Max(0, ParseNumber(in.BasePrice, 0))
	sc := validChannel(in.SalesCategory)
	skuNorm := NormalizeSKU(in.SKU)
	_, err = db.ExecContext(ctx, `
		UPDATE "Product"
		SET "name"=$2, "sku"=$3, "description"=$4, "category"=$5, "salesCategory"=$6,
		    "color"=$7, "printName"=$8, "basePrice"=$9, "updatedAt"=NOW()
		WHERE "id"=$1
	`, id, strings.TrimSpace(in.Name), nullStr(skuNorm), nullStr(in.Description),
		nullStr(in.Category), sc, nullStr(in.Color), nullStr(in.PrintName), basePrice)
	if err != nil {
		s.markError(err)
	}
	return err
}

func (s *Store) DeleteProduct(ctx context.Context, id string) error {
	db, err := s.getDB()
	if err != nil {
		return err
	}
	_, err = db.ExecContext(ctx, `DELETE FROM "Product" WHERE "id" = $1`, id)
	if err != nil {
		s.markError(err)
	}
	return err
}

func (s *Store) UpdateVariantStock(ctx context.Context, variantID string, newStock int) (string, string, error) {
	db, err := s.getDB()
	if err != nil {
		return "", "", err
	}
	if newStock < 0 {
		newStock = 0
	}
	var productID string
	var sku sql.NullString
	err = db.QueryRowContext(ctx, `
		UPDATE "ProductVariant" pv
		SET "stock" = $2
		FROM "Product" p
		WHERE pv."id" = $1 AND pv."productId" = p."id"
		RETURNING pv."productId", p."sku"
	`, variantID, newStock).Scan(&productID, &sku)
	if err != nil {
		s.markError(err)
		return "", "", err
	}
	if sku.Valid && strings.TrimSpace(sku.String) != "" {
		norm := NormalizeSKU(sku.String)
		_, _ = db.ExecContext(ctx, `UPDATE master_inventory SET stock_qty = $2, updated_at = NOW() WHERE master_sku = $1`, norm, newStock)
		return norm, productID, nil
	}
	return "", productID, nil
}

func (s *Store) AddProductImage(ctx context.Context, productID, url string) (*ProductImage, error) {
	db, err := s.getDB()
	if err != nil {
		return nil, err
	}
	iid := uuid.NewString()
	_, err = db.ExecContext(ctx, `INSERT INTO "ProductImage" ("id", "productId", "url", "isPrimary") VALUES ($1, $2, $3, FALSE)`, iid, productID, url)
	if err != nil {
		s.markError(err)
		return nil, err
	}
	return &ProductImage{ID: iid, ProductID: productID, URL: url, IsPrimary: false}, nil
}

func (s *Store) DeleteProductImage(ctx context.Context, productID, imageID string) error {
	db, err := s.getDB()
	if err != nil {
		return err
	}
	_, err = db.ExecContext(ctx, `DELETE FROM "ProductImage" WHERE "id" = $1 AND "productId" = $2`, imageID, productID)
	if err != nil {
		s.markError(err)
	}
	return err
}

func (s *Store) ListCustomers(ctx context.Context) ([]Customer, error) {
	db, err := s.getDB()
	if err != nil {
		return nil, err
	}
	rows, err := db.QueryContext(ctx, `SELECT "id", "name", "email", "phone", "address", "createdAt" FROM "Customer" ORDER BY "createdAt" DESC`)
	if err != nil {
		s.markError(err)
		return nil, err
	}
	defer rows.Close()
	out := make([]Customer, 0)
	for rows.Next() {
		var c Customer
		if err := rows.Scan(&c.ID, &c.Name, &c.Email, &c.Phone, &c.Address, &c.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

func (s *Store) CreateCustomer(ctx context.Context, in CustomerInput) (*Customer, error) {
	db, err := s.getDB()
	if err != nil {
		return nil, err
	}
	name := strings.TrimSpace(in.Name)
	if name == "" {
		return nil, errors.New("customer name is required")
	}
	cid := uuid.NewString()
	now := time.Now().UTC()
	_, err = db.ExecContext(ctx, `INSERT INTO "Customer" ("id", "name", "email", "phone", "address", "createdAt") VALUES ($1, $2, $3, $4, $5, $6)`,
		cid, name, nullStr(in.Email), nullStr(in.Phone), nullStr(in.Address), now)
	if err != nil {
		s.markError(err)
		return nil, err
	}
	return &Customer{ID: cid, Name: name, CreatedAt: now}, nil
}

func (s *Store) DashboardSummary(ctx context.Context) (DashboardSummary, error) {
	db, err := s.getDB()
	if err != nil {
		return DashboardSummary{}, err
	}
	var res DashboardSummary
	if err := db.QueryRowContext(ctx, `SELECT COALESCE(SUM("quantity"), 0) FROM "OrderItem"`).Scan(&res.ItemsSold); err != nil {
		s.markError(err)
		return res, err
	}
	if err := db.QueryRowContext(ctx, `SELECT COALESCE(SUM("totalAmount"), 0) FROM "Order"`).Scan(&res.TotalRevenue); err != nil {
		s.markError(err)
		return res, err
	}
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM "ProductVariant" WHERE "stock" <= 10`).Scan(&res.LowStockCount); err != nil {
		s.markError(err)
		return res, err
	}
	return res, nil
}

func generateInvoiceNumber() string {
	b := make([]byte, 2)
	_, _ = rand.Read(b)
	return fmt.Sprintf("INV-%s-%s", time.Now().UTC().Format("20060102"), strings.ToUpper(hex.EncodeToString(b)))
}

func (s *Store) CreateOrder(ctx context.Context, in CreateOrderInput) (*Order, []StockDelta, error) {
	db, err := s.getDB()
	if err != nil {
		return nil, nil, err
	}
	if len(in.Items) == 0 {
		return nil, nil, errors.New("at least one item is required to create an order")
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		s.markError(err)
		return nil, nil, err
	}
	defer func() { _ = tx.Rollback() }()

	ch := validChannel(in.Channel)
	now := time.Now().UTC()
	var lineInputs []OrderLineInput
	var itemsToInsert []OrderItem
	var deltas []StockDelta

	for _, item := range in.Items {
		unit := strings.TrimSpace(item.Unit)
		if unit == "" {
			unit = "Pcs"
		}
		if item.IsNew {
			name := strings.TrimSpace(item.Name)
			if name == "" {
				return nil, nil, errors.New("new product name is required")
			}
			basePrice := math.Max(0, ParseNumber(item.BasePrice, 0))
			pid := uuid.NewString()
			var firstImg string
			if len(item.ImageURLs) > 0 {
				firstImg = strings.TrimSpace(item.ImageURLs[0])
			}
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO "Product" ("id", "sku", "name", "description", "category", "salesCategory", "color", "printName", "imageUrl", "basePrice", "createdAt", "updatedAt")
				VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
			`, pid, nullStr(NormalizeSKU(item.SKU)), name, nullStr(item.Description), nullStr(item.Category),
				ch, nullStr(item.Color), nullStr(item.PrintName), nullStr(firstImg), basePrice, now, now); err != nil {
				return nil, nil, err
			}
			for i, u := range item.ImageURLs {
				if strings.TrimSpace(u) != "" {
					_, _ = tx.ExecContext(ctx, `INSERT INTO "ProductImage" ("id", "productId", "url", "isPrimary") VALUES ($1, $2, $3, $4)`, uuid.NewString(), pid, strings.TrimSpace(u), i == 0)
				}
			}
			validVars := 0
			for _, v := range item.Variants {
				qty := int(math.Max(0, math.Trunc(ParseNumber(v.Quantity, 0))))
				if qty <= 0 {
					continue
				}
				validVars++
				sz := strings.TrimSpace(v.Size)
				if sz == "" {
					sz = "Free"
				}
				price := math.Max(0, ParseNumber(v.Price, 0))
				if price == 0 {
					price = basePrice
				}
				if _, err := tx.ExecContext(ctx, `INSERT INTO "ProductVariant" ("id", "productId", "size", "stock", "price") VALUES ($1, $2, $3, $4, $5)`,
					uuid.NewString(), pid, sz, qty, price); err != nil {
					return nil, nil, err
				}
				tot := round2(float64(qty) * price)
				hsn := strings.TrimSpace(item.HSNSAC)
				var hsnPtr *string
				if hsn != "" {
					hsnPtr = &hsn
				}
				itemsToInsert = append(itemsToInsert, OrderItem{
					ID:           uuid.NewString(),
					ProductID:    pid,
					HSNSAC:       hsnPtr,
					Quantity:     qty,
					Unit:         unit,
					PricePerUnit: price,
					TotalPrice:   tot,
				})
				lineInputs = append(lineInputs, OrderLineInput{Quantity: qty, PricePerUnit: price})
			}
			if validVars == 0 {
				return nil, nil, fmt.Errorf("product %q must have at least one variant with quantity > 0", name)
			}
		} else {
			if strings.TrimSpace(item.ProductID) == "" {
				return nil, nil, errors.New("productId is required for order item")
			}
			qty := int(math.Max(0, math.Trunc(ParseNumber(item.Quantity, 0))))
			if qty <= 0 {
				return nil, nil, errors.New("item quantity must be greater than 0")
			}
			priceSrc := item.PricePerUnit
			if priceSrc == nil {
				priceSrc = item.Price
			}
			price := math.Max(0, ParseNumber(priceSrc, 0))
			tot := round2(float64(qty) * price)
			hsn := strings.TrimSpace(item.HSNSAC)
			var hsnPtr *string
			if hsn != "" {
				hsnPtr = &hsn
			}
			itemsToInsert = append(itemsToInsert, OrderItem{
				ID:           uuid.NewString(),
				ProductID:    item.ProductID,
				HSNSAC:       hsnPtr,
				Quantity:     qty,
				Unit:         unit,
				PricePerUnit: price,
				TotalPrice:   tot,
			})
			lineInputs = append(lineInputs, OrderLineInput{Quantity: qty, PricePerUnit: price})

			// Automatically decrement ProductVariant.stock when variantId is provided (clamped at 0).
			if vid := strings.TrimSpace(item.VariantID); vid != "" {
				var newStock int
				var sku sql.NullString
				if err := tx.QueryRowContext(ctx, `
					UPDATE "ProductVariant" pv
					SET "stock" = GREATEST(0, pv."stock" - $2)
					FROM "Product" p
					WHERE pv."id" = $1 AND pv."productId" = p."id"
					RETURNING pv."stock", p."sku"
				`, vid, qty).Scan(&newStock, &sku); err == nil && sku.Valid && strings.TrimSpace(sku.String) != "" {
					norm := NormalizeSKU(sku.String)
					_, _ = tx.ExecContext(ctx, `UPDATE master_inventory SET stock_qty = $2, updated_at = NOW() WHERE master_sku = $1`, norm, newStock)
					deltas = append(deltas, StockDelta{SKU: norm, NewStock: newStock})
				}
			}
		}
	}

	totals := CalculateOrderTotals(lineInputs, OrderTotalsInput{
		Discount:       in.Discount,
		TaxRate:        in.TaxRate,
		ReceivedAmount: in.ReceivedAmount,
	})

	orderID := uuid.NewString()
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO "Order" ("id", "channel", "subTotal", "discount", "taxRate", "taxAmount", "totalAmount", "receivedAmount", "balance", "customerDetails", "orderDate")
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
	`, orderID, ch, totals.SubTotal, totals.Discount, totals.TaxRate, totals.TaxAmount,
		totals.TotalAmount, totals.ReceivedAmount, totals.Balance, nullStr(in.CustomerDetails), now); err != nil {
		return nil, nil, err
	}

	for i := range itemsToInsert {
		itemsToInsert[i].OrderID = orderID
		it := itemsToInsert[i]
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO "OrderItem" ("id", "orderId", "productId", "hsnSac", "quantity", "unit", "pricePerUnit", "totalPrice")
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		`, it.ID, orderID, it.ProductID, it.HSNSAC, it.Quantity, it.Unit, it.PricePerUnit, it.TotalPrice); err != nil {
			return nil, nil, err
		}
	}

	inv := Invoice{
		ID:            uuid.NewString(),
		OrderID:       orderID,
		InvoiceNumber: generateInvoiceNumber(),
		IssuedAt:      now,
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO "Invoice" ("id", "orderId", "invoiceNumber", "issuedAt")
		VALUES ($1, $2, $3, $4)
	`, inv.ID, orderID, inv.InvoiceNumber, inv.IssuedAt); err != nil {
		return nil, nil, err
	}

	if err := tx.Commit(); err != nil {
		return nil, nil, err
	}

	var custPtr *string
	if strings.TrimSpace(in.CustomerDetails) != "" {
		c := strings.TrimSpace(in.CustomerDetails)
		custPtr = &c
	}
	return &Order{
		ID:              orderID,
		Channel:         ch,
		SubTotal:        totals.SubTotal,
		Discount:        totals.Discount,
		TaxRate:         totals.TaxRate,
		TaxAmount:       totals.TaxAmount,
		CGST:            totals.CGST,
		SGST:            totals.SGST,
		TotalAmount:     totals.TotalAmount,
		ReceivedAmount:  totals.ReceivedAmount,
		Balance:         totals.Balance,
		CustomerDetails: custPtr,
		OrderDate:       now,
		Items:           itemsToInsert,
		Invoice:         &inv,
	}, deltas, nil
}

func (s *Store) ListOrders(ctx context.Context, search, channel string) ([]Order, error) {
	db, err := s.getDB()
	if err != nil {
		return nil, err
	}
	where := []string{"1=1"}
	args := []any{}
	idx := 1
	if ch := strings.ToUpper(strings.TrimSpace(channel)); ch != "" && ch != "ALL" {
		where = append(where, fmt.Sprintf(`o."channel" = $%d`, idx))
		args = append(args, ch)
		idx++
	}
	if q := strings.TrimSpace(search); q != "" {
		like := "%" + q + "%"
		where = append(where, fmt.Sprintf(`(COALESCE(o."customerDetails",'') ILIKE $%d OR COALESCE(inv."invoiceNumber",'') ILIKE $%d)`, idx, idx))
		args = append(args, like)
		idx++
	}

	query := fmt.Sprintf(`
		SELECT o."id", o."channel"::text, o."subTotal", o."discount", o."taxRate", o."taxAmount",
		       o."totalAmount", o."receivedAmount", o."balance", o."customerDetails", o."orderDate",
		       inv."id", inv."invoiceNumber", inv."issuedAt"
		FROM "Order" o
		LEFT JOIN "Invoice" inv ON inv."orderId" = o."id"
		WHERE %s
		ORDER BY o."orderDate" DESC
	`, strings.Join(where, " AND "))

	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		s.markError(err)
		return nil, err
	}
	defer rows.Close()

	orders := make([]Order, 0)
	byID := make(map[string]int)
	for rows.Next() {
		var o Order
		var invID, invNum sql.NullString
		var invIssued sql.NullTime
		if err := rows.Scan(&o.ID, &o.Channel, &o.SubTotal, &o.Discount, &o.TaxRate, &o.TaxAmount,
			&o.TotalAmount, &o.ReceivedAmount, &o.Balance, &o.CustomerDetails, &o.OrderDate,
			&invID, &invNum, &invIssued); err != nil {
			return nil, err
		}
		o.CGST = round2(o.TaxAmount / 2.0)
		o.SGST = round2(o.TaxAmount - o.CGST)
		if invID.Valid {
			o.Invoice = &Invoice{ID: invID.String, OrderID: o.ID, InvoiceNumber: invNum.String, IssuedAt: invIssued.Time}
		}
		o.Items = []OrderItem{}
		byID[o.ID] = len(orders)
		orders = append(orders, o)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(orders) == 0 {
		return orders, nil
	}

	itemRows, err := db.QueryContext(ctx, `
		SELECT oi."id", oi."orderId", oi."productId", oi."hsnSac", oi."quantity", oi."unit", oi."pricePerUnit", oi."totalPrice",
		       p."name", p."sku"
		FROM "OrderItem" oi
		LEFT JOIN "Product" p ON p."id" = oi."productId"
	`)
	if err == nil {
		defer itemRows.Close()
		for itemRows.Next() {
			var it OrderItem
			var pName, pSKU sql.NullString
			if err := itemRows.Scan(&it.ID, &it.OrderID, &it.ProductID, &it.HSNSAC, &it.Quantity, &it.Unit, &it.PricePerUnit, &it.TotalPrice, &pName, &pSKU); err == nil {
				if pName.Valid {
					var skuPtr *string
					if pSKU.Valid {
						sVal := pSKU.String
						skuPtr = &sVal
					}
					it.Product = &Product{ID: it.ProductID, Name: pName.String, SKU: skuPtr}
				}
				if pos, ok := byID[it.OrderID]; ok {
					orders[pos].Items = append(orders[pos].Items, it)
				}
			}
		}
	}
	return orders, nil
}

func (s *Store) GetInvoice(ctx context.Context, idOrOrderID string) (*InvoiceDetail, error) {
	db, err := s.getDB()
	if err != nil {
		return nil, err
	}
	var inv Invoice
	var o Order
	err = db.QueryRowContext(ctx, `
		SELECT inv."id", inv."orderId", inv."invoiceNumber", inv."issuedAt",
		       o."id", o."channel"::text, o."subTotal", o."discount", o."taxRate", o."taxAmount",
		       o."totalAmount", o."receivedAmount", o."balance", o."customerDetails", o."orderDate"
		FROM "Invoice" inv
		JOIN "Order" o ON o."id" = inv."orderId"
		WHERE inv."id"::text = $1 OR inv."orderId"::text = $1 OR inv."invoiceNumber" = $1
		LIMIT 1
	`, idOrOrderID).Scan(
		&inv.ID, &inv.OrderID, &inv.InvoiceNumber, &inv.IssuedAt,
		&o.ID, &o.Channel, &o.SubTotal, &o.Discount, &o.TaxRate, &o.TaxAmount,
		&o.TotalAmount, &o.ReceivedAmount, &o.Balance, &o.CustomerDetails, &o.OrderDate,
	)
	if err != nil {
		s.markError(err)
		return nil, err
	}
	cgst := round2(o.TaxAmount / 2.0)
	sgst := round2(o.TaxAmount - cgst)
	o.CGST = cgst
	o.SGST = sgst
	o.Invoice = &inv

	items := make([]OrderItem, 0)
	rows, err := db.QueryContext(ctx, `
		SELECT oi."id", oi."orderId", oi."productId", oi."hsnSac", oi."quantity", oi."unit", oi."pricePerUnit", oi."totalPrice",
		       p."name", p."sku"
		FROM "OrderItem" oi
		LEFT JOIN "Product" p ON p."id" = oi."productId"
		WHERE oi."orderId" = $1
	`, o.ID)
	if err == nil {
		defer rows.Close()
		for rows.Next() {
			var it OrderItem
			var pName, pSKU sql.NullString
			if err := rows.Scan(&it.ID, &it.OrderID, &it.ProductID, &it.HSNSAC, &it.Quantity, &it.Unit, &it.PricePerUnit, &it.TotalPrice, &pName, &pSKU); err == nil {
				if pName.Valid {
					var skuPtr *string
					if pSKU.Valid {
						sVal := pSKU.String
						skuPtr = &sVal
					}
					it.Product = &Product{ID: it.ProductID, Name: pName.String, SKU: skuPtr}
				}
				items = append(items, it)
			}
		}
	}
	o.Items = items
	return &InvoiceDetail{
		Invoice: inv,
		Order:   o,
		Items:   items,
		CGST:    cgst,
		SGST:    sgst,
	}, nil
}
