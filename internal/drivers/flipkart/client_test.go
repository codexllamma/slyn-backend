package flipkart_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"slyn-sync/internal/config"
	"slyn-sync/internal/drivers"
	"slyn-sync/internal/drivers/flipkart"
	"slyn-sync/internal/ledger"
)

func TestFlipkartCSRFBatchPushOrdersAndReturnsQuirk(t *testing.T) {
	const csrfVal = "test-csrf-token-999"

	var sawRESTCSRF, sawGQLCSRF string
	var pushedBody map[string]struct {
		ProductID string `json:"product_id"`
		Locations []struct {
			ID        string `json:"id"`
			Inventory int    `json:"inventory"`
		} `json:"locations"`
	}

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/napi/listing/listingsDataForStates":
			sawRESTCSRF = r.Header.Get("FK-CSRF-TOKEN")
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"count": 1,
				"listing_data_response": []map[string]any{
					{
						"sku_id":          "SKU-OK",
						"product_id":      "FSN1",
						"listing_id":      "LST1",
						"service_profile": "NON_FBF",
					},
				},
			})

		case r.Method == http.MethodPost && r.URL.Path == "/napi/listing/listingsStockCount":
			sawRESTCSRF = r.Header.Get("FK-CSRF-TOKEN")
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"LST1": map[string]any{
					"NON_FBF": []map[string]any{
						{"quantity": 7, "reserved": 0, "locationId": "LOC-DISCOVERED-NONFBF"},
					},
				},
			})

		case r.Method == http.MethodPost && r.URL.Path == "/napi/sfx/updateListingsInventoryViaSigs":
			sawRESTCSRF = r.Header.Get("FK-CSRF-TOKEN")
			_ = json.NewDecoder(r.Body).Decode(&pushedBody)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"SKU-OK":   map[string]any{"status": "SUCCESS"},
				"SKU-FAIL": map[string]any{"status": "FAILURE", "message": "invalid fsn"},
			})

		case r.Method == http.MethodPost && r.URL.Path == "/orchestrator/graphql":
			sawGQLCSRF = r.Header.Get("fk-csrf-token")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{
					"filteredShipmentGroups": map[string]any{
						"shipmentGroups": []map[string]any{
							{
								"shipments": []map[string]any{
									{
										"orderId":      "OD1001",
										"orderItemId":  "OI:33445566",
										"sku":          "SKU-OK",
										"quantity":     2,
										"status":       "Pending",
										"creationTime": "2026-03-01T10:00:00",
									},
									{
										"orderId":      "OD1002",
										"orderItemId":  "OI:77889900",
										"sku":          "SKU-OK",
										"quantity":     1,
										"status":       "Cancelled",
										"creationTime": "2026-03-01T11:30:00",
									},
								},
							},
						},
					},
				},
			})

		case r.Method == http.MethodPost && r.URL.Path == "/napi/graphql":
			sawGQLCSRF = r.Header.Get("fk-csrf-token")
			var reqBody struct {
				Variables struct {
					State string `json:"state"`
				} `json:"variables"`
			}
			_ = json.NewDecoder(r.Body).Decode(&reqBody)
			if reqBody.Variables.State == "completed" {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"data": map[string]any{
						"returns_getSelfShipReturns": map[string]any{
							"hasMore":  false,
							"nextPage": 1,
							"items": []map[string]any{
								{
									"returnId":            "RI:RET-2",
									"orderItemId":         "OI:99998888",
									"sku":                 "SKU-OK",
									"status":              "completed",
									"returnCompletedDate": "2026-03-03T12:00:00",
								},
							},
						},
					},
				})
			} else {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"data": map[string]any{
						"returns_getSelfShipReturns": map[string]any{
							"hasMore":  false,
							"nextPage": 1,
							"items": []map[string]any{
								{
									"returnId":            "RI:RET-1",
									"orderItemId":         "OI:33445566",
									"sku":                 "SKU-OK",
									"status":              "return_request",
									"returnRequestedDate": "2026-03-02T10:00:00",
								},
							},
						},
					},
				})
			}

		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer ts.Close()

	cfg := config.Config{
		FlipkartBaseURL:    ts.URL,
		FlipkartSellerID:   "8bffc58ee7d24ef5",
		FlipkartLocationID: "",
		FlipkartCookieFile: filepath.Join(t.TempDir(), "fk_cookies.json"),
	}
	client := flipkart.NewClient(cfg)

	// Without cookie, CheckSession must fail with ErrSessionExpired
	if _, err := client.CheckSession(context.Background()); err == nil {
		t.Fatalf("expected ErrSessionExpired without CSRF cookie")
	}

	if err := client.ReloadCookiesFromHeader(flipkart.CSRFCookieName + "=" + csrfVal + "; sid=abc"); err != nil {
		t.Fatalf("ReloadCookiesFromHeader: %v", err)
	}

	// 1. CheckSession discovers NON_FBF locationId & injects FK-CSRF-TOKEN
	ok, err := client.CheckSession(context.Background())
	if err != nil || !ok {
		t.Fatalf("CheckSession failed: ok=%v err=%v", ok, err)
	}
	if sawRESTCSRF != csrfVal {
		t.Fatalf("expected FK-CSRF-TOKEN=%q, got %q", csrfVal, sawRESTCSRF)
	}
	if client.LocationID() != "LOC-DISCOVERED-NONFBF" {
		t.Fatalf("expected discovered locationId LOC-DISCOVERED-NONFBF, got %q", client.LocationID())
	}

	// 2. Batched PushStockBatch verifies per-SKU success/failure
	errs := client.PushStockBatch(context.Background(), []drivers.StockPushRequest{
		{ProductID: "p1", SKUId: "SKU-OK", FSN: "FSN1", Inventory: 7},
		{ProductID: "p2", SKUId: "SKU-FAIL", FSN: "FSN2", Inventory: 3},
	})
	if _, ok := errs["SKU-OK"]; ok {
		t.Fatalf("expected SKU-OK to succeed, got %v", errs["SKU-OK"])
	}
	if _, ok := errs["SKU-FAIL"]; !ok {
		t.Fatalf("expected SKU-FAIL to report failure")
	}
	if pushedBody["SKU-OK"].Locations[0].ID != "LOC-DISCOVERED-NONFBF" || pushedBody["SKU-OK"].Locations[0].Inventory != 7 {
		t.Fatalf("unexpected pushed body for SKU-OK: %+v", pushedBody["SKU-OK"])
	}

	// 3. PollOrders strips OI: prefix, parses Asia/Kolkata creationTime, maps Cancelled -> CANCELLED
	orders, err := client.PollOrders(context.Background(), 1, "pending")
	if err != nil {
		t.Fatalf("PollOrders: %v", err)
	}
	if sawGQLCSRF != csrfVal {
		t.Fatalf("expected fk-csrf-token=%q, got %q", csrfVal, sawGQLCSRF)
	}
	if len(orders) != 2 {
		t.Fatalf("expected 2 orders, got %d", len(orders))
	}
	if orders[0].SubOrderNum != "33445566" || orders[0].Status != ledger.StatusPlaced || orders[0].OrderCreatedAt == 0 {
		t.Fatalf("unexpected order[0]: %+v", orders[0])
	}
	if orders[1].SubOrderNum != "77889900" || orders[1].Status != ledger.StatusCancelled {
		t.Fatalf("unexpected order[1]: %+v", orders[1])
	}

	// 4. PollReturns ignores cancelled_on & mark_DNE when status == "created"
	returns, err := client.PollReturns(context.Background(), "")
	if err != nil {
		t.Fatalf("PollReturns: %v", err)
	}
	if len(returns) != 2 {
		t.Fatalf("expected 2 returns, got %d", len(returns))
	}
	if returns[0].SubOrderNum != "33445566" || returns[0].Status != ledger.StatusReturnInTransit {
		t.Fatalf("expected RETURN_IN_TRANSIT despite cancelled_on/mark_DNE, got %+v", returns[0])
	}
	if returns[1].SubOrderNum != "99998888" || returns[1].Status != ledger.StatusReturnDelivered {
		t.Fatalf("expected RETURN_DELIVERED, got %+v", returns[1])
	}
}

func TestFlipkartCheckSessionFallbackOn404AndLoginHTML(t *testing.T) {
	const csrfVal = "test-csrf-fallback"

	t.Run("404 HTML error page is NOT classified as ErrSessionExpired", func(t *testing.T) {
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte("<!DOCTYPE html><html><body>404 Not Found - login</body></html>"))
		}))
		defer ts.Close()

		client := flipkart.NewClient(config.Config{
			FlipkartBaseURL:    ts.URL,
			FlipkartSellerID:   "seller-1",
			FlipkartLocationID: "LOC-CONFIGURED",
			FlipkartCookieFile: filepath.Join(t.TempDir(), "fk_cookies.json"),
		})
		if err := client.ReloadCookiesFromHeader(flipkart.CSRFCookieName + "=" + csrfVal); err != nil {
			t.Fatalf("ReloadCookiesFromHeader: %v", err)
		}

		ok, err := client.CheckSession(context.Background())
		if ok || err == nil {
			t.Fatalf("expected non-nil error on 404, got ok=%v err=%v", ok, err)
		}
		if errors.Is(err, drivers.ErrSessionExpired) {
			t.Fatalf("HTTP 404 must NOT be classified as ErrSessionExpired, got %v", err)
		}
	})

	t.Run("login HTML redirect on 200 returns ErrSessionExpired", func(t *testing.T) {
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("<!DOCTYPE html><html><body>Please Sign In to Seller Hub</body></html>"))
		}))
		defer ts.Close()

		client := flipkart.NewClient(config.Config{
			FlipkartBaseURL:    ts.URL,
			FlipkartSellerID:   "seller-1",
			FlipkartLocationID: "LOC-CONFIGURED",
			FlipkartCookieFile: filepath.Join(t.TempDir(), "fk_cookies.json"),
		})
		if err := client.ReloadCookiesFromHeader(flipkart.CSRFCookieName + "=" + csrfVal); err != nil {
			t.Fatalf("ReloadCookiesFromHeader: %v", err)
		}

		ok, err := client.CheckSession(context.Background())
		if ok || !errors.Is(err, drivers.ErrSessionExpired) {
			t.Fatalf("expected ErrSessionExpired on login HTML, got ok=%v err=%v", ok, err)
		}
	})

	t.Run("configured FLIPKART_LOCATION_ID is preserved", func(t *testing.T) {
		var gotBatchSize float64
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			if r.URL.Path == "/napi/listing/listingsDataForStates" {
				var payload struct {
					Column struct {
						Pagination struct {
							BatchSize float64 `json:"batch_size"`
						} `json:"pagination"`
					} `json:"column"`
				}
				_ = json.NewDecoder(r.Body).Decode(&payload)
				gotBatchSize = payload.Column.Pagination.BatchSize
				_ = json.NewEncoder(w).Encode(map[string]any{
					"count": 1,
					"listing_data_response": []map[string]any{
						{"sku_id": "SKU-1", "listing_id": "LST1", "service_profile": "NON_FBF"},
					},
				})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"LST1": map[string]any{
					"NON_FBF": []map[string]any{
						{"quantity": 5, "locationId": "LOC-OTHER"},
					},
				},
			})
		}))
		defer ts.Close()

		client := flipkart.NewClient(config.Config{
			FlipkartBaseURL:    ts.URL,
			FlipkartSellerID:   "seller-1",
			FlipkartLocationID: "LOC-CONFIGURED",
			FlipkartCookieFile: filepath.Join(t.TempDir(), "fk_cookies.json"),
		})
		if err := client.ReloadCookiesFromHeader(flipkart.CSRFCookieName + "=" + csrfVal); err != nil {
			t.Fatalf("ReloadCookiesFromHeader: %v", err)
		}

		ok, err := client.CheckSession(context.Background())
		if err != nil || !ok {
			t.Fatalf("CheckSession failed: ok=%v err=%v", ok, err)
		}
		if gotBatchSize != 1 {
			t.Fatalf("expected batch_size=1 on CheckSession listings probe, got %v", gotBatchSize)
		}
		if client.LocationID() != "LOC-CONFIGURED" {
			t.Fatalf("expected LOC-CONFIGURED to be preserved, got %q", client.LocationID())
		}
	})
}
