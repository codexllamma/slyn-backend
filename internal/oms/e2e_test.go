package oms_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	_ "github.com/lib/pq"

	"slyn-sync/internal/meeshomock"
	"slyn-sync/internal/oms"
)

func envOr(k, fallback string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return fallback
}

func newMeeshoTestServer(store *meeshomock.Store) *httptest.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /meesho/state", func(w http.ResponseWriter, r *http.Request) {
		st, err := store.State(r.Context())
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		_ = json.NewEncoder(w).Encode(st)
	})
	mux.HandleFunc("POST /meesho/stock", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			SKU   string `json:"sku"`
			Stock int    `json:"stock"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		row, err := store.SetStock(r.Context(), req.SKU, req.Stock)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		_ = json.NewEncoder(w).Encode(row)
	})
	mux.HandleFunc("POST /meesho/orders", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			SKU    string `json:"sku"`
			Qty    int    `json:"qty"`
			Status string `json:"status"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		ord, err := store.CreateOrder(r.Context(), req.SKU, req.Qty, req.Status)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		_ = json.NewEncoder(w).Encode(ord)
	})
	mux.HandleFunc("POST /meesho/orders/{order_id}/approve", func(w http.ResponseWriter, r *http.Request) {
		ord, err := store.ApproveOrder(r.Context(), r.PathValue("order_id"))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		_ = json.NewEncoder(w).Encode(ord)
	})
	mux.HandleFunc("POST /meesho/orders/{order_id}/cancel", func(w http.ResponseWriter, r *http.Request) {
		ord, err := store.CancelOrder(r.Context(), r.PathValue("order_id"))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		_ = json.NewEncoder(w).Encode(ord)
	})
	mux.HandleFunc("POST /meesho/returns", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			OrderID string `json:"order_id"`
			Qty     int    `json:"qty"`
			Status  string `json:"status"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		ret, err := store.CreateReturn(r.Context(), req.OrderID, req.Qty, req.Status)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		_ = json.NewEncoder(w).Encode(ret)
	})
	mux.HandleFunc("POST /meesho/returns/{return_id}/status", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Status string `json:"status"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		ret, err := store.UpdateReturnStatus(r.Context(), r.PathValue("return_id"), req.Status)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		_ = json.NewEncoder(w).Encode(ret)
	})
	mux.HandleFunc("POST /meesho/outage", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Enabled bool `json:"enabled"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		_ = json.NewEncoder(w).Encode(map[string]bool{"meesho_outage": store.SetOutage(req.Enabled)})
	})
	mux.HandleFunc("POST /meesho/reset", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Stock int `json:"stock"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		if err := store.Reset(r.Context(), req.Stock); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]string{"status": "reset"})
	})
	return httptest.NewServer(mux)
}

func TestAllEightScenarios(t *testing.T) {
	ctx := context.Background()
	meeshoDSN := envOr("MEESHO_DB_URL", "postgres://postgres:postgres@127.0.0.1:5433/meesho_db?sslmode=disable")
	internalDSN := envOr("INTERNAL_DB_URL", "postgres://postgres:postgres@127.0.0.1:5434/internal_db?sslmode=disable")

	meeshoDB, err := sql.Open("postgres", meeshoDSN)
	if err != nil {
		t.Fatalf("open meesho_db: %v", err)
	}
	defer meeshoDB.Close()
	if err := meeshoDB.PingContext(ctx); err != nil {
		t.Skipf("meesho_db not reachable (%v); skipping Postgres E2E test", err)
	}

	internalDB, err := sql.Open("postgres", internalDSN)
	if err != nil {
		t.Fatalf("open internal_db: %v", err)
	}
	defer internalDB.Close()
	if err := internalDB.PingContext(ctx); err != nil {
		t.Skipf("internal_db not reachable (%v); skipping Postgres E2E test", err)
	}

	mStore := meeshomock.NewStore(meeshoDB)
	if err := mStore.InitSchema(ctx); err != nil {
		t.Fatalf("init meesho schema: %v", err)
	}
	mSrv := newMeeshoTestServer(mStore)
	defer mSrv.Close()

	eng := oms.NewEngine(internalDB, oms.NewMeeshoClient(mSrv.URL))
	if err := eng.InitSchema(ctx); err != nil {
		t.Fatalf("init internal schema: %v", err)
	}

	mustStep := func(tc string, idx int) oms.StepResult {
		t.Helper()
		res, err := eng.RunScenarioStep(ctx, tc, idx)
		if err != nil {
			t.Fatalf("%s step %d failed: %v", tc, idx, err)
		}
		return res
	}
	assertStocks := func(tc string, wantInt, wantMsh int) {
		t.Helper()
		intl, err := eng.State(ctx)
		if err != nil {
			t.Fatalf("%s internal state: %v", tc, err)
		}
		msh, err := mStore.State(ctx)
		if err != nil {
			t.Fatalf("%s meesho state: %v", tc, err)
		}
		if intl.Stock.Stock != wantInt {
			t.Fatalf("%s internal_stock = %d, want %d", tc, intl.Stock.Stock, wantInt)
		}
		if msh.Stock.Stock != wantMsh {
			t.Fatalf("%s meesho_stock = %d, want %d", tc, msh.Stock.Stock, wantMsh)
		}
	}

	// TC-1: Basic Inbound Approved Order (5 -> 4)
	if _, err := eng.LoadScenario(ctx, "TC-1"); err != nil {
		t.Fatal(err)
	}
	mustStep("TC-1", 0)
	r1 := mustStep("TC-1", 1)
	if r1.Proof.FinalStock != 4 || r1.Proof.DeltaMsh != -1 || r1.Proof.InternalCheckStatus != "VERIFIED" || r1.Proof.MeeshoCheckStatus != "VERIFIED" {
		t.Fatalf("TC-1 unexpected proof: %+v", r1.Proof)
	}
	assertStocks("TC-1", 4, 4)

	// TC-2: Dual Conflict (5 + (-1) + (-1) = 3)
	if _, err := eng.LoadScenario(ctx, "TC-2"); err != nil {
		t.Fatal(err)
	}
	mustStep("TC-2", 0)
	mustStep("TC-2", 1)
	r2 := mustStep("TC-2", 2)
	if r2.Proof.FinalStock != 3 || r2.Proof.DeltaInt != -1 || r2.Proof.DeltaMsh != -1 {
		t.Fatalf("TC-2 unexpected proof: %+v", r2.Proof)
	}
	assertStocks("TC-2", 3, 3)

	// TC-3: Unapproved Order & Return Claim Gate
	if _, err := eng.LoadScenario(ctx, "TC-3"); err != nil {
		t.Fatal(err)
	}
	mustStep("TC-3", 0)
	r3a := mustStep("TC-3", 1)
	if r3a.Proof.FinalStock != 5 || len(r3a.Proof.EvaluatedEvents) != 3 {
		t.Fatalf("TC-3 sync 1 unexpected: %+v", r3a.Proof)
	}
	for _, ev := range r3a.Proof.EvaluatedEvents {
		if ev.Decision != "IGNORED" {
			t.Fatalf("TC-3 sync 1 expected IGNORED for %s, got %s", ev.ID, ev.Decision)
		}
	}
	mustStep("TC-3", 2)
	r3b := mustStep("TC-3", 3)
	if r3b.Proof.FinalStock != 4 {
		t.Fatalf("TC-3 sync 2 expected 4, got %d", r3b.Proof.FinalStock)
	}
	assertStocks("TC-3", 4, 4)

	// TC-4: Order Approved -> Return In-Transit -> Return Processed
	if _, err := eng.LoadScenario(ctx, "TC-4"); err != nil {
		t.Fatal(err)
	}
	mustStep("TC-4", 0)
	if r := mustStep("TC-4", 1); r.Proof.FinalStock != 4 {
		t.Fatalf("TC-4 sync 1 got %d, want 4", r.Proof.FinalStock)
	}
	mustStep("TC-4", 2)
	if r := mustStep("TC-4", 3); r.Proof.FinalStock != 4 {
		t.Fatalf("TC-4 sync 2 got %d, want 4", r.Proof.FinalStock)
	}
	mustStep("TC-4", 4)
	if r := mustStep("TC-4", 5); r.Proof.FinalStock != 5 {
		t.Fatalf("TC-4 sync 3 got %d, want 5", r.Proof.FinalStock)
	}
	assertStocks("TC-4", 5, 5)

	// TC-5: Order Approved (qty 2) -> Cancelled -> Duplicate Replay
	if _, err := eng.LoadScenario(ctx, "TC-5"); err != nil {
		t.Fatal(err)
	}
	mustStep("TC-5", 0)
	if r := mustStep("TC-5", 1); r.Proof.FinalStock != 3 {
		t.Fatalf("TC-5 sync 1 got %d, want 3", r.Proof.FinalStock)
	}
	mustStep("TC-5", 2)
	if r := mustStep("TC-5", 3); r.Proof.FinalStock != 5 {
		t.Fatalf("TC-5 sync 2 got %d, want 5", r.Proof.FinalStock)
	}
	if r := mustStep("TC-5", 4); r.Proof.FinalStock != 5 || r.Proof.DeltaMsh != 0 || r.Proof.DeltaInt != 0 {
		t.Fatalf("TC-5 sync 3 expected strict no-op at 5, got %+v", r.Proof)
	}
	assertStocks("TC-5", 5, 5)

	// TC-6: Manual Seller Panel Drift Self-Healing (99 -> 5)
	if _, err := eng.LoadScenario(ctx, "TC-6"); err != nil {
		t.Fatal(err)
	}
	mustStep("TC-6", 0)
	r6 := mustStep("TC-6", 1)
	if r6.Proof.MeeshoCheckStatus != "DRIFT_DETECTED" || r6.Proof.FinalStock != 5 {
		t.Fatalf("TC-6 unexpected proof: %+v", r6.Proof)
	}
	assertStocks("TC-6", 5, 5)

	// TC-7: Drift (20) + Concurrent Approved Order (-1) -> 4
	if _, err := eng.LoadScenario(ctx, "TC-7"); err != nil {
		t.Fatal(err)
	}
	mustStep("TC-7", 0)
	r7 := mustStep("TC-7", 1)
	if r7.Proof.MeeshoCheckStatus != "DRIFT_DETECTED" || r7.Proof.DeltaMsh != -1 || r7.Proof.FinalStock != 4 {
		t.Fatalf("TC-7 unexpected proof: %+v", r7.Proof)
	}
	assertStocks("TC-7", 4, 4)

	// TC-8: Meesho Outage (500) & Outbox Recovery
	if _, err := eng.LoadScenario(ctx, "TC-8"); err != nil {
		t.Fatal(err)
	}
	mustStep("TC-8", 0)
	r8a := mustStep("TC-8", 1)
	if r8a.Proof.Status != "PUSH_FAILED_QUEUED_FOR_RETRY" || r8a.Proof.NewSnapInt != 5 || r8a.Proof.NewSnapMsh != 5 {
		t.Fatalf("TC-8 sync 1 unexpected proof: %+v", r8a.Proof)
	}
	assertStocks("TC-8 (during outage)", 3, 5)
	mustStep("TC-8", 2)
	r8b := mustStep("TC-8", 3)
	if r8b.Proof.Status != "SYNCED" || r8b.Proof.FinalStock != 3 || r8b.Proof.NewSnapInt != 3 || r8b.Proof.NewSnapMsh != 3 {
		t.Fatalf("TC-8 sync 2 unexpected proof: %+v", r8b.Proof)
	}
	assertStocks("TC-8 (after recovery)", 3, 3)
}
