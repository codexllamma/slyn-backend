package store_test

import (
	"testing"

	"slyn-sync/internal/store"
)

func TestCalculateOrderTotalsGSTAndSanitization(t *testing.T) {
	items := []store.OrderLineInput{
		{Quantity: "2", PricePerUnit: "1,000.00"},
		{Quantity: 1, Price: "500.50"},
		{Quantity: "invalid", PricePerUnit: "999"},
	}
	totals := store.CalculateOrderTotals(items, store.OrderTotalsInput{
		Discount:       "500.50",
		ReceivedAmount: "1,000",
	})

	if totals.SubTotal != 2500.50 {
		t.Fatalf("expected subTotal 2500.50, got %v", totals.SubTotal)
	}
	if totals.TaxRate != 5.0 {
		t.Fatalf("expected default taxRate 5.0, got %v", totals.TaxRate)
	}
	// taxable = 2000.00, 5% tax = 100.00, CGST = 50.00, SGST = 50.00
	if totals.TaxAmount != 100.0 || totals.CGST != 50.0 || totals.SGST != 50.0 {
		t.Fatalf("unexpected tax split: tax=%v cgst=%v sgst=%v", totals.TaxAmount, totals.CGST, totals.SGST)
	}
	if totals.TotalAmount != 2100.0 {
		t.Fatalf("expected totalAmount 2100, got %v", totals.TotalAmount)
	}
	if totals.Balance != 1100.0 {
		t.Fatalf("expected balance 1100, got %v", totals.Balance)
	}
}

func TestParseAndValidateCSV(t *testing.T) {
	t.Run("strips BOM, ignores blank rows and extra columns, normalizes master_sku", func(t *testing.T) {
		csvData := "\xef\xbb\xbfMASTER_SKU,Title,Stock_Qty,Size,Base_Price,Extra_Unknown_Col\n" +
			"  shirt-blk-m ,Black Shirt,25,M,599,ignored_val\n" +
			"shirt-wht-l,White Shirt,10,L,649,ignored_val2\n" +
			",,,,,\n" +
			"\n"

		rows, errs := store.ParseAndValidateCSV([]byte(csvData))
		if len(errs) != 0 {
			t.Fatalf("expected 0 errors, got %+v", errs)
		}
		if len(rows) != 2 {
			t.Fatalf("expected 2 valid rows, got %d", len(rows))
		}
		if rows[0].MasterSKU != "SHIRT-BLK-M" || rows[0].StockQty != 25 {
			t.Fatalf("unexpected row[0]: %+v", rows[0])
		}
		if rows[1].MasterSKU != "SHIRT-WHT-L" || rows[1].StockQty != 10 {
			t.Fatalf("unexpected row[1]: %+v", rows[1])
		}
	})

	t.Run("rejects empty master_sku, duplicates, and negative/non-integer stock_qty", func(t *testing.T) {
		csvData := "master_sku,title,stock_qty\n" +
			",No SKU,5\n" +
			"DUP-1,First,5\n" +
			"  dup-1  ,Duplicate,3\n" +
			"NEG-1,Negative,-2\n" +
			"BAD-1,NonInt,abc\n"

		rows, errs := store.ParseAndValidateCSV([]byte(csvData))
		if len(rows) != 1 {
			t.Fatalf("expected 1 valid row, got %d", len(rows))
		}
		if len(errs) != 4 {
			t.Fatalf("expected 4 validation errors, got %d: %+v", len(errs), errs)
		}
	})

	t.Run("validates optional base_price, sales_category, and reorder_level", func(t *testing.T) {
		csvData := "master_sku,title,stock_qty,base_price,sales_category,reorder_level,flipkart_sku,meesho_sku\n" +
			"  OK-1  ,Valid Item,10,499.50, online_retail ,5, fk-1 , ms-1 \n" +
			"BAD-PRICE-STR,Bad Price,10,free,ONLINE_RETAIL,5,,\n" +
			"BAD-PRICE-NEG,Neg Price,10,-199,ONLINE_RETAIL,5,,\n" +
			"BAD-CAT,Bad Cat,10,200,RANDOM_CHANNEL,5,,\n" +
			"BAD-RL-NEG,Neg RL,10,200,WHOLESALE,-2,,\n" +
			"BAD-RL-STR,Str RL,10,200,OFFLINE_RETAIL,ten,,\n"

		rows, errs := store.ParseAndValidateCSV([]byte(csvData))
		if len(rows) != 1 {
			t.Fatalf("expected 1 valid row, got %d", len(rows))
		}
		if rows[0].MasterSKU != "OK-1" || rows[0].BasePrice != 499.50 || rows[0].SalesCategory != "ONLINE_RETAIL" || rows[0].ReorderLevel != 5 || rows[0].FlipkartSKU != "FK-1" || rows[0].MeeshoSKU != "MS-1" {
			t.Fatalf("unexpected valid row: %+v", rows[0])
		}
		if len(errs) != 5 {
			t.Fatalf("expected 5 validation errors, got %d: %+v", len(errs), errs)
		}
	})
}
