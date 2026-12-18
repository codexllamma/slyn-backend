package store

import (
	"math"
	"strconv"
	"strings"
)

// OrderLineInput represents a line item for financial total calculations.
type OrderLineInput struct {
	Quantity     any
	PricePerUnit any
	Price        any
}

// OrderTotalsInput holds optional discount, taxRate (default 5.0%), and receivedAmount.
type OrderTotalsInput struct {
	Discount       any
	TaxRate        any
	ReceivedAmount any
}

// OrderTotals holds sanitized, finite order totals matching slynn/lib/orderMath.ts.
type OrderTotals struct {
	SubTotal       float64 `json:"subTotal"`
	Discount       float64 `json:"discount"`
	TaxRate        float64 `json:"taxRate"`
	TaxAmount      float64 `json:"taxAmount"`
	CGST           float64 `json:"cgst"`
	SGST           float64 `json:"sgst"`
	TotalAmount    float64 `json:"totalAmount"`
	ReceivedAmount float64 `json:"receivedAmount"`
	Balance        float64 `json:"balance"`
}

// ParseNumber safely parses numeric inputs (including comma-formatted strings like "42,600.00").
// Returns fallback when the input is empty, nil, or non-finite.
func ParseNumber(value any, fallback float64) float64 {
	if value == nil {
		return fallback
	}
	switch v := value.(type) {
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return fallback
		}
		return v
	case float32:
		f := float64(v)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return fallback
		}
		return f
	case int:
		return float64(v)
	case int64:
		return float64(v)
	case string:
		cleaned := strings.TrimSpace(strings.ReplaceAll(v, ",", ""))
		if cleaned == "" {
			return fallback
		}
		parsed, err := strconv.ParseFloat(cleaned, 64)
		if err != nil || math.IsNaN(parsed) || math.IsInf(parsed, 0) {
			return fallback
		}
		return parsed
	default:
		return fallback
	}
}

func round2(v float64) float64 {
	return math.Round(v*100) / 100
}

// CalculateOrderTotals computes order financial totals on the server from line items,
// matching slynn/lib/orderMath.ts (default 5% GST split 2.5% CGST + 2.5% SGST).
func CalculateOrderTotals(items []OrderLineInput, input OrderTotalsInput) OrderTotals {
	var rawSubTotal float64
	for _, item := range items {
		priceSrc := item.PricePerUnit
		if priceSrc == nil {
			priceSrc = item.Price
		}
		price := ParseNumber(priceSrc, 0)
		qty := math.Max(0, math.Trunc(ParseNumber(item.Quantity, 0)))
		rawSubTotal += price * qty
	}

	subTotal := round2(rawSubTotal)
	taxRate := math.Max(0, ParseNumber(input.TaxRate, 5.0))
	discount := math.Max(0, ParseNumber(input.Discount, 0))
	taxable := math.Max(0, subTotal-discount)
	taxAmount := round2((taxable * taxRate) / 100.0)
	cgst := round2(taxAmount / 2.0)
	sgst := round2(taxAmount - cgst)
	totalAmount := math.Round(taxable + taxAmount)
	receivedAmount := math.Max(0, ParseNumber(input.ReceivedAmount, 0))
	balance := round2(totalAmount - receivedAmount)

	return OrderTotals{
		SubTotal:       subTotal,
		Discount:       discount,
		TaxRate:        taxRate,
		TaxAmount:      taxAmount,
		CGST:           cgst,
		SGST:           sgst,
		TotalAmount:    totalAmount,
		ReceivedAmount: receivedAmount,
		Balance:        balance,
	}
}
