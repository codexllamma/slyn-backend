package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"slyn-sync/internal/config"
	"slyn-sync/internal/drivers"
	"slyn-sync/internal/drivers/flipkart"
	"slyn-sync/internal/drivers/meesho"
)

func main() {
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(1)
	}

	cfg := config.LoadFromEnv()
	cmd := strings.ToLower(strings.TrimSpace(os.Args[1]))

	var err error
	switch cmd {
	case "login":
		err = runLogin(cfg, os.Args[2:])
	case "read":
		err = runRead(cfg, os.Args[2:])
	case "write":
		err = runWrite(cfg, os.Args[2:])
	default:
		printUsage()
		os.Exit(1)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "ERROR: %v\n", err)
		os.Exit(1)
	}
}

func printUsage() {
	fmt.Fprintf(os.Stderr, `Usage:
  probe login --channel meesho|flipkart|all [--refresh]
  probe read  --channel meesho|flipkart|all
  probe write --channel meesho|flipkart --sku <id> --qty <n> [--execute]
`)
}

func runLogin(cfg config.Config, args []string) error {
	fs := flag.NewFlagSet("login", flag.ExitOnError)
	ch := fs.String("channel", "all", "Channel: meesho|flipkart|all")
	refresh := fs.Bool("refresh", false, "Run Playwright session refresh script before verifying")
	_ = fs.Parse(args)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	targets := expandChannels(*ch)
	results := make(map[string]any)

	for _, target := range targets {
		switch target {
		case "meesho":
			mc := meesho.NewClient(cfg)
			if *refresh {
				if err := mc.RefreshSession(ctx); err != nil {
					results["meesho"] = map[string]any{"valid": false, "error": err.Error()}
					continue
				}
			}
			valid, err := mc.CheckSession(ctx)
			entry := map[string]any{
				"supplier_id":   cfg.MeeshoSupplierID,
				"identifier":    cfg.MeeshoIdentifier,
				"supplier_name": cfg.MeeshoSupplierName,
				"valid":         valid && err == nil,
			}
			if err != nil {
				entry["error"] = err.Error()
			}
			results["meesho"] = entry

		case "flipkart":
			fc := flipkart.NewClient(cfg)
			if *refresh {
				if err := fc.RefreshSession(ctx); err != nil {
					results["flipkart"] = map[string]any{"valid": false, "error": err.Error()}
					continue
				}
			}
			valid, err := fc.CheckSession(ctx)
			entry := map[string]any{
				"seller_id":   fc.SellerID(),
				"location_id": fc.LocationID(),
				"valid":       valid && err == nil,
			}
			if err != nil {
				entry["error"] = err.Error()
			}
			results["flipkart"] = entry
		}
	}

	printJSON(results)
	return nil
}

func runRead(cfg config.Config, args []string) error {
	fs := flag.NewFlagSet("read", flag.ExitOnError)
	ch := fs.String("channel", "all", "Channel: meesho|flipkart|all")
	_ = fs.Parse(args)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	targets := expandChannels(*ch)
	out := make(map[string]any)

	for _, target := range targets {
		var drv drivers.ChannelDriver
		switch target {
		case "meesho":
			drv = meesho.NewClient(cfg)
		case "flipkart":
			drv = flipkart.NewClient(cfg)
		}
		if drv == nil {
			continue
		}

		cat, catErr := drv.FetchLiveCatalog(ctx)
		orders, ordErr := drv.PollOrders(ctx, 1, "pending")
		returns, retErr := drv.PollReturns(ctx, "intransit")

		summary := map[string]any{
			"catalog_count": len(cat),
			"catalog_top5":  sliceTop5(cat),
			"orders_count":  len(orders),
			"orders_top5":   sliceTop5(orders),
			"returns_count": len(returns),
			"returns_top5":  sliceTop5(returns),
		}
		if catErr != nil {
			summary["catalog_error"] = catErr.Error()
		}
		if ordErr != nil {
			summary["orders_error"] = ordErr.Error()
		}
		if retErr != nil {
			summary["returns_error"] = retErr.Error()
		}
		out[target] = summary
	}

	printJSON(out)
	return nil
}

func runWrite(cfg config.Config, args []string) error {
	fs := flag.NewFlagSet("write", flag.ExitOnError)
	ch := fs.String("channel", "", "Channel: meesho|flipkart")
	sku := fs.String("sku", "", "Exact SKU ID to update")
	qty := fs.Int("qty", -1, "Target inventory quantity")
	execute := fs.Bool("execute", false, "Execute live stock update (default is dry-run)")
	_ = fs.Parse(args)

	target := strings.ToLower(strings.TrimSpace(*ch))
	if target != "meesho" && target != "flipkart" {
		return fmt.Errorf("--channel must be meesho or flipkart")
	}
	if strings.TrimSpace(*sku) == "" || *qty < 0 {
		return fmt.Errorf("--sku and non-negative --qty are required")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	switch target {
	case "meesho":
		mc := meesho.NewClient(cfg)
		catalog, err := mc.FetchLiveCatalog(ctx)
		if err != nil {
			return fmt.Errorf("fetch meesho catalog: %w", err)
		}
		var match *drivers.CatalogVariation
		sel := strings.TrimSpace(*sku)
		for i := range catalog {
			c := &catalog[i]
			styleVar := fmt.Sprintf("%s:%s", c.StyleID, c.Variation)
			prodVar := fmt.Sprintf("%d:%d", c.ProductID, c.VariationID)
			if (c.SKUId != "" && strings.EqualFold(c.SKUId, sel)) ||
				strings.EqualFold(styleVar, sel) ||
				strings.EqualFold(prodVar, sel) {
				match = c
				break
			}
		}
		if match == nil {
			var styleMatches []*drivers.CatalogVariation
			for i := range catalog {
				if catalog[i].StyleID != "" && strings.EqualFold(catalog[i].StyleID, sel) {
					styleMatches = append(styleMatches, &catalog[i])
				}
			}
			if len(styleMatches) == 1 {
				match = styleMatches[0]
			} else if len(styleMatches) > 1 {
				return fmt.Errorf("selector %q matched %d variations; specify style_id:variation (e.g. %s:%s) or product_id:variation_id (e.g. %d:%d)",
					sel, len(styleMatches), styleMatches[0].StyleID, styleMatches[0].Variation, styleMatches[0].ProductID, styleMatches[0].VariationID)
			}
		}
		if match == nil {
			return fmt.Errorf("SKU %q not found in live Meesho catalog", *sku)
		}
		payload, err := meesho.BuildUpdateStockPayload(cfg.MeeshoSupplierID, match.CatalogID, match.ProductID, match.VariationID, *qty)
		if err != nil {
			return err
		}
		plan := map[string]any{
			"dry_run": !*execute,
			"method":  "POST",
			"url":     cfg.MeeshoBaseURL + "/api/services/catalogManagement/updateStock",
			"headers": map[string]string{
				"content-type":   "application/json;charset=UTF-8",
				"identifier":     cfg.MeeshoIdentifier,
				"client-version": "v1",
			},
			"body": json.RawMessage(payload),
		}
		if !*execute {
			printJSON(plan)
			return nil
		}
		if err := mc.PushStock(ctx, drivers.StockPushRequest{
			CatalogID:           match.CatalogID,
			ExternalProductID:   match.ProductID,
			ExternalVariationID: match.VariationID,
			SKUId:               match.SKUId,
			Inventory:           *qty,
		}); err != nil {
			return err
		}
		recheck, _ := mc.FetchLiveCatalog(ctx)
		confirmed := -1
		for _, c := range recheck {
			if c.CatalogID == match.CatalogID && c.ProductID == match.ProductID && c.VariationID == match.VariationID {
				confirmed = c.Inventory
				break
			}
		}
		plan["executed"] = true
		plan["confirmed_live_inventory"] = confirmed
		printJSON(plan)
		return nil

	case "flipkart":
		fc := flipkart.NewClient(cfg)
		_, _ = fc.CheckSession(ctx)
		catalog, err := fc.FetchLiveCatalog(ctx)
		if err != nil {
			return fmt.Errorf("fetch flipkart catalog: %w", err)
		}
		var match *drivers.CatalogVariation
		for i := range catalog {
			if catalog[i].SKUId == *sku || strings.EqualFold(catalog[i].SKUId, *sku) {
				match = &catalog[i]
				break
			}
		}
		if match == nil {
			return fmt.Errorf("SKU %q not found in live Flipkart catalog", *sku)
		}
		req := drivers.StockPushRequest{
			SKUId:      match.SKUId,
			FSN:        match.FSN,
			LocationID: match.LocationID,
			Inventory:  *qty,
		}
		payload, err := fc.BuildPushStockPayload([]drivers.StockPushRequest{req})
		if err != nil {
			return err
		}
		plan := map[string]any{
			"dry_run": !*execute,
			"method":  "POST",
			"url":     fc.BaseURL() + "/napi/sfx/updateListingsInventoryViaSigs?inventoryUpdateSource=SD_listings_update_inventory",
			"headers": map[string]string{
				"Content-Type":  "application/json",
				"Accept":        "*/*",
				"FK-CSRF-TOKEN": "<from XyZ7pQ9rS2T1uV8wA3bC6dE4fG0h cookie>",
				"Origin":        "https://seller.flipkart.com",
				"Referer":       "https://seller.flipkart.com/index.html",
			},
			"body": json.RawMessage(payload),
		}
		if !*execute {
			printJSON(plan)
			return nil
		}
		if err := fc.PushStock(ctx, req); err != nil {
			return err
		}
		recheck, _ := fc.FetchLiveCatalog(ctx)
		confirmed := -1
		for _, c := range recheck {
			if c.SKUId == match.SKUId {
				confirmed = c.Inventory
				break
			}
		}
		plan["executed"] = true
		plan["confirmed_live_inventory"] = confirmed
		printJSON(plan)
		return nil
	}
	return nil
}

func expandChannels(ch string) []string {
	switch strings.ToLower(strings.TrimSpace(ch)) {
	case "meesho":
		return []string{"meesho"}
	case "flipkart":
		return []string{"flipkart"}
	default:
		return []string{"meesho", "flipkart"}
	}
}

func sliceTop5[T any](items []T) []T {
	if len(items) <= 5 {
		return items
	}
	return items[:5]
}

func printJSON(v any) {
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v)
}
