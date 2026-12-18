package engine_test

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"slyn-sync/internal/config"
	"slyn-sync/internal/drivers"
	"slyn-sync/internal/engine"
	"slyn-sync/internal/ledger"
)

type emptyFlipkartDriver struct{}

func (d *emptyFlipkartDriver) Name() string                                          { return ledger.ChannelFlipkart }
func (d *emptyFlipkartDriver) CheckSession(ctx context.Context) (bool, error)        { return true, nil }
func (d *emptyFlipkartDriver) FetchLiveCatalog(ctx context.Context) ([]drivers.CatalogVariation, error) {
	return []drivers.CatalogVariation{}, nil
}
func (d *emptyFlipkartDriver) PushStock(ctx context.Context, req drivers.StockPushRequest) error {
	return nil
}
func (d *emptyFlipkartDriver) PollOrders(ctx context.Context, status int, orderType string) ([]drivers.ChannelOrder, error) {
	return nil, nil
}
func (d *emptyFlipkartDriver) PollReturns(ctx context.Context, shipmentStatus string) ([]drivers.ChannelReturn, error) {
	return nil, nil
}

func TestSingleChannelFlipkartOnlyWithMeeshoDisabled(t *testing.T) {
	l, err := ledger.Open(filepath.Join(t.TempDir(), "sessions.db"), ledger.RealClock{}, 0)
	if err != nil {
		t.Fatalf("open ledger: %v", err)
	}
	defer l.Close()

	cfg := config.Config{
		ShadowMode:      true,
		MeeshoEnabled:   false,
		FlipkartEnabled: true,
	}
	eng := engine.New(cfg, l, []drivers.ChannelDriver{&emptyFlipkartDriver{}}, nil)

	summary, err := eng.RunTick(context.Background())
	if err != nil {
		t.Fatalf("expected 0-listing single-channel tick to succeed, got %v", err)
	}
	for _, w := range summary.Warnings {
		if strings.Contains(w, "missing_channel=MEESHO") {
			t.Fatalf("MEESHO_ENABLED=false must not emit missing-channel warnings, got %q", w)
		}
	}
}
