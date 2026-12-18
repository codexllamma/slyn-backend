package engine

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"slyn-sync/internal/drivers"
	"slyn-sync/internal/ledger"
)

// SystemStatusResponse is returned by GET /api/v1/status.
type SystemStatusResponse struct {
	Channels          map[string]ledger.ChannelHealthRow `json:"channels"`
	PendingRetryCount int                                `json:"pending_retry_count"`
	LastSyncAt        int64                              `json:"last_sync_at"`
	ShadowMode        bool                               `json:"shadow_mode"`
}

// ReconnectResult summarizes Tier 2 / Tier 3 / RetriggerAll outcomes.
type ReconnectResult struct {
	Status             string      `json:"status"`
	Channel            string      `json:"channel,omitempty"`
	RetriedOutboxCount int         `json:"retried_outbox_count"`
	SyncSummary        TickSummary `json:"sync_summary"`
}

// ErrReconnectInProgress is returned if a concurrent reconnect is already running for a channel.
var ErrReconnectInProgress = errors.New("reconnect already in progress for channel")

func (e *Engine) driverByName(channel string) drivers.ChannelDriver {
	ch := strings.ToUpper(strings.TrimSpace(channel))
	for _, d := range e.drivers {
		if strings.EqualFold(d.Name(), ch) {
			return d
		}
	}
	return nil
}

func (e *Engine) channelReconnectMutex(channel string) *sync.Mutex {
	ch := strings.ToUpper(strings.TrimSpace(channel))
	e.reconnectMapMu.Lock()
	defer e.reconnectMapMu.Unlock()
	if e.reconnectMu == nil {
		e.reconnectMu = make(map[string]*sync.Mutex)
	}
	m, ok := e.reconnectMu[ch]
	if !ok {
		m = &sync.Mutex{}
		e.reconnectMu[ch] = m
	}
	return m
}

// AutoReconnect runs Tier 1 / Tier 2 Playwright session refresh + CheckSession verification under a per-channel mutex.
func (e *Engine) AutoReconnect(ctx context.Context, channel string) error {
	ch := strings.ToUpper(strings.TrimSpace(channel))
	drv := e.driverByName(ch)
	if drv == nil {
		return fmt.Errorf("channel %s is not registered", ch)
	}
	sm, ok := drv.(drivers.SessionManager)
	if !ok {
		return fmt.Errorf("channel %s does not support session refresh", ch)
	}

	mu := e.channelReconnectMutex(ch)
	if !mu.TryLock() {
		return fmt.Errorf("%w: %s", ErrReconnectInProgress, ch)
	}
	defer mu.Unlock()

	refreshCtx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()

	if err := sm.RefreshSession(refreshCtx); err != nil {
		_ = e.ledger.UpsertChannelHealth(ctx, ch, ledger.HealthSessionExpired, err.Error(), false)
		return fmt.Errorf("auto-reconnect %s refresh failed: %w", ch, err)
	}

	valid, err := drv.CheckSession(refreshCtx)
	if err != nil || !valid {
		if err == nil {
			err = drivers.ErrSessionExpired
		}
		_ = e.ledger.UpsertChannelHealth(ctx, ch, ledger.HealthSessionExpired, err.Error(), false)
		if ch == ledger.ChannelMeesho {
			e.meeshoSessionValid.Store(false)
		}
		return fmt.Errorf("auto-reconnect %s verification failed: %w", ch, err)
	}

	if ch == ledger.ChannelMeesho {
		e.meeshoSessionValid.Store(true)
	}
	_ = e.ledger.UpsertChannelHealth(ctx, ch, ledger.HealthActive, "", true)
	return nil
}

// AutoReconnectAndRetrigger implements Tier 2 recovery:
// Playwright login -> reload cookies -> CheckSession -> ACTIVE -> reset FAILED/DEAD_LETTER outbox -> RunTick.
func (e *Engine) AutoReconnectAndRetrigger(ctx context.Context, channel string) (ReconnectResult, error) {
	ch := strings.ToUpper(strings.TrimSpace(channel))
	if err := e.AutoReconnect(ctx, ch); err != nil {
		return ReconnectResult{}, err
	}

	retried, err := e.ledger.ResetOutboxForChannel(ctx, ch)
	if err != nil {
		return ReconnectResult{}, fmt.Errorf("reset outbox for %s: %w", ch, err)
	}

	summary, tickErr := e.RunTick(ctx)
	res := ReconnectResult{
		Status:             "ok",
		Channel:            ch,
		RetriedOutboxCount: retried,
		SyncSummary:        summary,
	}
	if tickErr != nil {
		return res, tickErr
	}
	return res, nil
}

// ReloadCookiesAndRetrigger implements Tier 3 manual cookie override.
func (e *Engine) ReloadCookiesAndRetrigger(ctx context.Context, channel, cookieHeader string, cookiesJSON []byte, retrigger bool) (ReconnectResult, error) {
	ch := strings.ToUpper(strings.TrimSpace(channel))
	drv := e.driverByName(ch)
	if drv == nil {
		return ReconnectResult{}, fmt.Errorf("channel %s is not registered", ch)
	}
	sm, ok := drv.(drivers.SessionManager)
	if !ok {
		return ReconnectResult{}, fmt.Errorf("channel %s does not support cookie reload", ch)
	}

	if strings.TrimSpace(cookieHeader) != "" {
		if err := sm.ReloadCookiesFromHeader(cookieHeader); err != nil {
			return ReconnectResult{}, err
		}
	} else if len(cookiesJSON) > 0 {
		if err := sm.ReloadCookiesFromJSON(cookiesJSON); err != nil {
			return ReconnectResult{}, err
		}
	} else {
		return ReconnectResult{}, errors.New("provide cookie_header or cookies array")
	}

	valid, err := drv.CheckSession(ctx)
	if err != nil || !valid {
		if err == nil {
			err = drivers.ErrSessionExpired
		}
		if ch == ledger.ChannelMeesho {
			e.meeshoSessionValid.Store(false)
		}
		_ = e.ledger.UpsertChannelHealth(ctx, ch, ledger.HealthSessionExpired, err.Error(), false)
		return ReconnectResult{}, fmt.Errorf("%w: %v", drivers.ErrSessionExpired, err)
	}

	if ch == ledger.ChannelMeesho {
		e.meeshoSessionValid.Store(true)
	}
	_ = e.ledger.UpsertChannelHealth(ctx, ch, ledger.HealthActive, "", true)

	if !retrigger {
		return ReconnectResult{
			Status:  "ok",
			Channel: ch,
		}, nil
	}

	res, err := e.RetriggerAll(ctx)
	res.Channel = ch
	return res, err
}

// RetriggerAll resets all FAILED/DEAD_LETTER outbox rows to PENDING and runs an immediate serialized RunTick.
func (e *Engine) RetriggerAll(ctx context.Context) (ReconnectResult, error) {
	retried, err := e.ledger.ResetOutboxForChannel(ctx, "")
	if err != nil {
		return ReconnectResult{}, err
	}
	summary, tickErr := e.RunTick(ctx)
	res := ReconnectResult{
		Status:             "ok",
		RetriedOutboxCount: retried,
		SyncSummary:        summary,
	}
	if tickErr != nil {
		return res, tickErr
	}
	return res, nil
}

// SystemStatus returns per-channel health, pending outbox retry count, last sync timestamp, and shadow mode.
func (e *Engine) SystemStatus(ctx context.Context) (SystemStatusResponse, error) {
	healthMap, err := e.ledger.ListChannelHealth(ctx)
	if err != nil {
		return SystemStatusResponse{}, err
	}
	for _, drv := range e.drivers {
		ch := strings.ToUpper(drv.Name())
		if _, exists := healthMap[ch]; !exists {
			healthMap[ch] = ledger.ChannelHealthRow{
				Channel: ch,
				Status:  ledger.HealthActive,
			}
		}
	}
	pendingCount, err := e.ledger.PendingOutboxCount(ctx)
	if err != nil {
		return SystemStatusResponse{}, err
	}
	return SystemStatusResponse{
		Channels:          healthMap,
		PendingRetryCount: pendingCount,
		LastSyncAt:        e.lastSyncAt.Load(),
		ShadowMode:        e.shadowMode.Load(),
	}, nil
}

// tryTier1AutoHeal attempts a single silent AutoReconnect when PLAYWRIGHT_AUTO_RELOGIN=true.
func (e *Engine) tryTier1AutoHeal(ctx context.Context, ch string, err error) bool {
	if !errors.Is(err, drivers.ErrSessionExpired) {
		return false
	}
	if !e.playwrightAutoRelogin {
		return false
	}
	if healErr := e.AutoReconnect(ctx, ch); healErr != nil {
		e.logger.Warn("tier-1 silent auto-heal failed", "channel", ch, "err", healErr)
		return false
	}
	e.logger.Info("tier-1 silent auto-heal succeeded", "channel", ch)
	return true
}
