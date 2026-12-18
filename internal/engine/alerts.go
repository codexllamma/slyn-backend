package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"slyn-sync/internal/ledger"
)

const (
	AlertSessionExpired          = "SESSION_EXPIRED"
	AlertConsecutiveTickFailures = "CONSECUTIVE_TICK_FAILURES"
	AlertDriftDetected           = "DRIFT_DETECTED"

	DefaultAlertCooldownMs int64 = 30 * 60 * 1000 // 30 minutes
)

// AlertPayload is the JSON body POSTed to ALERT_WEBHOOK_URL.
type AlertPayload struct {
	Service   string         `json:"service"`
	AlertType string         `json:"alert_type"`
	Channel   string         `json:"channel,omitempty"`
	Message   string         `json:"message"`
	TSMs      int64          `json:"ts_ms"`
	Details   map[string]any `json:"details,omitempty"`
}

// Alerter delivers deduplicated webhook alerts (max 1 per cooldown window per alert type).
type Alerter struct {
	webhookURL string
	clock      ledger.Clock
	cooldownMs int64
	httpClient *http.Client
	logger     *slog.Logger

	mu       sync.Mutex
	lastSent map[string]int64
}

// NewAlerter creates an Alerter. If webhookURL is empty, Notify is a no-op.
func NewAlerter(webhookURL string, clock ledger.Clock, logger *slog.Logger) *Alerter {
	if clock == nil {
		clock = ledger.RealClock{}
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Alerter{
		webhookURL: strings.TrimSpace(webhookURL),
		clock:      clock,
		cooldownMs: DefaultAlertCooldownMs,
		httpClient: &http.Client{Timeout: 5 * time.Second},
		logger:     logger,
		lastSent:   make(map[string]int64),
	}
}

// Notify sends a JSON POST alert unless the same alertType was already sent within the cooldown window.
func (a *Alerter) Notify(ctx context.Context, alertType, channel, message string, details map[string]any) bool {
	if a == nil || a.webhookURL == "" {
		return false
	}
	nowMs := a.clock.NowMs()

	a.mu.Lock()
	if prev, ok := a.lastSent[alertType]; ok && (nowMs-prev) < a.cooldownMs {
		a.mu.Unlock()
		return false
	}
	a.lastSent[alertType] = nowMs
	a.mu.Unlock()

	payload := AlertPayload{
		Service:   "slyn-sync",
		AlertType: alertType,
		Channel:   channel,
		Message:   message,
		TSMs:      nowMs,
		Details:   details,
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		a.logger.Warn("marshal alert payload failed", "alert_type", alertType, "err", err)
		return false
	}

	reqCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, a.webhookURL, bytes.NewReader(raw))
	if err != nil {
		a.logger.Warn("build alert webhook request failed", "alert_type", alertType, "err", err)
		return false
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := a.httpClient.Do(req)
	if err != nil {
		a.logger.Warn("send alert webhook failed", "alert_type", alertType, "err", err)
		return false
	}
	_ = resp.Body.Close()
	if resp.StatusCode >= 300 {
		a.logger.Warn("alert webhook returned non-2xx", "alert_type", alertType, "status", resp.StatusCode)
	}
	return true
}
