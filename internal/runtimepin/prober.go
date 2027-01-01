package runtimepin

import (
	"context"
	"net/http"
	"sync"
	"time"
)

// Prober reads the runtime for the heartbeat and caches the report for ttl,
// so a heartbeat every few seconds does not query the engine each time.
type Prober struct {
	baseURL string
	pins    Pins
	served  []string
	ttl     time.Duration
	client  *http.Client

	mu     sync.Mutex
	at     time.Time
	report Report
}

// NewProber reports on the engine at baseURL for the served models.
func NewProber(baseURL string, pins Pins, served []string, ttl time.Duration) *Prober {
	return &Prober{baseURL: baseURL, pins: pins, served: served, ttl: ttl, client: &http.Client{Timeout: 2 * time.Second}}
}

// Report returns the current report. An engine that cannot be read yields
// UnknownReport, which is not cached for longer than a failed read deserves:
// the next call tries again.
func (p *Prober) Report(ctx context.Context) Report {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.at.IsZero() && time.Since(p.at) < p.ttl {
		return p.report
	}
	rt, err := Probe(ctx, p.client, p.baseURL)
	if err != nil {
		return UnknownReport()
	}
	p.report, p.at = NewReport(p.pins, rt, p.served), time.Now()
	return p.report
}
