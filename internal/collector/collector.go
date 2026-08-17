package collector

import (
	"context"
	"database/sql"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/antengye/beszel-asset/internal/beszel"
	"github.com/antengye/beszel-asset/internal/ledger"
	"github.com/antengye/beszel-asset/internal/store"
)

type Source interface {
	Sample(context.Context, string, string) (ledger.Sample, error)
}

type SystemLister interface {
	ListSystems(context.Context) ([]beszel.System, error)
}

type Collector struct {
	db     *sql.DB
	source Source
	log    *slog.Logger
	mu     sync.Mutex
	last   time.Time
	status string
}

func New(db *sql.DB, source Source, logger *slog.Logger) *Collector {
	if logger == nil {
		logger = slog.Default()
	}
	return &Collector{db: db, source: source, log: logger, status: "never_run"}
}

func (c *Collector) Run(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = 5 * time.Minute
	}
	// Run once after a small jitter so a Hub restart does not create a thundering herd.
	timer := time.NewTimer(time.Second)
	select {
	case <-ctx.Done():
		timer.Stop()
		return
	case <-timer.C:
		c.RunOnce(ctx)
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.RunOnce(ctx)
		}
	}
}

func (c *Collector) RunOnce(ctx context.Context) {
	c.mu.Lock()
	c.status = "running"
	c.mu.Unlock()
	started := time.Now().UTC()
	runID := started.Format("20060102T150405.000000000Z07:00")
	_, _ = c.db.ExecContext(ctx, `INSERT INTO collector_runs(id,started_at,status) VALUES(?,?,?)`, runID, started.Format(time.RFC3339Nano), "running")
	failures := 0
	if synced, err := c.SyncSystems(ctx); err != nil {
		failures++
		c.log.Warn("system inventory sync failed", "error", err)
	} else if synced > 0 {
		c.log.Info("system inventory synced", "assets_created", synced)
	}
	assets, err := store.ListAssets(ctx, c.db)
	seen, applied := 0, 0
	if err == nil {
		for _, asset := range assets {
			if asset.Status != "active" || asset.BeszelSystemID == "" || asset.BillingInterface == "" || asset.Plan == nil {
				continue
			}
			seen++
			sample, sampleErr := c.source.Sample(ctx, asset.BeszelSystemID, asset.BillingInterface)
			if sampleErr != nil {
				failures++
				c.log.Warn("sample failed", "asset", asset.ID, "system", asset.BeszelSystemID, "error", sampleErr)
				continue
			}
			result, applyErr := ledger.Apply(ctx, c.db, asset.ID, asset.BillingInterface, sample, *asset.Plan)
			if applyErr != nil {
				failures++
				c.log.Warn("sample apply failed", "asset", asset.ID, "quality", result.Quality, "error", applyErr)
				continue
			}
			if !result.Duplicate {
				applied++
			}
		}
	} else {
		failures++
	}
	status := "success"
	if failures > 0 {
		status = "degraded"
	}
	finished := time.Now().UTC()
	_, _ = c.db.ExecContext(ctx, `UPDATE collector_runs SET finished_at=?,status=?,systems_seen=?,samples_applied=?,errors_count=? WHERE id=?`, finished.Format(time.RFC3339Nano), status, seen, applied, failures, runID)
	c.mu.Lock()
	c.last = finished
	c.status = status
	c.mu.Unlock()
	if err != nil {
		c.log.Error("collector run failed", "error", err)
	} else {
		c.log.Info("collector run complete", "status", status, "systems", seen, "samples_applied", applied, "errors", failures)
	}
}

// SyncSystems imports newly visible Beszel systems into the Asset inventory.
// Sources that only implement Sample retain the collector's original
// behavior, which keeps test and internal sources backward compatible.
func (c *Collector) SyncSystems(ctx context.Context) (int, error) {
	systems, err := c.ListSystems(ctx)
	if err != nil {
		return 0, err
	}
	discovered := make([]store.DiscoveredSystem, 0, len(systems))
	for _, system := range systems {
		if strings.TrimSpace(system.ID) == "" {
			continue
		}
		discovered = append(discovered, store.DiscoveredSystem{ID: system.ID, Name: system.Name})
	}
	return store.SyncDiscoveredAssets(ctx, c.db, discovered)
}

// ListSystems returns the systems visible to the collector's service account.
// A source without inventory support is kept compatible with the collector's
// original sampling-only contract.
func (c *Collector) ListSystems(ctx context.Context) ([]beszel.System, error) {
	lister, ok := c.source.(SystemLister)
	if !ok {
		return nil, nil
	}
	return lister.ListSystems(ctx)
}

// SupportsSystemListing reports whether the collector source can expose the
// service account's Beszel inventory. Sampling-only sources remain supported,
// but cannot be used to diagnose visibility differences in the UI.
func (c *Collector) SupportsSystemListing() bool {
	_, ok := c.source.(SystemLister)
	return ok
}

func (c *Collector) Status() map[string]any {
	c.mu.Lock()
	defer c.mu.Unlock()
	result := map[string]any{"status": c.status}
	if !c.last.IsZero() {
		result["last_success_at"] = c.last.Format(time.RFC3339Nano)
	}
	return result
}
