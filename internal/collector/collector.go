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

type FallbackSource interface {
	SampleWithFallback(ctx context.Context, systemID, iface string, allowAutoFallback bool) (ledger.Sample, string, error)
}

type InterfaceResolver interface {
	ResolveInterface(ctx context.Context, systemID string) (string, error)
}

type SystemLister interface {
	ListSystems(context.Context) ([]beszel.System, error)
}

type RoleReporter interface {
	CollectorRole(context.Context) (string, error)
}

type Collector struct {
	db          *sql.DB
	source      Source
	log         *slog.Logger
	runMu       sync.Mutex
	syncMu      sync.Mutex
	mu          sync.Mutex
	lastRun     time.Time
	lastSuccess time.Time
	status      string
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
	c.runMu.Lock()
	defer c.runMu.Unlock()

	c.mu.Lock()
	c.status = "running"
	c.mu.Unlock()
	started := time.Now().UTC()
	runID := started.Format("20060102T150405.000000000Z07:00")
	_, _ = c.db.ExecContext(ctx, `INSERT INTO collector_runs(id,started_at,status) VALUES(?,?,?)`, runID, started.Format(time.RFC3339Nano), "running")
	failures := 0
	if summary, err := c.ReconcileSystems(ctx); err != nil {
		failures++
		c.log.Warn("system inventory sync failed", "error", err)
	} else if summary.Created > 0 || summary.Removed > 0 {
		c.log.Info("system inventory synced", "assets_created", summary.Created, "assets_removed", summary.Removed)
	}
	assets, err := store.ListAssets(ctx, c.db)
	seen, applied := 0, 0
	if err == nil {
		for _, asset := range assets {
			if asset.Status != "active" || strings.TrimSpace(asset.BeszelSystemID) == "" || asset.Plan == nil {
				continue
			}
			seen++
			iface := strings.TrimSpace(asset.BillingInterface)
			if iface == "" {
				iface = store.DefaultBillingInterface
			}
			sample, resolvedIface, sampleErr := c.sampleAsset(ctx, asset, iface)
			if sampleErr != nil {
				failures++
				_ = store.RecordAssetCollectError(ctx, c.db, asset.ID, sampleErr)
				c.log.Warn("sample failed", "asset", asset.ID, "system", asset.BeszelSystemID, "interface", iface, "error", sampleErr)
				continue
			}
			if resolvedIface != "" && resolvedIface != asset.BillingInterface {
				if updateErr := store.UpdateAssetBillingInterface(ctx, c.db, asset.ID, resolvedIface); updateErr != nil {
					c.log.Warn("persist resolved billing interface failed", "asset", asset.ID, "interface", resolvedIface, "error", updateErr)
				} else {
					c.log.Info("billing interface auto-resolved", "asset", asset.ID, "system", asset.BeszelSystemID, "from", asset.BillingInterface, "to", resolvedIface)
				}
				iface = resolvedIface
			}
			result, applyErr := ledger.Apply(ctx, c.db, asset.ID, iface, sample, *asset.Plan)
			if applyErr != nil {
				failures++
				_ = store.RecordAssetCollectError(ctx, c.db, asset.ID, applyErr)
				c.log.Warn("sample apply failed", "asset", asset.ID, "quality", result.Quality, "error", applyErr)
				continue
			}
			_ = store.RecordAssetCollectSuccess(ctx, c.db, asset.ID, sample.SampledAt)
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
	c.lastRun = finished
	if failures == 0 && err == nil {
		c.lastSuccess = finished
	}
	c.status = status
	c.mu.Unlock()
	if err != nil {
		c.log.Error("collector run failed", "error", err)
	} else {
		c.log.Info("collector run complete", "status", status, "systems", seen, "samples_applied", applied, "errors", failures)
	}
}

func (c *Collector) sampleAsset(ctx context.Context, asset store.Asset, iface string) (ledger.Sample, string, error) {
	systemID := strings.TrimSpace(asset.BeszelSystemID)
	fallbackSource, ok := c.source.(FallbackSource)
	if !ok {
		sample, err := c.source.Sample(ctx, systemID, iface)
		return sample, iface, err
	}
	allowFallback := false
	rawIface := strings.TrimSpace(asset.BillingInterface)
	if rawIface == "" || rawIface == store.DefaultBillingInterface {
		hasState, err := store.HasAnyTrafficState(ctx, c.db, asset.ID)
		if err == nil && !hasState {
			allowFallback = true
		}
	}
	return fallbackSource.SampleWithFallback(ctx, systemID, iface, allowFallback)
}

// SyncSystems reconciles the Beszel inventory with the Asset store and returns
// the number of newly created assets.
func (c *Collector) SyncSystems(ctx context.Context) (int, error) {
	summary, err := c.ReconcileSystems(ctx)
	return summary.Created, err
}

// ReconcileSystems imports newly visible Beszel systems into the Asset
// inventory and removes previously collector-managed systems that were deleted
// from Beszel. Sources that only implement Sample retain sampling-only behavior.
func (c *Collector) ReconcileSystems(ctx context.Context) (store.SyncSummary, error) {
	if !c.SupportsSystemListing() {
		return store.SyncSummary{}, nil
	}
	c.syncMu.Lock()
	defer c.syncMu.Unlock()

	systems, err := c.ListSystems(ctx)
	if err != nil {
		return store.SyncSummary{}, err
	}
	collectorIsAdmin := false
	if reporter, ok := c.source.(RoleReporter); ok {
		if role, roleErr := reporter.CollectorRole(ctx); roleErr == nil && strings.EqualFold(strings.TrimSpace(role), "admin") {
			collectorIsAdmin = true
		}
	}
	discovered := make([]store.DiscoveredSystem, 0, len(systems))
	for _, system := range systems {
		if strings.TrimSpace(system.ID) == "" {
			continue
		}
		discovered = append(discovered, store.DiscoveredSystem{ID: system.ID, Name: system.Name})
	}
	summary, err := store.ReconcileDiscoveredAssets(ctx, c.db, store.ReconcileOptions{
		Systems:           discovered,
		SourceIsCollector: true,
		CollectorIsAdmin:  collectorIsAdmin,
	})
	if err != nil {
		return store.SyncSummary{}, err
	}
	c.ResolveCreatedInterfaces(ctx, summary.CreatedSystems)
	return summary, nil
}

// ResolveCreatedInterfaces attempts to replace the default "eth0" placeholder
// on newly discovered systems with their actual primary physical interface.
func (c *Collector) ResolveCreatedInterfaces(ctx context.Context, systemIDs []string) {
	if len(systemIDs) == 0 {
		return
	}
	resolver, ok := c.source.(InterfaceResolver)
	if !ok {
		return
	}
	for _, systemID := range systemIDs {
		iface, err := resolver.ResolveInterface(ctx, systemID)
		if err != nil || iface == "" || iface == store.DefaultBillingInterface {
			continue
		}
		_ = store.UpdateAssetBillingInterfaceBySystemID(ctx, c.db, systemID, iface)
	}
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
	if !c.lastRun.IsZero() {
		result["last_run_at"] = c.lastRun.Format(time.RFC3339Nano)
	}
	if !c.lastSuccess.IsZero() {
		result["last_success_at"] = c.lastSuccess.Format(time.RFC3339Nano)
	}
	return result
}
