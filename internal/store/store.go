package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"time"

	_ "modernc.org/sqlite"
)

const DefaultBillingInterface = "eth0"

var idSeq atomic.Uint64

type Asset struct {
	ID               string `json:"id"`
	Name             string `json:"name"`
	Provider         string `json:"provider"`
	Region           string `json:"region"`
	Status           string `json:"status"`
	BeszelSystemID   string `json:"beszel_system_id"`
	SSHAlias         string `json:"ssh_alias"`
	BillingInterface string `json:"billing_interface"`
	Timezone         string `json:"timezone"`
	Notes            string `json:"notes"`
	LastCollectedAt  string `json:"last_collected_at,omitempty"`
	LastCollectError string `json:"last_collect_error,omitempty"`
	CreatedAt        string `json:"created_at"`
	UpdatedAt        string `json:"updated_at"`
	Plan             *Plan  `json:"plan,omitempty"`
}

// DiscoveredSystem is the small, stable part of a Beszel system used when
// importing systems into the Asset inventory. Existing Asset metadata is
// intentionally not part of this value: provider, plan and notes remain
// managed by Asset after the first import.
type DiscoveredSystem struct {
	ID               string `json:"id"`
	Name             string `json:"name"`
	BillingInterface string `json:"billing_interface,omitempty"`
}

type SyncSummary struct {
	Created        int      `json:"created"`
	Removed        int      `json:"removed"`
	CreatedSystems []string `json:"created_systems,omitempty"`
}

type ReconcileOptions struct {
	Systems            []DiscoveredSystem
	CollectorSystems   map[string]struct{}
	SourceIsCollector  bool
	CollectorIsAdmin   bool
	AuthoritativeUnion bool
}

type Plan struct {
	ID            string `json:"id"`
	AssetID       string `json:"asset_id"`
	ValidFrom     string `json:"valid_from"`
	ValidTo       string `json:"valid_to,omitempty"`
	PriceMinor    int64  `json:"price_minor"`
	Currency      string `json:"currency"`
	RenewalMonths int    `json:"renewal_months"`
	ExpiresAt     string `json:"expires_at,omitempty"`
	QuotaBytes    int64  `json:"quota_bytes"`
	DisplayUnit   string `json:"display_unit"`
	CountMode     string `json:"count_mode"`
	ResetDay      int    `json:"reset_day"`
	ResetTime     string `json:"reset_time"`
	ResetTimezone string `json:"reset_timezone"`
	CreatedAt     string `json:"created_at"`
}

type Adjustment struct {
	ID                string `json:"id"`
	AssetID           string `json:"asset_id"`
	CycleStart        string `json:"cycle_start"`
	CountedBytesDelta int64  `json:"counted_bytes_delta"`
	Kind              string `json:"kind"`
	Reason            string `json:"reason"`
	CreatedAt         string `json:"created_at"`
}

type DailyTraffic struct {
	AssetID        string `json:"asset_id"`
	BucketStartAt  string `json:"bucket_start_at"`
	BucketEndAt    string `json:"bucket_end_at"`
	BucketTimezone string `json:"bucket_timezone"`
	TxBytes        int64  `json:"tx_bytes"`
	RxBytes        int64  `json:"rx_bytes"`
	SampleCount    int64  `json:"sample_count"`
	ResetCount     int64  `json:"reset_count"`
	GapSeconds     int64  `json:"gap_seconds"`
	FirstSampleAt  string `json:"first_sample_at"`
	LastSampleAt   string `json:"last_sample_at"`
}

type CycleTraffic struct {
	AssetID         string  `json:"asset_id"`
	CycleStart      string  `json:"cycle_start"`
	CycleEnd        string  `json:"cycle_end"`
	TxBytes         int64   `json:"tx_bytes"`
	RxBytes         int64   `json:"rx_bytes"`
	AdjustmentBytes int64   `json:"adjustment_bytes"`
	CountedBytes    int64   `json:"counted_bytes"`
	QuotaBytes      int64   `json:"quota_bytes"`
	CountMode       string  `json:"count_mode"`
	Utilization     float64 `json:"utilization"`
}

type ExchangeRateCache struct {
	BaseCurrency string
	RatesJSON    string
	SourceDate   string
	FetchedAt    string
	AttemptedAt  string
	LastError    string
	Provider     string
}

func Open(path string) (*sql.DB, error) {
	db, err := sql.Open("sqlite", path+"?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(ON)&_txlock=immediate")
	if err != nil {
		return nil, err
	}
	if err := Migrate(db); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

func Migrate(db *sql.DB) error {
	_, err := db.Exec(`
CREATE TABLE IF NOT EXISTS schema_migrations (version INTEGER PRIMARY KEY, applied_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS assets (
 id TEXT PRIMARY KEY, name TEXT NOT NULL, provider TEXT NOT NULL DEFAULT '', region TEXT NOT NULL DEFAULT '',
 status TEXT NOT NULL DEFAULT 'active', beszel_system_id TEXT UNIQUE, ssh_alias TEXT NOT NULL DEFAULT '',
 billing_interface TEXT NOT NULL DEFAULT 'eth0', timezone TEXT NOT NULL DEFAULT 'UTC', notes TEXT NOT NULL DEFAULT '',
 collector_seen INTEGER NOT NULL DEFAULT 0, inventory_seen INTEGER NOT NULL DEFAULT 0,
 last_collected_at TEXT NOT NULL DEFAULT '', last_collect_error TEXT NOT NULL DEFAULT '',
 orphaned_at TEXT NOT NULL DEFAULT '',
 created_at TEXT NOT NULL, updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS asset_plans (
 id TEXT PRIMARY KEY, asset_id TEXT NOT NULL REFERENCES assets(id) ON DELETE CASCADE, valid_from TEXT NOT NULL,
 valid_to TEXT NOT NULL DEFAULT '', price_minor INTEGER NOT NULL DEFAULT 0, currency TEXT NOT NULL DEFAULT 'USD',
 renewal_months INTEGER NOT NULL DEFAULT 1, expires_at TEXT NOT NULL DEFAULT '', quota_bytes INTEGER NOT NULL DEFAULT 0,
 display_unit TEXT NOT NULL DEFAULT 'TB', count_mode TEXT NOT NULL CHECK(count_mode IN ('TX','RX','TX_RX','MAX_TX_RX')),
 reset_day INTEGER NOT NULL CHECK(reset_day BETWEEN 1 AND 31), reset_time TEXT NOT NULL DEFAULT '00:00:00',
 reset_timezone TEXT NOT NULL DEFAULT 'UTC', created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_asset_plans_active ON asset_plans(asset_id, valid_from, valid_to);
CREATE TABLE IF NOT EXISTS traffic_state (
 asset_id TEXT NOT NULL REFERENCES assets(id) ON DELETE CASCADE, interface TEXT NOT NULL,
 last_source_record_id TEXT NOT NULL, last_sample_at TEXT NOT NULL, last_uptime_seconds INTEGER NOT NULL,
 last_tx_counter INTEGER NOT NULL, last_rx_counter INTEGER NOT NULL, last_quality TEXT NOT NULL,
 PRIMARY KEY(asset_id, interface)
);
CREATE TABLE IF NOT EXISTS traffic_daily (
 asset_id TEXT NOT NULL REFERENCES assets(id) ON DELETE CASCADE, bucket_start_at TEXT NOT NULL,
 bucket_end_at TEXT NOT NULL, bucket_timezone TEXT NOT NULL, tx_bytes INTEGER NOT NULL DEFAULT 0,
 rx_bytes INTEGER NOT NULL DEFAULT 0, sample_count INTEGER NOT NULL DEFAULT 0, reset_count INTEGER NOT NULL DEFAULT 0,
 gap_seconds INTEGER NOT NULL DEFAULT 0, first_sample_at TEXT NOT NULL, last_sample_at TEXT NOT NULL,
 PRIMARY KEY(asset_id, bucket_start_at)
);
CREATE TABLE IF NOT EXISTS traffic_adjustments (
 id TEXT PRIMARY KEY, asset_id TEXT NOT NULL REFERENCES assets(id) ON DELETE CASCADE, cycle_start TEXT NOT NULL,
 counted_bytes_delta INTEGER NOT NULL, kind TEXT NOT NULL, reason TEXT NOT NULL, created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS traffic_events (
 id TEXT PRIMARY KEY, asset_id TEXT NOT NULL REFERENCES assets(id) ON DELETE CASCADE, interface TEXT NOT NULL DEFAULT '',
 event_type TEXT NOT NULL, event_at TEXT NOT NULL, source_record_id TEXT NOT NULL DEFAULT '', details_json TEXT NOT NULL DEFAULT '{}'
);
CREATE TABLE IF NOT EXISTS collector_runs (
 id TEXT PRIMARY KEY, started_at TEXT NOT NULL, finished_at TEXT NOT NULL DEFAULT '', status TEXT NOT NULL,
 systems_seen INTEGER NOT NULL DEFAULT 0, samples_applied INTEGER NOT NULL DEFAULT 0, errors_count INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS exchange_rate_cache (
 id INTEGER PRIMARY KEY CHECK(id=1), base_currency TEXT NOT NULL, rates_json TEXT NOT NULL,
 source_date TEXT NOT NULL DEFAULT '', fetched_at TEXT NOT NULL DEFAULT '', attempted_at TEXT NOT NULL DEFAULT '',
 last_error TEXT NOT NULL DEFAULT '', provider TEXT NOT NULL DEFAULT ''
);`)
	if err != nil {
		return err
	}
	return migrateAssetsColumns(db)
}

func migrateAssetsColumns(db *sql.DB) error {
	rows, err := db.Query(`PRAGMA table_info(assets)`)
	if err != nil {
		return err
	}
	cols := make(map[string]struct{})
	for rows.Next() {
		var (
			cid        int
			name, kind string
			notNull    int
			dfltValue  sql.NullString
			pk         int
		)
		if err := rows.Scan(&cid, &name, &kind, &notNull, &dfltValue, &pk); err != nil {
			rows.Close()
			return err
		}
		cols[name] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()

	if _, ok := cols["collector_seen"]; !ok {
		if _, err := db.Exec(`ALTER TABLE assets ADD COLUMN collector_seen INTEGER NOT NULL DEFAULT 0`); err != nil {
			return err
		}
		if _, err := db.Exec(`UPDATE assets SET collector_seen = 1 WHERE COALESCE(beszel_system_id, '') != ''`); err != nil {
			return err
		}
	}
	if _, ok := cols["inventory_seen"]; !ok {
		if _, err := db.Exec(`ALTER TABLE assets ADD COLUMN inventory_seen INTEGER NOT NULL DEFAULT 0`); err != nil {
			return err
		}
		if _, err := db.Exec(`UPDATE assets SET inventory_seen = 1 WHERE COALESCE(beszel_system_id, '') != ''`); err != nil {
			return err
		}
	}
	if _, ok := cols["last_collected_at"]; !ok {
		if _, err := db.Exec(`ALTER TABLE assets ADD COLUMN last_collected_at TEXT NOT NULL DEFAULT ''`); err != nil {
			return err
		}
		if _, err := db.Exec(`UPDATE assets SET last_collected_at = COALESCE((SELECT MAX(last_sample_at) FROM traffic_state WHERE traffic_state.asset_id = assets.id), '') WHERE last_collected_at = ''`); err != nil {
			return err
		}
	}
	if _, ok := cols["last_collect_error"]; !ok {
		if _, err := db.Exec(`ALTER TABLE assets ADD COLUMN last_collect_error TEXT NOT NULL DEFAULT ''`); err != nil {
			return err
		}
	}
	if _, ok := cols["orphaned_at"]; !ok {
		if _, err := db.Exec(`ALTER TABLE assets ADD COLUMN orphaned_at TEXT NOT NULL DEFAULT ''`); err != nil {
			return err
		}
	}
	return nil
}

func nowString() string { return time.Now().UTC().Format(time.RFC3339Nano) }

func GetExchangeRateCache(ctx context.Context, db *sql.DB) (ExchangeRateCache, error) {
	var cache ExchangeRateCache
	err := db.QueryRowContext(ctx, `SELECT base_currency,rates_json,source_date,fetched_at,attempted_at,last_error,provider FROM exchange_rate_cache WHERE id=1`).Scan(&cache.BaseCurrency, &cache.RatesJSON, &cache.SourceDate, &cache.FetchedAt, &cache.AttemptedAt, &cache.LastError, &cache.Provider)
	return cache, err
}

func UpsertExchangeRateCache(ctx context.Context, db *sql.DB, cache ExchangeRateCache) error {
	_, err := db.ExecContext(ctx, `INSERT INTO exchange_rate_cache(id,base_currency,rates_json,source_date,fetched_at,attempted_at,last_error,provider) VALUES(1,?,?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET base_currency=excluded.base_currency,rates_json=excluded.rates_json,source_date=excluded.source_date,fetched_at=excluded.fetched_at,attempted_at=excluded.attempted_at,last_error=excluded.last_error,provider=excluded.provider`, cache.BaseCurrency, cache.RatesJSON, cache.SourceDate, cache.FetchedAt, cache.AttemptedAt, cache.LastError, cache.Provider)
	return err
}

func ListAssets(ctx context.Context, db *sql.DB) ([]Asset, error) {
	rows, err := db.QueryContext(ctx, `SELECT id,name,provider,region,status,COALESCE(beszel_system_id,''),ssh_alias,billing_interface,timezone,notes,last_collected_at,last_collect_error,created_at,updated_at FROM assets WHERE orphaned_at='' ORDER BY name`)
	if err != nil {
		return nil, err
	}
	var result []Asset
	for rows.Next() {
		var a Asset
		if err := rows.Scan(&a.ID, &a.Name, &a.Provider, &a.Region, &a.Status, &a.BeszelSystemID, &a.SSHAlias, &a.BillingInterface, &a.Timezone, &a.Notes, &a.LastCollectedAt, &a.LastCollectError, &a.CreatedAt, &a.UpdatedAt); err != nil {
			rows.Close()
			return nil, err
		}
		result = append(result, a)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()

	now := time.Now().UTC()
	for i := range result {
		if result[i].Plan, err = activePlan(ctx, db, result[i].ID, now); err != nil {
			return nil, err
		}
	}
	return result, nil
}

func GetAsset(ctx context.Context, db *sql.DB, id string) (Asset, error) {
	var a Asset
	err := db.QueryRowContext(ctx, `SELECT id,name,provider,region,status,COALESCE(beszel_system_id,''),ssh_alias,billing_interface,timezone,notes,last_collected_at,last_collect_error,created_at,updated_at FROM assets WHERE id=? AND orphaned_at=''`, id).Scan(&a.ID, &a.Name, &a.Provider, &a.Region, &a.Status, &a.BeszelSystemID, &a.SSHAlias, &a.BillingInterface, &a.Timezone, &a.Notes, &a.LastCollectedAt, &a.LastCollectError, &a.CreatedAt, &a.UpdatedAt)
	if err != nil {
		return a, err
	}
	a.Plan, err = activePlan(ctx, db, a.ID, time.Now().UTC())
	return a, err
}

// SyncDiscoveredAssets imports systems that are visible to the configured
// Beszel reader and removes previously collector-managed assets that have been
// deleted from Beszel. Existing Asset metadata (manual name, status, provider,
// plan) is never overwritten for systems that remain in Beszel.
func SyncDiscoveredAssets(ctx context.Context, db *sql.DB, systems []DiscoveredSystem) (int, error) {
	summary, err := ReconcileDiscoveredAssets(ctx, db, ReconcileOptions{
		Systems:           systems,
		SourceIsCollector: true,
	})
	return summary.Created, err
}

// ReconcileDiscoveredAssets synchronizes Asset rows keyed by beszel_system_id
// with the live Beszel inventory, importing newly added systems and pruning
// linked assets whose Beszel systems were deleted.
func ReconcileDiscoveredAssets(ctx context.Context, db *sql.DB, opts ReconcileOptions) (SyncSummary, error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return SyncSummary{}, err
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	var summary SyncSummary
	present := make(map[string]struct{}, len(opts.Systems))
	for _, system := range opts.Systems {
		systemID := strings.TrimSpace(system.ID)
		if systemID == "" {
			continue
		}
		if _, ok := present[systemID]; ok {
			continue
		}
		present[systemID] = struct{}{}

		name := strings.TrimSpace(system.Name)
		if name == "" {
			name = systemID
		}
		iface := strings.TrimSpace(system.BillingInterface)
		if iface == "" {
			iface = DefaultBillingInterface
		}
		collectorSeen := 0
		updateCollectorSeen := false
		if opts.SourceIsCollector {
			collectorSeen = 1
			updateCollectorSeen = true
		} else if opts.CollectorSystems != nil {
			updateCollectorSeen = true
			if _, ok := opts.CollectorSystems[systemID]; ok {
				collectorSeen = 1
			}
		}
		inventorySeen := 0
		if opts.AuthoritativeUnion {
			inventorySeen = 1
		}

		var existingID, existingOrphanedAt string
		lookupErr := tx.QueryRowContext(ctx, `SELECT id, orphaned_at FROM assets WHERE beszel_system_id = ?`, systemID).Scan(&existingID, &existingOrphanedAt)
		if errors.Is(lookupErr, sql.ErrNoRows) {
			assetID := newID("asset")
			now := nowString()
			if _, execErr := tx.ExecContext(ctx, `
INSERT INTO assets(id,name,provider,region,status,beszel_system_id,ssh_alias,billing_interface,timezone,notes,collector_seen,inventory_seen,orphaned_at,created_at,updated_at)
VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
				assetID, name, "", "", "active", systemID, "", iface, "Asia/Shanghai", "", collectorSeen, inventorySeen, "", now, now); execErr != nil {
				return SyncSummary{}, execErr
			}
			summary.Created++
			summary.CreatedSystems = append(summary.CreatedSystems, systemID)
			continue
		}
		if lookupErr != nil {
			return SyncSummary{}, lookupErr
		}

		wasOrphaned := existingOrphanedAt != ""
		if updateCollectorSeen || inventorySeen == 1 || wasOrphaned {
			if _, execErr := tx.ExecContext(ctx, `
UPDATE assets
SET collector_seen = CASE WHEN ? = 1 THEN ? ELSE collector_seen END,
    inventory_seen = CASE WHEN ? = 1 THEN 1 ELSE inventory_seen END,
    orphaned_at = ''
WHERE id = ?`,
				boolToInt(updateCollectorSeen), collectorSeen, inventorySeen, existingID); execErr != nil {
				return SyncSummary{}, execErr
			}
		}
		if wasOrphaned {
			summary.Created++
		}
	}

	if opts.SourceIsCollector || opts.AuthoritativeUnion {
		type linkedRow struct {
			id            string
			systemID      string
			collectorSeen int
			inventorySeen int
			orphanedAt    string
		}
		rows, queryErr := tx.QueryContext(ctx, `
SELECT a.id, a.beszel_system_id, a.collector_seen, a.inventory_seen, a.orphaned_at
FROM assets a
WHERE TRIM(COALESCE(a.beszel_system_id, '')) != ''`)
		if queryErr != nil {
			return SyncSummary{}, queryErr
		}
		var existing []linkedRow
		for rows.Next() {
			var r linkedRow
			if scanErr := rows.Scan(&r.id, &r.systemID, &r.collectorSeen, &r.inventorySeen, &r.orphanedAt); scanErr != nil {
				rows.Close()
				return SyncSummary{}, scanErr
			}
			existing = append(existing, r)
		}
		if rowsErr := rows.Err(); rowsErr != nil {
			rows.Close()
			return SyncSummary{}, rowsErr
		}
		rows.Close()

		isAuthoritativeAdmin := opts.AuthoritativeUnion || (opts.SourceIsCollector && opts.CollectorIsAdmin)
		for _, row := range existing {
			systemID := strings.TrimSpace(row.systemID)
			if systemID == "" {
				continue
			}
			if _, ok := present[systemID]; ok {
				continue
			}
			wasOrphaned := row.orphanedAt != ""
			if opts.AuthoritativeUnion && opts.CollectorSystems != nil {
				if _, ok := opts.CollectorSystems[systemID]; ok {
					if wasOrphaned {
						if _, updErr := tx.ExecContext(ctx, `UPDATE assets SET collector_seen = 1, orphaned_at = '' WHERE id = ?`, row.id); updErr != nil {
							return SyncSummary{}, updErr
						}
						summary.Created++
					}
					continue
				}
			}
			if isAuthoritativeAdmin {
				if delErr := deleteAssetTx(ctx, tx, row.id); delErr != nil {
					return SyncSummary{}, delErr
				}
				if !wasOrphaned {
					summary.Removed++
				}
				continue
			}
			if opts.SourceIsCollector && row.collectorSeen == 1 {
				protected := row.inventorySeen == 1
				if !protected {
					var protErr error
					protected, protErr = hasProtectedDataTx(ctx, tx, row.id)
					if protErr != nil {
						return SyncSummary{}, protErr
					}
				}
				if protected {
					if _, updErr := tx.ExecContext(ctx, `
UPDATE assets
SET orphaned_at = CASE WHEN orphaned_at = '' THEN ? ELSE orphaned_at END,
    collector_seen = 0
WHERE id = ?`, nowString(), row.id); updErr != nil {
						return SyncSummary{}, updErr
					}
					if !wasOrphaned {
						summary.Removed++
					}
				} else {
					if delErr := deleteAssetTx(ctx, tx, row.id); delErr != nil {
						return SyncSummary{}, delErr
					}
					if !wasOrphaned {
						summary.Removed++
					}
				}
			}
		}
	}

	if err = tx.Commit(); err != nil {
		return SyncSummary{}, err
	}
	committed = true
	return summary, nil
}

func hasProtectedDataTx(ctx context.Context, tx *sql.Tx, assetID string) (bool, error) {
	var exists int
	err := tx.QueryRowContext(ctx, `
SELECT CASE
	WHEN EXISTS(SELECT 1 FROM asset_plans WHERE asset_id = ?)
	  OR EXISTS(SELECT 1 FROM traffic_daily WHERE asset_id = ?)
	  OR EXISTS(SELECT 1 FROM traffic_adjustments WHERE asset_id = ?)
	THEN 1 ELSE 0
END`, assetID, assetID, assetID).Scan(&exists)
	if err != nil {
		return false, err
	}
	return exists == 1, nil
}

func deleteAssetTx(ctx context.Context, tx *sql.Tx, id string) error {
	for _, stmt := range []string{
		`DELETE FROM traffic_events WHERE asset_id = ?`,
		`DELETE FROM traffic_adjustments WHERE asset_id = ?`,
		`DELETE FROM traffic_daily WHERE asset_id = ?`,
		`DELETE FROM traffic_state WHERE asset_id = ?`,
		`DELETE FROM asset_plans WHERE asset_id = ?`,
	} {
		if _, err := tx.ExecContext(ctx, stmt, id); err != nil {
			return err
		}
	}
	res, err := tx.ExecContext(ctx, `DELETE FROM assets WHERE id = ?`, id)
	if err != nil {
		return err
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if affected == 0 {
		return sql.ErrNoRows
	}
	return nil
}

func DeleteAsset(ctx context.Context, db *sql.DB, id string) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()
	if err := deleteAssetTx(ctx, tx, id); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	committed = true
	return nil
}

func CreateAsset(ctx context.Context, db *sql.DB, a Asset) (Asset, error) {
	a.Name = strings.TrimSpace(a.Name)
	if a.Name == "" {
		return a, errors.New("name is required")
	}
	if a.ID == "" {
		a.ID = newID("asset")
	}
	a.Provider = strings.TrimSpace(a.Provider)
	a.Region = strings.TrimSpace(a.Region)
	a.Status = strings.TrimSpace(a.Status)
	if a.Status == "" {
		a.Status = "active"
	}
	a.BeszelSystemID = strings.TrimSpace(a.BeszelSystemID)
	a.SSHAlias = strings.TrimSpace(a.SSHAlias)
	a.BillingInterface = strings.TrimSpace(a.BillingInterface)
	if a.BillingInterface == "" {
		a.BillingInterface = DefaultBillingInterface
	}
	a.Timezone = strings.TrimSpace(a.Timezone)
	if a.Timezone == "" {
		a.Timezone = "UTC"
	}
	a.CreatedAt, a.UpdatedAt = nowString(), nowString()

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return a, err
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	if a.BeszelSystemID != "" {
		var orphanID string
		orphanErr := tx.QueryRowContext(ctx, `SELECT id FROM assets WHERE beszel_system_id=? AND orphaned_at!=''`, a.BeszelSystemID).Scan(&orphanID)
		if orphanErr != nil && !errors.Is(orphanErr, sql.ErrNoRows) {
			return a, orphanErr
		}
		if orphanID != "" {
			if err := deleteAssetTx(ctx, tx, orphanID); err != nil {
				return a, err
			}
		}
	}

	if _, err := tx.ExecContext(ctx, `INSERT INTO assets(id,name,provider,region,status,beszel_system_id,ssh_alias,billing_interface,timezone,notes,created_at,updated_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)`, a.ID, a.Name, a.Provider, a.Region, a.Status, nullable(a.BeszelSystemID), a.SSHAlias, a.BillingInterface, a.Timezone, a.Notes, a.CreatedAt, a.UpdatedAt); err != nil {
		return a, err
	}
	if err := tx.Commit(); err != nil {
		return a, err
	}
	committed = true
	return a, nil
}

func UpdateAsset(ctx context.Context, db *sql.DB, a Asset) (Asset, error) {
	a.Name = strings.TrimSpace(a.Name)
	if a.Name == "" {
		return a, errors.New("name is required")
	}
	a.Provider = strings.TrimSpace(a.Provider)
	a.Region = strings.TrimSpace(a.Region)
	a.Status = strings.TrimSpace(a.Status)
	if a.Status == "" {
		a.Status = "active"
	}
	a.BeszelSystemID = strings.TrimSpace(a.BeszelSystemID)
	a.SSHAlias = strings.TrimSpace(a.SSHAlias)
	a.BillingInterface = strings.TrimSpace(a.BillingInterface)
	if a.BillingInterface == "" {
		a.BillingInterface = DefaultBillingInterface
	}
	a.Timezone = strings.TrimSpace(a.Timezone)
	if a.Timezone == "" {
		a.Timezone = "UTC"
	}
	a.UpdatedAt = nowString()

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return a, err
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	var prevSystemID, prevIface string
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE(beszel_system_id,''), billing_interface FROM assets WHERE id=? AND orphaned_at=''`, a.ID).Scan(&prevSystemID, &prevIface); err != nil {
		return a, err
	}
	prevSystemID = strings.TrimSpace(prevSystemID)
	prevIface = strings.TrimSpace(prevIface)
	systemChanged := prevSystemID != a.BeszelSystemID
	clearError := systemChanged || a.Status != "active" || prevIface != a.BillingInterface

	if systemChanged && a.BeszelSystemID != "" {
		var orphanID string
		orphanErr := tx.QueryRowContext(ctx, `SELECT id FROM assets WHERE beszel_system_id=? AND id!=? AND orphaned_at!=''`, a.BeszelSystemID, a.ID).Scan(&orphanID)
		if orphanErr != nil && !errors.Is(orphanErr, sql.ErrNoRows) {
			return a, orphanErr
		}
		if orphanID != "" {
			if err := deleteAssetTx(ctx, tx, orphanID); err != nil {
				return a, err
			}
		}
	}

	if systemChanged {
		if _, err := tx.ExecContext(ctx, `DELETE FROM traffic_state WHERE asset_id=?`, a.ID); err != nil {
			return a, err
		}
		if _, err := tx.ExecContext(ctx, `
UPDATE assets
SET name=?,provider=?,region=?,status=?,beszel_system_id=?,ssh_alias=?,billing_interface=?,timezone=?,notes=?,
    collector_seen=0,inventory_seen=0,last_collected_at='',last_collect_error='',updated_at=?
WHERE id=?`,
			a.Name, a.Provider, a.Region, a.Status, nullable(a.BeszelSystemID), a.SSHAlias, a.BillingInterface, a.Timezone, a.Notes,
			a.UpdatedAt, a.ID); err != nil {
			return a, err
		}
	} else {
		if _, err := tx.ExecContext(ctx, `
UPDATE assets
SET name=?,provider=?,region=?,status=?,beszel_system_id=?,ssh_alias=?,billing_interface=?,timezone=?,notes=?,
    last_collect_error=CASE WHEN ?=1 THEN '' ELSE last_collect_error END,
    updated_at=?
WHERE id=?`,
			a.Name, a.Provider, a.Region, a.Status, nullable(a.BeszelSystemID), a.SSHAlias, a.BillingInterface, a.Timezone, a.Notes,
			boolToInt(clearError), a.UpdatedAt, a.ID); err != nil {
			return a, err
		}
	}

	if err := tx.Commit(); err != nil {
		return a, err
	}
	committed = true
	return GetAsset(ctx, db, a.ID)
}

func boolToInt(v bool) int {
	if v {
		return 1
	}
	return 0
}

func UpdateAssetBillingInterface(ctx context.Context, db *sql.DB, assetID, iface string) error {
	iface = strings.TrimSpace(iface)
	if iface == "" {
		return errors.New("billing interface is required")
	}
	_, err := db.ExecContext(ctx, `UPDATE assets SET billing_interface=?, updated_at=? WHERE id=?`, iface, nowString(), assetID)
	return err
}

func UpdateAssetBillingInterfaceBySystemID(ctx context.Context, db *sql.DB, systemID, iface string) error {
	systemID = strings.TrimSpace(systemID)
	iface = strings.TrimSpace(iface)
	if systemID == "" || iface == "" {
		return nil
	}
	_, err := db.ExecContext(ctx, `UPDATE assets SET billing_interface=?, updated_at=? WHERE beszel_system_id=? AND billing_interface=? AND orphaned_at=''`, iface, nowString(), systemID, DefaultBillingInterface)
	return err
}

func HasTrafficState(ctx context.Context, db *sql.DB, assetID, iface string) (bool, error) {
	var exists int
	err := db.QueryRowContext(ctx, `SELECT 1 FROM traffic_state WHERE asset_id=? AND interface=? LIMIT 1`, assetID, iface).Scan(&exists)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

func HasAnyTrafficState(ctx context.Context, db *sql.DB, assetID string) (bool, error) {
	var exists int
	err := db.QueryRowContext(ctx, `SELECT 1 FROM traffic_state WHERE asset_id=? LIMIT 1`, assetID).Scan(&exists)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

func RecordAssetCollectSuccess(ctx context.Context, db *sql.DB, assetID string, sampledAt time.Time) error {
	ts := nowString()
	if !sampledAt.IsZero() {
		ts = sampledAt.UTC().Format(time.RFC3339Nano)
	}
	_, err := db.ExecContext(ctx, `UPDATE assets SET last_collected_at=?, last_collect_error='' WHERE id=?`, ts, assetID)
	return err
}

func RecordAssetCollectError(ctx context.Context, db *sql.DB, assetID string, collectErr error) error {
	msg := ""
	if collectErr != nil {
		msg = strings.TrimSpace(collectErr.Error())
		if len(msg) > 256 {
			msg = msg[:256]
		}
	}
	_, err := db.ExecContext(ctx, `UPDATE assets SET last_collect_error=? WHERE id=?`, msg, assetID)
	return err
}

func CreatePlan(ctx context.Context, db *sql.DB, p Plan) (Plan, error) {
	if p.ID == "" {
		p.ID = newID("plan")
	}
	if p.ValidFrom == "" {
		p.ValidFrom = nowString()
	}
	if p.ResetTime == "" {
		p.ResetTime = "00:00:00"
	}
	if p.ResetTimezone == "" {
		p.ResetTimezone = "UTC"
	}
	if p.CountMode == "" {
		p.CountMode = "TX"
	}
	if p.ResetDay == 0 {
		p.ResetDay = 1
	}
	p.CreatedAt = nowString()
	_, err := db.ExecContext(ctx, `INSERT INTO asset_plans(id,asset_id,valid_from,valid_to,price_minor,currency,renewal_months,expires_at,quota_bytes,display_unit,count_mode,reset_day,reset_time,reset_timezone,created_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`, p.ID, p.AssetID, p.ValidFrom, p.ValidTo, p.PriceMinor, p.Currency, p.RenewalMonths, p.ExpiresAt, p.QuotaBytes, p.DisplayUnit, p.CountMode, p.ResetDay, p.ResetTime, p.ResetTimezone, p.CreatedAt)
	return p, err
}

func UpdatePlan(ctx context.Context, db *sql.DB, p Plan) (Plan, error) {
	if p.ID == "" || p.AssetID == "" {
		return p, errors.New("plan id and asset id are required")
	}
	if p.ResetTime == "" {
		p.ResetTime = "00:00:00"
	}
	if p.ResetTimezone == "" {
		p.ResetTimezone = "UTC"
	}
	if p.CountMode == "" {
		p.CountMode = "TX"
	}
	if p.ResetDay == 0 {
		p.ResetDay = 1
	}
	_, err := db.ExecContext(ctx, `UPDATE asset_plans SET valid_from=?,valid_to=?,price_minor=?,currency=?,renewal_months=?,expires_at=?,quota_bytes=?,display_unit=?,count_mode=?,reset_day=?,reset_time=?,reset_timezone=? WHERE id=? AND asset_id=?`, p.ValidFrom, p.ValidTo, p.PriceMinor, p.Currency, p.RenewalMonths, p.ExpiresAt, p.QuotaBytes, p.DisplayUnit, p.CountMode, p.ResetDay, p.ResetTime, p.ResetTimezone, p.ID, p.AssetID)
	return p, err
}

func ListPlans(ctx context.Context, db *sql.DB, assetID string) ([]Plan, error) {
	rows, err := db.QueryContext(ctx, `SELECT id,asset_id,valid_from,valid_to,price_minor,currency,renewal_months,expires_at,quota_bytes,display_unit,count_mode,reset_day,reset_time,reset_timezone,created_at FROM asset_plans WHERE asset_id=? ORDER BY valid_from DESC`, assetID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []Plan
	for rows.Next() {
		var p Plan
		if err := rows.Scan(&p.ID, &p.AssetID, &p.ValidFrom, &p.ValidTo, &p.PriceMinor, &p.Currency, &p.RenewalMonths, &p.ExpiresAt, &p.QuotaBytes, &p.DisplayUnit, &p.CountMode, &p.ResetDay, &p.ResetTime, &p.ResetTimezone, &p.CreatedAt); err != nil {
			return nil, err
		}
		result = append(result, p)
	}
	return result, rows.Err()
}

func activePlan(ctx context.Context, db *sql.DB, assetID string, at time.Time) (*Plan, error) {
	var p Plan
	err := db.QueryRowContext(ctx, `SELECT id,asset_id,valid_from,valid_to,price_minor,currency,renewal_months,expires_at,quota_bytes,display_unit,count_mode,reset_day,reset_time,reset_timezone,created_at FROM asset_plans WHERE asset_id=? AND valid_from<=? AND (valid_to='' OR valid_to>?) ORDER BY valid_from DESC LIMIT 1`, assetID, at.UTC().Format(time.RFC3339Nano), at.UTC().Format(time.RFC3339Nano)).Scan(&p.ID, &p.AssetID, &p.ValidFrom, &p.ValidTo, &p.PriceMinor, &p.Currency, &p.RenewalMonths, &p.ExpiresAt, &p.QuotaBytes, &p.DisplayUnit, &p.CountMode, &p.ResetDay, &p.ResetTime, &p.ResetTimezone, &p.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &p, nil
}

func ActivePlan(ctx context.Context, db *sql.DB, assetID string, at time.Time) (*Plan, error) {
	return activePlan(ctx, db, assetID, at)
}

func AddAdjustment(ctx context.Context, db *sql.DB, a Adjustment) (Adjustment, error) {
	if a.ID == "" {
		a.ID = newID("adj")
	}
	a.CreatedAt = nowString()
	_, err := db.ExecContext(ctx, `INSERT INTO traffic_adjustments(id,asset_id,cycle_start,counted_bytes_delta,kind,reason,created_at) VALUES(?,?,?,?,?,?,?)`, a.ID, a.AssetID, a.CycleStart, a.CountedBytesDelta, a.Kind, a.Reason, a.CreatedAt)
	return a, err
}

func ListDailyTraffic(ctx context.Context, db *sql.DB, assetID string, from, to time.Time) ([]DailyTraffic, error) {
	rows, err := db.QueryContext(ctx, `SELECT asset_id,bucket_start_at,bucket_end_at,bucket_timezone,tx_bytes,rx_bytes,sample_count,reset_count,gap_seconds,first_sample_at,last_sample_at FROM traffic_daily WHERE asset_id=? AND bucket_start_at>=? AND bucket_start_at<? ORDER BY bucket_start_at`, assetID, from.UTC().Format(time.RFC3339Nano), to.UTC().Format(time.RFC3339Nano))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []DailyTraffic
	for rows.Next() {
		var d DailyTraffic
		if err := rows.Scan(&d.AssetID, &d.BucketStartAt, &d.BucketEndAt, &d.BucketTimezone, &d.TxBytes, &d.RxBytes, &d.SampleCount, &d.ResetCount, &d.GapSeconds, &d.FirstSampleAt, &d.LastSampleAt); err != nil {
			return nil, err
		}
		result = append(result, d)
	}
	return result, rows.Err()
}

func CurrentCycle(ctx context.Context, db *sql.DB, assetID string, p Plan, at time.Time) (CycleTraffic, error) {
	start, end, err := Cycle(at, p)
	if err != nil {
		return CycleTraffic{}, err
	}
	var tx, rx, adjustment int64
	err = db.QueryRowContext(ctx, `SELECT COALESCE(SUM(tx_bytes),0),COALESCE(SUM(rx_bytes),0) FROM traffic_daily WHERE asset_id=? AND bucket_start_at>=? AND bucket_start_at<?`, assetID, start.UTC().Format(time.RFC3339Nano), end.UTC().Format(time.RFC3339Nano)).Scan(&tx, &rx)
	if err != nil {
		return CycleTraffic{}, err
	}
	err = db.QueryRowContext(ctx, `SELECT COALESCE(SUM(counted_bytes_delta),0) FROM traffic_adjustments WHERE asset_id=? AND cycle_start=?`, assetID, start.UTC().Format(time.RFC3339Nano)).Scan(&adjustment)
	if err != nil {
		return CycleTraffic{}, err
	}
	counted := CountedBytes(tx, rx, p.CountMode) + adjustment
	var utilization float64
	if p.QuotaBytes > 0 {
		utilization = float64(counted) / float64(p.QuotaBytes)
	}
	return CycleTraffic{AssetID: assetID, CycleStart: start.UTC().Format(time.RFC3339Nano), CycleEnd: end.UTC().Format(time.RFC3339Nano), TxBytes: tx, RxBytes: rx, AdjustmentBytes: adjustment, CountedBytes: counted, QuotaBytes: p.QuotaBytes, CountMode: p.CountMode, Utilization: utilization}, nil
}

func CountedBytes(tx, rx int64, mode string) int64 {
	switch mode {
	case "RX":
		return rx
	case "TX_RX":
		return tx + rx
	case "MAX_TX_RX":
		if tx > rx {
			return tx
		}
		return rx
	default:
		return tx
	}
}

func nullable(value string) any {
	trimmed := strings.TrimSpace(value)
	if trimmed == "" {
		return nil
	}
	return trimmed
}
func newID(prefix string) string {
	return fmt.Sprintf("%s_%d_%d", prefix, time.Now().UnixNano(), idSeq.Add(1))
}
