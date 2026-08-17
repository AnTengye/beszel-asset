package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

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
	CreatedAt        string `json:"created_at"`
	UpdatedAt        string `json:"updated_at"`
	Plan             *Plan  `json:"plan,omitempty"`
}

// DiscoveredSystem is the small, stable part of a Beszel system used when
// importing systems into the Asset inventory. Existing Asset metadata is
// intentionally not part of this value: provider, plan and notes remain
// managed by Asset after the first import.
type DiscoveredSystem struct {
	ID   string `json:"id"`
	Name string `json:"name"`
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
	db, err := sql.Open("sqlite", path+"?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(ON)")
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
	return err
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
	rows, err := db.QueryContext(ctx, `SELECT id,name,provider,region,status,COALESCE(beszel_system_id,''),ssh_alias,billing_interface,timezone,notes,created_at,updated_at FROM assets ORDER BY name`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []Asset
	for rows.Next() {
		var a Asset
		if err := rows.Scan(&a.ID, &a.Name, &a.Provider, &a.Region, &a.Status, &a.BeszelSystemID, &a.SSHAlias, &a.BillingInterface, &a.Timezone, &a.Notes, &a.CreatedAt, &a.UpdatedAt); err != nil {
			return nil, err
		}
		if a.Plan, err = activePlan(ctx, db, a.ID, time.Now().UTC()); err != nil {
			return nil, err
		}
		result = append(result, a)
	}
	return result, rows.Err()
}

func GetAsset(ctx context.Context, db *sql.DB, id string) (Asset, error) {
	var a Asset
	err := db.QueryRowContext(ctx, `SELECT id,name,provider,region,status,COALESCE(beszel_system_id,''),ssh_alias,billing_interface,timezone,notes,created_at,updated_at FROM assets WHERE id=?`, id).Scan(&a.ID, &a.Name, &a.Provider, &a.Region, &a.Status, &a.BeszelSystemID, &a.SSHAlias, &a.BillingInterface, &a.Timezone, &a.Notes, &a.CreatedAt, &a.UpdatedAt)
	if err != nil {
		return a, err
	}
	a.Plan, err = activePlan(ctx, db, a.ID, time.Now().UTC())
	return a, err
}

// SyncDiscoveredAssets imports systems that are visible to the configured
// Beszel reader. The system ID is the only reconciliation key. The operation
// is idempotent and never overwrites an existing Asset row, so a manual name,
// status, provider or plan cannot be lost on a later sync.
func SyncDiscoveredAssets(ctx context.Context, db *sql.DB, systems []DiscoveredSystem) (int, error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer func() {
		if err != nil {
			_ = tx.Rollback()
		}
	}()

	seen := make(map[string]struct{}, len(systems))
	created := 0
	for _, system := range systems {
		systemID := strings.TrimSpace(system.ID)
		if systemID == "" {
			continue
		}
		if _, ok := seen[systemID]; ok {
			continue
		}
		seen[systemID] = struct{}{}

		name := strings.TrimSpace(system.Name)
		if name == "" {
			name = systemID
		}
		assetID := newID("asset")
		now := nowString()
		result, execErr := tx.ExecContext(ctx, `
INSERT INTO assets(id,name,provider,region,status,beszel_system_id,ssh_alias,billing_interface,timezone,notes,created_at,updated_at)
VALUES(?,?,?,?,?,?,?,?,?,?,?,?)
ON CONFLICT(beszel_system_id) DO NOTHING`,
			assetID, name, "", "", "active", systemID, "", "eth0", "Asia/Shanghai", "", now, now)
		if execErr != nil {
			err = execErr
			return 0, err
		}
		if affected, affectedErr := result.RowsAffected(); affectedErr != nil {
			err = affectedErr
			return 0, err
		} else if affected > 0 {
			created++
		}
	}

	if err = tx.Commit(); err != nil {
		return 0, err
	}
	return created, nil
}

func CreateAsset(ctx context.Context, db *sql.DB, a Asset) (Asset, error) {
	if strings.TrimSpace(a.Name) == "" {
		return a, errors.New("name is required")
	}
	if a.ID == "" {
		a.ID = newID("asset")
	}
	if a.Status == "" {
		a.Status = "active"
	}
	if a.BillingInterface == "" {
		a.BillingInterface = "eth0"
	}
	if a.Timezone == "" {
		a.Timezone = "UTC"
	}
	a.CreatedAt, a.UpdatedAt = nowString(), nowString()
	_, err := db.ExecContext(ctx, `INSERT INTO assets(id,name,provider,region,status,beszel_system_id,ssh_alias,billing_interface,timezone,notes,created_at,updated_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)`, a.ID, a.Name, a.Provider, a.Region, a.Status, nullable(a.BeszelSystemID), a.SSHAlias, a.BillingInterface, a.Timezone, a.Notes, a.CreatedAt, a.UpdatedAt)
	return a, err
}

func UpdateAsset(ctx context.Context, db *sql.DB, a Asset) (Asset, error) {
	if strings.TrimSpace(a.Name) == "" {
		return a, errors.New("name is required")
	}
	a.UpdatedAt = nowString()
	_, err := db.ExecContext(ctx, `UPDATE assets SET name=?,provider=?,region=?,status=?,beszel_system_id=?,ssh_alias=?,billing_interface=?,timezone=?,notes=?,updated_at=? WHERE id=?`, a.Name, a.Provider, a.Region, a.Status, nullable(a.BeszelSystemID), a.SSHAlias, a.BillingInterface, a.Timezone, a.Notes, a.UpdatedAt, a.ID)
	return a, err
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
	if value == "" {
		return nil
	}
	return value
}
func newID(prefix string) string { return fmt.Sprintf("%s_%d", prefix, time.Now().UnixNano()) }
