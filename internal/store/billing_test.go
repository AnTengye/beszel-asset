package store

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
	"time"
)

func TestCycleClampsResetDay(t *testing.T) {
	plan := Plan{ResetDay: 31, ResetTime: "04:00:00", ResetTimezone: "Asia/Shanghai", RenewalMonths: 1}
	at := time.Date(2026, 2, 28, 5, 0, 0, 0, time.FixedZone("CST", 8*60*60))
	start, end, err := Cycle(at, plan)
	if err != nil {
		t.Fatal(err)
	}
	if start.In(time.FixedZone("CST", 8*60*60)).Day() != 28 {
		t.Fatalf("start=%s", start)
	}
	if end.Before(start) {
		t.Fatalf("end=%s start=%s", end, start)
	}
}

func TestCycleUsesMonthlyResetWindowForAnnualPlans(t *testing.T) {
	loc := time.FixedZone("CST", 8*60*60)
	plan := Plan{ResetDay: 22, ResetTime: "00:00:00", ResetTimezone: "Asia/Shanghai", RenewalMonths: 12}
	at := time.Date(2026, 11, 27, 21, 0, 0, 0, loc)
	start, end, err := Cycle(at, plan)
	if err != nil {
		t.Fatal(err)
	}
	wantStart := time.Date(2026, 11, 22, 0, 0, 0, 0, loc).UTC()
	wantEnd := time.Date(2026, 12, 22, 0, 0, 0, 0, loc).UTC()
	if !start.Equal(wantStart) || !end.Equal(wantEnd) {
		t.Fatalf("Cycle() = [%s, %s), want [%s, %s)", start, end, wantStart, wantEnd)
	}
}

func TestCountedBytesModes(t *testing.T) {
	for mode, want := range map[string]int64{"TX": 10, "RX": 20, "TX_RX": 30, "MAX_TX_RX": 20} {
		if got := CountedBytes(10, 20, mode); got != want {
			t.Errorf("%s=%d want %d", mode, got, want)
		}
	}
}

func TestSyncDiscoveredAssetsIsIdempotentAndPreservesManualFields(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "asset.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()

	created, err := SyncDiscoveredAssets(ctx, db, []DiscoveredSystem{
		{ID: "system-1", Name: "node-1"},
		{ID: "system-1", Name: "duplicate-node"},
		{ID: "system-2"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if created != 2 {
		t.Fatalf("created=%d, want 2", created)
	}

	assets, err := ListAssets(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	if len(assets) != 2 {
		t.Fatalf("assets=%d, want 2", len(assets))
	}
	var systemOne Asset
	for _, asset := range assets {
		if asset.BeszelSystemID == "system-1" {
			systemOne = asset
		}
	}
	if systemOne.ID == "" || systemOne.Name != "node-1" || systemOne.BillingInterface != "eth0" || systemOne.Timezone != "Asia/Shanghai" {
		t.Fatalf("unexpected imported asset: %+v", systemOne)
	}
	if systemOne.Plan != nil {
		t.Fatal("newly imported asset should not have a plan")
	}

	systemOne.Name = "custom-name"
	systemOne.Provider = "provider-a"
	systemOne.Status = "paused"
	if _, err := UpdateAsset(ctx, db, systemOne); err != nil {
		t.Fatal(err)
	}

	created, err = SyncDiscoveredAssets(ctx, db, []DiscoveredSystem{
		{ID: "system-1", Name: "renamed-in-beszel"},
		{ID: "system-2", Name: "node-2"},
		{ID: "system-3", Name: "node-3"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if created != 1 {
		t.Fatalf("created=%d, want 1", created)
	}

	assets, err = ListAssets(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	if len(assets) != 3 {
		t.Fatalf("assets=%d, want 3", len(assets))
	}
	for _, asset := range assets {
		if asset.BeszelSystemID == "system-1" {
			if asset.Name != "custom-name" || asset.Provider != "provider-a" || asset.Status != "paused" {
				t.Fatalf("manual fields were overwritten: %+v", asset)
			}
		}
	}
}

func TestLegacySchemaMigrationAndDeletedSystemReconciliation(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "legacy.db")
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	// Create original pre-fix schema without collector_seen/inventory_seen/last_collect_* columns.
	_, err = rawDB.Exec(`
CREATE TABLE assets (
 id TEXT PRIMARY KEY, name TEXT NOT NULL, provider TEXT NOT NULL DEFAULT '', region TEXT NOT NULL DEFAULT '',
 status TEXT NOT NULL DEFAULT 'active', beszel_system_id TEXT UNIQUE, ssh_alias TEXT NOT NULL DEFAULT '',
 billing_interface TEXT NOT NULL DEFAULT 'eth0', timezone TEXT NOT NULL DEFAULT 'UTC', notes TEXT NOT NULL DEFAULT '',
 created_at TEXT NOT NULL, updated_at TEXT NOT NULL
);
CREATE TABLE traffic_state (
 asset_id TEXT NOT NULL, interface TEXT NOT NULL,
 last_source_record_id TEXT NOT NULL, last_sample_at TEXT NOT NULL, last_uptime_seconds INTEGER NOT NULL,
 last_tx_counter INTEGER NOT NULL, last_rx_counter INTEGER NOT NULL, last_quality TEXT NOT NULL,
 PRIMARY KEY(asset_id, interface)
);
INSERT INTO assets(id,name,status,beszel_system_id,billing_interface,timezone,created_at,updated_at)
VALUES ('a_keep','keep-srv','active','sys_keep','eth0','Asia/Shanghai','2026-08-01T00:00:00Z','2026-08-01T00:00:00Z'),
       ('a_stale','deleted-srv','active','sys_deleted','enp3s0','Asia/Shanghai','2026-08-01T00:00:00Z','2026-08-01T00:00:00Z'),
       ('a_manual','manual-srv','active',NULL,'eth0','Asia/Shanghai','2026-08-01T00:00:00Z','2026-08-01T00:00:00Z');
INSERT INTO traffic_state(asset_id,interface,last_source_record_id,last_sample_at,last_uptime_seconds,last_tx_counter,last_rx_counter,last_quality)
VALUES ('a_keep','eth0','r1','2026-10-23T10:18:17Z',1000,500,600,'ok'),
       ('a_stale','enp3s0','r2','2026-08-22T12:36:43Z',1000,100,200,'ok');
`)
	if err != nil {
		rawDB.Close()
		t.Fatal(err)
	}
	rawDB.Close()

	db, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()

	// Add a plan to a_stale to verify cascade cleanup when reconciled.
	if _, err := CreatePlan(ctx, db, Plan{AssetID: "a_stale", CountMode: "TX_RX", ResetDay: 1}); err != nil {
		t.Fatal(err)
	}

	keepBefore, err := GetAsset(ctx, db, "a_keep")
	if err != nil {
		t.Fatal(err)
	}
	if keepBefore.LastCollectedAt != "2026-10-23T10:18:17Z" {
		t.Fatalf("backfilled LastCollectedAt = %q, want 2026-10-23T10:18:17Z", keepBefore.LastCollectedAt)
	}

	summary, err := ReconcileDiscoveredAssets(ctx, db, ReconcileOptions{
		Systems:           []DiscoveredSystem{{ID: "sys_keep", Name: "keep-srv"}},
		SourceIsCollector: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if summary.Created != 0 || summary.Removed != 1 {
		t.Fatalf("summary = %+v, want created=0 removed=1", summary)
	}

	remaining, err := ListAssets(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	if len(remaining) != 2 {
		t.Fatalf("remaining = %+v, want 2 (a_keep and a_manual)", remaining)
	}
	if _, err := GetAsset(ctx, db, "a_stale"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("GetAsset(a_stale) err = %v, want sql.ErrNoRows", err)
	}

	// Non-admin collector soft-archives protected/inventory-seen assets first so accidental
	// permission revocation never destroys plans/ledger, while hiding them immediately.
	var archivedPlans int
	_ = db.QueryRow(`SELECT COUNT(*) FROM asset_plans WHERE asset_id='a_stale'`).Scan(&archivedPlans)
	if archivedPlans != 1 {
		t.Fatalf("expected plan to be preserved during soft-archive, got %d", archivedPlans)
	}

	// Authoritative admin reconciliation confirms sys_deleted is truly gone in Beszel Hub
	// and physically cascade-deletes the archived orphan without double-counting Removed.
	adminSummary, err := ReconcileDiscoveredAssets(ctx, db, ReconcileOptions{
		Systems:            []DiscoveredSystem{{ID: "sys_keep", Name: "keep-srv"}},
		CollectorSystems:   map[string]struct{}{"sys_keep": {}},
		AuthoritativeUnion: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if adminSummary.Created != 0 || adminSummary.Removed != 0 {
		t.Fatalf("adminSummary = %+v, want created=0 removed=0 for already-archived orphan", adminSummary)
	}

	var orphanAssets, orphanPlans, orphanStates int
	_ = db.QueryRow(`SELECT COUNT(*) FROM assets WHERE id='a_stale'`).Scan(&orphanAssets)
	_ = db.QueryRow(`SELECT COUNT(*) FROM asset_plans WHERE asset_id='a_stale'`).Scan(&orphanPlans)
	_ = db.QueryRow(`SELECT COUNT(*) FROM traffic_state WHERE asset_id='a_stale'`).Scan(&orphanStates)
	if orphanAssets != 0 || orphanPlans != 0 || orphanStates != 0 {
		t.Fatalf("orphan rows remained after admin purge: assets=%d plans=%d states=%d", orphanAssets, orphanPlans, orphanStates)
	}
}

func TestUpdateAssetClearsErrorOnPauseNormalizesWhitespaceAndResetsReboundSystem(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "asset.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()

	// Multiple manual assets with whitespace-only beszel_system_id must not collide on UNIQUE or get pruned.
	m1, err := CreateAsset(ctx, db, Asset{Name: " manual-1 ", BeszelSystemID: "   ", BillingInterface: "   "})
	if err != nil {
		t.Fatalf("create m1: %v", err)
	}
	m2, err := CreateAsset(ctx, db, Asset{Name: "manual-2", BeszelSystemID: "\t\n"})
	if err != nil {
		t.Fatalf("create m2 with whitespace system ID collided: %v", err)
	}
	if m1.BeszelSystemID != "" || m1.BillingInterface != DefaultBillingInterface {
		t.Fatalf("m1 normalization failed: %+v", m1)
	}

	// Import sys-old via collector so collector_seen=1, record a traffic_state and a collect error.
	if _, err := ReconcileDiscoveredAssets(ctx, db, ReconcileOptions{
		Systems:           []DiscoveredSystem{{ID: "sys-old", Name: "old-node"}},
		SourceIsCollector: true,
	}); err != nil {
		t.Fatal(err)
	}
	assets, err := ListAssets(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	var linked Asset
	for _, a := range assets {
		if a.BeszelSystemID == "sys-old" {
			linked = a
		}
	}
	if err := RecordAssetCollectError(ctx, db, linked.ID, sql.ErrNoRows); err != nil {
		t.Fatal(err)
	}
	_, err = db.ExecContext(ctx, `INSERT INTO traffic_state(asset_id,interface,last_source_record_id,last_sample_at,last_uptime_seconds,last_tx_counter,last_rx_counter,last_quality) VALUES(?,?,?,?,?,?,?,?)`,
		linked.ID, "eth0", "rec1", "2026-11-11T00:00:00Z", 100, 1000, 2000, "ok")
	if err != nil {
		t.Fatal(err)
	}

	// Pausing the active asset must clear last_collect_error immediately.
	linked.Status = "paused"
	paused, err := UpdateAsset(ctx, db, linked)
	if err != nil {
		t.Fatal(err)
	}
	if paused.LastCollectError != "" {
		t.Fatalf("pausing asset did not clear LastCollectError: %q", paused.LastCollectError)
	}

	// Rebinding linked asset from sys-old to sys-new (not yet shared with collector) must clear
	// stale traffic_state and reset collector_seen=0 so background collector sync preserves it.
	paused.Status = "active"
	paused.BeszelSystemID = "  sys-new  "
	rebound, err := UpdateAsset(ctx, db, paused)
	if err != nil {
		t.Fatal(err)
	}
	if rebound.BeszelSystemID != "sys-new" {
		t.Fatalf("BeszelSystemID not trimmed: %q", rebound.BeszelSystemID)
	}
	hasAny, err := HasAnyTrafficState(ctx, db, rebound.ID)
	if err != nil || hasAny {
		t.Fatalf("expected stale traffic_state to be cleared on system rebind, hasAny=%v err=%v", hasAny, err)
	}

	// Collector does not yet see sys-new, and AuthoritativeUnion prunes deleted systems:
	// manual whitespace assets must survive AuthoritativeUnion, and rebound sys-new must survive collector sync.
	colSummary, err := ReconcileDiscoveredAssets(ctx, db, ReconcileOptions{
		Systems:           []DiscoveredSystem{},
		SourceIsCollector: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if colSummary.Removed != 0 {
		t.Fatalf("collector sync wrongly deleted rebound unshared asset: %+v", colSummary)
	}
	unionSummary, err := ReconcileDiscoveredAssets(ctx, db, ReconcileOptions{
		Systems:            []DiscoveredSystem{{ID: "sys-new", Name: "new-node"}},
		AuthoritativeUnion: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if unionSummary.Removed != 0 {
		t.Fatalf("authoritative union wrongly deleted manual assets (%s, %s): %+v", m1.ID, m2.ID, unionSummary)
	}
}

func TestScopedShareRevocationDowngradesCollectorSeenAndRestoresArchivedLedger(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "asset.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()

	// 1. Collector initially imports sys-revoked-sync-first (no plan yet) and sys-revoked-poll-first (with full ledger).
	initSummary, err := ReconcileDiscoveredAssets(ctx, db, ReconcileOptions{
		Systems: []DiscoveredSystem{
			{ID: "sys-revoked-sync-first", Name: "sync-first-raw"},
			{ID: "sys-revoked-poll-first", Name: "poll-first-raw"},
			{ID: "sys-ephemeral", Name: "ephemeral-raw"},
		},
		SourceIsCollector: true,
	})
	if err != nil || initSummary.Created != 3 {
		t.Fatalf("initSummary=%+v err=%v", initSummary, err)
	}

	assets, err := ListAssets(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	var pollFirst Asset
	for _, a := range assets {
		if a.BeszelSystemID == "sys-revoked-poll-first" {
			pollFirst = a
		}
	}
	pollFirst.Name = "HK-Prod-01"
	pollFirst.Provider = "CST"
	pollFirst.BillingInterface = "ens17"
	if pollFirst, err = UpdateAsset(ctx, db, pollFirst); err != nil {
		t.Fatal(err)
	}
	plan, err := CreatePlan(ctx, db, Plan{
		AssetID:       pollFirst.ID,
		ValidFrom:     "2026-11-01T00:00:00Z",
		PriceMinor:    2990,
		Currency:      "USD",
		QuotaBytes:    1_000_000_000_000,
		CountMode:     "TX_RX",
		ResetDay:      1,
		ResetTime:     "00:00:00",
		ResetTimezone: "UTC",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO traffic_daily(asset_id,bucket_start_at,bucket_end_at,bucket_timezone,tx_bytes,rx_bytes,sample_count,reset_count,gap_seconds,first_sample_at,last_sample_at) VALUES(?,?,?,?,?,?,?,?,?,?,?)`,
		pollFirst.ID, "2026-11-10T00:00:00Z", "2026-11-11T00:00:00Z", "UTC", 12_000_000, 28_000_000, 10, 0, 0, "2026-11-10T00:05:00Z", "2026-11-10T23:55:00Z"); err != nil {
		t.Fatal(err)
	}
	if _, err := AddAdjustment(ctx, db, Adjustment{
		AssetID:           pollFirst.ID,
		CycleStart:        "2026-11-01T00:00:00Z",
		CountedBytesDelta: 5_000_000,
		Kind:              "opening_balance",
		Reason:            "carry-over",
	}); err != nil {
		t.Fatal(err)
	}

	// 2. Case A: Admin revokes collector share on sys-revoked-sync-first and runs AuthoritativeUnion BEFORE collector polls.
	// CollectorSystems is non-nil and omits sys-revoked-sync-first -> collector_seen MUST downgrade from 1 to 0!
	// Meanwhile sys-ephemeral is STILL visible to collector for now.
	adminFirst, err := ReconcileDiscoveredAssets(ctx, db, ReconcileOptions{
		Systems: []DiscoveredSystem{
			{ID: "sys-revoked-sync-first", Name: "sync-first-raw"},
			{ID: "sys-revoked-poll-first", Name: "poll-first-raw"},
		},
		CollectorSystems: map[string]struct{}{
			"sys-revoked-poll-first": {},
			"sys-ephemeral":          {},
		},
		AuthoritativeUnion: true,
	})
	if err != nil || adminFirst.Removed != 0 {
		t.Fatalf("adminFirst=%+v err=%v", adminFirst, err)
	}

	// 3. Now collector loses visibility to BOTH sys-revoked-poll-first (revoked share) and sys-ephemeral (deleted bare host),
	// and never sees sys-revoked-sync-first (already downgraded collector_seen=0).
	colPoll, err := ReconcileDiscoveredAssets(ctx, db, ReconcileOptions{
		Systems:           []DiscoveredSystem{},
		SourceIsCollector: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	// sys-revoked-sync-first is preserved untouched (collector_seen=0);
	// sys-revoked-poll-first is soft-archived (Removed++);
	// sys-ephemeral has no plan/ledger and inventory_seen=0, so physically deleted (Removed++).
	if colPoll.Removed != 2 {
		t.Fatalf("colPoll=%+v, want removed=2", colPoll)
	}

	visibleAfterPoll, err := ListAssets(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	if len(visibleAfterPoll) != 1 || visibleAfterPoll[0].BeszelSystemID != "sys-revoked-sync-first" {
		t.Fatalf("expected only sys-revoked-sync-first visible, got %+v", visibleAfterPoll)
	}
	if _, err := GetAsset(ctx, db, pollFirst.ID); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("GetAsset(pollFirst) err=%v, want sql.ErrNoRows while archived", err)
	}
	var ephemeralCount int
	_ = db.QueryRow(`SELECT COUNT(*) FROM assets WHERE beszel_system_id='sys-ephemeral'`).Scan(&ephemeralCount)
	if ephemeralCount != 0 {
		t.Fatalf("expected bare ephemeral system to be physically deleted, got %d", ephemeralCount)
	}

	// 4. Admin runs AuthoritativeUnion confirming sys-revoked-poll-first is still alive in Beszel Hub (just unshared with collector).
	adminRestore, err := ReconcileDiscoveredAssets(ctx, db, ReconcileOptions{
		Systems: []DiscoveredSystem{
			{ID: "sys-revoked-sync-first", Name: "sync-first-raw"},
			{ID: "sys-revoked-poll-first", Name: "beszel-default-name"},
		},
		CollectorSystems:   map[string]struct{}{},
		AuthoritativeUnion: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if adminRestore.Created != 1 || adminRestore.Removed != 0 {
		t.Fatalf("adminRestore=%+v, want created=1 removed=0", adminRestore)
	}

	restored, err := GetAsset(ctx, db, pollFirst.ID)
	if err != nil {
		t.Fatalf("GetAsset(pollFirst) after restore failed: %v", err)
	}
	if restored.Name != "HK-Prod-01" || restored.Provider != "CST" || restored.BillingInterface != "ens17" {
		t.Fatalf("manual metadata lost after restore: %+v", restored)
	}
	if restored.Plan == nil || restored.Plan.ID != plan.ID || restored.Plan.PriceMinor != 2990 {
		t.Fatalf("plan lost after restore: %+v", restored.Plan)
	}
	cycle, err := CurrentCycle(ctx, db, restored.ID, *restored.Plan, time.Date(2026, 11, 15, 0, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	if cycle.TxBytes != 12_000_000 || cycle.RxBytes != 28_000_000 || cycle.AdjustmentBytes != 5_000_000 || cycle.CountedBytes != 45_000_000 {
		t.Fatalf("ledger cycle corrupted after restore: %+v", cycle)
	}

	// 5. Subsequent collector polls while still unshared must NOT archive sys-revoked-poll-first again.
	colPollAgain, err := ReconcileDiscoveredAssets(ctx, db, ReconcileOptions{
		Systems:           []DiscoveredSystem{},
		SourceIsCollector: true,
	})
	if err != nil || colPollAgain.Removed != 0 {
		t.Fatalf("collector re-archived restored unshared system: %+v err=%v", colPollAgain, err)
	}
}

func TestManualCreateAndUpdatePurgeStaleOrphanOnUniqueSystemID(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "asset.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()

	// Import sys-dup-create and sys-dup-update, add plans so collector soft-archives them when removed.
	if _, err := ReconcileDiscoveredAssets(ctx, db, ReconcileOptions{
		Systems: []DiscoveredSystem{
			{ID: "sys-dup-create", Name: "dup-1"},
			{ID: "sys-dup-update", Name: "dup-2"},
			{ID: "sys-active", Name: "active-node"},
		},
		SourceIsCollector: true,
	}); err != nil {
		t.Fatal(err)
	}
	initial, err := ListAssets(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	for _, a := range initial {
		if a.BeszelSystemID != "sys-active" {
			if _, err := CreatePlan(ctx, db, Plan{AssetID: a.ID, CountMode: "TX", ResetDay: 1}); err != nil {
				t.Fatal(err)
			}
		}
	}

	// Soft-archive sys-dup-create and sys-dup-update via non-admin collector.
	if _, err := ReconcileDiscoveredAssets(ctx, db, ReconcileOptions{
		Systems:           []DiscoveredSystem{{ID: "sys-active", Name: "active-node"}},
		SourceIsCollector: true,
	}); err != nil {
		t.Fatal(err)
	}

	// CreateAsset binding to archived sys-dup-create must purge the hidden orphan and succeed without UNIQUE error.
	created, err := CreateAsset(ctx, db, Asset{
		Name:           "recreated-manual",
		BeszelSystemID: "sys-dup-create",
	})
	if err != nil {
		t.Fatalf("CreateAsset on archived beszel_system_id failed: %v", err)
	}
	if created.BeszelSystemID != "sys-dup-create" {
		t.Fatalf("created=%+v", created)
	}

	// UpdateAsset rebinding another asset to archived sys-dup-update must also purge the hidden orphan and succeed.
	other, err := CreateAsset(ctx, db, Asset{Name: "manual-to-rebind"})
	if err != nil {
		t.Fatal(err)
	}
	other.BeszelSystemID = "sys-dup-update"
	rebound, err := UpdateAsset(ctx, db, other)
	if err != nil {
		t.Fatalf("UpdateAsset rebinding to archived beszel_system_id failed: %v", err)
	}
	if rebound.BeszelSystemID != "sys-dup-update" {
		t.Fatalf("rebound=%+v", rebound)
	}

	// Binding to a LIVE non-orphaned beszel_system_id must still fail with UNIQUE constraint!
	if _, err := CreateAsset(ctx, db, Asset{Name: "collide-live", BeszelSystemID: "sys-active"}); err == nil {
		t.Fatal("expected UNIQUE constraint error when binding CreateAsset to live beszel_system_id")
	}
}
