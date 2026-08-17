package ledger

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
	"time"

	"github.com/antengye/beszel-asset/internal/store"
)

func TestCalculateNormalAndIndependentReset(t *testing.T) {
	base := time.Date(2026, 8, 13, 10, 0, 0, 0, time.UTC)
	previous := &State{SourceRecordID: "r1", SampledAt: base, UptimeSeconds: 1000, TxCounter: 900, RxCounter: 500}
	result, err := Calculate(previous, Sample{SourceRecordID: "r2", SampledAt: base.Add(5 * time.Minute), UptimeSeconds: 1300, TxCounter: 1000, RxCounter: 20}, 60)
	if err != nil {
		t.Fatal(err)
	}
	if result.TxBytes != 100 || result.RxBytes != 20 || !result.RxReset || result.TxReset {
		t.Fatalf("unexpected delta: %+v", result)
	}
}

func TestCalculateBaselineDuplicateOutOfOrder(t *testing.T) {
	base := time.Date(2026, 8, 13, 10, 0, 0, 0, time.UTC)
	baseline, err := Calculate(nil, Sample{SourceRecordID: "r1", SampledAt: base}, 60)
	if err != nil || baseline.Quality != "baseline" {
		t.Fatalf("baseline=%+v err=%v", baseline, err)
	}
	previous := &State{SourceRecordID: "r1", SampledAt: base, UptimeSeconds: 1000, TxCounter: 10, RxCounter: 20}
	duplicate, err := Calculate(previous, Sample{SourceRecordID: "r1", SampledAt: base, UptimeSeconds: 1000, TxCounter: 10, RxCounter: 20}, 60)
	if err != nil || !duplicate.Duplicate {
		t.Fatalf("duplicate=%+v err=%v", duplicate, err)
	}
	if _, err := Calculate(previous, Sample{SourceRecordID: "r0", SampledAt: base.Add(-time.Minute)}, 60); err == nil {
		t.Fatal("expected out-of-order error")
	}
}

func TestApplyIsIdempotentAndRecordsReset(t *testing.T) {
	db := testDB(t)
	ctx := context.Background()
	asset, err := store.CreateAsset(ctx, db, store.Asset{Name: "test", BillingInterface: "eth0", Timezone: "UTC"})
	if err != nil {
		t.Fatal(err)
	}
	plan := store.Plan{AssetID: asset.ID, ValidFrom: "2026-08-01T00:00:00Z", QuotaBytes: 5_000_000_000_000, CountMode: "TX", ResetDay: 1, ResetTime: "00:00:00", ResetTimezone: "UTC"}
	if _, err := store.CreatePlan(ctx, db, plan); err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 8, 13, 10, 0, 0, 0, time.UTC)
	if result, err := Apply(ctx, db, asset.ID, "eth0", Sample{SourceRecordID: "r1", SampledAt: base, UptimeSeconds: 1000, TxCounter: 900, RxCounter: 500}, plan); err != nil || result.Quality != "baseline" {
		t.Fatalf("baseline=%+v err=%v", result, err)
	}
	result, err := Apply(ctx, db, asset.ID, "eth0", Sample{SourceRecordID: "r2", SampledAt: base.Add(5 * time.Minute), UptimeSeconds: 1300, TxCounter: 1000, RxCounter: 700}, plan)
	if err != nil || result.TxBytes != 100 || result.RxBytes != 200 {
		t.Fatalf("delta=%+v err=%v", result, err)
	}
	duplicate, err := Apply(ctx, db, asset.ID, "eth0", Sample{SourceRecordID: "r2", SampledAt: base.Add(5 * time.Minute), UptimeSeconds: 1300, TxCounter: 1000, RxCounter: 700}, plan)
	if err != nil || !duplicate.Duplicate {
		t.Fatalf("duplicate=%+v err=%v", duplicate, err)
	}
	dayStart := time.Date(base.Year(), base.Month(), base.Day(), 0, 0, 0, 0, time.UTC)
	rows, err := store.ListDailyTraffic(ctx, db, asset.ID, dayStart, dayStart.Add(24*time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].TxBytes != 100 || rows[0].RxBytes != 200 || rows[0].SampleCount != 1 {
		t.Fatalf("daily rows=%+v", rows)
	}
	reset, err := Apply(ctx, db, asset.ID, "eth0", Sample{SourceRecordID: "r3", SampledAt: base.Add(10 * time.Minute), UptimeSeconds: 30, TxCounter: 12, RxCounter: 15}, plan)
	if err != nil || reset.Quality != "counter_reset" || reset.TxBytes != 12 || reset.RxBytes != 15 {
		t.Fatalf("reset=%+v err=%v", reset, err)
	}
	var events int
	if err := db.QueryRow(`SELECT COUNT(*) FROM traffic_events WHERE asset_id=?`, asset.ID).Scan(&events); err != nil {
		t.Fatal(err)
	}
	if events != 1 {
		t.Fatalf("events=%d", events)
	}
}

func testDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := store.Open(filepath.Join(t.TempDir(), "asset.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}
