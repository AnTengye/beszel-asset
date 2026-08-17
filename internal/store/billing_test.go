package store

import (
	"context"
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
