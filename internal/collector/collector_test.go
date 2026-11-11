package collector

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/antengye/beszel-asset/internal/beszel"
	"github.com/antengye/beszel-asset/internal/ledger"
	"github.com/antengye/beszel-asset/internal/store"
)

type mockFullSource struct {
	systems    []beszel.System
	listErr    error
	role       string
	roleErr    error
	interfaces map[string]map[string][2]uint64 // systemID -> iface -> [tx, rx]
	recordSeq  int
	sampledAt  time.Time
}

func (m *mockFullSource) CollectorRole(context.Context) (string, error) {
	if m.roleErr != nil {
		return "", m.roleErr
	}
	return m.role, nil
}

func (m *mockFullSource) ListSystems(context.Context) ([]beszel.System, error) {
	if m.listErr != nil {
		return nil, m.listErr
	}
	out := make([]beszel.System, len(m.systems))
	copy(out, m.systems)
	return out, nil
}

func (m *mockFullSource) ResolveInterface(_ context.Context, systemID string) (string, error) {
	niMap := m.niStats(systemID)
	iface, ok := beszel.SelectPrimaryInterface(niMap)
	if !ok {
		return "", errors.New("no physical interface")
	}
	return iface, nil
}

func (m *mockFullSource) Sample(ctx context.Context, systemID, iface string) (ledger.Sample, error) {
	sample, _, err := m.SampleWithFallback(ctx, systemID, iface, false)
	return sample, err
}

func (m *mockFullSource) SampleWithFallback(_ context.Context, systemID, iface string, allowAutoFallback bool) (ledger.Sample, string, error) {
	found := false
	for _, s := range m.systems {
		if s.ID == systemID {
			found = true
			break
		}
	}
	if !found {
		return ledger.Sample{}, "", errors.New("system not found")
	}
	ni := m.niStats(systemID)
	resolved := iface
	counters, ok := ni[resolved]
	if !ok && allowAutoFallback {
		if candidate, candOK := beszel.SelectPrimaryInterface(ni); candOK {
			resolved = candidate
			counters, ok = ni[resolved]
		}
	}
	if !ok {
		return ledger.Sample{}, "", errors.New("interface missing: " + iface)
	}
	m.recordSeq++
	return ledger.Sample{
		SourceRecordID: "rec_" + time.Now().Add(time.Duration(m.recordSeq)*time.Second).Format("150405.000000000"),
		SampledAt:      m.sampledAt,
		UptimeSeconds:  3600,
		TxCounter:      counters[2],
		RxCounter:      counters[3],
	}, resolved, nil
}

func (m *mockFullSource) niStats(systemID string) map[string][]uint64 {
	raw := m.interfaces[systemID]
	out := make(map[string][]uint64, len(raw))
	for name, pair := range raw {
		out[name] = []uint64{10, 20, pair[0], pair[1]}
	}
	return out
}

type sampleOnlySource struct {
	sample ledger.Sample
}

func (s sampleOnlySource) Sample(context.Context, string, string) (ledger.Sample, error) {
	return s.sample, nil
}

func TestCollectorAutoRemovesDeletedSystemsAndResolvesNonEth0Interfaces(t *testing.T) {
	db, err := store.Open(filepath.Join(t.TempDir(), "asset.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()

	baseTime := time.Date(2026, 11, 11, 6, 0, 0, 0, time.UTC)
	src := &mockFullSource{
		systems: []beszel.System{
			{ID: "sys-eth0", Name: "node-eth0"},
			{ID: "sys-ens17", Name: "node-ens17"},
			{ID: "sys-deleted", Name: "node-to-delete"},
		},
		interfaces: map[string]map[string][2]uint64{
			"sys-eth0":    {"eth0": {1000, 2000}},
			"sys-ens17":   {"lo": {10, 10}, "tailscale0": {50, 50}, "ens17": {5000, 8000}},
			"sys-deleted": {"enp3s0": {300, 400}},
		},
		sampledAt: baseTime,
	}

	// Simulate pre-existing asset imported earlier with hardcoded "eth0" default on an ens17 host,
	// plus an unlinked manual asset that must never be auto-deleted.
	ensAsset, err := store.CreateAsset(ctx, db, store.Asset{
		Name:             "existing-ens17",
		Status:           "active",
		BeszelSystemID:   "sys-ens17",
		BillingInterface: "eth0",
		Timezone:         "Asia/Shanghai",
	})
	if err != nil {
		t.Fatal(err)
	}
	manualAsset, err := store.CreateAsset(ctx, db, store.Asset{
		Name:             "manual-unlinked",
		Status:           "active",
		BeszelSystemID:   "",
		BillingInterface: "eth0",
		Timezone:         "Asia/Shanghai",
	})
	if err != nil {
		t.Fatal(err)
	}

	c := New(db, src, nil)
	c.RunOnce(ctx)

	assets, err := store.ListAssets(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	if len(assets) != 4 {
		t.Fatalf("assets count = %d, want 4", len(assets))
	}

	// Configure active plans for all 3 Beszel-linked assets.
	for _, a := range assets {
		if a.BeszelSystemID == "" {
			continue
		}
		if _, err := store.CreatePlan(ctx, db, store.Plan{
			AssetID:       a.ID,
			ValidFrom:     "2026-11-01T00:00:00Z",
			QuotaBytes:    1_000_000_000_000,
			CountMode:     "TX_RX",
			ResetDay:      1,
			ResetTime:     "00:00:00",
			ResetTimezone: "Asia/Shanghai",
		}); err != nil {
			t.Fatal(err)
		}
	}

	// Run baseline collection: sys-ens17 had "eth0" without state and should auto-resolve to "ens17".
	src.sampledAt = baseTime.Add(5 * time.Minute)
	c.RunOnce(ctx)

	updatedEns, err := store.GetAsset(ctx, db, ensAsset.ID)
	if err != nil {
		t.Fatal(err)
	}
	if updatedEns.BillingInterface != "ens17" {
		t.Fatalf("BillingInterface = %q, want ens17", updatedEns.BillingInterface)
	}
	if updatedEns.LastCollectError != "" || updatedEns.LastCollectedAt == "" {
		t.Fatalf("unexpected collect metadata: %+v", updatedEns)
	}
	if got := c.Status()["status"]; got != "success" {
		t.Fatalf("collector status = %v, want success", got)
	}

	// Delete sys-deleted from Beszel and advance traffic counters on remaining nodes.
	src.systems = []beszel.System{
		{ID: "sys-eth0", Name: "node-eth0"},
		{ID: "sys-ens17", Name: "node-ens17"},
	}
	src.interfaces["sys-eth0"] = map[string][2]uint64{"eth0": {1600, 2400}}
	src.interfaces["sys-ens17"] = map[string][2]uint64{"ens17": {5500, 8700}}
	src.sampledAt = baseTime.Add(10 * time.Minute)
	c.RunOnce(ctx)

	if got := c.Status()["status"]; got != "success" {
		t.Fatalf("collector status after system deletion = %v, want success", got)
	}
	remaining, err := store.ListAssets(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	if len(remaining) != 3 {
		t.Fatalf("remaining assets = %d, want 3 (sys-eth0, sys-ens17, manual-unlinked): %+v", len(remaining), remaining)
	}
	for _, a := range remaining {
		if a.BeszelSystemID == "sys-deleted" {
			t.Fatalf("deleted system still present: %+v", a)
		}
	}
	if _, err := store.GetAsset(ctx, db, manualAsset.ID); err != nil {
		t.Fatalf("manual unlinked asset must be preserved: %v", err)
	}

	cycle, err := store.CurrentCycle(ctx, db, updatedEns.ID, *updatedEns.Plan, baseTime.Add(10*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if cycle.TxBytes != 500 || cycle.RxBytes != 700 || cycle.CountedBytes != 1200 {
		t.Fatalf("ens17 cycle traffic = %+v, want tx=500 rx=700 counted=1200", cycle)
	}
}

func TestCollectorDoesNotSwitchEstablishedInterfaceOrDeleteOnListFailure(t *testing.T) {
	db, err := store.Open(filepath.Join(t.TempDir(), "asset.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()

	baseTime := time.Date(2026, 11, 11, 8, 0, 0, 0, time.UTC)
	src := &mockFullSource{
		systems: []beszel.System{{ID: "sys-1", Name: "node-1"}},
		interfaces: map[string]map[string][2]uint64{
			"sys-1": {"eth0": {100, 200}, "enp1s0": {900, 900}},
		},
		sampledAt: baseTime,
	}
	c := New(db, src, nil)
	c.RunOnce(ctx)

	assets, err := store.ListAssets(ctx, db)
	if err != nil || len(assets) != 1 {
		t.Fatalf("assets=%+v err=%v", assets, err)
	}
	if _, err := store.CreatePlan(ctx, db, store.Plan{
		AssetID:       assets[0].ID,
		ValidFrom:     "2026-11-01T00:00:00Z",
		QuotaBytes:    100000,
		CountMode:     "TX",
		ResetDay:      1,
		ResetTime:     "00:00:00",
		ResetTimezone: "UTC",
	}); err != nil {
		t.Fatal(err)
	}

	// Establish eth0 baseline.
	src.sampledAt = baseTime.Add(5 * time.Minute)
	c.RunOnce(ctx)
	firstSuccess, ok := c.Status()["last_success_at"].(string)
	if !ok || firstSuccess == "" {
		t.Fatalf("expected last_success_at in %+v", c.Status())
	}

	// Now eth0 disappears after baseline was already established on eth0: must NOT silently switch to enp1s0.
	src.interfaces["sys-1"] = map[string][2]uint64{"enp1s0": {950, 950}}
	src.sampledAt = baseTime.Add(10 * time.Minute)
	c.RunOnce(ctx)

	item, err := store.GetAsset(ctx, db, assets[0].ID)
	if err != nil {
		t.Fatal(err)
	}
	if item.BillingInterface != "eth0" {
		t.Fatalf("established BillingInterface changed to %q, want eth0", item.BillingInterface)
	}
	if !strings.Contains(item.LastCollectError, "eth0") {
		t.Fatalf("expected LastCollectError mentioning eth0, got %q", item.LastCollectError)
	}
	if got := c.Status()["last_success_at"]; got != firstSuccess {
		t.Fatalf("last_success_at changed on degraded run: got %v, want %v", got, firstSuccess)
	}

	// Simulate transient Beszel API failure: must NOT delete sys-1.
	src.listErr = errors.New("hub unreachable")
	c.RunOnce(ctx)
	afterErrAssets, err := store.ListAssets(ctx, db)
	if err != nil || len(afterErrAssets) != 1 {
		t.Fatalf("assets deleted during list error: %+v err=%v", afterErrAssets, err)
	}

	// Sampling-only source without SystemLister must also preserve existing assets.
	sampleOnly := New(db, sampleOnlySource{sample: ledger.Sample{
		SourceRecordID: "s1",
		SampledAt:      baseTime.Add(15 * time.Minute),
		UptimeSeconds:  4000,
		TxCounter:      150,
		RxCounter:      250,
	}}, nil)
	sampleOnly.RunOnce(ctx)
	afterSampleOnly, err := store.ListAssets(ctx, db)
	if err != nil || len(afterSampleOnly) != 1 {
		t.Fatalf("sampling-only collector removed assets: %+v err=%v", afterSampleOnly, err)
	}

	// Also verify that if an asset previously established baseline on a non-eth0 interface (enp1s0)
	// and was later edited back to default "eth0" while eth0 is absent, sampleAsset refuses to silently
	// auto-fallback to another interface because HasAnyTrafficState is true.
	src.listErr = nil
	asset2, err := store.CreateAsset(ctx, db, store.Asset{
		Name:             "node-prev-enp1s0",
		Status:           "active",
		BeszelSystemID:   "sys-2",
		BillingInterface: "enp1s0",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreatePlan(ctx, db, store.Plan{
		AssetID:       asset2.ID,
		ValidFrom:     "2026-11-01T00:00:00Z",
		QuotaBytes:    100000,
		CountMode:     "TX",
		ResetDay:      1,
		ResetTime:     "00:00:00",
		ResetTimezone: "UTC",
	}); err != nil {
		t.Fatal(err)
	}
	src.systems = append(src.systems, beszel.System{ID: "sys-2", Name: "node-2"})
	src.interfaces["sys-2"] = map[string][2]uint64{"enp1s0": {500, 600}, "enp2s0": {9000, 9000}}
	src.sampledAt = baseTime.Add(20 * time.Minute)
	c.RunOnce(ctx)

	// Reset billing_interface to default "eth0": since sys-2 already has traffic_state on enp1s0,
	// collector must NOT silently switch it to higher-byte enp2s0.
	asset2.BillingInterface = "eth0"
	if _, err := store.UpdateAsset(ctx, db, asset2); err != nil {
		t.Fatal(err)
	}
	src.sampledAt = baseTime.Add(25 * time.Minute)
	c.RunOnce(ctx)
	reloaded2, err := store.GetAsset(ctx, db, asset2.ID)
	if err != nil {
		t.Fatal(err)
	}
	if reloaded2.BillingInterface != "eth0" || !strings.Contains(reloaded2.LastCollectError, "eth0") {
		t.Fatalf("expected eth0 error without silent fallback on asset with prior state, got %+v", reloaded2)
	}
}

func TestCollectorRoleAwareReconciliationPreservesRevokedShareLedgerAndPurgesWhenAdmin(t *testing.T) {
	db, err := store.Open(filepath.Join(t.TempDir(), "asset.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()

	baseTime := time.Date(2026, 11, 11, 10, 0, 0, 0, time.UTC)
	src := &mockFullSource{
		role: "readonly",
		systems: []beszel.System{
			{ID: "sys-keep", Name: "node-keep"},
			{ID: "sys-revoked", Name: "node-revoked"},
			{ID: "sys-truly-deleted", Name: "node-deleted"},
		},
		interfaces: map[string]map[string][2]uint64{
			"sys-keep":          {"eth0": {1000, 2000}},
			"sys-revoked":       {"ens17": {5000, 9000}},
			"sys-truly-deleted": {"enp0s6": {3000, 4000}},
		},
		sampledAt: baseTime,
	}

	c := New(db, src, nil)
	c.RunOnce(ctx)

	assets, err := store.ListAssets(ctx, db)
	if err != nil || len(assets) != 3 {
		t.Fatalf("initial assets=%+v err=%v", assets, err)
	}
	bySys := make(map[string]store.Asset, len(assets))
	for _, a := range assets {
		a.Provider = "Provider-" + a.BeszelSystemID
		updated, uErr := store.UpdateAsset(ctx, db, a)
		if uErr != nil {
			t.Fatal(uErr)
		}
		if _, pErr := store.CreatePlan(ctx, db, store.Plan{
			AssetID:       updated.ID,
			ValidFrom:     "2026-11-01T00:00:00Z",
			PriceMinor:    1990,
			Currency:      "USD",
			QuotaBytes:    2_000_000_000_000,
			CountMode:     "TX_RX",
			ResetDay:      1,
			ResetTime:     "00:00:00",
			ResetTimezone: "UTC",
		}); pErr != nil {
			t.Fatal(pErr)
		}
		bySys[updated.BeszelSystemID] = updated
	}

	// Establish baseline and record real traffic delta into traffic_daily.
	src.sampledAt = baseTime.Add(5 * time.Minute)
	c.RunOnce(ctx)

	src.interfaces["sys-keep"] = map[string][2]uint64{"eth0": {1200, 2300}}
	src.interfaces["sys-revoked"] = map[string][2]uint64{"ens17": {6500, 11500}}       // +1500 tx, +2500 rx = 4000
	src.interfaces["sys-truly-deleted"] = map[string][2]uint64{"enp0s6": {3400, 4600}} // +400 tx, +600 rx = 1000
	src.sampledAt = baseTime.Add(10 * time.Minute)
	c.RunOnce(ctx)

	revokedID := bySys["sys-revoked"].ID
	deletedID := bySys["sys-truly-deleted"].ID

	// Simulate SHARE_ALL_SYSTEMS=false revocation on sys-revoked AND real deletion of sys-truly-deleted:
	// non-admin collector sees only sys-keep.
	src.systems = []beszel.System{{ID: "sys-keep", Name: "node-keep"}}
	src.interfaces["sys-keep"] = map[string][2]uint64{"eth0": {1400, 2600}}
	src.sampledAt = baseTime.Add(15 * time.Minute)
	c.RunOnce(ctx)

	if got := c.Status()["status"]; got != "success" {
		t.Fatalf("status after soft-archive = %v, want success", got)
	}
	visibleAfterPoll, err := store.ListAssets(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	if len(visibleAfterPoll) != 1 || visibleAfterPoll[0].BeszelSystemID != "sys-keep" {
		t.Fatalf("expected only sys-keep visible immediately after collector poll, got %+v", visibleAfterPoll)
	}

	// Admin triggers authoritative inventory sync: Hub still has sys-keep and sys-revoked,
	// while sys-truly-deleted is absent from Hub.
	syncSummary, err := store.ReconcileDiscoveredAssets(ctx, db, store.ReconcileOptions{
		Systems: []store.DiscoveredSystem{
			{ID: "sys-keep", Name: "node-keep"},
			{ID: "sys-revoked", Name: "node-revoked"},
		},
		CollectorSystems:   map[string]struct{}{"sys-keep": {}},
		AuthoritativeUnion: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if syncSummary.Created != 1 || syncSummary.Removed != 0 {
		t.Fatalf("admin syncSummary = %+v, want created=1 (restored sys-revoked) removed=0 (sys-truly-deleted already hidden)", syncSummary)
	}

	restored, err := store.GetAsset(ctx, db, revokedID)
	if err != nil {
		t.Fatalf("GetAsset(revokedID) after admin restore failed: %v", err)
	}
	if restored.Provider != "Provider-sys-revoked" || restored.BillingInterface != "ens17" || restored.Plan == nil || restored.Plan.PriceMinor != 1990 {
		t.Fatalf("restored metadata/plan corrupted: %+v", restored)
	}
	cycle, err := store.CurrentCycle(ctx, db, revokedID, *restored.Plan, baseTime.Add(16*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if cycle.TxBytes != 1500 || cycle.RxBytes != 2500 || cycle.CountedBytes != 4000 {
		t.Fatalf("restored ledger traffic lost: %+v, want tx=1500 rx=2500 counted=4000", cycle)
	}
	if _, err := store.GetAsset(ctx, db, deletedID); err == nil {
		t.Fatal("truly deleted asset should not exist after admin purge")
	}

	// Subsequent background poll while sys-revoked is still unshared with collector:
	// collector_seen was downgraded to 0, so collector must NOT soft-archive it again!
	src.sampledAt = baseTime.Add(20 * time.Minute)
	resSummary, err := c.ReconcileSystems(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if resSummary.Removed != 0 {
		t.Fatalf("collector wrongly re-archived unshared live asset: %+v", resSummary)
	}
	if _, err := store.GetAsset(ctx, db, revokedID); err != nil {
		t.Fatalf("revoked-share asset disappeared on subsequent collector poll: %v", err)
	}

	// Now re-share sys-revoked with collector and verify seamless incremental ledger resumption!
	src.systems = []beszel.System{
		{ID: "sys-keep", Name: "node-keep"},
		{ID: "sys-revoked", Name: "node-revoked"},
	}
	src.interfaces["sys-revoked"] = map[string][2]uint64{"ens17": {7000, 12500}} // +500 tx, +1000 rx = +1500
	src.sampledAt = baseTime.Add(25 * time.Minute)
	c.RunOnce(ctx)

	cycleAfterReshare, err := store.CurrentCycle(ctx, db, revokedID, *restored.Plan, baseTime.Add(25*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if cycleAfterReshare.CountedBytes != 5500 {
		t.Fatalf("counted bytes after reshare = %d, want 5500", cycleAfterReshare.CountedBytes)
	}

	// Finally, if collector itself runs with Beszel "admin" role, disappearing systems are physically purged immediately.
	src.role = "admin"
	src.systems = []beszel.System{{ID: "sys-keep", Name: "node-keep"}}
	src.sampledAt = baseTime.Add(30 * time.Minute)
	c.RunOnce(ctx)

	var remainingRows int
	if err := db.QueryRow(`SELECT COUNT(*) FROM assets WHERE id=?`, revokedID).Scan(&remainingRows); err != nil {
		t.Fatal(err)
	}
	if remainingRows != 0 {
		t.Fatalf("admin collector should physically delete disappeared system, remainingRows=%d", remainingRows)
	}
}
