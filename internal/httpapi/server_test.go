package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/antengye/beszel-asset/internal/beszel"
	"github.com/antengye/beszel-asset/internal/collector"
	"github.com/antengye/beszel-asset/internal/ledger"
	"github.com/antengye/beszel-asset/internal/store"
)

type fakeAuthenticator struct {
	user beszel.AuthenticatedUser
	err  error
}

func (f fakeAuthenticator) ValidateUserToken(context.Context, string) (beszel.AuthenticatedUser, error) {
	return f.user, f.err
}

type fakeSystemSource struct {
	systems []beszel.System
}

func (f fakeSystemSource) ListSystems(context.Context) ([]beszel.System, error) {
	return f.systems, nil
}

func (fakeSystemSource) Sample(context.Context, string, string) (ledger.Sample, error) {
	return ledger.Sample{}, nil
}

type fakeUserSystemLister struct {
	systems []beszel.System
	token   string
}

func (f fakeUserSystemLister) ListSystemsWithToken(_ context.Context, token string) ([]beszel.System, error) {
	if token != f.token {
		return nil, errors.New("unexpected browser token")
	}
	return f.systems, nil
}

func TestAuthorizedUsesAssetHeaderAlongsideBasicAuth(t *testing.T) {
	api := &API{adminToken: "asset-secret"}
	r := httptest.NewRequest(http.MethodPost, "/api/v1/assets", nil)
	r.Header.Set("Authorization", "Basic browser-credentials")
	r.Header.Set("X-Asset-Admin-Token", "asset-secret")
	w := httptest.NewRecorder()

	if !api.authorized(w, r) {
		t.Fatalf("expected the separate Asset token to authorize the request: %s", w.Body.String())
	}
}

func TestAuthorizedRetainsDirectBearerCompatibility(t *testing.T) {
	api := &API{adminToken: "asset-secret"}
	r := httptest.NewRequest(http.MethodPost, "/api/v1/assets", nil)
	r.Header.Set("Authorization", "Bearer asset-secret")
	w := httptest.NewRecorder()

	if !api.authorized(w, r) {
		t.Fatalf("expected a direct Bearer token to remain supported: %s", w.Body.String())
	}
}

func TestAuthenticateBeszelTokenAndRequireAdminForWrites(t *testing.T) {
	api := &API{auth: fakeAuthenticator{user: beszel.AuthenticatedUser{ID: "u1", Email: "admin@example.com", Role: "user"}}}
	api.SetWriteUsers([]string{"admin@example.com"})
	handler := api.authenticate(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !api.authorized(w, r) {
			t.Fatal("admin token should authorize write")
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	r := httptest.NewRequest(http.MethodPost, "/api/v1/assets", nil)
	r.Header.Set("Authorization", "beszel-user-token")
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, r)
	if w.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want %d", w.Code, http.StatusNoContent)
	}
}

func TestAuthenticateDoesNotEmitBasicChallenge(t *testing.T) {
	api := &API{auth: fakeAuthenticator{err: context.Canceled}}
	handler := api.authenticate(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	r := httptest.NewRequest(http.MethodGet, "/api/v1/assets", nil)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, r)
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", w.Code)
	}
	if got := w.Header().Get("WWW-Authenticate"); got != "" {
		t.Fatalf("unexpected WWW-Authenticate challenge %q", got)
	}
}

func TestAuthenticateFailsClosedWhenBeszelAuthIsNotConfigured(t *testing.T) {
	api := &API{}
	handler := api.authenticate(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Fatal("request must not reach the handler")
	}))
	r := httptest.NewRequest(http.MethodGet, "/api/v1/assets", nil)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, r)
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want %d", w.Code, http.StatusServiceUnavailable)
	}
}

func TestAuthenticateAllowsExplicitDevelopmentMode(t *testing.T) {
	api := &API{}
	api.SetAllowUnauthenticatedDev(true)
	reached := false
	handler := api.authenticate(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		reached = true
		w.WriteHeader(http.StatusNoContent)
	}))
	r := httptest.NewRequest(http.MethodGet, "/api/v1/assets", nil)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, r)
	if !reached || w.Code != http.StatusNoContent {
		t.Fatalf("development mode reached=%v status=%d", reached, w.Code)
	}
}

func TestAssetsListAutomaticallySyncsBeszelSystems(t *testing.T) {
	db, err := store.Open(filepath.Join(t.TempDir(), "asset.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	c := collector.New(db, fakeSystemSource{systems: []beszel.System{{ID: "system-1", Name: "node-1"}}}, nil)
	api := New(db, "")
	api.SetAllowUnauthenticatedDev(true)
	api.SetCollector(c)

	request := func() struct {
		Items  []store.Asset `json:"items"`
		Synced int           `json:"synced"`
	} {
		r := httptest.NewRequest(http.MethodGet, "/api/v1/assets", nil)
		w := httptest.NewRecorder()
		api.Handler().ServeHTTP(w, r)
		if w.Code != http.StatusOK {
			t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
		}
		var response struct {
			Items  []store.Asset `json:"items"`
			Synced int           `json:"synced"`
		}
		if err := json.NewDecoder(w.Body).Decode(&response); err != nil {
			t.Fatal(err)
		}
		return response
	}

	first := request()
	if first.Synced != 1 || len(first.Items) != 1 || first.Items[0].BeszelSystemID != "system-1" {
		t.Fatalf("first sync=%+v", first)
	}
	imported := first.Items[0]
	if imported.Name != "node-1" || imported.Status != "active" || imported.BillingInterface != "eth0" || imported.Timezone != "Asia/Shanghai" || imported.Plan != nil {
		t.Fatalf("unexpected auto-import defaults: %+v", imported)
	}
	second := request()
	if second.Synced != 0 || len(second.Items) != 1 {
		t.Fatalf("second sync=%+v", second)
	}
}

func TestInventorySyncImportsSystemsVisibleToCurrentUser(t *testing.T) {
	db, err := store.Open(filepath.Join(t.TempDir(), "asset.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	api := New(db, "")
	api.SetAuthenticator(fakeAuthenticator{user: beszel.AuthenticatedUser{ID: "u1", Email: "admin@example.com", Role: "admin"}})
	api.SetUserSystemLister(fakeUserSystemLister{
		systems: []beszel.System{{ID: "system-new", Name: "new-node"}},
		token:   "browser-token",
	})
	api.SetCollector(collector.New(db, fakeSystemSource{systems: []beszel.System{{ID: "system-old", Name: "old-node"}}}, nil))

	r := httptest.NewRequest(http.MethodPost, "/api/v1/inventory/sync", nil)
	r.Header.Set("Authorization", "browser-token")
	w := httptest.NewRecorder()
	api.Handler().ServeHTTP(w, r)
	if w.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
	}
	var response struct {
		SystemsSeen             int                      `json:"systems_seen"`
		AssetsCreated           int                      `json:"assets_created"`
		CollectorMissingSystems []store.DiscoveredSystem `json:"collector_missing_systems"`
	}
	if err := json.NewDecoder(w.Body).Decode(&response); err != nil {
		t.Fatal(err)
	}
	if response.SystemsSeen != 1 || response.AssetsCreated != 1 {
		t.Fatalf("response=%+v", response)
	}
	if len(response.CollectorMissingSystems) != 1 || response.CollectorMissingSystems[0].ID != "system-new" {
		t.Fatalf("collector visibility=%+v", response.CollectorMissingSystems)
	}
	assets, err := store.ListAssets(context.Background(), db)
	if err != nil {
		t.Fatal(err)
	}
	if len(assets) != 1 || assets[0].BeszelSystemID != "system-new" || assets[0].Name != "new-node" {
		t.Fatalf("assets=%+v", assets)
	}
}

func TestAssetDialogCancelButtonDoesNotSubmitForm(t *testing.T) {
	html := string(indexHTML)
	if !strings.Contains(html, `id="cancelAsset" class="secondary" type="button"`) {
		t.Fatal("cancel button must be a non-submit button")
	}
	if !strings.Contains(html, `$('cancelAsset').onclick`) {
		t.Fatal("cancel button must close the dialog explicitly")
	}
}

func TestAssetOverviewContainsCostTrafficAndExpirySignals(t *testing.T) {
	html := string(indexHTML)
	for _, marker := range []string{
		`id="syncInventory"`,
		`/api/v1/inventory/sync`,
		`id="annualCost"`,
		`id="monthlyCost"`,
		`id="trafficChart"`,
		`/traffic/daily`,
		`id="trafficInspector"`,
		`new uPlot`,
		`assets/uplot.min.js`,
		`function formatTrafficBytes`,
		`方向键选择日期`,
		`const FALLBACK_CURRENCY_TO_CNY`,
		`function expiryInfo`,
		`class="expiry-badge`,
	} {
		if !strings.Contains(html, marker) {
			t.Fatalf("asset overview is missing %q", marker)
		}
	}
}

func TestTrafficChartAssetsAreServed(t *testing.T) {
	api := New(nil, "")
	api.SetAllowUnauthenticatedDev(true)
	for _, path := range []string{"/assets/uplot.min.js", "/assets/uplot.min.css"} {
		r := httptest.NewRequest(http.MethodGet, path, nil)
		w := httptest.NewRecorder()
		api.Handler().ServeHTTP(w, r)
		if w.Code != http.StatusOK {
			t.Fatalf("GET %s status = %d, want %d", path, w.Code, http.StatusOK)
		}
		if w.Body.Len() == 0 {
			t.Fatalf("GET %s returned an empty asset", path)
		}
	}
}

type mutableSystemSource struct {
	systems []beszel.System
	err     error
}

func (m *mutableSystemSource) ListSystems(context.Context) ([]beszel.System, error) {
	if m.err != nil {
		return nil, m.err
	}
	return m.systems, nil
}

func (m *mutableSystemSource) Sample(context.Context, string, string) (ledger.Sample, error) {
	return ledger.Sample{}, nil
}

func TestInventoryAndAssetSyncPruneDeletedSystemsWhilePreservingUnsharedNewOnes(t *testing.T) {
	db, err := store.Open(filepath.Join(t.TempDir(), "asset.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	colSrc := &mutableSystemSource{
		systems: []beszel.System{
			{ID: "sys-keep", Name: "keep-node"},
			{ID: "sys-deleted", Name: "deleted-node"},
		},
	}
	api := New(db, "")
	api.SetAuthenticator(fakeAuthenticator{user: beszel.AuthenticatedUser{ID: "u1", Email: "admin@example.com", Role: "admin"}})
	api.SetCollector(collector.New(db, colSrc, nil))

	// First GET /api/v1/assets imports both collector-visible systems.
	getAssets := func() struct {
		Items   []store.Asset `json:"items"`
		Synced  int           `json:"synced"`
		Removed int           `json:"removed"`
	} {
		r := httptest.NewRequest(http.MethodGet, "/api/v1/assets", nil)
		r.Header.Set("Authorization", "browser-token")
		w := httptest.NewRecorder()
		api.Handler().ServeHTTP(w, r)
		if w.Code != http.StatusOK {
			t.Fatalf("GET /api/v1/assets status=%d body=%s", w.Code, w.Body.String())
		}
		var out struct {
			Items   []store.Asset `json:"items"`
			Synced  int           `json:"synced"`
			Removed int           `json:"removed"`
		}
		if err := json.NewDecoder(w.Body).Decode(&out); err != nil {
			t.Fatal(err)
		}
		return out
	}

	initial := getAssets()
	if initial.Synced != 2 || initial.Removed != 0 || len(initial.Items) != 2 {
		t.Fatalf("initial=%+v", initial)
	}

	// Admin imports sys-unshared (not yet shared with collector reader), while sys-deleted was removed in Beszel.
	colSrc.systems = []beszel.System{{ID: "sys-keep", Name: "keep-node"}}
	api.SetUserSystemLister(fakeUserSystemLister{
		systems: []beszel.System{
			{ID: "sys-keep", Name: "keep-node"},
			{ID: "sys-unshared", Name: "unshared-node"},
		},
		token: "browser-token",
	})

	syncReq := httptest.NewRequest(http.MethodPost, "/api/v1/inventory/sync", nil)
	syncReq.Header.Set("Authorization", "browser-token")
	syncRec := httptest.NewRecorder()
	api.Handler().ServeHTTP(syncRec, syncReq)
	if syncRec.Code != http.StatusOK {
		t.Fatalf("inventory/sync status=%d body=%s", syncRec.Code, syncRec.Body.String())
	}
	var syncResp struct {
		AssetsCreated int `json:"assets_created"`
		AssetsRemoved int `json:"assets_removed"`
	}
	if err := json.NewDecoder(syncRec.Body).Decode(&syncResp); err != nil {
		t.Fatal(err)
	}
	if syncResp.AssetsCreated != 1 || syncResp.AssetsRemoved != 1 {
		t.Fatalf("syncResp=%+v, want created=1 removed=1", syncResp)
	}

	// Immediately calling GET /api/v1/assets (which runs collector sync) must NOT delete sys-unshared!
	afterGet := getAssets()
	if afterGet.Removed != 0 || len(afterGet.Items) != 2 {
		t.Fatalf("afterGet=%+v, want 2 items preserved", afterGet)
	}

	// Verify DELETE /api/v1/assets/{id} works for authorized user and returns 404 when repeated.
	delID := afterGet.Items[0].ID
	delReq := httptest.NewRequest(http.MethodDelete, "/api/v1/assets/"+delID, nil)
	delReq.Header.Set("Authorization", "browser-token")
	delRec := httptest.NewRecorder()
	api.Handler().ServeHTTP(delRec, delReq)
	if delRec.Code != http.StatusOK {
		t.Fatalf("DELETE status=%d body=%s", delRec.Code, delRec.Body.String())
	}
	delAgain := httptest.NewRequest(http.MethodDelete, "/api/v1/assets/"+delID, nil)
	delAgain.Header.Set("Authorization", "browser-token")
	delAgainRec := httptest.NewRecorder()
	api.Handler().ServeHTTP(delAgainRec, delAgain)
	if delAgainRec.Code != http.StatusNotFound {
		t.Fatalf("second DELETE status=%d, want 404", delAgainRec.Code)
	}
}

type tokenMapAuthenticator struct {
	users map[string]beszel.AuthenticatedUser
}

func (m tokenMapAuthenticator) ValidateUserToken(_ context.Context, token string) (beszel.AuthenticatedUser, error) {
	u, ok := m.users[token]
	if !ok {
		return beszel.AuthenticatedUser{}, errors.New("invalid token")
	}
	return u, nil
}

type tokenMapSystemLister struct {
	mu      sync.Mutex
	systems map[string][]beszel.System
}

func (m *tokenMapSystemLister) ListSystemsWithToken(_ context.Context, token string) ([]beszel.System, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	list, ok := m.systems[token]
	if !ok {
		return nil, errors.New("unexpected token: " + token)
	}
	out := make([]beszel.System, len(list))
	copy(out, list)
	return out, nil
}

type concurrentCollectorSource struct {
	mu      sync.Mutex
	systems []beszel.System
	seq     int
}

func (s *concurrentCollectorSource) ListSystems(context.Context) ([]beszel.System, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]beszel.System, len(s.systems))
	copy(out, s.systems)
	return out, nil
}

func (s *concurrentCollectorSource) Sample(_ context.Context, _ string, _ string) (ledger.Sample, error) {
	s.mu.Lock()
	s.seq++
	n := s.seq
	s.mu.Unlock()
	return ledger.Sample{
		SourceRecordID: "rec_" + time.Unix(1700000000+int64(n)*60, 0).UTC().Format(time.RFC3339Nano),
		SampledAt:      time.Unix(1700000000+int64(n)*60, 0).UTC(),
		UptimeSeconds:  uint64(1000 + n*60),
		TxCounter:      uint64(10000 + n*500),
		RxCounter:      uint64(20000 + n*700),
	}, nil
}

func TestNonAdminWriteUserSyncNeverPrunesAdminUnsharedAssetsAndHandlesConcurrentLoad(t *testing.T) {
	db, err := store.Open(filepath.Join(t.TempDir(), "asset.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	colSrc := &concurrentCollectorSource{
		systems: []beszel.System{{ID: "sys-shared", Name: "shared-node"}},
	}
	col := collector.New(db, colSrc, nil)
	api := New(db, "")
	api.SetAuthenticator(tokenMapAuthenticator{
		users: map[string]beszel.AuthenticatedUser{
			"admin-tok":  {ID: "u_admin", Email: "admin@example.com", Role: "admin", RefreshedToken: "admin-refreshed"},
			"editor-tok": {ID: "u_editor", Email: "editor@example.com", Role: "user", RefreshedToken: "editor-refreshed"},
			"viewer-tok": {ID: "u_viewer", Email: "viewer@example.com", Role: "user"},
		},
	})
	api.SetWriteUsers([]string{"editor@example.com"})
	userLister := &tokenMapSystemLister{
		systems: map[string][]beszel.System{
			"admin-refreshed": {
				{ID: "sys-shared", Name: "shared-node"},
				{ID: "sys-admin-only", Name: "admin-private-node"},
			},
			"editor-refreshed": {
				{ID: "sys-shared", Name: "shared-node"},
				{ID: "sys-editor-only", Name: "editor-team-node"},
			},
		},
	}
	api.SetUserSystemLister(userLister)
	api.SetCollector(col)
	handler := api.Handler()

	// 1. Admin sync imports sys-shared and sys-admin-only (neither collector nor editor sees sys-admin-only).
	adminReq := httptest.NewRequest(http.MethodPost, "/api/v1/inventory/sync", nil)
	adminReq.Header.Set("Authorization", "admin-tok")
	adminRec := httptest.NewRecorder()
	handler.ServeHTTP(adminRec, adminReq)
	if adminRec.Code != http.StatusOK {
		t.Fatalf("admin sync status=%d body=%s", adminRec.Code, adminRec.Body.String())
	}

	// Attach a plan to sys-shared so collector RunOnce actively writes ledger transactions concurrently.
	initialAssets, err := store.ListAssets(context.Background(), db)
	if err != nil {
		t.Fatal(err)
	}
	for _, a := range initialAssets {
		if a.BeszelSystemID == "sys-shared" {
			if _, err := store.CreatePlan(context.Background(), db, store.Plan{
				AssetID:       a.ID,
				ValidFrom:     "2020-01-01T00:00:00Z",
				QuotaBytes:    1_000_000_000,
				CountMode:     "TX_RX",
				ResetDay:      1,
				ResetTime:     "00:00:00",
				ResetTimezone: "UTC",
			}); err != nil {
				t.Fatal(err)
			}
		}
	}

	// 2. Scoped non-admin write user calls POST /api/v1/inventory/sync:
	// must import sys-editor-only AND must NOT prune sys-admin-only!
	editorReq := httptest.NewRequest(http.MethodPost, "/api/v1/inventory/sync", nil)
	editorReq.Header.Set("Authorization", "editor-tok")
	editorRec := httptest.NewRecorder()
	handler.ServeHTTP(editorRec, editorReq)
	if editorRec.Code != http.StatusOK {
		t.Fatalf("editor sync status=%d body=%s", editorRec.Code, editorRec.Body.String())
	}
	var editorResp struct {
		AssetsCreated int `json:"assets_created"`
		AssetsRemoved int `json:"assets_removed"`
	}
	if err := json.NewDecoder(editorRec.Body).Decode(&editorResp); err != nil {
		t.Fatal(err)
	}
	if editorResp.AssetsCreated != 1 || editorResp.AssetsRemoved != 0 {
		t.Fatalf("editorResp=%+v, want created=1 removed=0", editorResp)
	}

	// 3. Hammer concurrent GET /api/v1/assets, POST /api/v1/inventory/sync (editor), and Collector.RunOnce
	// to verify zero SQLITE_BUSY / data races / accidental deletions.
	var wg sync.WaitGroup
	errCh := make(chan error, 60)
	for i := 0; i < 15; i++ {
		wg.Add(3)
		go func() {
			defer wg.Done()
			r := httptest.NewRequest(http.MethodGet, "/api/v1/assets", nil)
			r.Header.Set("Authorization", "viewer-tok")
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, r)
			if w.Code != http.StatusOK {
				errCh <- errors.New("GET /api/v1/assets failed: " + w.Body.String())
			}
		}()
		go func() {
			defer wg.Done()
			r := httptest.NewRequest(http.MethodPost, "/api/v1/inventory/sync", nil)
			r.Header.Set("Authorization", "editor-tok")
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, r)
			if w.Code != http.StatusOK {
				errCh <- errors.New("POST /api/v1/inventory/sync failed: " + w.Body.String())
			}
		}()
		go func() {
			defer wg.Done()
			col.RunOnce(context.Background())
		}()
	}
	wg.Wait()
	close(errCh)
	for cErr := range errCh {
		t.Fatal(cErr)
	}

	finalAssets, err := store.ListAssets(context.Background(), db)
	if err != nil {
		t.Fatal(err)
	}
	found := map[string]bool{}
	for _, a := range finalAssets {
		found[a.BeszelSystemID] = true
	}
	for _, wantID := range []string{"sys-shared", "sys-admin-only", "sys-editor-only"} {
		if !found[wantID] {
			t.Fatalf("missing expected system %q in final assets: %+v", wantID, finalAssets)
		}
	}
}

var _ SystemInterfaceLister = (*beszel.Client)(nil)

type fakeSystemAndInterfaceLister struct {
	mu         sync.Mutex
	systems    map[string][]beszel.System
	interfaces map[string][]beszel.InterfaceCandidate
	ifaceCalls map[string]int
}

func (f *fakeSystemAndInterfaceLister) ListSystemsWithToken(_ context.Context, token string) ([]beszel.System, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	list, ok := f.systems[token]
	if !ok {
		return nil, errors.New("unexpected token: " + token)
	}
	out := make([]beszel.System, len(list))
	copy(out, list)
	return out, nil
}

func (f *fakeSystemAndInterfaceLister) ListSystemInterfaces(_ context.Context, systemID string) ([]beszel.InterfaceCandidate, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.ifaceCalls == nil {
		f.ifaceCalls = make(map[string]int)
	}
	f.ifaceCalls[systemID]++
	items, ok := f.interfaces[systemID]
	if !ok {
		return nil, errors.New("unknown system: " + systemID)
	}
	out := make([]beszel.InterfaceCandidate, len(items))
	copy(out, items)
	return out, nil
}

func TestSystemInterfacesEnforcesVisibilityAndSupportsAdminAndScopedUsers(t *testing.T) {
	api := New(nil, "legacy-secret")
	api.SetAuthenticator(tokenMapAuthenticator{
		users: map[string]beszel.AuthenticatedUser{
			"admin-tok":  {ID: "u_admin", Email: "admin@example.com", Role: "admin", RefreshedToken: "admin-refreshed"},
			"scoped-tok": {ID: "u_scoped", Email: "scoped@example.com", Role: "user", RefreshedToken: "scoped-refreshed"},
		},
	})
	api.SetWriteUsers([]string{"scoped@example.com"})
	lister := &fakeSystemAndInterfaceLister{
		systems: map[string][]beszel.System{
			"scoped-refreshed": {{ID: "sys-dual", Name: "dual-nic-node"}},
		},
		interfaces: map[string][]beszel.InterfaceCandidate{
			"sys-dual": {
				{Name: "ens17", TxBytes: 50_000_000_000, RxBytes: 120_000_000_000, Virtual: false, Recommended: true},
				{Name: "eth0", TxBytes: 1_000_000, RxBytes: 2_000_000, Virtual: false, Recommended: false},
				{Name: "docker0", TxBytes: 0, RxBytes: 0, Virtual: true, Recommended: false},
			},
			"sys-admin-only": {
				{Name: "enp0s6", TxBytes: 9_000_000_000, RxBytes: 18_000_000_000, Virtual: false, Recommended: true},
			},
		},
	}
	// Match cmd/asset-server/main.go wiring via SetUserSystemLister without extra setter methods.
	api.SetUserSystemLister(lister)
	handler := api.Handler()

	// 1. Unauthenticated caller is rejected with 401.
	unauthReq := httptest.NewRequest(http.MethodGet, "/api/v1/systems/sys-dual/interfaces", nil)
	unauthRec := httptest.NewRecorder()
	handler.ServeHTTP(unauthRec, unauthReq)
	if unauthRec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated status = %d, want 401", unauthRec.Code)
	}

	// 2. Non-GET method is rejected with 405.
	postReq := httptest.NewRequest(http.MethodPost, "/api/v1/systems/sys-dual/interfaces", nil)
	postReq.Header.Set("Authorization", "admin-tok")
	postRec := httptest.NewRecorder()
	handler.ServeHTTP(postRec, postReq)
	if postRec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST status = %d, want 405", postRec.Code)
	}

	// 3. Scoped non-admin user can query interfaces of a visible system (using RefreshedToken).
	visibleReq := httptest.NewRequest(http.MethodGet, "/api/v1/systems/sys-dual/interfaces", nil)
	visibleReq.Header.Set("Authorization", "scoped-tok")
	visibleRec := httptest.NewRecorder()
	handler.ServeHTTP(visibleRec, visibleReq)
	if visibleRec.Code != http.StatusOK {
		t.Fatalf("visible system status = %d body = %s", visibleRec.Code, visibleRec.Body.String())
	}
	var visibleResp struct {
		SystemID string                      `json:"system_id"`
		Items    []beszel.InterfaceCandidate `json:"items"`
	}
	if err := json.NewDecoder(visibleRec.Body).Decode(&visibleResp); err != nil {
		t.Fatal(err)
	}
	if visibleResp.SystemID != "sys-dual" || len(visibleResp.Items) != 3 || !visibleResp.Items[0].Recommended || visibleResp.Items[0].Name != "ens17" {
		t.Fatalf("unexpected visibleResp: %+v", visibleResp)
	}

	// 4. Scoped non-admin user (even in ASSET_WRITE_USERS) is blocked from enumerating unshared/other systems.
	for _, forbiddenID := range []string{"sys-admin-only", "sys-nonexistent"} {
		forbidReq := httptest.NewRequest(http.MethodGet, "/api/v1/systems/"+forbiddenID+"/interfaces", nil)
		forbidReq.Header.Set("Authorization", "scoped-tok")
		forbidRec := httptest.NewRecorder()
		handler.ServeHTTP(forbidRec, forbidReq)
		if forbidRec.Code != http.StatusForbidden {
			t.Fatalf("scoped user requesting %q got status %d, want 403", forbiddenID, forbidRec.Code)
		}
	}
	if calls := lister.ifaceCalls["sys-admin-only"]; calls != 0 {
		t.Fatalf("expected 0 upstream interface calls for unshared system, got %d", calls)
	}

	// 5. Beszel admin can inspect any system directly without per-user share restriction.
	adminReq := httptest.NewRequest(http.MethodGet, "/api/v1/systems/sys-admin-only/interfaces", nil)
	adminReq.Header.Set("Authorization", "admin-tok")
	adminRec := httptest.NewRecorder()
	handler.ServeHTTP(adminRec, adminReq)
	if adminRec.Code != http.StatusOK {
		t.Fatalf("admin status = %d body = %s", adminRec.Code, adminRec.Body.String())
	}

	// 6. Legacy X-Asset-Admin-Token admin path is also permitted.
	legacyReq := httptest.NewRequest(http.MethodGet, "/api/v1/systems/sys-admin-only/interfaces", nil)
	legacyReq.Header.Set("X-Asset-Admin-Token", "legacy-secret")
	legacyRec := httptest.NewRecorder()
	handler.ServeHTTP(legacyRec, legacyReq)
	if legacyRec.Code != http.StatusOK {
		t.Fatalf("legacy admin status = %d body = %s", legacyRec.Code, legacyRec.Body.String())
	}
}

func TestAssetDialogContainsInterfaceCandidateControls(t *testing.T) {
	html := string(indexHTML)
	for _, marker := range []string{
		`id="ifaceSuggestions"`,
		`/api/v1/systems/`,
		`检测到多块活跃物理网卡，请确认外网计费口`,
		`function loadInterfaceSuggestions`,
	} {
		if !strings.Contains(html, marker) {
			t.Fatalf("asset dialog HTML is missing %q", marker)
		}
	}
}
