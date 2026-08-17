package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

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
		`class="chart-hit-area"`,
		`function formatTrafficBytes`,
		`上下分轨`,
		`const FALLBACK_CURRENCY_TO_CNY`,
		`function expiryInfo`,
		`class="expiry-badge`,
	} {
		if !strings.Contains(html, marker) {
			t.Fatalf("asset overview is missing %q", marker)
		}
	}
}
