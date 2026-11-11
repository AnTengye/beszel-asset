package httpapi

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/antengye/beszel-asset/internal/beszel"
	"github.com/antengye/beszel-asset/internal/collector"
	"github.com/antengye/beszel-asset/internal/exchange"
	"github.com/antengye/beszel-asset/internal/store"
)

type API struct {
	db                      *sql.DB
	adminToken              string
	allowUnauthenticatedDev bool
	collector               *collector.Collector
	auth                    TokenAuthenticator
	userSystems             UserSystemLister
	writeUsers              map[string]struct{}
	exchange                *exchange.Service
}

type TokenAuthenticator interface {
	ValidateUserToken(context.Context, string) (beszel.AuthenticatedUser, error)
}

type UserSystemLister interface {
	ListSystemsWithToken(context.Context, string) ([]beszel.System, error)
}

type SystemInterfaceLister interface {
	ListSystemInterfaces(context.Context, string) ([]beszel.InterfaceCandidate, error)
}

type requestAuth struct {
	user        beszel.AuthenticatedUser
	legacyAdmin bool
}

type requestAuthKey struct{}

func New(db *sql.DB, adminToken string) *API               { return &API{db: db, adminToken: adminToken} }
func (a *API) SetCollector(c *collector.Collector)         { a.collector = c }
func (a *API) SetAuthenticator(auth TokenAuthenticator)    { a.auth = auth }
func (a *API) SetUserSystemLister(lister UserSystemLister) { a.userSystems = lister }
func (a *API) SetExchangeRates(service *exchange.Service)  { a.exchange = service }

// SetAllowUnauthenticatedDev enables the deliberately unauthenticated local
// development mode. The process entrypoint additionally restricts this mode
// to a loopback listener; production callers should never enable it.
func (a *API) SetAllowUnauthenticatedDev(enabled bool) { a.allowUnauthenticatedDev = enabled }
func (a *API) SetWriteUsers(emails []string) {
	a.writeUsers = make(map[string]struct{}, len(emails))
	for _, email := range emails {
		if email = strings.ToLower(strings.TrimSpace(email)); email != "" {
			a.writeUsers[email] = struct{}{}
		}
	}
}

func (a *API) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/", a.index)
	mux.HandleFunc("/assets/uplot.min.js", a.trafficChartJSAsset)
	mux.HandleFunc("/assets/uplot.min.css", a.trafficChartCSSAsset)
	mux.HandleFunc("/healthz", a.healthz)
	mux.HandleFunc("/readyz", a.readyz)
	mux.HandleFunc("/api/v1/assets", a.assets)
	mux.HandleFunc("/api/v1/assets/", a.assetSubresource)
	mux.HandleFunc("/api/v1/systems/", a.systemSubresource)
	mux.HandleFunc("/api/v1/inventory/sync", a.inventorySync)
	mux.HandleFunc("/api/v1/collector/status", a.collectorStatus)
	mux.HandleFunc("/api/v1/collector/run", a.collectorRun)
	return withHeaders(withLogging(a.authenticate(mux)))
}

func (a *API) inventorySync(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if !a.authorized(w, r) {
		return
	}
	if a.userSystems == nil {
		writeJSON(w, http.StatusConflict, map[string]any{"error": "Beszel user inventory sync is not configured"})
		return
	}
	token := strings.TrimSpace(r.Header.Get("Authorization"))
	isBeszelAdmin := false
	if auth, ok := r.Context().Value(requestAuthKey{}).(requestAuth); ok {
		isBeszelAdmin = auth.user.Role == "admin"
		if auth.user.RefreshedToken != "" {
			token = auth.user.RefreshedToken
		}
	}
	if token == "" {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "Beszel login required for inventory sync"})
		return
	}
	systems, err := a.userSystems.ListSystemsWithToken(r.Context(), token)
	if err != nil {
		errorJSON(w, err)
		return
	}
	discovered := make([]store.DiscoveredSystem, 0, len(systems))
	for _, system := range systems {
		discovered = append(discovered, store.DiscoveredSystem{ID: system.ID, Name: system.Name})
	}

	var (
		visibleSet map[string]struct{}
		missing    []store.DiscoveredSystem
		visibleErr error
		// Only a Beszel admin sees the full Hub inventory regardless of per-user
		// system sharing (SHARE_ALL_SYSTEMS=false). Scoped write-listed non-admin
		// users may import their visible systems but must never prune others' assets.
		canPrune     = isBeszelAdmin
		hasCollector = a.collector != nil && a.collector.SupportsSystemListing()
	)
	if hasCollector {
		visible, listErr := a.collector.ListSystems(r.Context())
		if listErr != nil {
			visibleErr = listErr
			canPrune = false
		} else {
			visibleSet = make(map[string]struct{}, len(visible))
			for _, system := range visible {
				visibleSet[system.ID] = struct{}{}
			}
			for _, system := range systems {
				if _, ok := visibleSet[system.ID]; !ok {
					missing = append(missing, store.DiscoveredSystem{ID: system.ID, Name: system.Name})
				}
			}
		}
	}

	summary, err := store.ReconcileDiscoveredAssets(r.Context(), a.db, store.ReconcileOptions{
		Systems:            discovered,
		CollectorSystems:   visibleSet,
		AuthoritativeUnion: canPrune,
	})
	if err != nil {
		errorJSON(w, err)
		return
	}
	if a.collector != nil {
		a.collector.ResolveCreatedInterfaces(r.Context(), summary.CreatedSystems)
	}

	response := map[string]any{
		"status":         "ok",
		"systems_seen":   len(systems),
		"assets_created": summary.Created,
		"assets_removed": summary.Removed,
	}
	if visibleErr != nil {
		response["collector_visibility_error"] = visibleErr.Error()
	} else if len(missing) > 0 {
		response["collector_missing_systems"] = missing
	}
	writeJSON(w, http.StatusOK, response)
}

func Server(addr string, handler http.Handler) *http.Server {
	return &http.Server{Addr: addr, Handler: handler, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, WriteTimeout: 30 * time.Second, IdleTimeout: 60 * time.Second}
}

func (a *API) index(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write(indexHTML)
}

func (a *API) trafficChartJSAsset(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Content-Type", "application/javascript; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write(trafficChartJS)
}

func (a *API) trafficChartCSSAsset(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Content-Type", "text/css; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write(trafficChartCSS)
}

func (a *API) healthz(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
}
func (a *API) readyz(w http.ResponseWriter, r *http.Request) {
	if err := a.db.PingContext(r.Context()); err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"status": "not_ready", "error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "ready"})
}

func (a *API) assets(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		var summary store.SyncSummary
		var syncErr error
		if a.collector != nil {
			summary, syncErr = a.collector.ReconcileSystems(r.Context())
		}
		items, err := store.ListAssets(r.Context(), a.db)
		if err != nil {
			errorJSON(w, err)
			return
		}
		response := map[string]any{"items": items}
		if a.exchange != nil {
			rates, _ := a.exchange.RefreshIfStale(r.Context())
			response["exchange_rates"] = rates
		}
		if a.collector != nil {
			response["synced"] = summary.Created
			response["removed"] = summary.Removed
			if syncErr != nil {
				response["sync_error"] = syncErr.Error()
			}
		}
		writeJSON(w, http.StatusOK, response)
	case http.MethodPost:
		if !a.authorized(w, r) {
			return
		}
		var asset store.Asset
		if err := readJSON(r, &asset); err != nil {
			errorJSON(w, err)
			return
		}
		created, err := store.CreateAsset(r.Context(), a.db, asset)
		if err != nil {
			errorJSON(w, err)
			return
		}
		writeJSON(w, http.StatusCreated, created)
	default:
		w.Header().Set("Allow", "GET, POST")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (a *API) assetSubresource(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/api/v1/assets/")
	parts := strings.Split(strings.Trim(path, "/"), "/")
	if len(parts) == 0 || parts[0] == "" {
		http.NotFound(w, r)
		return
	}
	id := parts[0]
	if len(parts) == 1 {
		a.asset(w, r, id)
		return
	}
	switch parts[1] {
	case "plans":
		a.plans(w, r, id)
	case "traffic":
		if len(parts) >= 3 && parts[2] == "current-cycle" {
			a.currentCycle(w, r, id)
		} else if len(parts) >= 3 && parts[2] == "daily" {
			a.daily(w, r, id)
		} else {
			http.NotFound(w, r)
		}
	case "adjustments":
		a.adjustment(w, r, id)
	default:
		http.NotFound(w, r)
	}
}

func (a *API) interfaceLister() SystemInterfaceLister {
	if lister, ok := a.userSystems.(SystemInterfaceLister); ok {
		return lister
	}
	if lister, ok := a.auth.(SystemInterfaceLister); ok {
		return lister
	}
	return nil
}

func (a *API) systemSubresource(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/api/v1/systems/")
	parts := strings.Split(strings.Trim(path, "/"), "/")
	if len(parts) != 2 || strings.TrimSpace(parts[0]) == "" || parts[1] != "interfaces" {
		http.NotFound(w, r)
		return
	}
	a.systemInterfaces(w, r, strings.TrimSpace(parts[0]))
}

func (a *API) systemInterfaces(w http.ResponseWriter, r *http.Request, systemID string) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	lister := a.interfaceLister()
	if lister == nil {
		writeJSON(w, http.StatusConflict, map[string]any{"error": "Beszel system interface inspection is not configured"})
		return
	}
	if auth, ok := r.Context().Value(requestAuthKey{}).(requestAuth); ok {
		if !auth.legacyAdmin && auth.user.Role != "admin" {
			if a.userSystems == nil {
				writeJSON(w, http.StatusForbidden, map[string]any{"error": "Beszel system visibility check is not configured"})
				return
			}
			token := strings.TrimSpace(r.Header.Get("Authorization"))
			if auth.user.RefreshedToken != "" {
				token = auth.user.RefreshedToken
			}
			if token == "" {
				writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "Beszel login required"})
				return
			}
			systems, err := a.userSystems.ListSystemsWithToken(r.Context(), token)
			if err != nil {
				errorJSON(w, err)
				return
			}
			visible := false
			for _, system := range systems {
				if system.ID == systemID {
					visible = true
					break
				}
			}
			if !visible {
				writeJSON(w, http.StatusForbidden, map[string]any{"error": "system is not accessible to current user"})
				return
			}
		}
	} else if !a.allowUnauthenticatedDev {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "Beszel login required"})
		return
	}

	items, err := lister.ListSystemInterfaces(r.Context(), systemID)
	if err != nil {
		errorJSON(w, err)
		return
	}
	if items == nil {
		items = []beszel.InterfaceCandidate{}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"system_id": systemID,
		"items":     items,
	})
}

func (a *API) asset(w http.ResponseWriter, r *http.Request, id string) {
	switch r.Method {
	case http.MethodGet:
		item, err := store.GetAsset(r.Context(), a.db, id)
		if errors.Is(err, sql.ErrNoRows) {
			http.NotFound(w, r)
			return
		}
		if err != nil {
			errorJSON(w, err)
			return
		}
		writeJSON(w, http.StatusOK, item)
	case http.MethodPut:
		if !a.authorized(w, r) {
			return
		}
		var item store.Asset
		if err := readJSON(r, &item); err != nil {
			errorJSON(w, err)
			return
		}
		item.ID = id
		updated, err := store.UpdateAsset(r.Context(), a.db, item)
		if err != nil {
			errorJSON(w, err)
			return
		}
		writeJSON(w, http.StatusOK, updated)
	case http.MethodDelete:
		if !a.authorized(w, r) {
			return
		}
		err := store.DeleteAsset(r.Context(), a.db, id)
		if errors.Is(err, sql.ErrNoRows) {
			http.NotFound(w, r)
			return
		}
		if err != nil {
			errorJSON(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"status": "deleted", "id": id})
	default:
		w.Header().Set("Allow", "GET, PUT, DELETE")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (a *API) plans(w http.ResponseWriter, r *http.Request, id string) {
	switch r.Method {
	case http.MethodGet:
		items, err := store.ListPlans(r.Context(), a.db, id)
		if err != nil {
			errorJSON(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"items": items})
	case http.MethodPost:
		if !a.authorized(w, r) {
			return
		}
		var p store.Plan
		if err := readJSON(r, &p); err != nil {
			errorJSON(w, err)
			return
		}
		p.AssetID = id
		var created store.Plan
		var err error
		if p.ID != "" {
			created, err = store.UpdatePlan(r.Context(), a.db, p)
		} else {
			created, err = store.CreatePlan(r.Context(), a.db, p)
		}
		if err != nil {
			errorJSON(w, err)
			return
		}
		writeJSON(w, http.StatusCreated, created)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (a *API) currentCycle(w http.ResponseWriter, r *http.Request, id string) {
	asset, err := store.GetAsset(r.Context(), a.db, id)
	if errors.Is(err, sql.ErrNoRows) {
		http.NotFound(w, r)
		return
	}
	if err != nil {
		errorJSON(w, err)
		return
	}
	if asset.Plan == nil {
		writeJSON(w, http.StatusConflict, map[string]any{"error": "asset has no active plan"})
		return
	}
	result, err := store.CurrentCycle(r.Context(), a.db, id, *asset.Plan, time.Now().UTC())
	if err != nil {
		errorJSON(w, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func (a *API) daily(w http.ResponseWriter, r *http.Request, id string) {
	from, to := time.Now().UTC().AddDate(0, 0, -31), time.Now().UTC().AddDate(0, 0, 1)
	var err error
	if value := r.URL.Query().Get("from"); value != "" {
		from, err = time.Parse(time.RFC3339, value)
		if err != nil {
			errorJSON(w, err)
			return
		}
	}
	if value := r.URL.Query().Get("to"); value != "" {
		to, err = time.Parse(time.RFC3339, value)
		if err != nil {
			errorJSON(w, err)
			return
		}
	}
	items, err := store.ListDailyTraffic(r.Context(), a.db, id, from, to)
	if err != nil {
		errorJSON(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

func (a *API) adjustment(w http.ResponseWriter, r *http.Request, id string) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if !a.authorized(w, r) {
		return
	}
	var item store.Adjustment
	if err := readJSON(r, &item); err != nil {
		errorJSON(w, err)
		return
	}
	item.AssetID = id
	if item.Kind == "" {
		item.Kind = "opening_balance"
	}
	created, err := store.AddAdjustment(r.Context(), a.db, item)
	if err != nil {
		errorJSON(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, created)
}

func (a *API) collectorStatus(w http.ResponseWriter, r *http.Request) {
	if a.collector == nil {
		writeJSON(w, http.StatusOK, map[string]any{"status": "disabled"})
		return
	}
	writeJSON(w, http.StatusOK, a.collector.Status())
}
func (a *API) collectorRun(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if !a.authorized(w, r) {
		return
	}
	if a.collector == nil {
		writeJSON(w, http.StatusConflict, map[string]any{"error": "collector disabled"})
		return
	}
	go a.collector.RunOnce(context.Background())
	writeJSON(w, http.StatusAccepted, map[string]any{"status": "started"})
}

func (a *API) authorized(w http.ResponseWriter, r *http.Request) bool {
	if auth, ok := r.Context().Value(requestAuthKey{}).(requestAuth); ok {
		if auth.legacyAdmin || auth.user.Role == "admin" || a.canWrite(auth.user) {
			return true
		}
		writeJSON(w, http.StatusForbidden, map[string]any{"error": "Beszel admin role required"})
		return false
	}
	if a.adminToken == "" {
		return true
	}
	// X-Asset-Admin-Token remains accepted only as a legacy/internal migration
	// path. Production UI authentication uses the same Beszel token as the
	// monitoring UI and does not expose a second Asset credential.
	value := strings.TrimSpace(r.Header.Get("X-Asset-Admin-Token"))
	if value == "" {
		// Retain direct/internal Bearer clients for compatibility with older API
		// callers. The production browser UI sends the raw Beszel token instead.
		authorization := strings.TrimSpace(r.Header.Get("Authorization"))
		if strings.HasPrefix(authorization, "Bearer ") {
			value = strings.TrimSpace(strings.TrimPrefix(authorization, "Bearer "))
		}
	}
	if value == "" || value != a.adminToken {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "admin token required"})
		return false
	}
	return true
}

func (a *API) canWrite(user beszel.AuthenticatedUser) bool {
	_, ok := a.writeUsers[strings.ToLower(strings.TrimSpace(user.Email))]
	return ok
}

func (a *API) authenticate(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/api/v1/") {
			next.ServeHTTP(w, r)
			return
		}
		if a.auth == nil {
			if a.adminToken != "" && strings.TrimSpace(r.Header.Get("X-Asset-Admin-Token")) == a.adminToken {
				next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), requestAuthKey{}, requestAuth{legacyAdmin: true})))
				return
			}
			if a.allowUnauthenticatedDev {
				next.ServeHTTP(w, r)
				return
			}
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "Asset authentication is not configured"})
			return
		}
		token := strings.TrimSpace(r.Header.Get("Authorization"))
		if token == "" {
			if a.adminToken != "" && strings.TrimSpace(r.Header.Get("X-Asset-Admin-Token")) == a.adminToken {
				next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), requestAuthKey{}, requestAuth{legacyAdmin: true})))
				return
			}
			writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "Beszel login required"})
			return
		}
		user, err := a.auth.ValidateUserToken(r.Context(), token)
		if err != nil {
			writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "Beszel login expired"})
			return
		}
		ctx := context.WithValue(r.Context(), requestAuthKey{}, requestAuth{user: user})
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}
func readJSON(r *http.Request, target any) error {
	body, err := io.ReadAll(io.LimitReader(r.Body, 2<<20))
	if err != nil {
		return err
	}
	if len(strings.TrimSpace(string(body))) == 0 {
		return errors.New("request body is required")
	}
	return json.Unmarshal(body, target)
}
func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
func errorJSON(w http.ResponseWriter, err error) {
	status := http.StatusBadRequest
	if errors.Is(err, sql.ErrNoRows) {
		status = http.StatusNotFound
	}
	writeJSON(w, status, map[string]any{"error": err.Error()})
}
func withHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("X-Frame-Options", "DENY")
		w.Header().Set("Referrer-Policy", "no-referrer")
		if strings.HasPrefix(r.URL.Path, "/api/") {
			w.Header().Set("Cache-Control", "no-store")
		}
		next.ServeHTTP(w, r)
	})
}
func withLogging(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { next.ServeHTTP(w, r) })
}
