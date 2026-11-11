package beszel

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func makeTestJWT(t *testing.T, id string, exp time.Time) string {
	t.Helper()
	header := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"HS256","typ":"JWT"}`))
	payloadBytes, err := json.Marshal(map[string]any{"id": id, "exp": exp.Unix()})
	if err != nil {
		t.Fatal(err)
	}
	payload := base64.RawURLEncoding.EncodeToString(payloadBytes)
	return header + "." + payload + ".sig"
}

func TestValidateUserToken(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/collections/users/auth-refresh" {
			t.Fatalf("unexpected request: %s %s", r.Method, r.URL.Path)
		}
		if got := r.Header.Get("Authorization"); got != "user-token" {
			t.Fatalf("authorization = %q, want user-token", got)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"record": AuthenticatedUser{ID: "u1", Email: "admin@example.com", Role: "admin"}})
	}))
	defer server.Close()

	client := NewClient(server.URL, "", "", server.Client())
	user, err := client.ValidateUserToken(context.Background(), "user-token")
	if err != nil {
		t.Fatalf("ValidateUserToken() error = %v", err)
	}
	if user.ID != "u1" || user.Email != "admin@example.com" || user.Role != "admin" {
		t.Fatalf("ValidateUserToken() = %+v", user)
	}
}

func TestListSystemsWithTokenUsesCallerAuthorization(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/api/collections/systems/records" {
			t.Fatalf("unexpected request: %s %s", r.Method, r.URL.Path)
		}
		if got := r.Header.Get("Authorization"); got != "browser-token" {
			t.Fatalf("authorization = %q, want browser-token", got)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"items": []System{{ID: "system-1", Name: "node-1"}}})
	}))
	defer server.Close()

	client := NewClient(server.URL, "", "", server.Client())
	systems, err := client.ListSystemsWithToken(context.Background(), "browser-token")
	if err != nil {
		t.Fatalf("ListSystemsWithToken() error = %v", err)
	}
	if len(systems) != 1 || systems[0].ID != "system-1" {
		t.Fatalf("ListSystemsWithToken() = %+v", systems)
	}
}

func TestParseStatsTimestamp(t *testing.T) {
	tests := []struct {
		name  string
		value string
		want  string
	}{
		{name: "rfc3339", value: "2026-08-13T08:11:06.764Z", want: "2026-08-13T08:11:06.764Z"},
		{name: "space separator", value: "2026-08-13 08:11:06.764Z", want: "2026-08-13T08:11:06.764Z"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseStatsTimestamp(tt.value)
			if err != nil {
				t.Fatalf("parseStatsTimestamp() error = %v", err)
			}
			if got.UTC().Format(time.RFC3339Nano) != tt.want {
				t.Fatalf("parseStatsTimestamp() = %s, want %s", got.UTC().Format(time.RFC3339Nano), tt.want)
			}
		})
	}
}

func TestParseStatsTimestampRejectsInvalidValue(t *testing.T) {
	if _, err := parseStatsTimestamp("not-a-timestamp"); err == nil {
		t.Fatal("parseStatsTimestamp() accepted an invalid timestamp")
	}
}

func TestClientRefreshesExpiredAndGuestDowngradedPocketBaseTokens(t *testing.T) {
	now := time.Date(2026, 10, 16, 10, 18, 49, 0, time.UTC)
	var authCalls atomic.Int32
	var activeToken atomic.Value
	activeToken.Store("")

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/collections/users/auth-with-password":
			n := authCalls.Add(1)
			tok := makeTestJWT(t, fmt.Sprintf("u_%d", n), now.Add(7*24*time.Hour))
			activeToken.Store(tok)
			_ = json.NewEncoder(w).Encode(map[string]any{"token": tok})
		case "/api/collections/systems/records":
			got := r.Header.Get("Authorization")
			// PocketBase returns HTTP 200 with empty items (guest view) instead of 401
			// when an Authorization token is expired or signed with a rotated secret.
			if got == "" || got != activeToken.Load().(string) {
				_ = json.NewEncoder(w).Encode(map[string]any{"page": 1, "totalPages": 0, "items": []System{}})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"page":       1,
				"totalPages": 1,
				"items":      []System{{ID: "sys-1", Name: "node-1", Info: map[string]any{"u": float64(1200)}}},
			})
		default:
			t.Fatalf("unexpected path: %s", r.URL.Path)
		}
	}))
	defer server.Close()

	client := NewClient(server.URL, "reader@example.com", "secret", server.Client())
	client.now = func() time.Time { return now }

	systems, err := client.ListSystems(context.Background())
	if err != nil || len(systems) != 1 {
		t.Fatalf("initial ListSystems() = %+v, err = %v", systems, err)
	}
	if authCalls.Load() != 1 {
		t.Fatalf("authCalls = %d, want 1", authCalls.Load())
	}

	// Advance 7 days past JWT expiry: client must proactively re-authenticate
	// rather than sending the expired JWT and receiving a silent empty guest list.
	now = now.Add(7*24*time.Hour + time.Minute)
	systems, err = client.ListSystems(context.Background())
	if err != nil || len(systems) != 1 {
		t.Fatalf("post-expiry ListSystems() = %+v, err = %v", systems, err)
	}
	if authCalls.Load() != 2 {
		t.Fatalf("authCalls after expiry = %d, want 2", authCalls.Load())
	}

	// Simulate Hub rotating JWT secret mid-session while cached token is not yet near exp:
	// PocketBase downgrades to guest and returns HTTP 200 {"items":[]}, and client must recover.
	now = now.Add(10 * time.Minute)
	activeToken.Store("rotated-on-server")
	systems, err = client.ListSystems(context.Background())
	if err != nil || len(systems) != 1 {
		t.Fatalf("post-rotation ListSystems() = %+v, err = %v", systems, err)
	}
	if authCalls.Load() != 3 {
		t.Fatalf("authCalls after rotation = %d, want 3", authCalls.Load())
	}
}

func TestListSystemsPaginatesAllPages(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/collections/users/auth-with-password":
			_ = json.NewEncoder(w).Encode(map[string]any{"token": "tok"})
		case "/api/collections/systems/records":
			page := r.URL.Query().Get("page")
			if page == "" || page == "1" {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"page":       1,
					"totalPages": 2,
					"items":      []System{{ID: "sys-1", Name: "node-1"}},
				})
				return
			}
			if page == "2" {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"page":       2,
					"totalPages": 2,
					"items":      []System{{ID: "sys-2", Name: "node-2"}},
				})
				return
			}
			t.Fatalf("unexpected page %q", page)
		default:
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
	}))
	defer server.Close()

	client := NewClient(server.URL, "reader@example.com", "secret", server.Client())
	systems, err := client.ListSystems(context.Background())
	if err != nil {
		t.Fatalf("ListSystems() error = %v", err)
	}
	if len(systems) != 2 || systems[0].ID != "sys-1" || systems[1].ID != "sys-2" {
		t.Fatalf("ListSystems() = %+v, want 2 pages merged", systems)
	}
}

func TestSelectPrimaryInterfaceAndSampleWithFallback(t *testing.T) {
	iface, ok := SelectPrimaryInterface(map[string][]uint64{
		"lo":         {0, 0, 9999999, 9999999},
		"docker0":    {0, 0, 8888888, 8888888},
		"veth42a1":   {0, 0, 7777777, 7777777},
		"tailscale0": {0, 0, 6666666, 6666666},
		"enp0s6":     {10, 20, 123456, 654321},
	})
	if !ok || iface != "enp0s6" {
		t.Fatalf("SelectPrimaryInterface() = (%q, %v), want (enp0s6, true)", iface, ok)
	}

	if bad, badOK := SelectPrimaryInterface(map[string][]uint64{
		"lo":         {0, 0, 100, 100},
		"tailscale0": {0, 0, 200, 200},
	}); badOK {
		t.Fatalf("SelectPrimaryInterface() selected virtual interface %q", bad)
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/collections/users/auth-with-password":
			_ = json.NewEncoder(w).Encode(map[string]any{"token": "tok"})
		case "/api/collections/systems/records":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []System{{ID: "sys-ens17", Name: "hk-node", Info: map[string]any{"u": 3600.5}}},
			})
		case "/api/collections/system_stats/records":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []map[string]any{{
					"id":      "stat-1",
					"system":  "sys-ens17",
					"type":    "1m",
					"created": "2026-11-11 06:59:11.268Z",
					"stats":   map[string]any{"ni": map[string][]uint64{"ens17": {200, 300, 28616412, 30546019}}},
				}},
			})
		default:
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
	}))
	defer server.Close()

	client := NewClient(server.URL, "reader@example.com", "secret", server.Client())

	// Strict mode (allowAutoFallback=false) reports available interfaces clearly.
	if _, _, err := client.SampleWithFallback(context.Background(), "sys-ens17", "eth0", false); err == nil || !strings.Contains(err.Error(), "available: ens17") {
		t.Fatalf("expected missing eth0 error listing ens17, got %v", err)
	}

	// Fallback mode resolves ens17 and decodes fractional uptime safely.
	sample, resolved, err := client.SampleWithFallback(context.Background(), "sys-ens17", "eth0", true)
	if err != nil {
		t.Fatalf("SampleWithFallback() error = %v", err)
	}
	if resolved != "ens17" || sample.TxCounter != 28616412 || sample.RxCounter != 30546019 || sample.UptimeSeconds != 3600 {
		t.Fatalf("SampleWithFallback() = (%+v, %q)", sample, resolved)
	}

	// Known physical hardware prefix (ens17) must win over higher-byte unknown/proxy interfaces.
	hwIface, hwOK := SelectPrimaryInterface(map[string][]uint64{
		"ens17":      {10, 20, 100_000_000, 100_000_000},
		"Meta":       {10, 20, 900_000_000, 900_000_000},
		"customnet0": {10, 20, 800_000_000, 800_000_000},
		"warp0":      {10, 20, 700_000_000, 700_000_000},
		"fwbr100i0":  {10, 20, 600_000_000, 600_000_000},
	})
	if !hwOK || hwIface != "ens17" {
		t.Fatalf("SelectPrimaryInterface() picked %q (ok=%v), want ens17 over unknown/virtual interfaces", hwIface, hwOK)
	}
}

func TestEmptySystemListVerifiesAuthAndRejectsGuestDowngrade(t *testing.T) {
	var allowValidAuth atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/collections/users/auth-with-password":
			_ = json.NewEncoder(w).Encode(map[string]any{"token": "fresh-tok"})
		case "/api/collections/systems/records":
			// Simulate either a proxy stripping Authorization (guest empty list) or a real empty Hub.
			_ = json.NewEncoder(w).Encode(map[string]any{"page": 1, "totalPages": 0, "totalItems": 0, "items": []System{}})
		case "/api/collections/users/auth-refresh":
			if !allowValidAuth.Load() || r.Header.Get("Authorization") != "valid-empty-tok" && r.Header.Get("Authorization") != "fresh-tok" {
				w.WriteHeader(http.StatusUnauthorized)
				_ = json.NewEncoder(w).Encode(map[string]any{"status": 401, "message": "unauthorized"})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"token":  "refreshed-tok",
				"record": AuthenticatedUser{ID: "u1", Email: "reader@example.com", Role: "user"},
			})
		default:
			t.Fatalf("unexpected path: %s", r.URL.Path)
		}
	}))
	defer server.Close()

	client := NewClient(server.URL, "reader@example.com", "secret", server.Client())

	// Cold-start empty list when /auth-refresh rejects token (e.g. proxy stripped header) MUST error, never return ([], nil).
	if systems, err := client.ListSystems(context.Background()); err == nil {
		t.Fatalf("ListSystems() = %+v, nil; expected error on unverified guest empty list", systems)
	}
	if systems, err := client.ListSystemsWithToken(context.Background(), "expired-browser-tok"); err == nil {
		t.Fatalf("ListSystemsWithToken() = %+v, nil; expected error on expired token guest empty list", systems)
	}

	// Genuine empty Hub where /auth-refresh confirms valid user token must succeed with 0 items.
	allowValidAuth.Store(true)
	systems, err := client.ListSystems(context.Background())
	if err != nil || len(systems) != 0 {
		t.Fatalf("verified empty ListSystems() = %+v, err = %v", systems, err)
	}
	userSystems, err := client.ListSystemsWithToken(context.Background(), "valid-empty-tok")
	if err != nil || len(userSystems) != 0 {
		t.Fatalf("verified empty ListSystemsWithToken() = %+v, err = %v", userSystems, err)
	}
}

func TestListSystemsRecoversFromMidPaginationTokenExpiry(t *testing.T) {
	var authCalls atomic.Int32
	var page2DropsLeft atomic.Int32
	page2DropsLeft.Store(1)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/collections/users/auth-with-password":
			n := authCalls.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{"token": fmt.Sprintf("tok-%d", n)})
		case "/api/collections/systems/records":
			if gotSort := r.URL.Query().Get("sort"); gotSort != "id" {
				t.Fatalf("expected deterministic sort=id query param, got %q", gotSort)
			}
			page := r.URL.Query().Get("page")
			if page == "" || page == "1" {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"page":       1,
					"totalPages": 2,
					"totalItems": 2,
					"items":      []System{{ID: "sys-1", Name: "node-1"}},
				})
				return
			}
			if page == "2" {
				// First attempt at page 2 simulates mid-scan token expiry returning guest empty page.
				if page2DropsLeft.Add(-1) >= 0 {
					_ = json.NewEncoder(w).Encode(map[string]any{
						"page":       2,
						"totalPages": 0,
						"totalItems": 0,
						"items":      []System{},
					})
					return
				}
				_ = json.NewEncoder(w).Encode(map[string]any{
					"page":       2,
					"totalPages": 2,
					"totalItems": 2,
					"items":      []System{{ID: "sys-2", Name: "node-2"}},
				})
				return
			}
			t.Fatalf("unexpected page %q", page)
		default:
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
	}))
	defer server.Close()

	client := NewClient(server.URL, "reader@example.com", "secret", server.Client())
	systems, err := client.ListSystems(context.Background())
	if err != nil {
		t.Fatalf("ListSystems() error = %v", err)
	}
	if len(systems) != 2 || systems[0].ID != "sys-1" || systems[1].ID != "sys-2" {
		t.Fatalf("ListSystems() truncated mid-pagination = %+v, want [sys-1 sys-2]", systems)
	}
	if authCalls.Load() != 2 {
		t.Fatalf("authCalls = %d, want 2 (re-authed after truncated page 2)", authCalls.Load())
	}
}

func TestMultiPhysicalInterfaceSelectionAndManagementExclusion(t *testing.T) {
	// 1. Active eth0 must always stay selected even if another NIC has larger counters.
	if got, ok := SelectPrimaryInterfaceWithRates(map[string][]uint64{
		"eth0":  {10, 20, 100_000, 200_000},
		"ens17": {5000, 8000, 900_000_000, 900_000_000},
	}, 5000, 8000); !ok || got != "eth0" {
		t.Fatalf("active eth0 overridden: got (%q, %v), want (eth0, true)", got, ok)
	}

	// 2. Zero-traffic eth0 yields to an active standard physical NIC (e.g. ens17),
	//    but stays eth0 when every standard physical NIC is also at zero bytes.
	if got, ok := SelectPrimaryInterface(map[string][]uint64{
		"eth0":  {0, 0, 0, 0},
		"ens17": {200, 300, 28_616_412, 30_546_019},
	}); !ok || got != "ens17" {
		t.Fatalf("zero-traffic eth0 with active ens17: got (%q, %v), want (ens17, true)", got, ok)
	}
	if got, ok := SelectPrimaryInterface(map[string][]uint64{
		"eth0":  {0, 0, 0, 0},
		"ens17": {0, 0, 0, 0},
	}); !ok || got != "eth0" {
		t.Fatalf("all-zero NICs: got (%q, %v), want (eth0, true)", got, ok)
	}

	// 3. Out-of-band BMC / management and KVM/container virtual NICs must be excluded,
	//    while venet/vtnet/vif/en hardware-class prefixes remain valid.
	for _, virt := range []string{"idrac", "idrac0", "ilo0", "bmc0", "usb0", "lxcbr0", "vnet0", "macvlan0", "ipvlan0"} {
		if !isVirtualInterface(virt) {
			t.Fatalf("expected %q to be classified as virtual/management interface", virt)
		}
	}
	for _, phys := range []string{"eth0", "ens17", "enp0s6", "eno1", "em1", "venet0", "vtnet0", "vif0", "en0"} {
		if isVirtualInterface(phys) {
			t.Fatalf("expected %q not to be classified as virtual", phys)
		}
		if interfacePrefixPriority(phys) >= 100 {
			t.Fatalf("expected %q to retain standard hardware prefix priority", phys)
		}
	}

	// 4. Multi-NIC host without active eth0: match real-time sent/recv rates against
	//    top-level ns/nr (both MiB/s floats from Beszel Hub and raw bytes/s),
	//    ignoring higher-cumulative-byte internal storage NICs and virtual vnet/usb NICs.
	if got, ok := SelectPrimaryInterfaceWithRates(map[string][]uint64{
		"eno1":  {120, 180, 900_000_000_000, 900_000_000_000},     // internal storage NIC (huge historical bytes, idle now)
		"eno2":  {524_288, 2_097_152, 50_000_000_000, 80_000_000}, // WAN NIC matching 0.5 MiB/s up, 2.0 MiB/s down
		"vnet0": {524_288, 2_097_152, 999_000_000_000, 999_000_000_000},
		"usb0":  {524_288, 2_097_152, 999_000_000_000, 999_000_000_000},
	}, 0.5, 2.0); !ok || got != "eno2" {
		t.Fatalf("MiB/s rate match picked (%q, %v), want (eno2, true)", got, ok)
	}

	// Integer MiB/s top-level ns/nr (1 MiB/s, 2 MiB/s) must not confuse a 1 B/s LAN heartbeat NIC.
	if got, ok := SelectPrimaryInterfaceWithRates(map[string][]uint64{
		"ens18": {2, 3, 800_000_000_000, 800_000_000_000},
		"ens19": {1_048_576, 2_097_152, 20_000_000_000, 30_000_000_000},
	}, 1, 2); !ok || got != "ens19" {
		t.Fatalf("integer MiB/s rate match picked (%q, %v), want (ens19, true)", got, ok)
	}

	// Direct bytes/s top-level ns/nr also matches accurately.
	if got, ok := SelectPrimaryInterfaceWithRates(map[string][]uint64{
		"enp3s0": {50, 60, 500_000_000_000, 500_000_000_000},
		"enp4s0": {15_000, 42_000, 10_000_000_000, 20_000_000_000},
	}, 15_000, 42_000); !ok || got != "enp4s0" {
		t.Fatalf("bytes/s rate match picked (%q, %v), want (enp4s0, true)", got, ok)
	}

	// 5. When all NIC real-time rates are 0, fall back to cumulative traffic then prefix priority.
	if got, ok := SelectPrimaryInterfaceWithRates(map[string][]uint64{
		"eno1": {0, 0, 10_000_000, 10_000_000},
		"eno2": {0, 0, 80_000_000, 90_000_000},
	}, 0, 0); !ok || got != "eno2" {
		t.Fatalf("zero-rate cumulative fallback picked (%q, %v), want (eno2, true)", got, ok)
	}
	if got, ok := SelectPrimaryInterfaceWithRates(map[string][]uint64{
		"enp3s0": {0, 0, 50_000_000, 50_000_000},
		"ens18":  {0, 0, 50_000_000, 50_000_000},
	}, 0.25, 0.5); !ok || got != "ens18" {
		t.Fatalf("zero-NIC-rate prefix tie-break picked (%q, %v), want (ens18, true)", got, ok)
	}
}

func TestResolveAndListSystemInterfacesOrdering(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/collections/users/auth-with-password":
			_ = json.NewEncoder(w).Encode(map[string]any{"token": "tok"})
		case "/api/collections/systems/records":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []System{{ID: "sys-dual", Name: "dual-nic-host", Info: map[string]any{"u": 7200}}},
			})
		case "/api/collections/system_stats/records":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []map[string]any{{
					"id":      "stat-dual-1",
					"system":  "sys-dual",
					"type":    "1m",
					"created": "2026-11-11T08:00:00Z",
					"stats": map[string]any{
						"ns": 0.5,
						"nr": 1.5,
						"ni": map[string][]uint64{
							"eth0":    {0, 0, 0, 0},
							"enp9s0":  {0, 0, 0, 0},
							"ens18":   {100, 200, 800_000_000, 900_000_000},           // higher total bytes, LAN
							"ens19":   {524_288, 1_572_864, 120_000_000, 280_000_000}, // matches ns/nr -> primary
							"eno1":    {10, 10, 50_000_000, 60_000_000},               // smaller active physical
							"idrac0":  {0, 0, 9_000_000_000, 9_000_000_000},           // management virtual
							"vnet0":   {524_288, 1_572_864, 500_000_000, 500_000_000},
							"docker0": {0, 0, 50_000, 50_000},
						},
					},
				}},
			})
		default:
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
	}))
	defer server.Close()

	client := NewClient(server.URL, "reader@example.com", "secret", server.Client())
	ctx := context.Background()

	resolved, err := client.ResolveInterface(ctx, "sys-dual")
	if err != nil || resolved != "ens19" {
		t.Fatalf("ResolveInterface() = (%q, %v), want (ens19, nil)", resolved, err)
	}

	// SampleWithFallback with default uninitialized "eth0" (0 traffic) auto-switches to ens19.
	sample, fallbackIface, err := client.SampleWithFallback(ctx, "sys-dual", "eth0", true)
	if err != nil || fallbackIface != "ens19" || sample.TxCounter != 120_000_000 || sample.RxCounter != 280_000_000 {
		t.Fatalf("SampleWithFallback(zero eth0) = (%+v, %q, %v), want ens19", sample, fallbackIface, err)
	}

	items, err := client.ListSystemInterfaces(ctx, "sys-dual")
	if err != nil {
		t.Fatalf("ListSystemInterfaces() error = %v", err)
	}
	wantOrder := []struct {
		name        string
		virtual     bool
		recommended bool
	}{
		{name: "ens19", virtual: false, recommended: true},
		{name: "ens18", virtual: false, recommended: false},
		{name: "eno1", virtual: false, recommended: false},
		{name: "eth0", virtual: false, recommended: false},
		{name: "enp9s0", virtual: false, recommended: false},
		{name: "idrac0", virtual: true, recommended: false},
		{name: "vnet0", virtual: true, recommended: false},
		{name: "docker0", virtual: true, recommended: false},
	}
	if len(items) != len(wantOrder) {
		t.Fatalf("len(items) = %d, want %d: %+v", len(items), len(wantOrder), items)
	}
	for i, want := range wantOrder {
		if items[i].Name != want.name || items[i].Virtual != want.virtual || items[i].Recommended != want.recommended {
			t.Fatalf("items[%d] = %+v, want %+v", i, items[i], want)
		}
	}

	if _, err := client.ListSystemInterfaces(ctx, ""); err == nil {
		t.Fatal("expected empty systemID to fail")
	}
	if _, err := client.ListSystemInterfaces(ctx, `sys" || 1=1`); err == nil {
		t.Fatal("expected filter-injection systemID to fail")
	}
}

func TestCollectorRoleCachingAndFallback(t *testing.T) {
	now := time.Date(2026, 11, 11, 8, 0, 0, 0, time.UTC)
	var authCalls, refreshCalls atomic.Int32
	var authRecordRole atomic.Value
	var refreshRecordRole atomic.Value
	authRecordRole.Store("  ReadOnly ")
	refreshRecordRole.Store(" Admin ")

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/collections/users/auth-with-password":
			n := authCalls.Add(1)
			tok := makeTestJWT(t, fmt.Sprintf("svc_%d", n), now.Add(2*time.Hour))
			role := authRecordRole.Load().(string)
			resp := map[string]any{"token": tok}
			if role != "" {
				resp["record"] = map[string]any{"id": "u-svc", "email": "svc@example.com", "role": role}
			}
			_ = json.NewEncoder(w).Encode(resp)
		case "/api/collections/users/auth-refresh":
			refreshCalls.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"token": "refreshed-tok",
				"record": AuthenticatedUser{
					ID:    "u-svc",
					Email: "svc@example.com",
					Role:  refreshRecordRole.Load().(string),
				},
			})
		default:
			t.Fatalf("unexpected path: %s", r.URL.Path)
		}
	}))
	defer server.Close()

	client := NewClient(server.URL, "svc@example.com", "secret", server.Client())
	client.now = func() time.Time { return now }
	ctx := context.Background()

	// 1. Role parsed directly from auth-with-password record.role and cached.
	role, err := client.CollectorRole(ctx)
	if err != nil || role != "readonly" {
		t.Fatalf("CollectorRole() = (%q, %v), want (readonly, nil)", role, err)
	}
	role2, err := client.CollectorRole(ctx)
	if err != nil || role2 != "readonly" {
		t.Fatalf("cached CollectorRole() = (%q, %v), want (readonly, nil)", role2, err)
	}
	if authCalls.Load() != 1 || refreshCalls.Load() != 0 {
		t.Fatalf("auth=%d refresh=%d, want auth=1 refresh=0", authCalls.Load(), refreshCalls.Load())
	}

	// 2. When auth-with-password omits record.role after token expiry, CollectorRole
	//    falls back to ValidateUserToken (/auth-refresh) and caches the result.
	authRecordRole.Store("")
	now = now.Add(3 * time.Hour)
	role, err = client.CollectorRole(ctx)
	if err != nil || role != "admin" {
		t.Fatalf("fallback CollectorRole() = (%q, %v), want (admin, nil)", role, err)
	}
	role2, err = client.CollectorRole(ctx)
	if err != nil || role2 != "admin" {
		t.Fatalf("cached fallback CollectorRole() = (%q, %v), want (admin, nil)", role2, err)
	}
	if authCalls.Load() != 2 || refreshCalls.Load() != 1 {
		t.Fatalf("auth=%d refresh=%d, want auth=2 refresh=1", authCalls.Load(), refreshCalls.Load())
	}
}
