package beszel

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/antengye/beszel-asset/internal/ledger"
)

const (
	tokenExpiryLeeway = 5 * time.Minute
	maxCachedTokenAge = 6 * time.Hour
	maxSystemPages    = 200
)

var errInconsistentSystemPages = errors.New("Beszel system pagination changed or truncated mid-scan")

type Client struct {
	baseURL        string
	user           string
	password       string
	http           *http.Client
	now            func() time.Time
	mu             sync.Mutex
	token          string
	tokenRole      string
	tokenFetchedAt time.Time
	tokenExpiresAt time.Time
}

// InterfaceCandidate describes a reported network interface on a Beszel system
// ordered for interactive billing-interface selection.
type InterfaceCandidate struct {
	Name        string `json:"name"`
	TxBytes     uint64 `json:"tx_bytes"`
	RxBytes     uint64 `json:"rx_bytes"`
	Virtual     bool   `json:"virtual"`
	Recommended bool   `json:"recommended"`
}

// AuthenticatedUser is the small subset of a Beszel user record needed by the
// Asset API. The browser can reuse Beszel's same-origin PocketBase token, so
// Asset does not need a second login or a browser-visible admin secret.
type AuthenticatedUser struct {
	ID             string `json:"id"`
	Email          string `json:"email"`
	Role           string `json:"role"`
	RefreshedToken string `json:"-"`
}

type System struct {
	ID      string         `json:"id"`
	Name    string         `json:"name"`
	Status  string         `json:"status"`
	Info    map[string]any `json:"info"`
	Updated string         `json:"updated"`
}

type systemList struct {
	Page       int      `json:"page"`
	PerPage    int      `json:"perPage"`
	TotalItems int      `json:"totalItems"`
	TotalPages int      `json:"totalPages"`
	Items      []System `json:"items"`
}
type statsRecord struct {
	ID      string          `json:"id"`
	System  string          `json:"system"`
	Type    string          `json:"type"`
	Stats   json.RawMessage `json:"stats"`
	Created string          `json:"created"`
}
type statsList struct {
	Items []statsRecord `json:"items"`
}

func NewClient(baseURL, user, password string, httpClient *http.Client) *Client {
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 15 * time.Second}
	}
	return &Client{baseURL: strings.TrimRight(baseURL, "/"), user: user, password: password, http: httpClient, now: time.Now}
}

func (c *Client) currentTime() time.Time {
	if c.now != nil {
		return c.now()
	}
	return time.Now()
}

func (c *Client) ValidateUserToken(ctx context.Context, token string) (AuthenticatedUser, error) {
	token = strings.TrimSpace(token)
	if token == "" {
		return AuthenticatedUser{}, errors.New("Beszel user token is empty")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/api/collections/users/auth-refresh", nil)
	if err != nil {
		return AuthenticatedUser{}, err
	}
	req.Header.Set("Authorization", token)
	resp, err := c.http.Do(req)
	if err != nil {
		return AuthenticatedUser{}, err
	}
	defer resp.Body.Close()
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if readErr != nil {
		return AuthenticatedUser{}, readErr
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return AuthenticatedUser{}, fmt.Errorf("Beszel token validation: HTTP %d: %s", resp.StatusCode, truncate(body, 256))
	}
	var result struct {
		Token  string            `json:"token"`
		Record AuthenticatedUser `json:"record"`
	}
	if err := json.Unmarshal(body, &result); err != nil {
		return AuthenticatedUser{}, fmt.Errorf("Beszel token validation: invalid JSON: %w", err)
	}
	if result.Record.ID == "" || result.Record.Email == "" {
		return AuthenticatedUser{}, errors.New("Beszel token validation: response has no user record")
	}
	result.Record.RefreshedToken = strings.TrimSpace(result.Token)
	return result.Record, nil
}

func systemsPagePath(page int) string {
	base := "/api/collections/systems/records?perPage=200&sort=id&fields=id%2Cname%2Cstatus%2Cinfo%2Cupdated"
	if page <= 1 {
		return base
	}
	return fmt.Sprintf("%s&page=%d", base, page)
}

func collectAllSystemPages(fetchPage func(page int, target *systemList) error) ([]System, error) {
	var (
		all           []System
		seenIDs       map[string]struct{}
		expectedPages int
		expectedItems int
	)
	for page := 1; page <= maxSystemPages; page++ {
		var result systemList
		if err := fetchPage(page, &result); err != nil {
			return nil, err
		}
		if page == 1 {
			expectedPages = result.TotalPages
			expectedItems = result.TotalItems
			if expectedPages > maxSystemPages {
				return nil, fmt.Errorf("Beszel system inventory exceeds %d pages (%d total pages)", maxSystemPages, expectedPages)
			}
			if expectedPages <= 1 {
				return result.Items, nil
			}
			seenIDs = make(map[string]struct{}, len(result.Items)*expectedPages)
		} else {
			if len(result.Items) == 0 || result.TotalPages != expectedPages || (expectedItems > 0 && result.TotalItems != expectedItems) {
				return nil, errInconsistentSystemPages
			}
		}
		for _, item := range result.Items {
			if item.ID != "" {
				if _, dup := seenIDs[item.ID]; dup {
					continue
				}
				seenIDs[item.ID] = struct{}{}
			}
			all = append(all, item)
		}
		if page >= expectedPages {
			break
		}
	}
	if expectedItems > 0 && len(all) != expectedItems {
		return nil, errInconsistentSystemPages
	}
	return all, nil
}

func (c *Client) ListSystems(ctx context.Context) ([]System, error) {
	for attempt := 0; attempt < 2; attempt++ {
		reusedToken, prevToken := c.cachedTokenSnapshot()
		var lastToken string
		items, err := collectAllSystemPages(func(page int, target *systemList) error {
			tok, getErr := c.getJSONCapturingToken(ctx, systemsPagePath(page), target)
			if tok != "" {
				lastToken = tok
			}
			return getErr
		})
		if err != nil {
			if errors.Is(err, errInconsistentSystemPages) && attempt == 0 {
				c.invalidateToken(lastToken)
				continue
			}
			return nil, err
		}
		// PocketBase evaluates listRule with an empty guest auth context when an
		// Authorization token is expired, stripped by a proxy, or signed with a
		// rotated secret, returning HTTP 200 with an empty items slice instead of
		// HTTP 401. Force re-authentication on reused tokens, and always verify
		// via /auth-refresh before trusting a zero-system response.
		if len(items) == 0 {
			if reusedToken && attempt == 0 {
				c.invalidateToken(prevToken)
				continue
			}
			if _, verifyErr := c.ValidateUserToken(ctx, lastToken); verifyErr != nil {
				c.invalidateToken(lastToken)
				if attempt == 0 {
					continue
				}
				return nil, fmt.Errorf("Beszel empty system list failed auth verification: %w", verifyErr)
			}
		}
		return items, nil
	}
	return nil, errors.New("Beszel system list retry exhausted")
}

// ListSystemsWithToken reads systems with the caller's already authenticated
// Beszel session. It is used by the Asset import action so a newly added
// system does not have to wait for the background reader account's access
// list to be updated first.
func (c *Client) ListSystemsWithToken(ctx context.Context, token string) ([]System, error) {
	token = strings.TrimSpace(token)
	if token == "" {
		return nil, errors.New("Beszel user token is empty")
	}
	var lastErr error
	for attempt := 0; attempt < 2; attempt++ {
		items, err := collectAllSystemPages(func(page int, target *systemList) error {
			return c.getJSONWithAuthorization(ctx, systemsPagePath(page), token, target)
		})
		if err != nil {
			lastErr = err
			if errors.Is(err, errInconsistentSystemPages) && attempt == 0 {
				continue
			}
			return nil, err
		}
		if len(items) == 0 {
			if _, verifyErr := c.ValidateUserToken(ctx, token); verifyErr != nil {
				return nil, fmt.Errorf("Beszel user system list failed auth verification: %w", verifyErr)
			}
		}
		return items, nil
	}
	return nil, lastErr
}

func (c *Client) Sample(ctx context.Context, systemID, iface string) (ledger.Sample, error) {
	sample, _, err := c.SampleWithFallback(ctx, systemID, iface, false)
	return sample, err
}

type statsSnapshot struct {
	NetworkSent       float64             `json:"ns"`
	NetworkRecv       float64             `json:"nr"`
	Bandwidth         []uint64            `json:"b"`
	NetworkInterfaces map[string][]uint64 `json:"ni"`
}

func parseStatsSnapshot(raw json.RawMessage) (statsSnapshot, error) {
	var stats statsSnapshot
	if err := decodeRawObject(raw, &stats); err != nil {
		return statsSnapshot{}, fmt.Errorf("decode Beszel stats: %w", err)
	}
	return stats, nil
}

// ResolveInterface inspects the latest 1m stats record of systemID and selects
// its primary physical network interface when available.
func (c *Client) ResolveInterface(ctx context.Context, systemID string) (string, error) {
	record, err := c.latestStatsRecord(ctx, systemID)
	if err != nil {
		return "", err
	}
	stats, err := parseStatsSnapshot(record.Stats)
	if err != nil {
		return "", err
	}
	iface, ok := selectPrimaryInterfaceFromStats(stats)
	if !ok {
		return "", fmt.Errorf("no physical billing interface found for Beszel system %q", systemID)
	}
	return iface, nil
}

// ListSystemInterfaces returns all network interfaces reported in the latest 1m
// stats record for systemID, ordered with the recommended primary physical
// interface first, followed by other active physical interfaces (descending by
// cumulative bytes), inactive non-virtual interfaces, and virtual interfaces.
func (c *Client) ListSystemInterfaces(ctx context.Context, systemID string) ([]InterfaceCandidate, error) {
	record, err := c.latestStatsRecord(ctx, systemID)
	if err != nil {
		return nil, err
	}
	stats, err := parseStatsSnapshot(record.Stats)
	if err != nil {
		return nil, err
	}
	primary, hasPrimary := selectPrimaryInterfaceFromStats(stats)
	items := make([]InterfaceCandidate, 0, len(stats.NetworkInterfaces))
	for name, values := range stats.NetworkInterfaces {
		trimmed := strings.TrimSpace(name)
		if trimmed == "" {
			continue
		}
		var txBytes, rxBytes uint64
		if len(values) >= 3 {
			txBytes = values[2]
		}
		if len(values) >= 4 {
			rxBytes = values[3]
		}
		items = append(items, InterfaceCandidate{
			Name:        trimmed,
			TxBytes:     txBytes,
			RxBytes:     rxBytes,
			Virtual:     isVirtualInterface(trimmed),
			Recommended: hasPrimary && len(values) >= 4 && trimmed == primary,
		})
	}
	sort.Slice(items, func(i, j int) bool {
		tierI := interfaceCandidateTier(items[i])
		tierJ := interfaceCandidateTier(items[j])
		if tierI != tierJ {
			return tierI < tierJ
		}
		totalI := addUint64Clamped(items[i].TxBytes, items[i].RxBytes)
		totalJ := addUint64Clamped(items[j].TxBytes, items[j].RxBytes)
		if totalI != totalJ {
			return totalI > totalJ
		}
		if !items[i].Virtual && !items[j].Virtual {
			prioI := interfacePrefixPriority(items[i].Name)
			prioJ := interfacePrefixPriority(items[j].Name)
			if prioI != prioJ {
				return prioI < prioJ
			}
		}
		return items[i].Name < items[j].Name
	})
	return items, nil
}

func interfaceCandidateTier(item InterfaceCandidate) int {
	if item.Recommended {
		return 0
	}
	if item.Virtual {
		return 3
	}
	if addUint64Clamped(item.TxBytes, item.RxBytes) > 0 {
		return 1
	}
	return 2
}

// CollectorRole returns the normalized (lowercase, trimmed) Beszel role of the
// configured service account, such as "admin", "readonly", or "user".
func (c *Client) CollectorRole(ctx context.Context) (string, error) {
	for attempt := 0; attempt < 2; attempt++ {
		reusedToken, _ := c.cachedTokenSnapshot()
		if err := c.ensureAuth(ctx); err != nil {
			return "", err
		}
		c.mu.Lock()
		token := c.token
		role := c.tokenRole
		c.mu.Unlock()
		if role != "" {
			return role, nil
		}
		user, err := c.ValidateUserToken(ctx, token)
		if err != nil {
			if reusedToken && attempt == 0 {
				c.invalidateToken(token)
				continue
			}
			return "", err
		}
		normalized := normalizeRole(user.Role)
		c.mu.Lock()
		if c.token == token && normalized != "" {
			c.tokenRole = normalized
		}
		c.mu.Unlock()
		return normalized, nil
	}
	return "", errors.New("Beszel collector role lookup retry exhausted")
}

// SampleWithFallback reads the latest 1m counter sample for systemID. When
// allowAutoFallback is true and iface is missing from the system's reported
// interfaces (or is an uninitialized zero-traffic eth0 alongside active
// physical interfaces), it falls back to the primary physical interface and
// returns the resolved interface name so the caller can persist it.
func (c *Client) SampleWithFallback(ctx context.Context, systemID, iface string, allowAutoFallback bool) (ledger.Sample, string, error) {
	systems, err := c.ListSystems(ctx)
	if err != nil {
		return ledger.Sample{}, "", err
	}
	var system *System
	for i := range systems {
		if systems[i].ID == systemID {
			system = &systems[i]
			break
		}
	}
	if system == nil {
		return ledger.Sample{}, "", fmt.Errorf("Beszel system %q not found or not visible to reader", systemID)
	}
	record, err := c.latestStatsRecord(ctx, systemID)
	if err != nil {
		return ledger.Sample{}, "", err
	}
	stats, err := parseStatsSnapshot(record.Stats)
	if err != nil {
		return ledger.Sample{}, "", err
	}
	resolvedIface := strings.TrimSpace(iface)
	values, ok := stats.NetworkInterfaces[resolvedIface]
	inactiveDefaultEth0 := ok && resolvedIface == "eth0" && len(values) >= 4 && addUint64Clamped(values[2], values[3]) == 0
	if (!ok || inactiveDefaultEth0) && allowAutoFallback {
		if candidate, found := selectPrimaryInterfaceFromStats(stats); found {
			resolvedIface = candidate
			values, ok = stats.NetworkInterfaces[resolvedIface]
		}
	}
	if !ok {
		available := sortedInterfaceNames(stats.NetworkInterfaces)
		if len(available) > 0 {
			return ledger.Sample{}, "", fmt.Errorf("interface %q missing from Beszel system %q (available: %s)", iface, systemID, strings.Join(available, ", "))
		}
		return ledger.Sample{}, "", fmt.Errorf("interface %q missing from Beszel system %q", iface, systemID)
	}
	if len(values) < 4 {
		return ledger.Sample{}, "", fmt.Errorf("interface %q has %d counters; expected at least 4", resolvedIface, len(values))
	}
	uptime, err := uintField(system.Info, "u")
	if err != nil {
		return ledger.Sample{}, "", fmt.Errorf("decode uptime: %w", err)
	}
	sampledAt, err := parseStatsTimestamp(record.Created)
	if err != nil {
		return ledger.Sample{}, "", fmt.Errorf("decode stats timestamp: %w", err)
	}
	return ledger.Sample{SourceRecordID: record.ID, SampledAt: sampledAt, UptimeSeconds: uptime, TxCounter: values[2], RxCounter: values[3]}, resolvedIface, nil
}

func (c *Client) latestStatsRecord(ctx context.Context, systemID string) (statsRecord, error) {
	systemID = strings.TrimSpace(systemID)
	if systemID == "" {
		return statsRecord{}, errors.New("Beszel system ID is empty")
	}
	if strings.ContainsAny(systemID, "\"\\\r\n") {
		return statsRecord{}, fmt.Errorf("invalid Beszel system ID %q", systemID)
	}
	filter := url.QueryEscape(fmt.Sprintf(`system="%s" && type="1m"`, systemID))
	path := "/api/collections/system_stats/records?perPage=1&sort=-created&filter=" + filter + "&fields=id%2Csystem%2Ctype%2Cstats%2Ccreated"
	for attempt := 0; attempt < 2; attempt++ {
		reusedToken, prevToken := c.cachedTokenSnapshot()
		var records statsList
		if err := c.getJSON(ctx, path, &records); err != nil {
			return statsRecord{}, err
		}
		if len(records.Items) == 0 {
			if reusedToken && attempt == 0 {
				c.invalidateToken(prevToken)
				continue
			}
			return statsRecord{}, fmt.Errorf("no 1m stats for Beszel system %q", systemID)
		}
		record := records.Items[0]
		if record.Type != "1m" || record.System != systemID {
			return statsRecord{}, errors.New("Beszel stats contract mismatch")
		}
		return record, nil
	}
	return statsRecord{}, fmt.Errorf("no 1m stats for Beszel system %q", systemID)
}

// SelectPrimaryInterface chooses the primary host network interface from
// Beszel's per-interface stats map while excluding loopback, container, bridge,
// out-of-band management, and overlay/tunnel virtual interfaces.
func SelectPrimaryInterface(interfaces map[string][]uint64) (string, bool) {
	return SelectPrimaryInterfaceWithRates(interfaces, 0, 0)
}

// SelectPrimaryInterfaceWithRates selects the primary physical interface using
// both per-interface counters/rates and optional top-level aggregate bandwidth
// rates (ns/nr) when multiple active standard physical NICs are present.
func SelectPrimaryInterfaceWithRates(interfaces map[string][]uint64, netSent, netRecv float64) (string, bool) {
	return selectPrimaryInterfaceFromStats(statsSnapshot{
		NetworkSent:       netSent,
		NetworkRecv:       netRecv,
		NetworkInterfaces: interfaces,
	})
}

func selectPrimaryInterfaceFromStats(stats statsSnapshot) (string, bool) {
	if values, ok := stats.NetworkInterfaces["eth0"]; ok && len(values) >= 4 && addUint64Clamped(values[2], values[3]) > 0 {
		return "eth0", true
	}
	type candidate struct {
		name     string
		sentRate uint64
		recvRate uint64
		total    uint64
		priority int
		rateDiff float64
	}
	candidates := make([]candidate, 0, len(stats.NetworkInterfaces))
	activeKnownCount := 0
	hasActiveKnownRate := false
	for name, values := range stats.NetworkInterfaces {
		trimmed := strings.TrimSpace(name)
		if trimmed == "" || len(values) < 4 || isVirtualInterface(trimmed) {
			continue
		}
		total := addUint64Clamped(values[2], values[3])
		prio := interfacePrefixPriority(trimmed)
		if prio < 100 && total > 0 {
			activeKnownCount++
			if values[0] > 0 || values[1] > 0 {
				hasActiveKnownRate = true
			}
		}
		candidates = append(candidates, candidate{
			name:     trimmed,
			sentRate: values[0],
			recvRate: values[1],
			total:    total,
			priority: prio,
		})
	}
	if len(candidates) == 0 {
		return "", false
	}

	useRateMatch := false
	if activeKnownCount >= 2 && hasActiveKnownRate {
		var targetSent, targetRecv float64
		if len(stats.Bandwidth) >= 2 && (stats.Bandwidth[0] > 0 || stats.Bandwidth[1] > 0) {
			targetSent = float64(stats.Bandwidth[0])
			targetRecv = float64(stats.Bandwidth[1])
			useRateMatch = true
		} else {
			ns := sanitizeRate(stats.NetworkSent)
			nr := sanitizeRate(stats.NetworkRecv)
			if ns > 0 || nr > 0 {
				scales := []float64{1, 1048576, 1000000}
				if ns != math.Trunc(ns) || nr != math.Trunc(nr) {
					scales = []float64{1048576, 1000000}
				}
				bestScale := scales[0]
				bestMismatch := math.Inf(1)
				for _, scale := range scales {
					ts := ns * scale
					tr := nr * scale
					tSum := ts + tr
					minMismatch := math.Inf(1)
					for _, c := range candidates {
						if c.priority >= 100 || c.total == 0 {
							continue
						}
						s := float64(c.sentRate)
						r := float64(c.recvRate)
						denom := math.Max(tSum, s+r)
						if denom <= 0 {
							denom = 1
						}
						m := (math.Abs(s-ts) + math.Abs(r-tr)) / denom
						if m < minMismatch {
							minMismatch = m
						}
					}
					if minMismatch+1e-6 < bestMismatch {
						bestMismatch = minMismatch
						bestScale = scale
					}
				}
				targetSent = ns * bestScale
				targetRecv = nr * bestScale
				useRateMatch = true
			}
		}
		if useRateMatch {
			for i := range candidates {
				if candidates[i].priority < 100 && candidates[i].total > 0 {
					candidates[i].rateDiff = math.Abs(float64(candidates[i].sentRate)-targetSent) + math.Abs(float64(candidates[i].recvRate)-targetRecv)
				}
			}
		}
	}

	sort.Slice(candidates, func(i, j int) bool {
		knownI := candidates[i].priority < 100
		knownJ := candidates[j].priority < 100
		activeKnownI := knownI && candidates[i].total > 0
		activeKnownJ := knownJ && candidates[j].total > 0
		if activeKnownI != activeKnownJ {
			return activeKnownI
		}
		if knownI != knownJ {
			return knownI
		}
		if useRateMatch && activeKnownI && activeKnownJ {
			if math.Abs(candidates[i].rateDiff-candidates[j].rateDiff) > 1e-6 {
				return candidates[i].rateDiff < candidates[j].rateDiff
			}
		}
		if candidates[i].total != candidates[j].total {
			return candidates[i].total > candidates[j].total
		}
		if candidates[i].priority != candidates[j].priority {
			return candidates[i].priority < candidates[j].priority
		}
		return candidates[i].name < candidates[j].name
	})
	return candidates[0].name, true
}

func sanitizeRate(v float64) float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
		return 0
	}
	return v
}

func addUint64Clamped(a, b uint64) uint64 {
	if math.MaxUint64-a < b {
		return math.MaxUint64
	}
	return a + b
}

func normalizeRole(role string) string {
	return strings.ToLower(strings.TrimSpace(role))
}

func isVirtualInterface(name string) bool {
	lower := strings.ToLower(strings.TrimSpace(name))
	if lower == "" || lower == "lo" || lower == "lo0" || lower == "ts0" || lower == "warp" || lower == "cloudflarewarp" || lower == "meta" {
		return true
	}
	for _, prefix := range []string{
		"lo:", "docker", "br-", "veth", "virbr", "incusbr", "fwbr", "fwpr", "fwln",
		"cni", "flannel", "cali", "cilium", "weave", "podman", "lxcbr", "lxc", "lxd",
		"kube-", "nodelocaldns", "tun", "tap", "utun", "wg", "warp", "tailscale",
		"zt", "zerotier", "nebula", "ovpn", "clash", "singbox", "vxlan", "geneve",
		"sit", "ip6tnl", "ip6gre", "gre", "erspan", "ipip", "ppp", "dummy", "ifb",
		"teql", "macvtap", "macvlan", "ipvlan", "ipvl", "vnet", "idrac", "ilo",
		"bmc", "ipmi", "usb", "rndis",
	} {
		if strings.HasPrefix(lower, prefix) {
			return true
		}
	}
	return false
}

func interfacePrefixPriority(name string) int {
	lower := strings.ToLower(name)
	for idx, prefix := range []string{"eth", "ens", "enp", "eno", "em", "venet", "vtnet", "vif", "en"} {
		if strings.HasPrefix(lower, prefix) {
			return idx
		}
	}
	return 100
}

func sortedInterfaceNames(interfaces map[string][]uint64) []string {
	names := make([]string, 0, len(interfaces))
	for name := range interfaces {
		if strings.TrimSpace(name) != "" {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	return names
}

func parseStatsTimestamp(value string) (time.Time, error) {
	value = strings.TrimSpace(value)
	if parsed, err := time.Parse(time.RFC3339Nano, value); err == nil {
		return parsed, nil
	}
	// PocketBase/Beszel versions in the wild have returned the same
	// RFC3339 timestamp with a space instead of "T" between date and time.
	if len(value) > len("2006-01-02 ") && value[10] == ' ' {
		normalized := value[:10] + "T" + value[11:]
		if parsed, err := time.Parse(time.RFC3339Nano, normalized); err == nil {
			return parsed, nil
		}
	}
	return time.Time{}, fmt.Errorf("unsupported timestamp %q", value)
}

func (c *Client) cachedTokenSnapshot() (bool, string) {
	now := c.currentTime()
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.hasUsableTokenLocked(now) {
		return false, ""
	}
	return true, c.token
}

func (c *Client) invalidateToken(token string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if token == "" || c.token == token {
		c.token = ""
		c.tokenRole = ""
		c.tokenFetchedAt = time.Time{}
		c.tokenExpiresAt = time.Time{}
	}
}

func (c *Client) hasUsableTokenLocked(now time.Time) bool {
	if c.token == "" {
		return false
	}
	if !c.tokenFetchedAt.IsZero() && now.Sub(c.tokenFetchedAt) >= maxCachedTokenAge {
		return false
	}
	if !c.tokenExpiresAt.IsZero() {
		cutoff := c.tokenExpiresAt.Add(-tokenExpiryLeeway)
		if !c.tokenFetchedAt.IsZero() && !cutoff.After(c.tokenFetchedAt) {
			cutoff = c.tokenExpiresAt
		}
		if !now.Before(cutoff) {
			return false
		}
	}
	return true
}

func (c *Client) getJSON(ctx context.Context, path string, target any) error {
	_, err := c.getJSONCapturingToken(ctx, path, target)
	return err
}

func (c *Client) getJSONCapturingToken(ctx context.Context, path string, target any) (string, error) {
	for attempt := 0; attempt < 2; attempt++ {
		if err := c.ensureAuth(ctx); err != nil {
			return "", err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+path, nil)
		if err != nil {
			return "", err
		}
		c.mu.Lock()
		token := c.token
		c.mu.Unlock()
		req.Header.Set("Authorization", token)
		resp, err := c.http.Do(req)
		if err != nil {
			return token, err
		}
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
		resp.Body.Close()
		if readErr != nil {
			return token, readErr
		}
		if (resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden) && attempt == 0 {
			c.invalidateToken(token)
			continue
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return token, fmt.Errorf("Beszel API GET %s: HTTP %d: %s", path, resp.StatusCode, truncate(body, 256))
		}
		if err := json.Unmarshal(body, target); err != nil {
			return token, fmt.Errorf("Beszel API GET %s: invalid JSON: %w", path, err)
		}
		return token, nil
	}
	return "", errors.New("Beszel authentication retry exhausted")
}

func (c *Client) getJSONWithAuthorization(ctx context.Context, path, authorization string, target any) error {
	authorization = strings.TrimSpace(authorization)
	if authorization == "" {
		return errors.New("Beszel user token is empty")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+path, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", authorization)
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	resp.Body.Close()
	if readErr != nil {
		return readErr
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("Beszel API GET %s: HTTP %d: %s", path, resp.StatusCode, truncate(body, 256))
	}
	if err := json.Unmarshal(body, target); err != nil {
		return fmt.Errorf("Beszel API GET %s: invalid JSON: %w", path, err)
	}
	return nil
}

func (c *Client) ensureAuth(ctx context.Context) error {
	now := c.currentTime()
	c.mu.Lock()
	if c.hasUsableTokenLocked(now) {
		c.mu.Unlock()
		return nil
	}
	c.token = ""
	c.tokenRole = ""
	c.tokenFetchedAt = time.Time{}
	c.tokenExpiresAt = time.Time{}
	c.mu.Unlock()

	payload, _ := json.Marshal(map[string]string{"identity": c.user, "password": c.password})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/api/collections/users/auth-with-password", bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("Beszel authentication: HTTP %d: %s", resp.StatusCode, truncate(body, 256))
	}
	var auth struct {
		Token  string `json:"token"`
		Record struct {
			Role string `json:"role"`
		} `json:"record"`
	}
	if err := json.Unmarshal(body, &auth); err != nil || auth.Token == "" {
		return errors.New("Beszel authentication response has no token")
	}
	fetchedAt := c.currentTime()
	expiresAt, _ := parseJWTExpiry(auth.Token)
	role := normalizeRole(auth.Record.Role)
	c.mu.Lock()
	c.token = auth.Token
	c.tokenRole = role
	c.tokenFetchedAt = fetchedAt
	c.tokenExpiresAt = expiresAt
	c.mu.Unlock()
	return nil
}

func parseJWTExpiry(token string) (time.Time, bool) {
	parts := strings.Split(strings.TrimSpace(token), ".")
	if len(parts) != 3 {
		return time.Time{}, false
	}
	decoded, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return time.Time{}, false
	}
	var claims struct {
		Exp json.Number `json:"exp"`
	}
	dec := json.NewDecoder(bytes.NewReader(decoded))
	dec.UseNumber()
	if err := dec.Decode(&claims); err != nil || claims.Exp == "" {
		return time.Time{}, false
	}
	if sec, err := claims.Exp.Int64(); err == nil && sec > 0 {
		return time.Unix(sec, 0).UTC(), true
	}
	if secFloat, err := claims.Exp.Float64(); err == nil && secFloat > 0 && !math.IsNaN(secFloat) && !math.IsInf(secFloat, 0) {
		return time.Unix(int64(secFloat), 0).UTC(), true
	}
	return time.Time{}, false
}

func decodeRawObject(raw json.RawMessage, target any) error {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return errors.New("empty stats")
	}
	if trimmed[0] == '"' {
		var encoded string
		if err := json.Unmarshal(trimmed, &encoded); err != nil {
			return err
		}
		return json.Unmarshal([]byte(encoded), target)
	}
	return json.Unmarshal(trimmed, target)
}

func uintField(info map[string]any, key string) (uint64, error) {
	value, ok := info[key]
	if !ok {
		return 0, errors.New("missing " + key)
	}
	switch n := value.(type) {
	case float64:
		if n < 0 || math.IsNaN(n) || math.IsInf(n, 0) || n > float64(math.MaxUint64) {
			return 0, errors.New("invalid non-negative number")
		}
		return uint64(n), nil
	case json.Number:
		if v, err := strconv.ParseUint(string(n), 10, 64); err == nil {
			return v, nil
		}
		f, err := n.Float64()
		if err != nil || f < 0 || math.IsNaN(f) || math.IsInf(f, 0) {
			return 0, errors.New("invalid non-negative number")
		}
		return uint64(f), nil
	case uint64:
		return n, nil
	default:
		return 0, fmt.Errorf("unexpected type %T", value)
	}
}

func truncate(data []byte, max int) string {
	s := string(data)
	if len(s) > max {
		return s[:max]
	}
	return s
}
