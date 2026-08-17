package beszel

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/antengye/beszel-asset/internal/ledger"
)

type Client struct {
	baseURL  string
	user     string
	password string
	http     *http.Client
	mu       sync.Mutex
	token    string
}

// AuthenticatedUser is the small subset of a Beszel user record needed by the
// Asset API. The browser can reuse Beszel's same-origin PocketBase token, so
// Asset does not need a second login or a browser-visible admin secret.
type AuthenticatedUser struct {
	ID    string `json:"id"`
	Email string `json:"email"`
	Role  string `json:"role"`
}

type System struct {
	ID      string         `json:"id"`
	Name    string         `json:"name"`
	Status  string         `json:"status"`
	Info    map[string]any `json:"info"`
	Updated string         `json:"updated"`
}

type systemList struct {
	Items []System `json:"items"`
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
	return &Client{baseURL: strings.TrimRight(baseURL, "/"), user: user, password: password, http: httpClient}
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
		Record AuthenticatedUser `json:"record"`
	}
	if err := json.Unmarshal(body, &result); err != nil {
		return AuthenticatedUser{}, fmt.Errorf("Beszel token validation: invalid JSON: %w", err)
	}
	if result.Record.ID == "" || result.Record.Email == "" {
		return AuthenticatedUser{}, errors.New("Beszel token validation: response has no user record")
	}
	return result.Record, nil
}

func (c *Client) ListSystems(ctx context.Context) ([]System, error) {
	var result systemList
	err := c.getJSON(ctx, "/api/collections/systems/records?perPage=200&fields=id%2Cname%2Cstatus%2Cinfo%2Cupdated", &result)
	return result.Items, err
}

// ListSystemsWithToken reads systems with the caller's already authenticated
// Beszel session. It is used by the Asset import action so a newly added
// system does not have to wait for the background reader account's access
// list to be updated first.
func (c *Client) ListSystemsWithToken(ctx context.Context, token string) ([]System, error) {
	var result systemList
	err := c.getJSONWithAuthorization(ctx, "/api/collections/systems/records?perPage=200&fields=id%2Cname%2Cstatus%2Cinfo%2Cupdated", token, &result)
	return result.Items, err
}

func (c *Client) Sample(ctx context.Context, systemID, iface string) (ledger.Sample, error) {
	systems, err := c.ListSystems(ctx)
	if err != nil {
		return ledger.Sample{}, err
	}
	var system *System
	for i := range systems {
		if systems[i].ID == systemID {
			system = &systems[i]
			break
		}
	}
	if system == nil {
		return ledger.Sample{}, fmt.Errorf("Beszel system %q not found or not visible to reader", systemID)
	}
	filter := url.QueryEscape(fmt.Sprintf(`system="%s" && type="1m"`, systemID))
	var records statsList
	err = c.getJSON(ctx, "/api/collections/system_stats/records?perPage=1&sort=-created&filter="+filter+"&fields=id%2Csystem%2Ctype%2Cstats%2Ccreated", &records)
	if err != nil {
		return ledger.Sample{}, err
	}
	if len(records.Items) == 0 {
		return ledger.Sample{}, fmt.Errorf("no 1m stats for Beszel system %q", systemID)
	}
	record := records.Items[0]
	if record.Type != "1m" || record.System != systemID {
		return ledger.Sample{}, errors.New("Beszel stats contract mismatch")
	}
	var stats struct {
		NetworkInterfaces map[string][]uint64 `json:"ni"`
	}
	if err := decodeRawObject(record.Stats, &stats); err != nil {
		return ledger.Sample{}, fmt.Errorf("decode Beszel stats: %w", err)
	}
	values, ok := stats.NetworkInterfaces[iface]
	if !ok {
		return ledger.Sample{}, fmt.Errorf("interface %q missing from Beszel system %q", iface, systemID)
	}
	if len(values) != 4 {
		return ledger.Sample{}, fmt.Errorf("interface %q has %d counters; expected 4", iface, len(values))
	}
	uptime, err := uintField(system.Info, "u")
	if err != nil {
		return ledger.Sample{}, fmt.Errorf("decode uptime: %w", err)
	}
	sampledAt, err := parseStatsTimestamp(record.Created)
	if err != nil {
		return ledger.Sample{}, fmt.Errorf("decode stats timestamp: %w", err)
	}
	return ledger.Sample{SourceRecordID: record.ID, SampledAt: sampledAt, UptimeSeconds: uptime, TxCounter: values[2], RxCounter: values[3]}, nil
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

func (c *Client) getJSON(ctx context.Context, path string, target any) error {
	for attempt := 0; attempt < 2; attempt++ {
		if err := c.ensureAuth(ctx); err != nil {
			return err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+path, nil)
		if err != nil {
			return err
		}
		c.mu.Lock()
		token := c.token
		c.mu.Unlock()
		req.Header.Set("Authorization", token)
		resp, err := c.http.Do(req)
		if err != nil {
			return err
		}
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
		resp.Body.Close()
		if readErr != nil {
			return readErr
		}
		if resp.StatusCode == http.StatusUnauthorized && attempt == 0 {
			c.mu.Lock()
			c.token = ""
			c.mu.Unlock()
			continue
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return fmt.Errorf("Beszel API GET %s: HTTP %d: %s", path, resp.StatusCode, truncate(body, 256))
		}
		if err := json.Unmarshal(body, target); err != nil {
			return fmt.Errorf("Beszel API GET %s: invalid JSON: %w", path, err)
		}
		return nil
	}
	return errors.New("Beszel authentication retry exhausted")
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
	c.mu.Lock()
	hasToken := c.token != ""
	c.mu.Unlock()
	if hasToken {
		return nil
	}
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
		Token string `json:"token"`
	}
	if err := json.Unmarshal(body, &auth); err != nil || auth.Token == "" {
		return errors.New("Beszel authentication response has no token")
	}
	c.mu.Lock()
	c.token = auth.Token
	c.mu.Unlock()
	return nil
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
		if n < 0 || n != float64(uint64(n)) {
			return 0, errors.New("not an integer")
		}
		return uint64(n), nil
	case json.Number:
		v, e := strconv.ParseUint(string(n), 10, 64)
		return v, e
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
