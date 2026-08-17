package exchange

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/antengye/beszel-asset/internal/store"
)

const (
	DefaultEndpoint = "https://api.frankfurter.dev/v2/rates?base=CNY&quotes=USD,EUR&providers=ECB"
	Provider        = "Frankfurter ECB"
	BaseCurrency    = "CNY"
	ShanghaiOffset  = 8 * time.Hour
)

var fallbackRates = map[string]float64{
	"CNY": 1,
	"USD": 7.2,
	"EUR": 8.3,
}

type Snapshot struct {
	Rates        map[string]float64 `json:"rates"`
	BaseCurrency string             `json:"base_currency"`
	Provider     string             `json:"provider"`
	Status       string             `json:"status"`
}

type Service struct {
	db       *sql.DB
	http     *http.Client
	endpoint string
	now      func() time.Time

	mu sync.Mutex
}

type apiRate struct {
	Date  string  `json:"date"`
	Base  string  `json:"base"`
	Quote string  `json:"quote"`
	Rate  float64 `json:"rate"`
}

func New(db *sql.DB, httpClient *http.Client, endpoint string) *Service {
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 10 * time.Second}
	}
	if strings.TrimSpace(endpoint) == "" {
		endpoint = DefaultEndpoint
	}
	return &Service{db: db, http: httpClient, endpoint: endpoint, now: time.Now}
}

// RefreshIfStale refreshes at most once per Shanghai calendar day. A failed
// refresh is recorded as an attempt so repeated page loads do not hammer the
// public provider. The last valid cache, or the built-in approximation, is
// always returned when the provider cannot be reached.
func (s *Service) RefreshIfStale(ctx context.Context) (Snapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.now().UTC()
	cache, cacheErr := store.GetExchangeRateCache(ctx, s.db)
	if cacheErr != nil && !errors.Is(cacheErr, sql.ErrNoRows) {
		return fallbackSnapshot("fallback"), cacheErr
	}

	if cacheErr == nil {
		if sameShanghaiDate(cache.FetchedAt, now) {
			if snapshot, ok := snapshotFromCache(cache, "cached"); ok {
				return snapshot, nil
			}
		}
		if sameShanghaiDate(cache.AttemptedAt, now) {
			if snapshot, ok := snapshotFromCache(cache, statusForFailedCache(cache)); ok {
				return snapshot, nil
			}
		}
	}

	rates, sourceDate, fetchErr := s.fetch(ctx)
	if fetchErr != nil {
		attemptedAt := now.Format(time.RFC3339Nano)
		if cacheErr == nil {
			cache.AttemptedAt = attemptedAt
			cache.LastError = shortError(fetchErr)
			_ = store.UpsertExchangeRateCache(ctx, s.db, cache)
			if snapshot, ok := snapshotFromCache(cache, "stale"); ok {
				return snapshot, fetchErr
			}
		}

		fallback := fallbackRatesJSON()
		_ = store.UpsertExchangeRateCache(ctx, s.db, store.ExchangeRateCache{
			BaseCurrency: BaseCurrency,
			RatesJSON:    fallback,
			AttemptedAt:  attemptedAt,
			LastError:    shortError(fetchErr),
			Provider:     "fallback",
		})
		return fallbackSnapshot("fallback"), fetchErr
	}

	ratesJSON, err := json.Marshal(rates)
	if err != nil {
		return fallbackSnapshot("fallback"), err
	}
	updated := store.ExchangeRateCache{
		BaseCurrency: BaseCurrency,
		RatesJSON:    string(ratesJSON),
		SourceDate:   sourceDate,
		FetchedAt:    now.Format(time.RFC3339Nano),
		AttemptedAt:  now.Format(time.RFC3339Nano),
		Provider:     Provider,
	}
	if err := store.UpsertExchangeRateCache(ctx, s.db, updated); err != nil {
		return Snapshot{Rates: cloneRates(rates), BaseCurrency: BaseCurrency, Provider: Provider, Status: "live"}, err
	}
	return Snapshot{Rates: cloneRates(rates), BaseCurrency: BaseCurrency, Provider: Provider, Status: "live"}, nil
}

func (s *Service) fetch(ctx context.Context) (map[string]float64, string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.endpoint, nil)
	if err != nil {
		return nil, "", err
	}
	req.Header.Set("Accept", "application/json")
	resp, err := s.http.Do(req)
	if err != nil {
		return nil, "", err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, "", err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, "", fmt.Errorf("exchange provider returned HTTP %d", resp.StatusCode)
	}
	var items []apiRate
	if err := json.Unmarshal(body, &items); err != nil {
		return nil, "", fmt.Errorf("decode exchange provider response: %w", err)
	}

	rates := map[string]float64{"CNY": 1}
	sourceDate := ""
	for _, item := range items {
		if item.Base != BaseCurrency || (item.Quote != "USD" && item.Quote != "EUR") {
			continue
		}
		if item.Rate <= 0 || math.IsNaN(item.Rate) || math.IsInf(item.Rate, 0) {
			return nil, "", fmt.Errorf("invalid %s exchange rate", item.Quote)
		}
		rates[item.Quote] = 1 / item.Rate
		if sourceDate == "" {
			sourceDate = item.Date
		}
	}
	if sourceDate == "" || rates["USD"] <= 0 || rates["EUR"] <= 0 {
		return nil, "", errors.New("exchange provider response is missing USD or EUR")
	}
	return rates, sourceDate, nil
}

func snapshotFromCache(cache store.ExchangeRateCache, status string) (Snapshot, bool) {
	var rates map[string]float64
	if err := json.Unmarshal([]byte(cache.RatesJSON), &rates); err != nil {
		return Snapshot{}, false
	}
	if !validRates(rates) {
		return Snapshot{}, false
	}
	provider := cache.Provider
	if provider == "" {
		provider = Provider
	}
	return Snapshot{Rates: cloneRates(rates), BaseCurrency: BaseCurrency, Provider: provider, Status: status}, true
}

func fallbackSnapshot(status string) Snapshot {
	return Snapshot{Rates: cloneRates(fallbackRates), BaseCurrency: BaseCurrency, Provider: "fallback", Status: status}
}

func fallbackRatesJSON() string {
	data, _ := json.Marshal(fallbackRates)
	return string(data)
}

func validRates(rates map[string]float64) bool {
	if rates == nil {
		return false
	}
	for _, currency := range []string{"CNY", "USD", "EUR"} {
		value, ok := rates[currency]
		if !ok || value <= 0 || math.IsNaN(value) || math.IsInf(value, 0) {
			return false
		}
	}
	return true
}

func cloneRates(rates map[string]float64) map[string]float64 {
	copy := make(map[string]float64, len(rates))
	for currency, rate := range rates {
		copy[currency] = rate
	}
	return copy
}

func statusForFailedCache(cache store.ExchangeRateCache) string {
	if cache.FetchedAt != "" {
		return "stale"
	}
	return "fallback"
}

func sameShanghaiDate(value string, now time.Time) bool {
	if strings.TrimSpace(value) == "" {
		return false
	}
	parsed, err := time.Parse(time.RFC3339Nano, value)
	if err != nil {
		return false
	}
	location := time.FixedZone("Asia/Shanghai", int(ShanghaiOffset/time.Second))
	return parsed.In(location).Format("2006-01-02") == now.In(location).Format("2006-01-02")
}

func shortError(err error) string {
	if err == nil {
		return ""
	}
	value := strings.TrimSpace(err.Error())
	if len(value) > 256 {
		return value[:256]
	}
	return value
}
