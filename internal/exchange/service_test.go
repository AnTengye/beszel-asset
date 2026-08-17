package exchange

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/antengye/beszel-asset/internal/store"
)

func TestRefreshIfStaleCachesOncePerShanghaiDay(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode([]map[string]any{
			{"date": "2026-08-13", "base": "CNY", "quote": "USD", "rate": 0.14},
			{"date": "2026-08-13", "base": "CNY", "quote": "EUR", "rate": 0.125},
		})
	}))
	defer server.Close()

	db, err := store.Open(filepath.Join(t.TempDir(), "asset.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	service := New(db, server.Client(), server.URL)
	now := time.Date(2026, 8, 13, 17, 0, 0, 0, time.FixedZone("CST", 8*60*60))
	service.now = func() time.Time { return now }

	first, err := service.RefreshIfStale(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if first.Status != "live" || math.Abs(first.Rates["USD"]-1/0.14) > 1e-12 || math.Abs(first.Rates["EUR"]-1/0.125) > 1e-12 {
		t.Fatalf("first snapshot=%+v", first)
	}
	second, err := service.RefreshIfStale(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if second.Status != "cached" {
		t.Fatalf("second status=%q, want cached", second.Status)
	}
	if got := requests.Load(); got != 1 {
		t.Fatalf("same-day provider requests=%d, want 1", got)
	}

	now = time.Date(2026, 8, 14, 9, 0, 0, 0, time.FixedZone("CST", 8*60*60))
	third, err := service.RefreshIfStale(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if third.Status != "live" || requests.Load() != 2 {
		t.Fatalf("next-day snapshot=%+v requests=%d", third, requests.Load())
	}
}

func TestRefreshIfStaleFallsBackAfterProviderFailure(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		http.Error(w, "unavailable", http.StatusBadGateway)
	}))
	defer server.Close()

	db, err := store.Open(filepath.Join(t.TempDir(), "asset.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	service := New(db, server.Client(), server.URL)
	service.now = func() time.Time {
		return time.Date(2026, 8, 13, 17, 0, 0, 0, time.FixedZone("CST", 8*60*60))
	}

	first, err := service.RefreshIfStale(context.Background())
	if err == nil || first.Status != "fallback" || first.Rates["USD"] != fallbackRates["USD"] {
		t.Fatalf("failure snapshot=%+v err=%v", first, err)
	}
	second, err := service.RefreshIfStale(context.Background())
	if err != nil || second.Status != "fallback" || requests.Load() != 1 {
		t.Fatalf("same-day fallback snapshot=%+v err=%v requests=%d", second, err, requests.Load())
	}
}
