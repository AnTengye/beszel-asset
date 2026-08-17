package beszel

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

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
