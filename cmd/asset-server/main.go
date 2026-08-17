package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/antengye/beszel-asset/internal/beszel"
	"github.com/antengye/beszel-asset/internal/collector"
	"github.com/antengye/beszel-asset/internal/exchange"
	"github.com/antengye/beszel-asset/internal/httpapi"
	"github.com/antengye/beszel-asset/internal/store"
)

func main() {
	var (
		listen                  = flag.String("listen", envOr("ASSET_LISTEN", "127.0.0.1:8091"), "HTTP listen address")
		dbPath                  = flag.String("db", envOr("ASSET_DATABASE", "./data/asset.db"), "SQLite database path")
		beszelURL               = flag.String("beszel-url", os.Getenv("BESZEL_URL"), "Beszel Hub URL; empty disables collector")
		beszelUser              = flag.String("beszel-user", os.Getenv("BESZEL_USER"), "Beszel readonly user")
		passwordFile            = flag.String("beszel-password-file", os.Getenv("BESZEL_PASSWORD_FILE"), "file containing Beszel readonly password")
		writeUsers              = flag.String("write-users", os.Getenv("ASSET_WRITE_USERS"), "comma-separated Beszel emails allowed to edit Asset")
		interval                = flag.Duration("collect-interval", durationEnv("ASSET_COLLECT_INTERVAL", 5*time.Minute), "collector interval")
		allowUnauthenticatedDev = flag.Bool("allow-unauthenticated-dev", boolEnv("ASSET_ALLOW_UNAUTHENTICATED_DEV"), "allow unauthenticated local development mode")
	)
	flag.Parse()

	if *beszelURL == "" && !*allowUnauthenticatedDev {
		fatal("BESZEL_URL is required; use ASSET_ALLOW_UNAUTHENTICATED_DEV only for local development", errors.New("authentication is not configured"))
	}
	if *beszelURL == "" && !isLoopbackListen(*listen) {
		fatal("unauthenticated development mode must listen on loopback", errors.New("refusing non-loopback listener without Beszel authentication"))
	}

	if err := os.MkdirAll(filepath.Dir(*dbPath), 0o750); err != nil {
		fatal("create database directory", err)
	}
	db, err := store.Open(*dbPath)
	if err != nil {
		fatal("open database", err)
	}
	defer db.Close()

	logger := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	api := httpapi.New(db, "")
	api.SetAllowUnauthenticatedDev(*allowUnauthenticatedDev && *beszelURL == "")
	api.SetWriteUsers(splitCSV(*writeUsers))
	api.SetExchangeRates(exchange.New(db, nil, os.Getenv("ASSET_FX_URL")))

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if *beszelURL != "" {
		password, err := readSecret(*passwordFile)
		if err != nil {
			fatal("read Beszel password", err)
		}
		client := beszel.NewClient(*beszelURL, *beszelUser, password, nil)
		api.SetAuthenticator(client)
		api.SetUserSystemLister(client)
		c := collector.New(db, client, logger)
		api.SetCollector(c)
		go c.Run(ctx, *interval)
		logger.Info("collector enabled", "interval", interval.String(), "beszel_url", *beszelURL)
	} else {
		logger.Warn("collector disabled; unauthenticated local development mode enabled")
	}

	server := httpapi.Server(*listen, api.Handler())
	go func() {
		logger.Info("asset server listening", "address", *listen)
		if err := server.ListenAndServe(); err != nil {
			logger.Error("http server stopped", "error", err)
			stop()
		}
	}()
	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = server.Shutdown(shutdownCtx)
}

func envOr(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func durationEnv(key string, fallback time.Duration) time.Duration {
	if value := os.Getenv(key); value != "" {
		if parsed, err := time.ParseDuration(value); err == nil {
			return parsed
		}
	}
	return fallback
}

func boolEnv(key string) bool {
	value, err := strconv.ParseBool(strings.TrimSpace(os.Getenv(key)))
	return err == nil && value
}

func isLoopbackListen(address string) bool {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return false
	}
	host = strings.Trim(host, "[]")
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func splitCSV(value string) []string {
	if strings.TrimSpace(value) == "" {
		return nil
	}
	return strings.Split(value, ",")
}

func readSecret(path string) (string, error) {
	if path == "" {
		return "", nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	return string(trimSpace(data)), nil
}

func trimSpace(data []byte) []byte {
	start, end := 0, len(data)
	for start < end && (data[start] == ' ' || data[start] == '\n' || data[start] == '\r' || data[start] == '\t') {
		start++
	}
	for end > start && (data[end-1] == ' ' || data[end-1] == '\n' || data[end-1] == '\r' || data[end-1] == '\t') {
		end--
	}
	return data[start:end]
}

func fatal(message string, err error) {
	slog.Error(message, "error", err)
	os.Exit(1)
}
