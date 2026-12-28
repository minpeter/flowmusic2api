package storage

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"flowmusic2api/internal/config"
	"flowmusic2api/internal/domain"
	"flowmusic2api/internal/store"
)

func TestCacheSSRFBlocksInitialURLAndCGNAT(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	cfg := config.Config{
		DataDir:         dir,
		CacheDir:        filepath.Join(dir, "tmp"),
		DatabaseDriver:  "sqlite",
		DatabaseURL:     filepath.Join(dir, "ssrf.db"),
		UpstreamTimeout: 2 * time.Second,
	}
	db, err := store.New(ctx, cfg)
	if err != nil {
		t.Fatalf("store.New() error = %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.Migrate(ctx); err != nil {
		t.Fatalf("Migrate() error = %v", err)
	}
	if err := db.EnsureDefaults(ctx); err != nil {
		t.Fatalf("EnsureDefaults() error = %v", err)
	}
	if err := db.UpdateCacheConfig(ctx, domain.CacheConfig{
		Enabled:     true,
		StorageMode: "local",
	}); err != nil {
		t.Fatalf("UpdateCacheConfig() error = %v", err)
	}

	// Default production Cache (NO AllowLoopbackForTesting).
	cache := NewCache(cfg, db, nil)
	t.Cleanup(cache.CloseIdleConnections)

	blockedURLs := []string{
		"http://127.0.0.1:8080/song.mp3",
		"http://[::1]:8080/song.mp3",
		"http://localhost/song.mp3",
		"http://169.254.169.254/latest/meta-data/",
		"http://10.0.0.1/internal.mp3",
		"http://172.16.0.5/internal.mp3",
		"http://192.168.1.10/internal.mp3",
		"http://100.64.0.1/tailscale.mp3",
		"http://100.127.255.254/cgnat.mp3",
		"https://flowmusic.minpeter.internal/secret.mp3",
		"file:///etc/passwd",
		"https://user:pass@cdn.example.com/song.mp3",
	}
	for _, raw := range blockedURLs {
		if _, err := cache.CacheURL(ctx, raw); err == nil {
			t.Fatalf("CacheURL(%q) unexpectedly succeeded; want SSRF rejection", raw)
		}
	}
}

func TestSafeDialContextRefusesBlockedIPs(t *testing.T) {
	dial := makeSafeDialContext(func() bool { return false })
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	for _, addr := range []string{
		"127.0.0.1:80",
		"[::1]:80",
		"10.10.10.2:443",
		"169.254.169.254:80",
		"100.64.0.1:443",
		"[fe80::1]:80",
		"0.0.0.0:80",
		"224.0.0.1:80",
	} {
		conn, err := dial(ctx, "tcp", addr)
		if conn != nil {
			_ = conn.Close()
		}
		if err == nil || !strings.Contains(err.Error(), "blocked") {
			t.Fatalf("safeDialContext(%q) err = %v, want blocked IP refusal", addr, err)
		}
	}
}

func TestCacheURLHeaderOnlyTimeoutAllowsSlowBodyAndEnforcesIdleTimeout(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	cfg := config.Config{
		DataDir:           dir,
		CacheDir:          filepath.Join(dir, "tmp"),
		DatabaseDriver:    "sqlite",
		DatabaseURL:       filepath.Join(dir, "slow-media.db"),
		UpstreamTimeout:   120 * time.Millisecond,
		StreamIdleTimeout: 350 * time.Millisecond,
	}
	db, err := store.New(ctx, cfg)
	if err != nil {
		t.Fatalf("store.New() error = %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.Migrate(ctx); err != nil {
		t.Fatalf("Migrate() error = %v", err)
	}
	if err := db.EnsureDefaults(ctx); err != nil {
		t.Fatalf("EnsureDefaults() error = %v", err)
	}
	if err := db.UpdateCacheConfig(ctx, domain.CacheConfig{
		Enabled:     true,
		StorageMode: "local",
		BaseURL:     "https://cdn.example.test",
	}); err != nil {
		t.Fatalf("UpdateCacheConfig() error = %v", err)
	}

	media := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "audio/mpeg")
		w.WriteHeader(http.StatusOK)
		flusher, _ := w.(http.Flusher)
		switch r.URL.Path {
		case "/slow-steady.mp3":
			// Headers sent immediately; body takes ~280ms (> UpstreamTimeout 120ms)
			// in 40ms chunks (< StreamIdleTimeout 350ms). Must succeed!
			for i := 0; i < 7; i++ {
				_, _ = w.Write([]byte("chunk-data-"))
				if flusher != nil {
					flusher.Flush()
				}
				time.Sleep(40 * time.Millisecond)
			}
		case "/stalled.mp3":
			_, _ = w.Write([]byte("partial"))
			if flusher != nil {
				flusher.Flush()
			}
			select {
			case <-r.Context().Done():
			case <-time.After(2 * time.Second):
			}
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(media.Close)

	cache := NewCache(cfg, db, &http.Client{Timeout: 50 * time.Millisecond})
	cache.AllowLoopbackForTesting()
	t.Cleanup(cache.CloseIdleConnections)

	ref, err := cache.CacheURL(ctx, media.URL+"/slow-steady.mp3")
	if err != nil {
		t.Fatalf("slow steady body exceeding UpstreamTimeout should succeed, got err = %v", err)
	}
	if ref.Size != int64(7*len("chunk-data-")) {
		t.Fatalf("cached size = %d, want %d", ref.Size, 7*len("chunk-data-"))
	}

	if _, err := cache.CacheURL(ctx, media.URL+"/stalled.mp3"); err == nil {
		t.Fatalf("stalled media body should fail on idle read timeout, got nil")
	}
}
