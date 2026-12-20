package storage

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"flowmusic2api/internal/config"
	"flowmusic2api/internal/domain"
	"flowmusic2api/internal/store"
)

func newStorageHardeningEnv(t *testing.T, strictProxy bool) (*store.Store, *Cache, config.Config) {
	t.Helper()
	dir := t.TempDir()
	cfg := config.Config{
		DataDir:              dir,
		CacheDir:             filepath.Join(dir, "tmp"),
		DatabaseDriver:       "sqlite",
		DatabaseURL:          filepath.Join(dir, "flowmusic2api.db"),
		StrictProxy:          strictProxy,
		UpstreamTimeout:      2 * time.Second,
		DefaultAdminUser:     "admin",
		DefaultAdminPassword: "admin",
		DefaultAPIKey:        "test-api-key",
	}
	ctx := context.Background()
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
	cache := NewCache(cfg, db, &http.Client{Timeout: 2 * time.Second})
	return db, cache, cfg
}

func TestCacheStrictProxyFailClosedAndCredentialRedaction(t *testing.T) {
	ctx := context.Background()
	db, cache, _ := newStorageHardeningEnv(t, true)
	if err := db.UpdateCacheConfig(ctx, domain.CacheConfig{
		Enabled:     true,
		Timeout:     3600,
		StorageMode: "local",
	}); err != nil {
		t.Fatalf("UpdateCacheConfig() error = %v", err)
	}

	mediaHit := false
	mediaServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mediaHit = true
		_, _ = w.Write([]byte("audio"))
	}))
	t.Cleanup(mediaServer.Close)

	// Empty proxy must fail closed in StrictProxy mode (never hit origin directly).
	if _, err := cache.CacheURLWithProxy(ctx, mediaServer.URL+"/song.mp3", ""); err == nil || !strings.Contains(err.Error(), "strict proxy mode") {
		t.Fatalf("CacheURLWithProxy(empty) error = %v, want strict proxy error", err)
	}
	if mediaHit {
		t.Fatalf("strict proxy mode leaked direct media request to origin")
	}

	// Malformed proxy with credentials must fail closed AND redact userinfo.
	_, err := cache.CacheURLWithProxy(ctx, mediaServer.URL+"/song.mp3", "http://alice:supersecret@:badport")
	if err == nil {
		t.Fatalf("expected error for malformed proxy URL")
	}
	if strings.Contains(err.Error(), "supersecret") {
		t.Fatalf("proxy error leaked credential: %v", err)
	}

	// s3Transport must fail closed with cacheErrorRoundTripper, never falling back to http.DefaultTransport.
	tr := cache.s3Transport(ctx)
	req, _ := http.NewRequest(http.MethodGet, "https://example.invalid/test", nil)
	if _, rtErr := tr.RoundTrip(req); rtErr == nil || !strings.Contains(rtErr.Error(), "strict proxy mode") {
		t.Fatalf("s3Transport(empty) RoundTrip error = %v, want strict proxy error", rtErr)
	}
}

func TestCacheRedirectBlocksSSRF(t *testing.T) {
	// Test CheckRedirect directly on newHTTPClient.
	client := newHTTPClient(config.Config{UpstreamTimeout: time.Second}, nil)
	if client.CheckRedirect == nil {
		t.Fatalf("expected CheckRedirect guard on cache HTTP client")
	}

	originReq, _ := http.NewRequest(http.MethodGet, "https://cdn.flowmusic.app/song.mp3", nil)
	for _, target := range []string{
		"http://169.254.169.254/latest/meta-data/",
		"http://127.0.0.1:8080/admin",
		"http://[::1]/secret",
		"file:///etc/passwd",
	} {
		req, err := http.NewRequest(http.MethodGet, target, nil)
		if err != nil {
			t.Fatalf("NewRequest(%q) error = %v", target, err)
		}
		if err := client.CheckRedirect(req, []*http.Request{originReq}); err == nil {
			t.Fatalf("CheckRedirect allowed SSRF target %q", target)
		}
	}
}

func TestCacheExtensionAllowlistAndDisabledCacheBytes(t *testing.T) {
	// Dangerous executable/markup extensions must be neutralized to .bin.
	for _, tc := range []struct {
		rawURL      string
		contentType string
		want        string
	}{
		{"https://cdn.example.com/evil.html", "text/html", ".bin"},
		{"https://cdn.example.com/evil.svg", "image/svg+xml", ".bin"},
		{"https://cdn.example.com/evil.js", "application/javascript", ".bin"},
		{"https://cdn.example.com/evil.xhtml", "application/xhtml+xml", ".bin"},
		{"https://cdn.example.com/song.mp3", "audio/mpeg", ".mp3"},
		{"https://cdn.example.com/stem.m4a", "audio/mp4", ".m4a"},
		{"https://cdn.example.com/cover.png", "image/png", ".png"},
	} {
		if got := extensionFromURL(tc.rawURL, tc.contentType); got != tc.want {
			t.Fatalf("extensionFromURL(%q, %q) = %q, want %q", tc.rawURL, tc.contentType, got, tc.want)
		}
	}

	// CacheBytes must return error and leave CacheDir empty when cache is disabled.
	ctx := context.Background()
	db, cache, cfg := newStorageHardeningEnv(t, false)
	if err := db.UpdateCacheConfig(ctx, domain.CacheConfig{
		Enabled:     false,
		Timeout:     3600,
		StorageMode: "local",
	}); err != nil {
		t.Fatalf("UpdateCacheConfig() error = %v", err)
	}
	if _, err := cache.CacheBytes(ctx, "stem.m4a", ".m4a", "audio/mp4", []byte("fake-m4a")); err == nil {
		t.Fatalf("CacheBytes() expected error when cache is disabled")
	}
	entries, err := os.ReadDir(cfg.CacheDir)
	if err == nil && len(entries) > 0 {
		t.Fatalf("CacheBytes() leaked files into CacheDir when disabled: %d entries", len(entries))
	}
}
