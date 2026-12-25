package httpapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"flowmusic2api/internal/config"
	"flowmusic2api/internal/service"
	"flowmusic2api/internal/storage"
	"flowmusic2api/internal/store"
)

func BenchmarkAPIKeyAuthAndGetModelParallel(b *testing.B) {
	ctx := context.Background()
	dir := b.TempDir()
	cfg := config.Config{
		AppName:              "FlowMusic2API Bench",
		DataDir:              dir,
		CacheDir:             filepath.Join(dir, "tmp"),
		DatabaseDriver:       "sqlite",
		DatabaseURL:          filepath.Join(dir, "bench.db"),
		DefaultAdminUser:     "admin",
		DefaultAdminPassword: "admin",
		DefaultAPIKey:        "bench-api-key",
		AdminJWTSecret:       "bench-secret",
		TokenRefreshLead:     time.Minute,
		TokenRefreshInterval: time.Hour,
		GenerationTimeout:    time.Minute,
	}
	db, err := store.New(ctx, cfg)
	if err != nil {
		b.Fatalf("store.New() err=%v", err)
	}
	b.Cleanup(func() { _ = db.Close() })
	if err := db.Migrate(ctx); err != nil {
		b.Fatalf("Migrate() err=%v", err)
	}
	if err := db.EnsureDefaults(ctx); err != nil {
		b.Fatalf("EnsureDefaults() err=%v", err)
	}
	flow := service.NewFlowMusicClient(cfg)
	accounts := service.NewAccountService(cfg, db, flow)
	cache := storage.NewCache(cfg, db, service.NewHTTPClient(cfg, ""))
	gen := service.NewGenerationService(cfg, db, accounts, flow, cache)
	handler := New(cfg, db, flow, accounts, gen).Handler()

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			req := httptest.NewRequest(http.MethodGet, "/v1/models/lyria", nil)
			req.Header.Set("Authorization", "Bearer bench-api-key")
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				b.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
			}
		}
	})
}

func newBenchHandler(b *testing.B) http.Handler {
	b.Helper()
	ctx := context.Background()
	dir := b.TempDir()
	cfg := config.Config{
		AppName:              "FlowMusic2API Bench",
		DataDir:              dir,
		CacheDir:             filepath.Join(dir, "tmp"),
		DatabaseDriver:       "sqlite",
		DatabaseURL:          filepath.Join(dir, "bench.db"),
		DefaultAdminUser:     "admin",
		DefaultAdminPassword: "admin",
		DefaultAPIKey:        "bench-api-key",
		AdminJWTSecret:       "bench-secret",
		TokenRefreshLead:     time.Minute,
		TokenRefreshInterval: time.Hour,
		GenerationTimeout:    time.Minute,
	}
	db, err := store.New(ctx, cfg)
	if err != nil {
		b.Fatalf("store.New() err=%v", err)
	}
	b.Cleanup(func() { _ = db.Close() })
	if err := db.Migrate(ctx); err != nil {
		b.Fatalf("Migrate() err=%v", err)
	}
	if err := db.EnsureDefaults(ctx); err != nil {
		b.Fatalf("EnsureDefaults() err=%v", err)
	}
	flow := service.NewFlowMusicClient(cfg)
	accounts := service.NewAccountService(cfg, db, flow)
	cache := storage.NewCache(cfg, db, service.NewHTTPClient(cfg, ""))
	gen := service.NewGenerationService(cfg, db, accounts, flow, cache)
	return New(cfg, db, flow, accounts, gen).Handler()
}

func BenchmarkHealthParallel(b *testing.B) {
	handler := newBenchHandler(b)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			req := httptest.NewRequest(http.MethodGet, "/health", nil)
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				b.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
			}
		}
	})
}

func BenchmarkDiscoveryEndpoints(b *testing.B) {
	handler := newBenchHandler(b)
	for _, path := range []string{"/llms.txt", "/.well-known/agent.json", "/v1/models"} {
		b.Run(path, func(b *testing.B) {
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					req := httptest.NewRequest(http.MethodGet, path, nil)
					rec := httptest.NewRecorder()
					handler.ServeHTTP(rec, req)
					if rec.Code != http.StatusOK {
						b.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
					}
				}
			})
		})
	}
}
