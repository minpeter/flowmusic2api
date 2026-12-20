package service

import (
	"context"
	"encoding/base64"
	"encoding/json"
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

func newPerfTestEnv(t *testing.T, upstreamURL string) (*store.Store, *AccountService, *StudioService) {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	cfg := config.Config{
		DataDir:              dir,
		CacheDir:             filepath.Join(dir, "tmp"),
		DatabaseDriver:       "sqlite",
		DatabaseURL:          filepath.Join(dir, "perf.db"),
		FlowMusicBaseURL:     upstreamURL,
		UpstreamTimeout:      5 * time.Second,
		GenerationTimeout:    5 * time.Second,
		TokenRefreshLead:     time.Minute,
		TokenRefreshInterval: time.Hour,
		DefaultAdminUser:     "admin",
		DefaultAdminPassword: "admin",
		DefaultAPIKey:        "perf-key",
	}
	db, err := store.New(ctx, cfg)
	if err != nil {
		t.Fatalf("store.New() err=%v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.Migrate(ctx); err != nil {
		t.Fatalf("Migrate() err=%v", err)
	}
	if err := db.EnsureDefaults(ctx); err != nil {
		t.Fatalf("EnsureDefaults() err=%v", err)
	}
	client := NewFlowMusicClient(cfg)
	accounts := NewAccountService(cfg, db, client)
	gen := NewGenerationService(cfg, db, accounts, client, nil)
	studio := NewStudioService(cfg, db, accounts, client, nil, gen)
	return db, accounts, studio
}

func TestModerationForbiddenNoCooldown(t *testing.T) {
	modErr := &upstreamHTTPError{
		Operation:  "create playlist",
		StatusCode: http.StatusForbidden,
		Body:       `{"detail":"That text was flagged by moderation and cannot be used."}`,
	}
	if !IsModerationForbidden(modErr) {
		t.Fatalf("expected IsModerationForbidden=true for JSON moderation 403")
	}
	if isForbiddenFailure(modErr) {
		t.Fatalf("expected isForbiddenFailure=false for moderation 403 (must not cooldown account)")
	}

	cfErr := &upstreamHTTPError{
		Operation:  "create playlist",
		StatusCode: http.StatusForbidden,
		Body:       `<!DOCTYPE html><html><title>Just a moment...</title></html>`,
	}
	if IsModerationForbidden(cfErr) {
		t.Fatalf("expected IsModerationForbidden=false for Cloudflare HTML 403")
	}
	if !isForbiddenFailure(cfErr) {
		t.Fatalf("expected isForbiddenFailure=true for Cloudflare HTML 403")
	}

	// End-to-end through StudioService: moderation 403 must NOT set account cooldown.
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/__api/playlists" && r.Method == http.MethodPost {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"detail":"That text was flagged by moderation and cannot be used."}`))
			return
		}
		if r.URL.Path == "/__api/clips/auth-user" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"clips":[]}`))
			return
		}
		http.NotFound(w, r)
	}))
	t.Cleanup(upstream.Close)

	ctx := context.Background()
	db, accounts, studio := newPerfTestEnv(t, upstream.URL)
	accID, err := db.CreateAccount(ctx, domain.Account{
		Email:            "mod-test@example.test",
		ProtocolMode:     "bearer",
		FlowBearer:       "test-bearer-token",
		SubscriptionTier: "member",
	})
	if err != nil {
		t.Fatalf("CreateAccount err=%v", err)
	}

	_, err = studio.CreatePlaylist(ctx, "Test", "R3", "private")
	if err == nil || !IsModerationForbidden(err) {
		t.Fatalf("CreatePlaylist expected moderation error, got %v", err)
	}
	if until, active := accounts.CooldownUntil(accID); active {
		t.Fatalf("moderation 403 unexpectedly triggered account cooldown until %v", until)
	}
	// Immediate read must succeed without waiting.
	if _, err := studio.ListAccountClips(ctx, 1, 0, ""); err != nil {
		t.Fatalf("ListAccountClips immediately after moderation 403 failed: %v", err)
	}
}

func TestAcquireReadAccountDoesNotBlockOnFullGenerationPool(t *testing.T) {
	ctx := context.Background()
	db, accounts, _ := newPerfTestEnv(t, "http://127.0.0.1:1")
	accID, err := db.CreateAccount(ctx, domain.Account{
		Email:            "pool-test@example.test",
		ProtocolMode:     "bearer",
		FlowBearer:       "test-bearer-token",
		SubscriptionTier: "free", // TierMaxConcurrency("free") == 2
		Credits:          1000,
	})
	if err != nil {
		t.Fatalf("CreateAccount err=%v", err)
	}

	maxSlots := domain.TierMaxConcurrency("free")
	releases := make([]func(), 0, maxSlots)
	for i := 0; i < maxSlots; i++ {
		_, rel, err := accounts.AcquirePreferredLease(ctx, accID, nil, time.Minute, true)
		if err != nil {
			t.Fatalf("AcquirePreferredLease[%d] err=%v", i, err)
		}
		releases = append(releases, rel)
	}
	defer func() {
		for _, r := range releases {
			r()
		}
	}()

	// AcquireReadAccount must succeed immediately even when all generation slots are full.
	readCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	acc, err := accounts.AcquireReadAccount(readCtx, accID, nil)
	if err != nil || acc == nil || acc.ID != accID {
		t.Fatalf("AcquireReadAccount failed when generation slots full: acc=%v err=%v", acc, err)
	}

	// Meanwhile another generation lease MUST block until context timeout.
	genCtx, genCancel := context.WithTimeout(ctx, 60*time.Millisecond)
	defer genCancel()
	if _, _, err := accounts.AcquirePreferredLease(genCtx, accID, nil, time.Minute, true); err == nil {
		t.Fatalf("expected generation lease to block when pool is saturated")
	}
}

func TestGenerationOutputOmitsRawEventsInJSON(t *testing.T) {
	out := GenerationOutput{
		ConversationID: "conv-1",
		JobID:          "job-1",
		ClipIDs:        []string{"clip-1"},
		RawEvents:      []string{`{"delta":"hello"}`, `{"delta":" world"}`},
	}
	raw, err := json.Marshal(out)
	if err != nil {
		t.Fatalf("json.Marshal err=%v", err)
	}
	if strings.Contains(string(raw), "raw_events") {
		t.Fatalf("expected raw_events to be omitted from JSON, got: %s", string(raw))
	}
}

func TestSanitizeOutboundCookieCached(t *testing.T) {
	session, _ := json.Marshal(map[string]any{
		"access_token":           "keep-access-jwt",
		"refresh_token":          "secret-refresh-token",
		"provider_refresh_token": "secret-provider-refresh",
	})
	encoded := "base64-" + base64.StdEncoding.EncodeToString(session)
	mid := len(encoded) / 2
	cookie := "mono_app=1; sb-sb-auth-token.0=" + encoded[:mid] + "; sb-sb-auth-token.1=" + encoded[mid:] + "; __cf_bm=keepme; theme=dark"
	got1 := sanitizeOutboundCookie(cookie)
	got2 := sanitizeOutboundCookie(cookie)
	if got1 != got2 {
		t.Fatalf("cached mismatch: %q vs %q", got1, got2)
	}
	parsed := parseSupabaseSessionFromCookie(got1)
	if parsed == nil {
		t.Fatalf("sanitized cookie lost sb-sb-auth-token session: %q", got1)
	}
	if parsed["access_token"] != "keep-access-jwt" {
		t.Fatalf("sanitized cookie lost access_token: %+v", parsed)
	}
	if _, hasRef := parsed["refresh_token"]; hasRef {
		t.Fatalf("refresh_token leaked in sanitized cookie: %+v", parsed)
	}
	if _, hasProvRef := parsed["provider_refresh_token"]; hasProvRef {
		t.Fatalf("provider_refresh_token leaked in sanitized cookie: %+v", parsed)
	}
	if !strings.Contains(got1, "mono_app=1") || !strings.Contains(got1, "__cf_bm=keepme") || !strings.Contains(got1, "theme=dark") {
		t.Fatalf("missing preserved cookies in: %q", got1)
	}
}
