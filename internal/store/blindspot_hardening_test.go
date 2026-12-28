package store

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"flowmusic2api/internal/config"
	"flowmusic2api/internal/domain"
)

func newHardeningTestStore(t *testing.T) *Store {
	t.Helper()
	dir := t.TempDir()
	cfg := config.Config{
		DataDir:              dir,
		CacheDir:             filepath.Join(dir, "tmp"),
		DatabaseDriver:       "sqlite",
		DatabaseURL:          filepath.Join(dir, "hardening.db"),
		DefaultAdminUser:     "admin",
		DefaultAdminPassword: "admin",
		DefaultAPIKey:        "test-api-key",
	}
	ctx := context.Background()
	db, err := New(ctx, cfg)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.Migrate(ctx); err != nil {
		t.Fatalf("Migrate() error = %v", err)
	}
	if err := db.EnsureDefaults(ctx); err != nil {
		t.Fatalf("EnsureDefaults() error = %v", err)
	}
	return db
}

func TestLogRedactionOnWriteAndRead(t *testing.T) {
	ctx := context.Background()
	db := newHardeningTestStore(t)

	rawReq := `{"email":"u@example.test","refresh_token":"rt-secret-1","access_token":"at-secret-2","provider_token":"pt-secret-3","provider_refresh_token":"prt-secret-4","flow_bearer":"fb-secret-5","cookies":"sb=cookie-6","google_cookies":"gc=cookie-7","login_password":"pw-8","password":"pw-9","authorization":"Bearer tok-10","cookie":"c=11","set-cookie":"sc=12","st":"st-13","at":"at-14","api_key":"ak-15","prompt":"calm piano"}`
	rawResp := `{"ok":true,"nested":{"refresh_token":"nested-rt","Authorization":"Bearer nested-bearer","api_key":"nested-ak"}}`

	id, err := db.CreateRequestLog(ctx, domain.RequestLog{
		Operation:    "test.redact",
		RequestBody:  rawReq,
		ResponseBody: rawResp,
		StatusCode:   200,
		StatusText:   "ok",
	})
	if err != nil {
		t.Fatalf("CreateRequestLog() error = %v", err)
	}

	// Verify DB row itself was redacted on write.
	var storedReq, storedResp string
	if err := db.db.QueryRowContext(ctx, `SELECT request_body, response_body FROM request_logs WHERE id = ?`, id).Scan(&storedReq, &storedResp); err != nil {
		t.Fatalf("direct select error = %v", err)
	}
	for _, secret := range []string{
		"rt-secret-1", "at-secret-2", "pt-secret-3", "prt-secret-4", "fb-secret-5",
		"cookie-6", "cookie-7", "pw-8", "pw-9", "tok-10", "c=11", "sc=12", "st-13", "at-14", "ak-15",
		"nested-rt", "nested-bearer", "nested-ak",
	} {
		if strings.Contains(storedReq, secret) || strings.Contains(storedResp, secret) {
			t.Fatalf("secret %q leaked into stored request_logs! req=%s resp=%s", secret, storedReq, storedResp)
		}
	}
	if !strings.Contains(storedReq, "calm piano") {
		t.Fatalf("non-sensitive field should be preserved, got %s", storedReq)
	}

	// Insert an unredacted legacy row directly into SQLite and confirm GetLogDetail redacts on read too.
	res, err := db.db.ExecContext(ctx,
		`INSERT INTO request_logs (operation, request_body, response_body, status_code, status_text, created_at, updated_at) VALUES (?, ?, ?, 200, 'ok', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)`,
		"legacy.raw",
		`{"st":"legacy-st-secret","headers":{"Authorization":"Bearer legacy-jwt"}}`,
		`{"flow_bearer":"legacy-fb-secret","cookie":"sid=legacy-sid"}`,
	)
	if err != nil {
		t.Fatalf("insert legacy row error = %v", err)
	}
	legacyID, _ := res.LastInsertId()

	detail, err := db.GetLogDetail(ctx, legacyID)
	if err != nil {
		t.Fatalf("GetLogDetail() error = %v", err)
	}
	for _, secret := range []string{"legacy-st-secret", "legacy-jwt", "legacy-fb-secret", "legacy-sid"} {
		if strings.Contains(detail.RequestBody, secret) || strings.Contains(detail.ResponseBody, secret) {
			t.Fatalf("GetLogDetail leaked legacy secret %q: req=%s resp=%s", secret, detail.RequestBody, detail.ResponseBody)
		}
	}
}

func TestUpdateAccountRevisionCASAndCredentialPreservation(t *testing.T) {
	ctx := context.Background()
	db := newHardeningTestStore(t)

	id, err := db.CreateAccount(ctx, domain.Account{
		Email:        "cas@example.test",
		RefreshToken: "rt-v1",
		FlowBearer:   "fb-v1",
		ProtocolMode: "refresh_token",
	})
	if err != nil {
		t.Fatalf("CreateAccount() error = %v", err)
	}

	acc1, err := db.GetAccount(ctx, id)
	if err != nil {
		t.Fatalf("GetAccount() error = %v", err)
	}
	if acc1.Revision != 1 {
		t.Fatalf("initial Revision = %d, want 1", acc1.Revision)
	}

	// Simulate background refresh rotating rt-v1 -> rt-v2 via CAS (bumps revision to 2).
	if err := db.UpdateAccountFieldsWithRefreshTokenCAS(ctx, id, "rt-v1", map[string]any{
		"refresh_token": "rt-v2",
		"flow_bearer":   "fb-v2",
	}); err != nil {
		t.Fatalf("UpdateAccountFieldsWithRefreshTokenCAS() error = %v", err)
	}

	acc2, err := db.GetAccount(ctx, id)
	if err != nil {
		t.Fatalf("GetAccount() error = %v", err)
	}
	if acc2.Revision != 2 || acc2.RefreshToken != "rt-v2" {
		t.Fatalf("after RT rotation: revision=%d rt=%q, want 2 / rt-v2", acc2.Revision, acc2.RefreshToken)
	}

	// Stale revision edit must fail with ErrAccountRevisionConflict and NOT clobber rt-v2.
	staleErr := db.UpdateAccount(ctx, id, domain.Account{
		Revision:     acc1.Revision,
		Remark:       "stale edit",
		RefreshToken: "rt-v1",
		ExplicitFields: map[string]bool{
			"remark":        true,
			"refresh_token": true,
		},
	})
	if !errors.Is(staleErr, ErrAccountRevisionConflict) {
		t.Fatalf("stale UpdateAccount() error = %v, want ErrAccountRevisionConflict", staleErr)
	}

	// Non-credential edit omitting credentials (Revision=0) must preserve rotated rt-v2 and fb-v2.
	if err := db.UpdateAccount(ctx, id, domain.Account{
		Remark: "updated remark only",
		ExplicitFields: map[string]bool{
			"remark": true,
		},
	}); err != nil {
		t.Fatalf("non-credential UpdateAccount() error = %v", err)
	}

	acc3, err := db.GetAccount(ctx, id)
	if err != nil {
		t.Fatalf("GetAccount() error = %v", err)
	}
	if acc3.RefreshToken != "rt-v2" || acc3.FlowBearer != "fb-v2" {
		t.Fatalf("non-credential UpdateAccount clobbered credentials: rt=%q fb=%q", acc3.RefreshToken, acc3.FlowBearer)
	}
	if acc3.Remark != "updated remark only" || acc3.Revision != 3 {
		t.Fatalf("unexpected acc3 state: remark=%q revision=%d", acc3.Remark, acc3.Revision)
	}
}

func TestReserveGuestUsageAtomicConcurrency(t *testing.T) {
	ctx := context.Background()
	db := newHardeningTestStore(t)

	const (
		day            = "2026-12-28"
		perClientLimit = 3
		globalLimit    = 5
		workers        = 20
	)

	var (
		wg        sync.WaitGroup
		succeeded atomic.Int64
		clientHit atomic.Int64
		globalHit atomic.Int64
	)

	// Two clients racing concurrently against perClientLimit=3 and globalLimit=5.
	for i := 0; i < workers; i++ {
		wg.Add(1)
		clientKey := "198.51.100.10"
		if i%2 == 1 {
			clientKey = "198.51.100.20"
		}
		go func(ck string) {
			defer wg.Done()
			err := db.ReserveGuestUsage(ctx, day, ck, perClientLimit, globalLimit)
			switch {
			case err == nil:
				succeeded.Add(1)
			case errors.Is(err, ErrGuestDailyLimitReached):
				clientHit.Add(1)
			case errors.Is(err, ErrGuestGlobalDailyLimitReached):
				globalHit.Add(1)
			default:
				t.Errorf("unexpected ReserveGuestUsage error: %v", err)
			}
		}(clientKey)
	}
	wg.Wait()

	if got := succeeded.Load(); got != globalLimit {
		t.Fatalf("concurrent reservations succeeded = %d, want exact globalLimit %d", got, globalLimit)
	}
	if clientHit.Load()+globalHit.Load() != workers-globalLimit {
		t.Fatalf("rejections = %d + %d, want %d", clientHit.Load(), globalHit.Load(), workers-globalLimit)
	}

	// Release one slot for client 1 and verify one more reservation succeeds.
	if err := db.ReleaseGuestUsage(ctx, day, "198.51.100.10"); err != nil {
		t.Fatalf("ReleaseGuestUsage() error = %v", err)
	}
	if err := db.ReserveGuestUsage(ctx, day, "198.51.100.10", perClientLimit, globalLimit); err != nil {
		t.Fatalf("ReserveGuestUsage() after release error = %v", err)
	}
}
