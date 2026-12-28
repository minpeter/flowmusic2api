package service

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"flowmusic2api/internal/config"
	"flowmusic2api/internal/domain"
	"flowmusic2api/internal/storage"
	"flowmusic2api/internal/store"
)

func newServiceHardeningEnv(t *testing.T, upstreamURL string) (*store.Store, *FlowMusicClient, *AccountService, *StudioService) {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	cfg := config.Config{
		DataDir:              dir,
		CacheDir:             filepath.Join(dir, "tmp"),
		DatabaseDriver:       "sqlite",
		DatabaseURL:          filepath.Join(dir, "service-hardening.db"),
		FlowMusicBaseURL:     upstreamURL,
		SupabaseBaseURL:      upstreamURL,
		SupabaseAnonKey:      "anon-key",
		UpstreamTimeout:      5 * time.Second,
		GenerationTimeout:    5 * time.Second,
		StreamIdleTimeout:    5 * time.Second,
		TokenRefreshInterval: time.Hour,
		TokenRefreshLead:     time.Minute,
		DefaultAdminUser:     "admin",
		DefaultAdminPassword: "admin",
		DefaultAPIKey:        "test-api-key",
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
	flow := NewFlowMusicClient(cfg)
	accounts := NewAccountService(cfg, db, flow)
	cache := storage.NewCache(cfg, db, NewHTTPClient(cfg, ""))
	t.Cleanup(cache.CloseIdleConnections)
	gen := NewGenerationService(cfg, db, accounts, flow, cache)
	studio := NewStudioService(cfg, db, accounts, flow, cache, gen)
	return db, flow, accounts, studio
}

func TestStudioWithPreferredAccountQuarantinesBeforeReleaseRace(t *testing.T) {
	ctx := context.Background()
	db, _, accounts, studio := newServiceHardeningEnv(t, "http://127.0.0.1:1")

	// Single-concurrency account (VideoConcurrency=1) so a concurrent waiter blocks
	// until the first caller releases its lease.
	acc1ID, err := db.CreateAccount(ctx, domain.Account{
		Email:            "rate-limited@example.test",
		ProtocolMode:     "bearer",
		FlowBearer:       "bearer-1",
		Credits:          100,
		VideoConcurrency: 1,
	})
	if err != nil {
		t.Fatalf("CreateAccount(1) error = %v", err)
	}
	acc2ID, err := db.CreateAccount(ctx, domain.Account{
		Email:            "healthy@example.test",
		ProtocolMode:     "bearer",
		FlowBearer:       "bearer-2",
		Credits:          100,
		VideoConcurrency: 1,
	})
	if err != nil {
		t.Fatalf("CreateAccount(2) error = %v", err)
	}

	enteredAcc1 := make(chan struct{})
	proceedFail := make(chan struct{})
	var waiterSawAcc1 atomic.Bool
	var wg sync.WaitGroup

	// Caller 1 acquires acc1 and returns 429; withPreferredAccount MUST call
	// MarkAccountCooldown BEFORE releasing acc1's lease.
	wg.Add(1)
	go func() {
		defer wg.Done()
		err := studio.withPreferredAccount(ctx, "", 30*time.Second, true, func(acc *domain.Account, _ func()) error {
			if acc.ID == acc1ID {
				select {
				case <-enteredAcc1:
				default:
					close(enteredAcc1)
				}
				<-proceedFail
				return &upstreamHTTPError{
					Operation:  "test 429",
					StatusCode: http.StatusTooManyRequests,
					RetryAfter: 30 * time.Second,
				}
			}
			return nil
		})
		if err != nil {
			t.Errorf("caller 1 unexpected err = %v", err)
		}
	}()

	<-enteredAcc1

	// Launch multiple concurrent waiters parked on acc1's lease while caller 1 holds it.
	// Use a short waiter timeout (300ms << 30s cooldown) so waiters wake up as soon as
	// caller 1 releases acc1 and MUST observe acc1 already quarantined rather than re-leasing it.
	var waiterWG sync.WaitGroup
	for i := 0; i < 6; i++ {
		waiterWG.Add(1)
		go func() {
			defer waiterWG.Done()
			waiterCtx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
			defer cancel()
			acc, rel, err := accounts.AcquirePreferredLease(waiterCtx, acc1ID, map[int64]struct{}{acc2ID: {}}, 10*time.Second, true)
			if err == nil && acc != nil {
				rel()
				if acc.ID == acc1ID {
					waiterSawAcc1.Store(true)
				}
			}
		}()
	}

	time.Sleep(25 * time.Millisecond)
	close(proceedFail)
	wg.Wait()
	waiterWG.Wait()

	if waiterSawAcc1.Load() {
		t.Fatalf("concurrent waiter re-leased account %d after 429 before cooldown quarantine took effect", acc1ID)
	}
	if _, cooling := accounts.CooldownUntil(acc1ID); !cooling {
		t.Fatalf("account %d should be in cooldown after 429", acc1ID)
	}
}

func TestRefreshAccountDirectLockedHandlesCASConflictWithoutClobber(t *testing.T) {
	ctx := context.Background()
	startedRefresh := make(chan struct{})
	finishRefresh := make(chan struct{})

	supabaseSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(startedRefresh)
		<-finishRefresh
		// Return 400 invalid_grant (auth rejection) so the error path would set is_active=false
		// if CAS did not detect the concurrent rotation!
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":"invalid_grant","error_description":"Invalid Refresh Token: Already Used"}`))
	}))
	t.Cleanup(supabaseSrv.Close)

	db, _, accounts, _ := newServiceHardeningEnv(t, supabaseSrv.URL)
	accID, err := db.CreateAccount(ctx, domain.Account{
		Email:        "cas-refresh@example.test",
		RefreshToken: "rt-old",
		FlowBearer:   "fb-old",
		ProtocolMode: "refresh_token",
	})
	if err != nil {
		t.Fatalf("CreateAccount() error = %v", err)
	}

	acc, err := db.GetAccount(ctx, accID)
	if err != nil {
		t.Fatalf("GetAccount() error = %v", err)
	}

	type result struct {
		acc *domain.Account
		err error
	}
	resCh := make(chan result, 1)
	go func() {
		got, refreshErr := accounts.refreshAccountDirectLocked(ctx, acc)
		resCh <- result{acc: got, err: refreshErr}
	}()

	<-startedRefresh

	// Concurrently rotate refresh_token in DB before the failing refresh commits its error fields.
	if err := db.UpdateAccountFieldsWithRefreshTokenCAS(ctx, accID, "rt-old", map[string]any{
		"refresh_token": "rt-rotated-fresh",
		"flow_bearer":   "fb-rotated-fresh",
		"is_active":     true,
	}); err != nil {
		t.Fatalf("concurrent rotation CAS error = %v", err)
	}
	close(finishRefresh)

	got := <-resCh
	if got.err == nil {
		t.Fatalf("expected refresh error from invalid_grant")
	}
	if got.acc == nil || got.acc.RefreshToken != "rt-rotated-fresh" {
		t.Fatalf("expected reloaded latest account on CAS conflict, got %+v", got.acc)
	}

	stored, err := db.GetAccount(ctx, accID)
	if err != nil {
		t.Fatalf("GetAccount() error = %v", err)
	}
	if !stored.IsActive || stored.RefreshToken != "rt-rotated-fresh" || stored.FlowBearer != "fb-rotated-fresh" {
		t.Fatalf("CAS conflict clobbered concurrently rotated account: %+v", stored)
	}
}

func TestSSEParserMultilineCRLFCRBOMAndFailClosed(t *testing.T) {
	t.Run("multiline_data_and_crlf_cr_bom", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			// UTF-8 BOM + CRLF + multi-line data JSON + bare CR terminator!
			payload := "\uFEFF" +
				"event: part\r\n" +
				"data: {\r\n" +
				"data:   \"part\": {\r\n" +
				"data:     \"part_kind\": \"tool-return\",\r\n" +
				"data:     \"content\": {\"clip_id\": \"clip-multi-1\"}\r\n" +
				"data:   }\r\n" +
				"data: }\r\n" +
				"\r\n" +
				"event: final\r" +
				"data: {}\r\r"
			_, _ = fmt.Fprint(w, payload)
		}))
		defer srv.Close()

		client := NewFlowMusicClient(config.Config{FlowMusicBaseURL: srv.URL, UpstreamTimeout: 5 * time.Second})
		res, err := client.StreamMessages(context.Background(), domain.Account{ID: 1}, "job-multi")
		if err != nil {
			t.Fatalf("StreamMessages() error = %v", err)
		}
		if len(res.ClipIDs) != 1 || res.ClipIDs[0] != "clip-multi-1" {
			t.Fatalf("ClipIDs = %v, want [clip-multi-1]", res.ClipIDs)
		}
	})

	t.Run("partial_clip_then_error_frame_fails_closed", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprint(w,
				"data: {\"clip_id\":\"clip-partial-1\"}\n\n"+
					"event: error\ndata: {\"type\":\"tool_call_failure\",\"message\":\"mid-stream boom\"}\n\n"+
					"data: [DONE]\n\n",
			)
		}))
		defer srv.Close()

		client := NewFlowMusicClient(config.Config{FlowMusicBaseURL: srv.URL, UpstreamTimeout: 5 * time.Second})
		res, err := client.StreamMessages(context.Background(), domain.Account{ID: 1}, "job-partial-err")
		if err == nil {
			t.Fatalf("expected error on event: error even with partial ClipIDs, got nil")
		}
		if _, ok := IsUpstreamStreamError(err); !ok {
			t.Fatalf("expected UpstreamStreamError, got %T: %v", err, err)
		}
		if len(res.ClipIDs) != 1 || res.ClipIDs[0] != "clip-partial-1" {
			t.Fatalf("partial ClipIDs should still be returned alongside error, got %v", res.ClipIDs)
		}
	})

	t.Run("truncated_stream_without_terminal_event_fails_closed", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			// Stream disconnects abruptly after a single text delta without final/[DONE]/tool-return.
			_, _ = fmt.Fprint(w, "event: part\ndata: {\"status\":\"delta\",\"delta\":\"half a sentence\",\"part\":{\"part_kind\":\"text\"}}\n\n")
		}))
		defer srv.Close()

		client := NewFlowMusicClient(config.Config{FlowMusicBaseURL: srv.URL, UpstreamTimeout: 5 * time.Second})
		_, err := client.StreamMessages(context.Background(), domain.Account{ID: 1}, "job-truncated")
		if err == nil || !strings.Contains(err.Error(), "terminal event") {
			t.Fatalf("truncated SSE stream err = %v, want fail-closed terminal event error", err)
		}
	})
}
