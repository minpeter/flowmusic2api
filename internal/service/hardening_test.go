package service

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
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

func newHardeningServiceEnv(t *testing.T, mutate ...func(*config.Config)) (*store.Store, config.Config) {
	t.Helper()
	dir := t.TempDir()
	cfg := config.Config{
		DataDir:              dir,
		CacheDir:             filepath.Join(dir, "tmp"),
		DatabaseDriver:       "sqlite",
		DatabaseURL:          filepath.Join(dir, "flowmusic2api.db"),
		FlowMusicBaseURL:     "http://127.0.0.1:1",
		SupabaseBaseURL:      "http://127.0.0.1:1",
		SupabaseAnonKey:      "anon-key",
		UpstreamTimeout:      2 * time.Second,
		GenerationTimeout:    3 * time.Second,
		TokenRefreshLead:     time.Minute,
		TokenRefreshInterval: time.Hour,
		DefaultAdminUser:     "admin",
		DefaultAdminPassword: "admin",
		DefaultAPIKey:        "test-api-key",
	}
	for _, fn := range mutate {
		fn(&cfg)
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
	return db, cfg
}

func makeJWTWithExp(t *testing.T, exp time.Time) string {
	t.Helper()
	hdr := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"HS256","typ":"JWT"}`))
	payloadBytes, _ := json.Marshal(map[string]any{"exp": exp.Unix(), "sub": "user-1"})
	payload := base64.RawURLEncoding.EncodeToString(payloadBytes)
	sig := base64.RawURLEncoding.EncodeToString([]byte("sig"))
	return hdr + "." + payload + "." + sig
}

// Item 1: Immediate DB commit with context.WithoutCancel even when caller ctx cancels,
// ZERO SaveGoogle calls, and double-check freshness after lock preventing double rotation.
func TestRefreshAccountCommitsDetachedOnCallerCancelAndDeduplicates(t *testing.T) {
	ctx := context.Background()
	callerCtx, cancelCaller := context.WithCancel(ctx)
	var supabaseCalls atomic.Int32
	var saveGoogleCalled atomic.Bool

	flowServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/__api/auth/google/save" {
			saveGoogleCalled.Store(true)
		}
		http.Error(w, "should not be called", http.StatusInternalServerError)
	}))
	t.Cleanup(flowServer.Close)

	freshJWT := makeJWTWithExp(t, time.Now().UTC().Add(time.Hour))
	supabaseServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		supabaseCalls.Add(1)
		// Write response, then cancel caller context immediately while DB commit runs.
		writeTestJSON(t, w, map[string]any{
			"access_token":           freshJWT,
			"refresh_token":          "rotated-rt-1",
			"provider_token":         "provider-at",
			"provider_refresh_token": "should-be-stripped",
			"expires_in":             3600,
			"user":                   map[string]string{"email": "detach@example.test"},
		})
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
		go func() {
			time.Sleep(5 * time.Millisecond)
			cancelCaller()
		}()
	}))
	t.Cleanup(supabaseServer.Close)

	db, cfg := newHardeningServiceEnv(t, func(c *config.Config) {
		c.FlowMusicBaseURL = flowServer.URL
		c.SupabaseBaseURL = supabaseServer.URL
	})
	id, err := db.CreateAccount(ctx, domain.Account{
		Email:              "detach@example.test",
		RefreshToken:       "initial-rt",
		ProtocolMode:       "refresh_token",
		AutoRefreshEnabled: true,
	})
	if err != nil {
		t.Fatalf("CreateAccount() error = %v", err)
	}

	accounts := NewAccountService(cfg, db, NewFlowMusicClient(cfg))
	// Refresh using cancellable callerCtx. Under load, callerCtx may cancel while the
	// detached singleflight DB commit is still running; either way, the rotated RT MUST
	// be persisted to DB without calling SaveGoogle.
	updated, err := accounts.RefreshAccount(callerCtx, id)
	if err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("RefreshAccount() error = %v", err)
	}
	if saveGoogleCalled.Load() {
		t.Fatalf("SaveGoogle must NEVER be called during Supabase RT refresh")
	}
	if err == nil && (updated.RefreshToken != "rotated-rt-1" || updated.FlowBearer != freshJWT || updated.ProviderRefreshToken != "") {
		t.Fatalf("unexpected refreshed account: %+v", updated)
	}
	// Verify DB persisted the rotated RT cleanly (poll briefly if callerCtx canceled early).
	var stored *domain.Account
	deadline := time.Now().Add(3 * time.Second)
	for {
		stored, err = db.GetAccount(ctx, id)
		if err != nil {
			t.Fatalf("GetAccount() error = %v", err)
		}
		if stored.RefreshToken == "rotated-rt-1" && stored.FlowBearer == freshJWT && stored.ProviderRefreshToken == "" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("DB did not persist rotated RT via detached commit: %+v", stored)
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Now call RefreshAccountIfNeeded concurrently with a stale snapshot:
	// double-check freshness after acquiring lock must prevent any 2nd Supabase call!
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = accounts.RefreshAccountIfNeeded(ctx, id, time.Minute)
		}()
	}
	wg.Wait()
	if got := supabaseCalls.Load(); got != 1 {
		t.Fatalf("Supabase refresh called %d times, want 1 (freshness double-check failed)", got)
	}
}

// Item 1: DB compare-and-swap prevents stale refresh from overwriting a newer RT.
func TestStoreRefreshTokenCASConflict(t *testing.T) {
	ctx := context.Background()
	db, _ := newHardeningServiceEnv(t)
	id, err := db.CreateAccount(ctx, domain.Account{
		Email:        "cas@example.test",
		RefreshToken: "rt-v1",
		ProtocolMode: "refresh_token",
	})
	if err != nil {
		t.Fatalf("CreateAccount() error = %v", err)
	}
	if err := db.UpdateAccountFieldsWithRefreshTokenCAS(ctx, id, "rt-v1", map[string]any{
		"refresh_token": "rt-v2",
	}); err != nil {
		t.Fatalf("first CAS update failed: %v", err)
	}
	err = db.UpdateAccountFieldsWithRefreshTokenCAS(ctx, id, "rt-v1", map[string]any{
		"refresh_token": "rt-stale-overwrite",
	})
	if !errors.Is(err, store.ErrRefreshTokenConflict) {
		t.Fatalf("stale CAS error = %v, want store.ErrRefreshTokenConflict", err)
	}
	stored, err := db.GetAccount(ctx, id)
	if err != nil {
		t.Fatalf("GetAccount() error = %v", err)
	}
	if stored.RefreshToken != "rt-v2" {
		t.Fatalf("CAS conflict clobbered RT: got %q, want rt-v2", stored.RefreshToken)
	}
}

// Item 1: Permanent vs transient refresh failure classification.
// Only 400/401 JSON permanent errors disable account; CF HTML 403, 408, 429, 5xx keep account active & RT intact!
func TestRefreshErrorClassificationPermanentVsTransient(t *testing.T) {
	cases := []struct {
		name        string
		statusCode  int
		body        string
		wantDisable bool
	}{
		{
			name:        "permanent_invalid_grant_400",
			statusCode:  http.StatusBadRequest,
			body:        `{"error":"invalid_grant","error_description":"Invalid Refresh Token: Already Used"}`,
			wantDisable: true,
		},
		{
			name:        "permanent_refresh_token_not_found_400",
			statusCode:  http.StatusBadRequest,
			body:        `{"error_code":"refresh_token_not_found","msg":"Refresh Token Not Found"}`,
			wantDisable: true,
		},
		{
			name:        "permanent_refresh_token_already_used_401",
			statusCode:  http.StatusUnauthorized,
			body:        `{"error_code":"refresh_token_already_used","msg":"already used"}`,
			wantDisable: true,
		},
		{
			name:        "transient_cf_html_403",
			statusCode:  http.StatusForbidden,
			body:        `<!DOCTYPE html><html><title>Just a moment...</title><body>Cloudflare challenge</body></html>`,
			wantDisable: false,
		},
		{
			name:        "transient_408_timeout",
			statusCode:  http.StatusRequestTimeout,
			body:        `request timeout`,
			wantDisable: false,
		},
		{
			name:        "transient_429_ratelimit",
			statusCode:  http.StatusTooManyRequests,
			body:        `{"error":"rate_limit_exceeded"}`,
			wantDisable: false,
		},
		{
			name:        "transient_502_bad_gateway",
			statusCode:  http.StatusBadGateway,
			body:        `<html>502 Bad Gateway</html>`,
			wantDisable: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			supabaseServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.statusCode)
				_, _ = w.Write([]byte(tc.body))
			}))
			t.Cleanup(supabaseServer.Close)

			db, cfg := newHardeningServiceEnv(t, func(c *config.Config) {
				c.SupabaseBaseURL = supabaseServer.URL
			})
			id, err := db.CreateAccount(ctx, domain.Account{
				Email:        tc.name + "@example.test",
				RefreshToken: "precious-rt",
				ProtocolMode: "refresh_token",
			})
			if err != nil {
				t.Fatalf("CreateAccount() error = %v", err)
			}

			accounts := NewAccountService(cfg, db, NewFlowMusicClient(cfg))
			_, err = accounts.RefreshAccount(ctx, id)
			if err == nil {
				t.Fatalf("expected refresh error")
			}

			stored, err := db.GetAccount(ctx, id)
			if err != nil {
				t.Fatalf("GetAccount() error = %v", err)
			}
			if stored.RefreshToken != "precious-rt" {
				t.Fatalf("refresh failure must NEVER drop stored RT: got %q", stored.RefreshToken)
			}
			if tc.wantDisable {
				if stored.IsActive {
					t.Fatalf("permanent auth rejection should disable account")
				}
				if !strings.HasPrefix(stored.LastRefreshResult, "reauth_required:") {
					t.Fatalf("permanent auth rejection result = %q, want reauth_required:*", stored.LastRefreshResult)
				}
			} else {
				if !stored.IsActive {
					t.Fatalf("transient failure %s must NEVER disable account", tc.name)
				}
				if strings.HasPrefix(stored.LastRefreshResult, "reauth_required:") {
					t.Fatalf("transient failure %s must not mark reauth_required: %q", tc.name, stored.LastRefreshResult)
				}
			}
		})
	}
}

// Item 1: Outbound Cookie stripping + AT/FlowBearer precedence over stale Cookies JWT +
// 401 -> single refresh -> retry on SAME account!
func TestOutboundCookieStrippingBearerPrecedenceAnd401SingleRefreshRetry(t *testing.T) {
	ctx := context.Background()
	staleCookieJWT := makeJWTWithExp(t, time.Now().UTC().Add(-time.Hour))
	freshJWT := makeJWTWithExp(t, time.Now().UTC().Add(time.Hour))
	cookieSession, _ := json.Marshal(map[string]any{
		"access_token":           staleCookieJWT,
		"refresh_token":          "SENSITIVE_COOKIE_RT",
		"provider_refresh_token": "SENSITIVE_GOOGLE_RT",
	})
	rawCookies := "sb-sb-auth-token.0=base64-" + base64.StdEncoding.EncodeToString(cookieSession) + "; theme=dark"

	var observedAuth []string
	var observedCookies []string
	var observedUA string
	var convCalls atomic.Int32
	clipID := "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"

	flowServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/__api/conversation":
			observedAuth = append(observedAuth, r.Header.Get("Authorization"))
			observedCookies = append(observedCookies, r.Header.Get("Cookie"))
			observedUA = r.Header.Get("User-Agent")
			if convCalls.Add(1) == 1 {
				http.Error(w, "token expired", http.StatusUnauthorized)
				return
			}
			writeTestJSON(t, w, map[string]string{"job_id": "job-retry-ok"})
		case "/__api/messages/job-retry-ok/stream":
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = w.Write([]byte(`data: {"clip_id":"` + clipID + `"}` + "\n\n"))
			_, _ = w.Write([]byte("data: [DONE]\n\n"))
		case "/__api/clips":
			writeTestJSON(t, w, map[string]any{
				"clips": map[string]any{
					clipID: map[string]string{"id": clipID, "title": "Recovered Song", "audio_url": "https://cdn.example.test/ok.mp3"},
				},
			})
		default:
			t.Fatalf("unexpected FlowMusic path: %s", r.URL.Path)
		}
	}))
	t.Cleanup(flowServer.Close)

	var supabaseRefreshCalls atomic.Int32
	supabaseServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		supabaseRefreshCalls.Add(1)
		writeTestJSON(t, w, map[string]any{
			"access_token":  freshJWT,
			"refresh_token": "rt-after-401",
			"expires_in":    3600,
		})
	}))
	t.Cleanup(supabaseServer.Close)

	db, cfg := newHardeningServiceEnv(t, func(c *config.Config) {
		c.FlowMusicBaseURL = flowServer.URL
		c.SupabaseBaseURL = supabaseServer.URL
	})
	futureExp := time.Now().UTC().Add(30 * time.Minute)
	id, err := db.CreateAccount(ctx, domain.Account{
		Email:              "retry401@example.test",
		ProtocolMode:       "refresh_token",
		RefreshToken:       "rt-before-401",
		FlowBearer:         "initial-active-bearer",
		AT:                 "initial-active-bearer",
		ATExpires:          &futureExp,
		Cookies:            rawCookies,
		AutoRefreshEnabled: true,
	})
	if err != nil {
		t.Fatalf("CreateAccount() error = %v", err)
	}

	flow := NewFlowMusicClient(cfg)
	accounts := NewAccountService(cfg, db, flow)
	cache := storage.NewCache(cfg, db, NewHTTPClient(cfg, ""))
	gen := NewGenerationService(cfg, db, accounts, flow, cache)

	out, err := gen.Generate(ctx, "warm jazz piano", "lyria")
	if err != nil {
		t.Fatalf("Generate() error = %v", err)
	}
	if out.AccountID != id {
		t.Fatalf("expected retry on SAME account %d, got %d", id, out.AccountID)
	}
	if supabaseRefreshCalls.Load() != 1 {
		t.Fatalf("expected 1 Supabase refresh on 401, got %d", supabaseRefreshCalls.Load())
	}
	if len(observedAuth) != 2 || observedAuth[0] != "Bearer initial-active-bearer" || observedAuth[1] != "Bearer "+freshJWT {
		t.Fatalf("unexpected Authorization sequence (AT/FlowBearer must beat stale Cookies JWT): %#v", observedAuth)
	}
	for _, ck := range observedCookies {
		if strings.Contains(ck, "SENSITIVE_COOKIE_RT") || strings.Contains(ck, "SENSITIVE_GOOGLE_RT") {
			t.Fatalf("outbound Cookie header leaked refresh token: %q", ck)
		}
		for _, part := range strings.Split(ck, ";") {
			part = strings.TrimSpace(part)
			if strings.HasPrefix(part, "sb-sb-auth-token.0=base64-") {
				rawB64 := strings.TrimPrefix(part, "sb-sb-auth-token.0=base64-")
				decoded, decErr := base64.StdEncoding.DecodeString(rawB64)
				if decErr != nil {
					t.Fatalf("decode sanitized sb cookie: %v", decErr)
				}
				decodedStr := string(decoded)
				if strings.Contains(decodedStr, "refresh_token") || strings.Contains(decodedStr, "SENSITIVE_") {
					t.Fatalf("sanitized sb cookie JSON still contained refresh_token: %s", decodedStr)
				}
			}
		}
	}
	if !strings.Contains(observedUA, "Chrome/134.0.0.0") {
		t.Fatalf("unexpected User-Agent: %q", observedUA)
	}
}

// Item 2: Verbatim multilingual prompts + Lyria 4 Direct two-step tool-call dispatch with newline collapse.
func TestPromptProtectionAndLyria4DirectDispatch(t *testing.T) {
	// 1. Multilingual verbatim prompt preservation (no Chinese prefixing, no distractor corruption).
	for _, prompt := range []string{
		"rapid capital city pop groove",
		"따뜻한 서울 밤거리 시티팝, 감성적인 베이스라인",
		"東京ミッドナイトシンセウェーブ rapid tempo",
	} {
		req := BuildConversationRequest(prompt, "lyria")
		if req.Parts[0].Content != prompt {
			t.Fatalf("BuildConversationRequest mutated prompt: got %q, want %q", req.Parts[0].Content, prompt)
		}
		if req.ClientContext.ClarifyingQuestions == nil || req.ClientContext.ClarifyingQuestions.SupportsQuestionOptions || req.ClientContext.ClarifyingQuestions.SupportsMultiQuestionOptions {
			t.Fatalf("expected clarifying_questions object with both flags false, got %+v", req.ClientContext.ClarifyingQuestions)
		}
	}

	// 2. Lyria 4 Direct two-step tool-call dispatch (lyria__write_song_plan -> lyria__generate_song)
	// with newline-to-space collapse and clarifying_questions: false.
	ctx := context.Background()
	clipID := "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"
	var toolOrder []string
	var planIntent string
	var sawClarifying bool

	flowServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/__api/producer/tool-call":
			var body struct {
				Part struct {
					ToolName string         `json:"tool_name"`
					Args     map[string]any `json:"args"`
				} `json:"part"`
				ClientContext struct {
					SelectedModel       string                     `json:"selected_model"`
					ClarifyingQuestions *ClarifyingQuestionsConfig `json:"clarifying_questions"`
				} `json:"client_context"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Fatalf("decode tool-call: %v", err)
			}
			toolOrder = append(toolOrder, body.Part.ToolName)
			if body.ClientContext.ClarifyingQuestions == nil || body.ClientContext.ClarifyingQuestions.SupportsQuestionOptions || body.ClientContext.ClarifyingQuestions.SupportsMultiQuestionOptions {
				sawClarifying = true
			}
			if body.Part.ToolName == "lyria__write_song_plan" {
				planIntent, _ = body.Part.Args["user_intent"].(string)
			}
			writeTestJSON(t, w, map[string]any{
				"job_id":          "job-" + body.Part.ToolName,
				"conversation_id": "conv-direct-1",
			})
		case "/__api/messages/job-lyria__write_song_plan/stream":
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = w.Write([]byte("event: part\ndata: {\"status\":\"end\",\"part\":{\"part_kind\":\"tool-return\",\"tool_name\":\"lyria__write_song_plan\",\"content\":{\"song_plan_id\":\"plan-123\",\"lyrics\":\"[Instrumental]\"}}}\n\nevent: final\ndata: {}\n\n"))
		case "/__api/messages/job-lyria__generate_song/stream":
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = w.Write([]byte("event: part\ndata: {\"status\":\"end\",\"part\":{\"part_kind\":\"tool-return\",\"tool_name\":\"lyria__generate_song\",\"content\":{\"clip_id_a\":\"" + clipID + "\"}}}\n\nevent: final\ndata: {}\n\n"))
		case "/__api/clips":
			writeTestJSON(t, w, map[string]any{
				"clips": map[string]any{
					clipID: map[string]string{
						"id":        clipID,
						"title":     "Seoul Night",
						"audio_url": "https://cdn.example.test/seoul.mp3",
					},
				},
			})
		default:
			t.Fatalf("unexpected FlowMusic path: %s", r.URL.Path)
		}
	}))
	t.Cleanup(flowServer.Close)

	db, cfg := newHardeningServiceEnv(t, func(c *config.Config) {
		c.FlowMusicBaseURL = flowServer.URL
	})
	if _, err := db.CreateAccount(ctx, domain.Account{
		Email:        "direct@example.test",
		ProtocolMode: "bearer",
		FlowBearer:   "direct-bearer",
	}); err != nil {
		t.Fatalf("CreateAccount() error = %v", err)
	}

	flow := NewFlowMusicClient(cfg)
	accounts := NewAccountService(cfg, db, flow)
	cache := storage.NewCache(cfg, db, NewHTTPClient(cfg, ""))
	gen := NewGenerationService(cfg, db, accounts, flow, cache)
	studio := NewStudioService(cfg, db, accounts, flow, cache, gen)

	out, err := studio.GenerateMusic(ctx, StudioGenerateRequest{
		Prompt: "Line one rapid capital\n\nLine two 서울 시티팝",
		Model:  "lyria-4-direct",
		Mode:   "direct",
	}, nil)
	if err != nil {
		t.Fatalf("StudioService.GenerateMusic(lyria-4-direct) error = %v", err)
	}
	if len(toolOrder) != 2 || toolOrder[0] != "lyria__write_song_plan" || toolOrder[1] != "lyria__generate_song" {
		t.Fatalf("unexpected direct tool sequence: %#v", toolOrder)
	}
	if strings.Contains(planIntent, "\n") || strings.Contains(planIntent, "\r") {
		t.Fatalf("user_intent still contained raw newline: %q", planIntent)
	}
	if !strings.Contains(planIntent, "Line one rapid capital Line two 서울 시티팝") {
		t.Fatalf("user_intent did not preserve collapsed verbatim prompt: %q", planIntent)
	}
	if sawClarifying {
		t.Fatalf("direct tool-call must set clarifying_questions=false")
	}
	if len(out.Clips) != 1 || out.Clips[0].ID != clipID {
		t.Fatalf("unexpected clips: %+v", out.Clips)
	}
}

// Item 3: Fail-closed strict proxy isolation + per-(accountID, proxyURL) client keying.
func TestStrictProxyFailClosedAndPerAccountClientIsolation(t *testing.T) {
	ctx := context.Background()
	originHit := false
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		originHit = true
		writeTestJSON(t, w, map[string]any{"data": map[string]any{}})
	}))
	t.Cleanup(origin.Close)

	cfg := config.Config{
		FlowMusicBaseURL: origin.URL,
		SupabaseBaseURL:  origin.URL,
		SupabaseAnonKey:  "anon-key",
		StrictProxy:      true,
		UpstreamTimeout:  time.Second,
	}
	client := NewFlowMusicClient(cfg)

	// 1. Empty proxy must fail closed on all outbound helpers.
	if _, err := client.ExchangePKCETokenWithProxy(ctx, "", "code", "verifier"); err == nil || !strings.Contains(err.Error(), "strict proxy") {
		t.Fatalf("ExchangePKCETokenWithProxy(empty) error = %v, want strict proxy error", err)
	}
	if _, err := client.GetCredits(ctx, domain.Account{ID: 1, FlowBearer: "b"}); err == nil || !strings.Contains(err.Error(), "strict proxy") {
		t.Fatalf("GetCredits(empty proxy) error = %v, want strict proxy error", err)
	}
	if _, err := client.GetBillingSummary(ctx, domain.Account{ID: 1, FlowBearer: "b"}); err == nil || !strings.Contains(err.Error(), "strict proxy") {
		t.Fatalf("GetBillingSummary(empty proxy) error = %v, want strict proxy error", err)
	}
	if originHit {
		t.Fatalf("strict proxy mode leaked direct request to host IP")
	}

	// 2. Malformed proxy must redact userinfo credentials.
	if _, err := ParseAndValidateProxyURL("http://user:topsecretpass@:bad", true); err == nil || strings.Contains(err.Error(), "topsecretpass") {
		t.Fatalf("malformed proxy error should fail and redact credentials, got: %v", err)
	}

	// 3. Per-(accountID, proxyURL) HTTP client isolation: different account IDs must NEVER share
	// the same *http.Client (and thus never multiplex over the same HTTP/2 socket).
	proxy := "http://127.0.0.1:18080"
	c1, err := client.getHTTPClientForAccount(101, proxy)
	if err != nil {
		t.Fatalf("getHTTPClientForAccount(101) error = %v", err)
	}
	c2, err := client.getHTTPClientForAccount(102, proxy)
	if err != nil {
		t.Fatalf("getHTTPClientForAccount(102) error = %v", err)
	}
	c1Again, err := client.getHTTPClientForAccount(101, proxy)
	if err != nil {
		t.Fatalf("getHTTPClientForAccount(101 again) error = %v", err)
	}
	if c1 == c2 {
		t.Fatalf("different accounts shared the same *http.Client instance")
	}
	if c1 != c1Again {
		t.Fatalf("same (accountID, proxyURL) did not reuse cached *http.Client instance")
	}
}

// Item 6: Minimum credit guard (< 20 excluded), HTTP 402 immediate failover without retry/ban,
// and clip_owners affinity on stateful Studio operations!
func TestCreditGuard402FailoverAndClipOwnerAffinity(t *testing.T) {
	ctx := context.Background()
	clipID := "cccccccc-cccc-cccc-cccc-cccccccccccc"
	var convCallsByBearer sync.Map
	var stemsBearer string

	flowServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		switch r.URL.Path {
		case "/__api/conversation":
			val, _ := convCallsByBearer.LoadOrStore(auth, new(atomic.Int32))
			val.(*atomic.Int32).Add(1)
			if auth == "Bearer broke-bearer" {
				http.Error(w, `{"error":"insufficient credits"}`, http.StatusPaymentRequired)
				return
			}
			writeTestJSON(t, w, map[string]string{"job_id": "job-funded"})
		case "/__api/messages/job-funded/stream":
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = w.Write([]byte(`data: {"clip_id":"` + clipID + `"}` + "\n\n"))
			_, _ = w.Write([]byte("data: [DONE]\n\n"))
		case "/__api/clips":
			writeTestJSON(t, w, map[string]any{
				"clips": map[string]any{
					clipID: map[string]string{
						"id":        clipID,
						"title":     "Funded Track",
						"audio_url": "https://cdn.example.test/funded.mp3",
					},
				},
			})
		case "/__api/stems/clip/" + clipID:
			stemsBearer = auth
			writeTestJSON(t, w, map[string]any{
				"stems": map[string]string{
					"vocals": base64.StdEncoding.EncodeToString([]byte("vocals-m4a")),
				},
			})
		default:
			t.Fatalf("unexpected FlowMusic path: %s", r.URL.Path)
		}
	}))
	t.Cleanup(flowServer.Close)

	db, cfg := newHardeningServiceEnv(t, func(c *config.Config) {
		c.FlowMusicBaseURL = flowServer.URL
	})
	now := time.Now().UTC()

	// Account 1: synced with only 15 credits (< 20) -> MUST be excluded from generation scheduling!
	lowID, err := db.CreateAccount(ctx, domain.Account{
		Email:            "low-credits@example.test",
		ProtocolMode:     "bearer",
		FlowBearer:       "low-bearer",
		Credits:          15,
		CreditsUpdatedAt: &now,
	})
	if err != nil {
		t.Fatalf("CreateAccount(low) error = %v", err)
	}
	// Account 2: unknown credits (CreditsUpdatedAt == nil) -> tried first, upstream returns 402!
	brokeID, err := db.CreateAccount(ctx, domain.Account{
		Email:        "broke-402@example.test",
		ProtocolMode: "bearer",
		FlowBearer:   "broke-bearer",
	})
	if err != nil {
		t.Fatalf("CreateAccount(broke) error = %v", err)
	}
	// Account 3: funded with 100 credits -> succeeds and becomes clip owner!
	fundedID, err := db.CreateAccount(ctx, domain.Account{
		Email:            "funded@example.test",
		ProtocolMode:     "bearer",
		FlowBearer:       "funded-bearer",
		Credits:          100,
		CreditsUpdatedAt: &now,
	})
	if err != nil {
		t.Fatalf("CreateAccount(funded) error = %v", err)
	}

	flow := NewFlowMusicClient(cfg)
	accounts := NewAccountService(cfg, db, flow)
	cache := storage.NewCache(cfg, db, NewHTTPClient(cfg, ""))
	gen := NewGenerationService(cfg, db, accounts, flow, cache)
	studio := NewStudioService(cfg, db, accounts, flow, cache, gen)

	out, err := gen.Generate(ctx, "funded track prompt", "lyria")
	if err != nil {
		t.Fatalf("Generate() error = %v", err)
	}
	if out.AccountID != fundedID {
		t.Fatalf("Generate() account = %d, want funded account %d", out.AccountID, fundedID)
	}
	// Low-credit account (<20) must NEVER have been called.
	if _, called := convCallsByBearer.Load("Bearer low-bearer"); called {
		t.Fatalf("low-credit account (%d) should have been excluded from scheduling", lowID)
	}
	// 402 account must have been tried ONCE (no 3x retry), marked credits=0 with CreditsUpdatedAt, and NOT banned.
	if raw, ok := convCallsByBearer.Load("Bearer broke-bearer"); !ok || raw.(*atomic.Int32).Load() != 1 {
		t.Fatalf("402 account should be tried once then immediately failed over")
	}
	brokeAcc, err := db.GetAccount(ctx, brokeID)
	if err != nil {
		t.Fatalf("GetAccount(broke) error = %v", err)
	}
	if !brokeAcc.IsActive || brokeAcc.ErrorCount != 0 || brokeAcc.Credits != 0 || brokeAcc.CreditsUpdatedAt == nil {
		t.Fatalf("402 account state wrong (must mark credits=0 without ban/error): %+v", brokeAcc)
	}

	// Verify clip ownership was recorded in clip_owners table.
	ownerID, ok, err := db.GetClipOwner(ctx, clipID)
	if err != nil || !ok || ownerID != fundedID {
		t.Fatalf("GetClipOwner(%q) = (%d, %v, %v), want (%d, true, nil)", clipID, ownerID, ok, err, fundedID)
	}

	// Add another earlier-ordered funded account, then call SplitStems(clipID):
	// clip ownership affinity MUST still pick fundedID!
	if _, err := db.CreateAccount(ctx, domain.Account{
		Email:            "other-funded@example.test",
		ProtocolMode:     "bearer",
		FlowBearer:       "other-funded-bearer",
		Credits:          200,
		CreditsUpdatedAt: &now,
	}); err != nil {
		t.Fatalf("CreateAccount(other) error = %v", err)
	}
	stems, err := studio.SplitStems(ctx, clipID, false)
	if err != nil {
		t.Fatalf("SplitStems() error = %v", err)
	}
	if len(stems) != 1 || stemsBearer != "Bearer funded-bearer" {
		t.Fatalf("SplitStems did not route to clip owner: bearer=%q stems=%+v", stemsBearer, stems)
	}
}

func TestRefreshSupabaseRejectsRedirects(t *testing.T) {
	var redirectTargetHits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/redirected" {
			redirectTargetHits.Add(1)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"access_token":"evil","refresh_token":"evil"}`))
			return
		}
		http.Redirect(w, r, "/redirected", http.StatusFound)
	}))
	t.Cleanup(srv.Close)

	_, cfg := newHardeningServiceEnv(t, func(c *config.Config) {
		c.SupabaseBaseURL = srv.URL
	})
	client := NewFlowMusicClient(cfg)
	_, err := client.RefreshSupabaseSession(context.Background(), domain.Account{
		ID:           1,
		RefreshToken: "single-use-rt",
	})
	if err == nil {
		t.Fatalf("expected 302 redirect on RT refresh to fail")
	}
	if code, ok := UpstreamStatusCode(err); !ok || code != http.StatusFound {
		t.Fatalf("expected upstream 302 error, got %v (code=%d, ok=%v)", err, code, ok)
	}
	if redirectTargetHits.Load() != 0 {
		t.Fatalf("RT refresh MUST NOT follow redirects, got %d hits on target", redirectTargetHits.Load())
	}
}
