package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"flowmusic2api/internal/config"
	"flowmusic2api/internal/domain"
)

// Item 1: POST /api/tokens/st2at refuses to burn a refresh_token belonging to an active DB account.
func TestST2ATRefusesToBurnActiveAccountRefreshToken(t *testing.T) {
	ctx := context.Background()
	var supabaseCalled atomic.Bool
	supabaseServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		supabaseCalled.Store(true)
		http.Error(w, "should not be called", http.StatusInternalServerError)
	}))
	t.Cleanup(supabaseServer.Close)

	rig := newHTTPTestRig(t, func(cfg *config.Config) {
		cfg.SupabaseBaseURL = supabaseServer.URL
		cfg.SupabaseAnonKey = "anon-key"
	})
	t.Cleanup(rig.Server.Close)

	if _, err := rig.DB.CreateAccount(ctx, domain.Account{
		Email:        "live@example.test",
		RefreshToken: "live-active-rt",
		ProtocolMode: "refresh_token",
	}); err != nil {
		t.Fatalf("CreateAccount() error = %v", err)
	}

	loginResp := doJSONRequest(t, http.MethodPost, rig.Server.URL+"/api/login", "", map[string]string{
		"username": "admin",
		"password": "admin",
	})
	var login struct {
		Token string `json:"token"`
	}
	decodeResponse(t, loginResp, &login)

	resp := doJSONRequest(t, http.MethodPost, rig.Server.URL+"/api/tokens/st2at", login.Token, map[string]string{
		"st": "live-active-rt",
	})
	if resp.Code != http.StatusConflict {
		t.Fatalf("POST /api/tokens/st2at active RT status = %d, want 409, body = %s", resp.Code, resp.Body.String())
	}
	if supabaseCalled.Load() {
		t.Fatalf("st2at called Supabase and burned an active DB refresh_token!")
	}
}

// Item 4: SSE Keepalive (: ping\n\n every 15s + X-Accel-Buffering: no) and non-dropping deduplicated progress.
func TestSSEKeepaliveEmitsPingAndHeader(t *testing.T) {
	origInterval := sseKeepaliveInterval
	sseKeepaliveInterval = 25 * time.Millisecond
	t.Cleanup(func() { sseKeepaliveInterval = origInterval })

	ctx := context.Background()
	clipID := "dddddddd-dddd-dddd-dddd-dddddddddddd"
	flowServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/__api/conversation":
			writeJSON(w, http.StatusOK, map[string]string{"job_id": "job-slow"})
		case "/__api/messages/job-slow/stream":
			w.Header().Set("Content-Type", "text/event-stream")
			// Stall long enough for multiple keepalive pings to be emitted.
			time.Sleep(90 * time.Millisecond)
			_, _ = w.Write([]byte(`data: {"clip_id":"` + clipID + `"}` + "\n\n"))
			_, _ = w.Write([]byte("data: [DONE]\n\n"))
		case "/__api/clips":
			writeJSON(w, http.StatusOK, map[string]any{
				"clips": map[string]any{
					clipID: map[string]string{
						"id":        clipID,
						"title":     "Keepalive Song",
						"audio_url": "https://cdn.example.test/keepalive.mp3",
					},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(flowServer.Close)

	rig := newHTTPTestRig(t, func(cfg *config.Config) {
		cfg.FlowMusicBaseURL = flowServer.URL
		cfg.GenerationTimeout = 3 * time.Second
	})
	t.Cleanup(rig.Server.Close)

	if _, err := rig.DB.CreateAccount(ctx, domain.Account{
		Email:        "sse@example.test",
		ProtocolMode: "bearer",
		FlowBearer:   "sse-bearer",
	}); err != nil {
		t.Fatalf("CreateAccount() error = %v", err)
	}

	reqBody, _ := json.Marshal(map[string]any{
		"model":  "lyria",
		"stream": true,
		"messages": []map[string]string{{
			"role":    "user",
			"content": "ambient drone",
		}},
	})
	httpReq, err := http.NewRequest(http.MethodPost, rig.Server.URL+"/v1/chat/completions", bytes.NewReader(reqBody))
	if err != nil {
		t.Fatalf("NewRequest() error = %v", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Authorization", "Bearer test-api-key")
	httpResp, err := http.DefaultClient.Do(httpReq)
	if err != nil {
		t.Fatalf("Do(SSE) error = %v", err)
	}
	defer httpResp.Body.Close()
	sseBodyBytes, _ := io.ReadAll(httpResp.Body)
	sseBody := string(sseBodyBytes)
	if httpResp.StatusCode != http.StatusOK {
		t.Fatalf("SSE status = %d, body = %s", httpResp.StatusCode, sseBody)
	}
	if got := httpResp.Header.Get("X-Accel-Buffering"); got != "no" {
		t.Fatalf("X-Accel-Buffering = %q, want no", got)
	}
	if !strings.Contains(sseBody, ": ping\n\n") {
		t.Fatalf("expected : ping keepalive comment in SSE stream, got:\n%s", sseBody)
	}
	if !strings.Contains(sseBody, "data: [DONE]") {
		t.Fatalf("expected terminal [DONE] in SSE stream")
	}

	// Verify writePing emits SSE keepalive comment and startKeepalive ticks cleanly.
	rec := httptest.NewRecorder()
	stream := newChatCompletionStream(rec)
	if stream == nil {
		t.Fatalf("newChatCompletionStream() returned nil")
	}
	stream.writePing()
	if got := rec.Body.String(); got != ": ping\n\n" {
		t.Fatalf("writePing() wrote %q, want \": ping\\n\\n\"", got)
	}
}

// Item 5 & #27: Feature flags default disabled (403), security headers, /tmp hardening,
// empty API key rejection, SSRF guard on /api/proxy/test, token revocation, clipID validation,
// ValidateSecurity, and static UI hardening!
func TestSecurityAndCostGuardrails(t *testing.T) {
	ctx := context.Background()
	rig := newHTTPTestRig(t)
	t.Cleanup(rig.Server.Close)

	// 1. Security headers present on responses.
	healthResp, err := http.Get(rig.Server.URL + "/health")
	if err != nil {
		t.Fatalf("GET /health error = %v", err)
	}
	_ = healthResp.Body.Close()
	if healthResp.Header.Get("X-Frame-Options") != "SAMEORIGIN" ||
		healthResp.Header.Get("X-Content-Type-Options") != "nosniff" ||
		healthResp.Header.Get("Referrer-Policy") != "no-referrer" {
		t.Fatalf("missing security headers: %+v", healthResp.Header)
	}

	// 2. Expensive / dangerous endpoints return 403 by default.
	for _, tc := range []struct {
		method string
		path   string
		token  string
		body   any
	}{
		{http.MethodPost, "/v1/video/generate", "test-api-key", map[string]any{"prompt": "veo bomb"}},
		{http.MethodGet, "/v1/music-video/quota", "test-api-key", nil},
		{http.MethodGet, "/v1/account/settings", "test-api-key", nil},
		{http.MethodPatch, "/v1/account/settings", "test-api-key", map[string]any{"name": "pwned"}},
		{http.MethodGet, "/v1/realtime/music", "test-api-key", nil},
		{http.MethodGet, "/api/guest/config", "", nil},
		{http.MethodPost, "/api/guest/chat/completions", "", map[string]any{"model": "lyria", "messages": []map[string]string{{"role": "user", "content": "hi"}}}},
	} {
		resp := doJSONRequest(t, tc.method, rig.Server.URL+tc.path, tc.token, tc.body)
		if resp.Code != http.StatusForbidden {
			t.Fatalf("%s %s status = %d, want 403 (default disabled), body = %s", tc.method, tc.path, resp.Code, resp.Body.String())
		}
	}

	// 3. /tmp/* directory listing disabled (404), traversal blocked, unauth blocked (401).
	for _, p := range []string{"/tmp/", "/tmp/..%2fetc%2fpasswd"} {
		resp := doJSONRequest(t, http.MethodGet, rig.Server.URL+p, "", nil)
		if resp.Code != http.StatusUnauthorized && resp.Code != http.StatusNotFound {
			t.Fatalf("unauth GET %s status = %d, want 401 or 404", p, resp.Code)
		}
		authResp := doJSONRequest(t, http.MethodGet, rig.Server.URL+p, "test-api-key", nil)
		if authResp.Code != http.StatusNotFound {
			t.Fatalf("auth GET %s status = %d, want 404 (no dir listing / traversal)", p, authResp.Code)
		}
	}

	// 4. POST /api/proxy/test SSRF allowlist rejects internal/external untrusted hosts.
	loginResp := doJSONRequest(t, http.MethodPost, rig.Server.URL+"/api/login", "", map[string]string{
		"username": "admin",
		"password": "admin",
	})
	var login struct {
		Token string `json:"token"`
	}
	decodeResponse(t, loginResp, &login)

	for _, badTarget := range []string{
		"http://127.0.0.1:8080/secret",
		"http://169.254.169.254/latest/meta-data/",
		"https://evil.example.com/probe",
		"file:///etc/passwd",
	} {
		resp := doJSONRequest(t, http.MethodPost, rig.Server.URL+"/api/proxy/test", login.Token, map[string]any{
			"test_url": badTarget,
		})
		if resp.Code != http.StatusBadRequest {
			t.Fatalf("POST /api/proxy/test (%s) status = %d, want 400 SSRF rejection, body = %s", badTarget, resp.Code, resp.Body.String())
		}
	}

	// 5. clipID injection & unsupported format validation on /v1/music/clips/{id}/download.
	for _, badPath := range []string{
		"/v1/music/clips/bad;filename=evil/download",
		"/v1/music/clips/valid-clip-123/download?format=exe",
	} {
		resp := doJSONRequest(t, http.MethodGet, rig.Server.URL+badPath, "test-api-key", nil)
		if resp.Code != http.StatusBadRequest {
			t.Fatalf("GET %s status = %d, want 400, body = %s", badPath, resp.Code, resp.Body.String())
		}
	}

	// 6. Logout revokes admin JWT immediately.
	logoutResp := doJSONRequest(t, http.MethodPost, rig.Server.URL+"/api/logout", login.Token, nil)
	if logoutResp.Code != http.StatusOK {
		t.Fatalf("POST /api/logout status = %d", logoutResp.Code)
	}
	afterLogout := doJSONRequest(t, http.MethodGet, rig.Server.URL+"/api/tokens", login.Token, nil)
	if afterLogout.Code != http.StatusUnauthorized {
		t.Fatalf("revoked admin token after /api/logout returned %d, want 401", afterLogout.Code)
	}

	// 7. Password change invalidates all previously issued admin tokens.
	login2Resp := doJSONRequest(t, http.MethodPost, rig.Server.URL+"/api/login", "", map[string]string{
		"username": "admin",
		"password": "admin",
	})
	var login2 struct {
		Token string `json:"token"`
	}
	decodeResponse(t, login2Resp, &login2)

	pwResp := doJSONRequest(t, http.MethodPost, rig.Server.URL+"/api/admin/password", login2.Token, map[string]string{
		"old_password": "admin",
		"new_password": "SuperStrongNewPassword!2026",
	})
	if pwResp.Code != http.StatusOK {
		t.Fatalf("POST /api/admin/password status = %d, body = %s", pwResp.Code, pwResp.Body.String())
	}
	afterPw := doJSONRequest(t, http.MethodGet, rig.Server.URL+"/api/tokens", login2.Token, nil)
	if afterPw.Code != http.StatusUnauthorized {
		t.Fatalf("old admin token after password change returned %d, want 401", afterPw.Code)
	}

	// 8. Empty APIKey in DB must reject all API-key-protected requests (fail closed, never accept empty key).
	if err := rig.DB.UpdateAdminConfig(ctx, "admin", "", false, 3, false, 0, 0); err != nil {
		t.Fatalf("UpdateAdminConfig(empty key) error = %v", err)
	}
	emptyKeyResp := doJSONRequest(t, http.MethodGet, rig.Server.URL+"/v1/models/aliases", "", nil)
	if emptyKeyResp.Code != http.StatusUnauthorized {
		t.Fatalf("empty DB APIKey allowed unauthenticated request: status = %d", emptyKeyResp.Code)
	}
	emptyBearerResp := doJSONRequest(t, http.MethodGet, rig.Server.URL+"/v1/models/lyria", "   ", nil)
	if emptyBearerResp.Code != http.StatusUnauthorized {
		t.Fatalf("empty DB APIKey allowed whitespace bearer request: status = %d", emptyBearerResp.Code)
	}

	// 9. StrictSecurity startup validation rejects default/weak credentials and accepts strong ones.
	weakCfg := config.Config{
		StrictSecurity:       true,
		DefaultAdminUser:     "admin",
		DefaultAdminPassword: "admin",
		DefaultAPIKey:        "fm123456",
		AdminJWTSecret:       "flowmusic2api-dev-secret",
	}
	if err := weakCfg.ValidateSecurity(); err == nil {
		t.Fatalf("ValidateSecurity() allowed weak default credentials in strict mode")
	}
	strongCfg := config.Config{
		StrictSecurity:       true,
		DefaultAdminUser:     "ops-admin",
		DefaultAdminPassword: "A9!veryStrongRandomAdminPass2026",
		DefaultAPIKey:        "fm_live_9f8e7d6c5b4a3210fedcba9876543210",
		AdminJWTSecret:       "jwt_secret_0123456789abcdef0123456789abcdef",
	}
	if err := strongCfg.ValidateSecurity(); err != nil {
		t.Fatalf("ValidateSecurity() rejected strong credentials: %v", err)
	}

	// 10. Static UI hardening checks (#27.1, #27.2, #27.3).
	repoRoot := filepath.Join("..", "..")
	manageHTML, err := os.ReadFile(filepath.Join(repoRoot, "web", "static", "manage.html"))
	if err != nil {
		t.Fatalf("ReadFile(manage.html) error = %v", err)
	}
	if strings.Contains(string(manageHTML), "cdn.tailwindcss.com") {
		t.Fatalf("manage.html still loads remote cdn.tailwindcss.com script")
	}
	testHTML, err := os.ReadFile(filepath.Join(repoRoot, "web", "static", "test.html"))
	if err != nil {
		t.Fatalf("ReadFile(test.html) error = %v", err)
	}
	if !strings.Contains(string(testHTML), "ev.origin !== window.location.origin") {
		t.Fatalf("test.html missing postMessage origin check")
	}
	inlineOnclickEsc := regexp.MustCompile(`onclick="[^"]*\$\{esc\(`)
	if inlineOnclickEsc.Match(testHTML) {
		t.Fatalf("test.html still embeds interpolated values inside inline onclick handlers")
	}
}

// Item 2: HTTP-level lyria-4-direct dispatch on /v1/chat/completions and /v1/audio/generations.
func TestHTTPDirectLyria4Dispatch(t *testing.T) {
	ctx := context.Background()
	clipID := "eeeeeeee-eeee-eeee-eeee-eeeeeeeeeeee"
	var sawTools []string
	var sawIntents []string
	flowServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/__api/producer/tool-call":
			var body struct {
				Part struct {
					ToolName string         `json:"tool_name"`
					Args     map[string]any `json:"args"`
				} `json:"part"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			sawTools = append(sawTools, body.Part.ToolName)
			if body.Part.ToolName == "lyria__write_song_plan" {
				intent, _ := body.Part.Args["user_intent"].(string)
				sawIntents = append(sawIntents, intent)
			}
			writeJSON(w, http.StatusOK, map[string]any{
				"job_id":          "job-" + body.Part.ToolName,
				"conversation_id": "conv-direct-http",
			})
		case "/__api/messages/job-lyria__write_song_plan/stream":
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = w.Write([]byte("event: part\ndata: {\"status\":\"end\",\"part\":{\"part_kind\":\"tool-return\",\"tool_name\":\"lyria__write_song_plan\",\"content\":{\"song_plan_id\":\"plan-http-1\",\"lyrics\":\"[Instrumental]\"}}}\n\nevent: final\ndata: {}\n\n"))
		case "/__api/messages/job-lyria__generate_song/stream":
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = w.Write([]byte("event: part\ndata: {\"status\":\"end\",\"part\":{\"part_kind\":\"tool-return\",\"tool_name\":\"lyria__generate_song\",\"content\":{\"clip_id_a\":\"" + clipID + "\"}}}\n\nevent: final\ndata: {}\n\n"))
		case "/__api/clips":
			writeJSON(w, http.StatusOK, map[string]any{
				"clips": map[string]any{
					clipID: map[string]string{
						"id":        clipID,
						"title":     "Direct Song",
						"audio_url": "https://cdn.example.test/direct.mp3",
					},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(flowServer.Close)

	rig := newHTTPTestRig(t, func(cfg *config.Config) {
		cfg.FlowMusicBaseURL = flowServer.URL
		cfg.GenerationTimeout = 3 * time.Second
	})
	t.Cleanup(rig.Server.Close)

	if _, err := rig.DB.CreateAccount(ctx, domain.Account{
		Email:        "direct-http@example.test",
		ProtocolMode: "bearer",
		FlowBearer:   "direct-http-bearer",
	}); err != nil {
		t.Fatalf("CreateAccount() error = %v", err)
	}

	chatResp := doJSONRequest(t, http.MethodPost, rig.Server.URL+"/v1/chat/completions", "test-api-key", map[string]any{
		"model": "lyria-4-direct",
		"messages": []map[string]string{{
			"role":    "user",
			"content": "rapid capital\nKorean 시티팝",
		}},
	})
	if chatResp.Code != http.StatusOK {
		t.Fatalf("POST /v1/chat/completions lyria-4-direct status = %d, body = %s", chatResp.Code, chatResp.Body.String())
	}

	audioResp := doJSONRequest(t, http.MethodPost, rig.Server.URL+"/v1/audio/generations", "test-api-key", map[string]any{
		"model": "lyria-4-direct",
		"input": "synthwave\nmidnight drive",
	})
	if audioResp.Code != http.StatusOK {
		t.Fatalf("POST /v1/audio/generations lyria-4-direct status = %d, body = %s", audioResp.Code, audioResp.Body.String())
	}

	if len(sawTools) != 4 ||
		sawTools[0] != "lyria__write_song_plan" || sawTools[1] != "lyria__generate_song" ||
		sawTools[2] != "lyria__write_song_plan" || sawTools[3] != "lyria__generate_song" {
		t.Fatalf("unexpected direct tool sequence: %#v", sawTools)
	}
	if len(sawIntents) != 2 ||
		!strings.Contains(sawIntents[0], "rapid capital Korean 시티팝") ||
		!strings.Contains(sawIntents[1], "synthwave midnight drive") {
		t.Fatalf("unexpected collapsed intents: %#v", sawIntents)
	}
}

func TestAdminPWLESSMode(t *testing.T) {
	noRedirectClient := &http.Client{
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}

	// 1. Default mode (AdminPWLESS=false): / -> /login, /api/tokens -> 401, weak admin password rejected.
	defaultRig := newHTTPTestRig(t, func(cfg *config.Config) {
		cfg.AdminPWLESS = false
		cfg.EnableGuest = false
	})
	t.Cleanup(defaultRig.Server.Close)

	rootResp, err := noRedirectClient.Get(defaultRig.Server.URL + "/")
	if err != nil {
		t.Fatalf("GET / (default) error = %v", err)
	}
	_ = rootResp.Body.Close()
	if rootResp.StatusCode != http.StatusFound || rootResp.Header.Get("Location") != "/login" {
		t.Fatalf("GET / (default) = %d Location=%q, want 302 /login", rootResp.StatusCode, rootResp.Header.Get("Location"))
	}

	unauthTokens := doJSONRequest(t, http.MethodGet, defaultRig.Server.URL+"/api/tokens", "", nil)
	if unauthTokens.Code != http.StatusUnauthorized {
		t.Fatalf("GET /api/tokens (default, no auth) = %d, want 401", unauthTokens.Code)
	}

	weakDefaultCfg := config.Config{
		StrictSecurity:       true,
		AdminPWLESS:          false,
		DefaultAdminUser:     "admin",
		DefaultAdminPassword: "admin",
		DefaultAPIKey:        "fm_live_strong_api_key_0123456789abcdef",
		AdminJWTSecret:       "jwt_secret_0123456789abcdef0123456789abcdef",
	}
	if err := weakDefaultCfg.ValidateSecurity(); err == nil {
		t.Fatalf("ValidateSecurity() with AdminPWLESS=false allowed weak admin password")
	}

	// 2. PWLESS mode (AdminPWLESS=true): / and /login -> /manage, /api/* open, /v1/* + /tmp/* + flags intact.
	pwlessRig := newHTTPTestRig(t, func(cfg *config.Config) {
		cfg.AdminPWLESS = true
		cfg.EnableGuest = false
		cfg.EnableVideo = false
		cfg.EnableAccountSettingsAPI = false
	})
	t.Cleanup(pwlessRig.Server.Close)

	for _, path := range []string{"/", "/login"} {
		resp, err := noRedirectClient.Get(pwlessRig.Server.URL + path)
		if err != nil {
			t.Fatalf("GET %s (pwless) error = %v", path, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusFound || resp.Header.Get("Location") != "/manage" {
			t.Fatalf("GET %s (pwless) = %d Location=%q, want 302 /manage", path, resp.StatusCode, resp.Header.Get("Location"))
		}
	}

	pwlessTokens := doJSONRequest(t, http.MethodGet, pwlessRig.Server.URL+"/api/tokens", "", nil)
	if pwlessTokens.Code != http.StatusOK {
		t.Fatalf("GET /api/tokens (pwless, no auth) = %d, want 200; body=%s", pwlessTokens.Code, pwlessTokens.Body.String())
	}

	sysInfoResp := doJSONRequest(t, http.MethodGet, pwlessRig.Server.URL+"/api/system/info", "", nil)
	if sysInfoResp.Code != http.StatusOK {
		t.Fatalf("GET /api/system/info (pwless) = %d, want 200", sysInfoResp.Code)
	}
	var sysInfo struct {
		AdminPWLESS bool `json:"admin_pwless"`
	}
	decodeResponse(t, sysInfoResp, &sysInfo)
	if !sysInfo.AdminPWLESS {
		t.Fatalf("GET /api/system/info admin_pwless = false, want true")
	}

	// /v1/* still requires API key, feature flags and /tmp/* auth stay intact.
	noKeyAliases := doJSONRequest(t, http.MethodGet, pwlessRig.Server.URL+"/v1/models/aliases", "", nil)
	if noKeyAliases.Code != http.StatusUnauthorized {
		t.Fatalf("GET /v1/models/aliases (pwless, no key) = %d, want 401", noKeyAliases.Code)
	}
	validKeyAliases := doJSONRequest(t, http.MethodGet, pwlessRig.Server.URL+"/v1/models/aliases", "test-api-key", nil)
	if validKeyAliases.Code != http.StatusOK {
		t.Fatalf("GET /v1/models/aliases (pwless, valid key) = %d, want 200", validKeyAliases.Code)
	}
	videoResp := doJSONRequest(t, http.MethodPost, pwlessRig.Server.URL+"/v1/video/generate", "test-api-key", map[string]any{"prompt": "blocked"})
	if videoResp.Code != http.StatusForbidden {
		t.Fatalf("POST /v1/video/generate (pwless) = %d, want 403", videoResp.Code)
	}
	settingsResp := doJSONRequest(t, http.MethodGet, pwlessRig.Server.URL+"/v1/account/settings", "test-api-key", nil)
	if settingsResp.Code != http.StatusForbidden {
		t.Fatalf("GET /v1/account/settings (pwless) = %d, want 403", settingsResp.Code)
	}
	tmpResp := doJSONRequest(t, http.MethodGet, pwlessRig.Server.URL+"/tmp/", "", nil)
	if tmpResp.Code != http.StatusUnauthorized {
		t.Fatalf("GET /tmp/ (pwless, no auth) = %d, want 401", tmpResp.Code)
	}

	// ValidateSecurity() in PWLESS mode skips admin password/JWT check but STILL enforces strong API key.
	pwlessStrongAPIKey := config.Config{
		StrictSecurity:       true,
		AdminPWLESS:          true,
		DefaultAdminUser:     "admin",
		DefaultAdminPassword: "admin",
		AdminJWTSecret:       "flowmusic2api-dev-secret",
		DefaultAPIKey:        "fm_live_strong_api_key_0123456789abcdef",
	}
	if err := pwlessStrongAPIKey.ValidateSecurity(); err != nil {
		t.Fatalf("ValidateSecurity() with AdminPWLESS=true and strong API key returned error: %v", err)
	}
	pwlessWeakAPIKey := config.Config{
		StrictSecurity:       true,
		AdminPWLESS:          true,
		DefaultAdminUser:     "admin",
		DefaultAdminPassword: "admin",
		AdminJWTSecret:       "flowmusic2api-dev-secret",
		DefaultAPIKey:        "fm123456",
	}
	if err := pwlessWeakAPIKey.ValidateSecurity(); err == nil {
		t.Fatalf("ValidateSecurity() with AdminPWLESS=true allowed default weak API key")
	}
}
