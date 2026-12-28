package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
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
	"flowmusic2api/internal/service"
	"flowmusic2api/internal/storage"
	"flowmusic2api/internal/store"

	"github.com/gorilla/websocket"
)

func newDirectTestServer(t *testing.T, mutate ...func(*config.Config)) (*Server, *store.Store, http.Handler) {
	t.Helper()
	dir := t.TempDir()
	cfg := config.Config{
		AppName:                "FlowMusic2API Hardening Test",
		PublicBaseURL:          "https://flowmusic.minpeter.internal",
		RootDir:                dir,
		StaticDir:              filepath.Join(dir, "web", "static"),
		DataDir:                dir,
		CacheDir:               filepath.Join(dir, "tmp"),
		DatabaseDriver:         "sqlite",
		DatabaseURL:            filepath.Join(dir, "direct.db"),
		FlowMusicBaseURL:       "http://127.0.0.1",
		SupabaseBaseURL:        "http://127.0.0.1",
		UpstreamTimeout:        2 * time.Second,
		GenerationTimeout:      2 * time.Second,
		AdminJWTSecret:         "test-admin-secret-long-enough",
		DefaultAPIKey:          "test-api-key-long-enough",
		DefaultAdminUser:       "admin",
		DefaultAdminPassword:   "admin",
		TokenRefreshInterval:   time.Hour,
		TokenRefreshLead:       time.Minute,
		StoragePresignDuration: time.Hour,
		TrustedProxyCIDRs:      config.DefaultTrustedProxyCIDRs,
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
	flow := service.NewFlowMusicClient(cfg)
	accounts := service.NewAccountService(cfg, db, flow)
	cache := storage.NewCache(cfg, db, service.NewHTTPClient(cfg, ""))
	t.Cleanup(cache.CloseIdleConnections)
	gen := service.NewGenerationService(cfg, db, accounts, flow, cache)
	srv := New(cfg, db, flow, accounts, gen)
	return srv, db, srv.Handler()
}

func TestAdminPWLESSCIDRAndCSRFGuards(t *testing.T) {
	_, _, handler := newDirectTestServer(t, func(cfg *config.Config) {
		cfg.AdminPWLESS = true
		cfg.PublicBaseURL = "https://flowmusic.minpeter.internal"
		cfg.TrustedProxyCIDRs = "127.0.0.0/8,::1/128,10.10.10.0/24"
	})

	cases := []struct {
		name         string
		remoteAddr   string
		host         string
		origin       string
		secFetchSite string
		wantCode     int
	}{
		{
			name:       "untrusted_public_ip_rejected",
			remoteAddr: "203.0.113.9:54321",
			host:       "flowmusic.minpeter.internal",
			wantCode:   http.StatusForbidden,
		},
		{
			name:       "trusted_lan_proxy_allowed",
			remoteAddr: "10.10.10.2:41234",
			host:       "flowmusic.minpeter.internal",
			origin:     "https://flowmusic.minpeter.internal",
			wantCode:   http.StatusOK,
		},
		{
			name:       "loopback_allowed",
			remoteAddr: "127.0.0.1:41234",
			host:       "127.0.0.1:8000",
			origin:     "http://127.0.0.1:8000",
			wantCode:   http.StatusOK,
		},
		{
			name:       "cross_origin_header_rejected",
			remoteAddr: "10.10.10.2:41234",
			host:       "flowmusic.minpeter.internal",
			origin:     "https://evil.attacker.example",
			wantCode:   http.StatusForbidden,
		},
		{
			name:       "null_origin_rejected",
			remoteAddr: "127.0.0.1:41234",
			host:       "flowmusic.minpeter.internal",
			origin:     "null",
			wantCode:   http.StatusForbidden,
		},
		{
			name:         "sec_fetch_site_cross_site_rejected",
			remoteAddr:   "10.10.10.2:41234",
			host:         "flowmusic.minpeter.internal",
			secFetchSite: "cross-site",
			wantCode:     http.StatusForbidden,
		},
		{
			name:         "public_base_url_origin_allowed_behind_proxy",
			remoteAddr:   "10.10.10.2:41234",
			host:         "10.10.10.47:8000",
			origin:       "https://flowmusic.minpeter.internal",
			secFetchSite: "same-origin",
			wantCode:     http.StatusOK,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/api/tokens", nil)
			req.RemoteAddr = tc.remoteAddr
			req.Host = tc.host
			if tc.origin != "" {
				req.Header.Set("Origin", tc.origin)
			}
			if tc.secFetchSite != "" {
				req.Header.Set("Sec-Fetch-Site", tc.secFetchSite)
			}
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != tc.wantCode {
				t.Fatalf("status = %d, want %d, body = %s", rec.Code, tc.wantCode, rec.Body.String())
			}
		})
	}
}

func TestTokenExportDetailRedactionAndRevisionConflictHTTP(t *testing.T) {
	ctx := context.Background()
	_, db, handler := newDirectTestServer(t, func(cfg *config.Config) {
		cfg.AdminPWLESS = true
	})

	id, err := db.CreateAccount(ctx, domain.Account{
		Email:        "secret@example.test",
		RefreshToken: "secret-rt",
		FlowBearer:   "secret-fb",
		Cookies:      "secret-cookie",
		ProtocolMode: "refresh_token",
	})
	if err != nil {
		t.Fatalf("CreateAccount() error = %v", err)
	}

	doReq := func(method, target string, headers map[string]string, body any) *httptest.ResponseRecorder {
		var buf bytes.Buffer
		if body != nil {
			_ = json.NewEncoder(&buf).Encode(body)
		}
		req := httptest.NewRequest(method, target, &buf)
		req.RemoteAddr = "127.0.0.1:50000"
		req.Header.Set("Content-Type", "application/json")
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec
	}

	// 1. Export without both opt-ins must redact secrets.
	for _, tc := range []struct {
		target  string
		headers map[string]string
	}{
		{"/api/tokens/export", nil},
		{"/api/tokens/export?include_secrets=true", nil},
		{"/api/tokens/export", map[string]string{"X-Confirm-Secret-Export": "1"}},
	} {
		rec := doReq(http.MethodGet, tc.target, tc.headers, nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s status = %d", tc.target, rec.Code)
		}
		if strings.Contains(rec.Body.String(), "secret-rt") || strings.Contains(rec.Body.String(), "secret-fb") || strings.Contains(rec.Body.String(), "secret-cookie") {
			t.Fatalf("GET %s (headers=%v) leaked secrets: %s", tc.target, tc.headers, rec.Body.String())
		}
	}

	// 2. Export with both query + confirm header returns secrets.
	rec := doReq(http.MethodGet, "/api/tokens/export?include_secrets=true", map[string]string{"X-Confirm-Secret-Export": "1"}, nil)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "secret-rt") || !strings.Contains(rec.Body.String(), "secret-fb") {
		t.Fatalf("opt-in export failed to include secrets: code=%d body=%s", rec.Code, rec.Body.String())
	}

	// 3. Bare GET /api/tokens/{id} redacts; header opt-in returns secrets + revision.
	bareDetail := doReq(http.MethodGet, "/api/tokens/1", nil, nil)
	if bareDetail.Code != http.StatusOK || strings.Contains(bareDetail.Body.String(), "secret-rt") {
		t.Fatalf("bare GET /api/tokens/1 leaked secrets: code=%d body=%s", bareDetail.Code, bareDetail.Body.String())
	}
	optInDetail := doReq(http.MethodGet, "/api/tokens/1", map[string]string{"X-Confirm-Secret-Export": "1"}, nil)
	var detailPayload struct {
		Token struct {
			ST       string `json:"st"`
			Revision int64  `json:"revision"`
		} `json:"token"`
	}
	if err := json.Unmarshal(optInDetail.Body.Bytes(), &detailPayload); err != nil {
		t.Fatalf("unmarshal detail error = %v", err)
	}
	if detailPayload.Token.ST != "secret-rt" || detailPayload.Token.Revision != 1 {
		t.Fatalf("unexpected opt-in detail: %+v", detailPayload.Token)
	}

	// 4. Rotate RT in DB (revision -> 2), then submit PUT with stale revision=1 -> HTTP 409.
	if err := db.UpdateAccountFieldsWithRefreshTokenCAS(ctx, id, "secret-rt", map[string]any{
		"refresh_token": "rotated-rt-v2",
	}); err != nil {
		t.Fatalf("rotate CAS error = %v", err)
	}
	stalePut := doReq(http.MethodPut, "/api/tokens/1", nil, map[string]any{
		"revision": 1,
		"st":       "secret-rt",
		"remark":   "stale save",
	})
	if stalePut.Code != http.StatusConflict {
		t.Fatalf("stale PUT /api/tokens/1 status = %d, want 409, body = %s", stalePut.Code, stalePut.Body.String())
	}
}

func TestGuestClientKeySpoofingAndAtomicQuota(t *testing.T) {
	ctx := context.Background()
	srv, db, handler := newDirectTestServer(t, func(cfg *config.Config) {
		cfg.EnableGuest = true
		cfg.TrustedProxyCIDRs = "127.0.0.0/8,10.10.10.2/32"
	})

	// Untrusted public RemoteAddr must NOT trust X-Forwarded-For / CF-Connecting-IP / X-Real-IP.
	spoofReq := httptest.NewRequest(http.MethodGet, "/api/guest/config", nil)
	spoofReq.RemoteAddr = "198.51.100.7:54321"
	spoofReq.Header.Set("CF-Connecting-IP", "1.1.1.1")
	spoofReq.Header.Set("X-Real-IP", "2.2.2.2")
	spoofReq.Header.Set("X-Forwarded-For", "3.3.3.3, 4.4.4.4")
	if got := srv.guestClientKey(spoofReq); got != "198.51.100.7" {
		t.Fatalf("guestClientKey(untrusted remote) = %q, want 198.51.100.7", got)
	}

	// Trusted reverse proxy RemoteAddr DOES honor forwarding headers.
	proxiedReq := httptest.NewRequest(http.MethodGet, "/api/guest/config", nil)
	proxiedReq.RemoteAddr = "10.10.10.2:41234"
	proxiedReq.Header.Set("X-Forwarded-For", "203.0.113.55, 10.10.10.2")
	if got := srv.guestClientKey(proxiedReq); got != "203.0.113.55" {
		t.Fatalf("guestClientKey(trusted proxy) = %q, want 203.0.113.55", got)
	}

	// Enable guest trial with global daily limit = 2 and verify concurrent requests cannot exceed it.
	if err := db.UpdateAdminConfig(ctx, "admin", "test-api-key-long-enough", false, 3, true, 5, 2); err != nil {
		t.Fatalf("UpdateAdminConfig() error = %v", err)
	}

	// Validation error (400 empty messages) must refund reserved quota.
	badReq := httptest.NewRequest(http.MethodPost, "/api/guest/chat/completions", strings.NewReader(`{"model":"lyria","messages":[]}`))
	badReq.RemoteAddr = "198.51.100.99:12345"
	badReq.Header.Set("Content-Type", "application/json")
	badRec := httptest.NewRecorder()
	handler.ServeHTTP(badRec, badReq)
	if badRec.Code != http.StatusBadRequest {
		t.Fatalf("bad guest request status = %d, want 400, body = %s", badRec.Code, badRec.Body.String())
	}
	if used, err := db.GetTodayGlobalGuestUsage(ctx); err != nil || used != 0 {
		t.Fatalf("global guest usage after 400 validation error = %d (err=%v), want 0 (refunded)", used, err)
	}

	// Launch 8 concurrent guest requests from distinct untrusted IPs (each hits 502 no-account after reserving).
	// Strictly 2 must reserve and reach generation (502), while the remaining 6 must be rejected with 429!
	var (
		wg          sync.WaitGroup
		gotReserved atomic.Int64
		got429      atomic.Int64
	)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			req := httptest.NewRequest(http.MethodPost, "/api/guest/audio/generations", strings.NewReader(`{"model":"lyria","prompt":"chill synth"}`))
			req.RemoteAddr = "198.51.100." + string(rune('1'+idx)) + ":30000"
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			switch rec.Code {
			case http.StatusTooManyRequests:
				got429.Add(1)
			case http.StatusBadGateway:
				gotReserved.Add(1)
			default:
				t.Errorf("unexpected guest status %d: %s", rec.Code, rec.Body.String())
			}
		}(i)
	}
	wg.Wait()

	if gotReserved.Load() != 2 || got429.Load() != 6 {
		t.Fatalf("atomic guest global quota: reserved=%d, rejected429=%d, want 2 / 6", gotReserved.Load(), got429.Load())
	}
}

func TestWSProxyOriginCheckReadLimitAndGracefulShutdown(t *testing.T) {
	ctx := context.Background()
	upstreamUpgrader := websocket.Upgrader{CheckOrigin: func(r *http.Request) bool { return true }}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upstreamUpgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		// Consume auth frame, then echo messages.
		_, _, err = conn.ReadMessage()
		if err != nil {
			return
		}
		for {
			mt, data, err := conn.ReadMessage()
			if err != nil {
				return
			}
			if err := conn.WriteMessage(mt, data); err != nil {
				return
			}
		}
	}))
	t.Cleanup(upstream.Close)

	srv, db, handler := newDirectTestServer(t, func(cfg *config.Config) {
		cfg.FlowMusicBaseURL = upstream.URL
		cfg.EnableRealtimeWS = true
		cfg.PublicBaseURL = "https://flowmusic.minpeter.internal"
	})
	if _, err := db.CreateAccount(ctx, domain.Account{
		Email:        "ws@example.test",
		ProtocolMode: "bearer",
		FlowBearer:   "ws-bearer-secret",
	}); err != nil {
		t.Fatalf("CreateAccount() error = %v", err)
	}

	ts := httptest.NewServer(handler)
	t.Cleanup(ts.Close)
	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/v1/realtime/music"

	// 1. Cross-origin WebSocket upgrade must be rejected with 403.
	evilHeaders := http.Header{
		"Authorization": []string{"Bearer test-api-key-long-enough"},
		"Origin":        []string{"https://evil.attacker.example"},
	}
	_, evilResp, err := websocket.DefaultDialer.Dial(wsURL, evilHeaders)
	if err == nil {
		t.Fatalf("expected evil Origin WS dial to fail, got nil error")
	}
	if evilResp == nil || evilResp.StatusCode != http.StatusForbidden {
		t.Fatalf("evil Origin WS status = %v, want 403", evilResp)
	}

	// 2. Allowed PublicBaseURL Origin succeeds and tracks active WS connection.
	goodHeaders := http.Header{
		"Authorization": []string{"Bearer test-api-key-long-enough"},
		"Origin":        []string{"https://flowmusic.minpeter.internal"},
	}
	conn, resp, err := websocket.DefaultDialer.Dial(wsURL, goodHeaders)
	if err != nil {
		t.Fatalf("allowed Origin WS dial failed: %v (resp=%v)", err, resp)
	}
	defer conn.Close()

	// Verify ping-pong / echo works.
	if err := conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"ping_test"}`)); err != nil {
		t.Fatalf("WriteMessage() error = %v", err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, echoData, err := conn.ReadMessage()
	if err != nil || string(echoData) != `{"type":"ping_test"}` {
		t.Fatalf("echo read = %q (err=%v)", string(echoData), err)
	}

	// 3. Graceful shutdown hook sends CloseGoingAway frame to active client.
	srv.CloseActiveWebSockets()
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, _, closeErr := conn.ReadMessage()
	if closeErr == nil {
		t.Fatalf("expected WS connection to close after CloseActiveWebSockets()")
	}
	if ce, ok := closeErr.(*websocket.CloseError); ok && ce.Code != websocket.CloseGoingAway {
		t.Fatalf("WS close code = %d, want CloseGoingAway (%d)", ce.Code, websocket.CloseGoingAway)
	}

	// 4. Oversized frame (> 4 MiB) is rejected by SetReadLimit(4 << 20).
	conn2, _, err := websocket.DefaultDialer.Dial(wsURL, http.Header{
		"Authorization": []string{"Bearer test-api-key-long-enough"},
	})
	if err != nil {
		t.Fatalf("empty Origin WS dial failed: %v", err)
	}
	defer conn2.Close()
	oversized := bytes.Repeat([]byte("a"), wsMaxReadBytes+1024)
	_ = conn2.WriteMessage(websocket.BinaryMessage, oversized)
	_ = conn2.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, _, limitErr := conn2.ReadMessage()
	if limitErr == nil {
		t.Fatalf("expected oversized (>4 MiB) WS frame to trigger connection close")
	}
}
