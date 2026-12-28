package httpapi

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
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
	svc "flowmusic2api/internal/service"
	"flowmusic2api/internal/storage"
	"flowmusic2api/internal/store"

	"github.com/gorilla/websocket"
)

func newStudioTestServer(t *testing.T, upstreamURL string) (*Server, *store.Store, http.Handler) {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	cfg := config.Config{
		AppName:              "FlowMusic2API Studio Test",
		DataDir:              dir,
		CacheDir:             filepath.Join(dir, "tmp"),
		CacheEnabled:         true,
		CacheStorageMode:     "local",
		CacheBaseURL:         "https://cdn.example.test",
		DatabaseDriver:       "sqlite",
		DatabaseURL:          filepath.Join(dir, "studio.db"),
		FlowMusicBaseURL:     upstreamURL,
		DefaultAdminUser:     "admin",
		DefaultAdminPassword: "admin",
		DefaultAPIKey:        "studio-key",
		AdminJWTSecret:       "studio-jwt-secret",
		UpstreamTimeout:      5 * time.Second,
		GenerationTimeout:    10 * time.Second,
		StreamIdleTimeout:    5 * time.Second,
		TokenRefreshInterval:     time.Hour,
		TokenRefreshLead:         time.Minute,
		EnableVideo:              true,
		EnableAccountSettingsAPI: true,
		EnableRealtimeWS:         true,
		AllowLoopbackMedia:       true,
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
	flow := svc.NewFlowMusicClient(cfg)
	accounts := svc.NewAccountService(cfg, db, flow)
	cache := storage.NewCache(cfg, db, svc.NewHTTPClient(cfg, ""))
	t.Cleanup(cache.CloseIdleConnections)
	gen := svc.NewGenerationService(cfg, db, accounts, flow, cache)
	srv := New(cfg, db, flow, accounts, gen)
	return srv, db, srv.Handler()
}

func TestStudioDirectToolCallLyria4AndEditModes(t *testing.T) {
	var (
		mu        sync.Mutex
		toolCalls []string
		lastArgs  map[string]any
	)
	var mediaURL string
	media := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "audio/mpeg")
		_, _ = w.Write([]byte("fake-audio-mp3"))
	}))
	t.Cleanup(media.Close)
	mediaURL = media.URL

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/__api/producer/tool-call":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			part, _ := body["part"].(map[string]any)
			toolName, _ := part["tool_name"].(string)
			args, _ := part["args"].(map[string]any)
			mu.Lock()
			toolCalls = append(toolCalls, toolName)
			lastArgs = args
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"job_id":          "job-" + toolName,
				"conversation_id": "conv-direct-1",
			})
		case r.Method == http.MethodGet && r.URL.Path == "/__api/messages/job-lyria__write_song_plan/stream":
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprint(w, "event: part\ndata: {\"status\":\"end\",\"part\":{\"part_kind\":\"tool-return\",\"tool_name\":\"lyria__write_song_plan\",\"content\":{\"song_plan_id\":\"plan-999\",\"lyrics\":\"[Instrumental]\"}}}\n\nevent: final\ndata: {}\n\n")
		case r.Method == http.MethodGet && r.URL.Path == "/__api/messages/job-lyria__generate_song/stream":
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprint(w, "event: part\ndata: {\"status\":\"end\",\"part\":{\"part_kind\":\"tool-return\",\"tool_name\":\"lyria__generate_song\",\"content\":{\"clip_id_a\":\"clip-l4-a\"}}}\n\nevent: final\ndata: {}\n\n")
		case r.Method == http.MethodPost && r.URL.Path == "/__api/clips":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"clips": []map[string]any{
					{"id": "clip-l4-a", "title": "Direct Synth", "audio_url": mediaURL + "/direct.mp3", "duration": 120.0},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(upstream.Close)

	_, db, handler := newStudioTestServer(t, upstream.URL)
	if _, err := db.CreateAccount(context.Background(), domain.Account{
		Email:            "direct@example.test",
		ProtocolMode:     "bearer",
		FlowBearer:       "direct-bearer",
		SubscriptionTier: "member",
	}); err != nil {
		t.Fatalf("CreateAccount() error = %v", err)
	}

	// 1) Direct SSE generate
	reqBody := `{"model":"lyria-4","mode":"direct","prompt":"warm synthwave","bpm":108,"duration_seconds":120,"instrumental":true,"stream":true}`
	req := httptest.NewRequest(http.MethodPost, "/v1/music/generate", strings.NewReader(reqBody))
	req.Header.Set("Authorization", "Bearer studio-key")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /v1/music/generate status = %d body = %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "event: result") || !strings.Contains(rec.Body.String(), "clip-l4-a") {
		t.Fatalf("expected SSE result with clip-l4-a, got: %s", rec.Body.String())
	}
	mu.Lock()
	gotCalls := strings.Join(toolCalls, ",")
	mu.Unlock()
	if gotCalls != "lyria__write_song_plan,lyria__generate_song" {
		t.Fatalf("tool calls = %q, want lyria__write_song_plan,lyria__generate_song", gotCalls)
	}

	// 2) Edit mode (replace / inpaint)
	editBody := `{"reference_clip_id":"clip-src","edit_mode":"replace","prompt":"jazz guitar solo","region_edits":[{"start_s":15,"end_s":35}]}`
	editReq := httptest.NewRequest(http.MethodPost, "/v1/music/edit", strings.NewReader(editBody))
	editReq.Header.Set("Authorization", "Bearer studio-key")
	editRec := httptest.NewRecorder()
	handler.ServeHTTP(editRec, editReq)
	if editRec.Code != http.StatusOK {
		t.Fatalf("POST /v1/music/edit status = %d body = %s", editRec.Code, editRec.Body.String())
	}
	mu.Lock()
	sp := lastArgs["song_plan_id"]
	mu.Unlock()
	if sp != "plan-999" {
		t.Fatalf("edit lyria__generate_song song_plan_id = %v, want plan-999", sp)
	}
}

func TestStudioMonoDualTrackProtocol(t *testing.T) {
	media := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "audio/mpeg")
		_, _ = w.Write([]byte("mono-audio"))
	}))
	t.Cleanup(media.Close)

	var sawMonoFlag bool
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/__api/mono/conversation":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			if cc, ok := body["client_context"].(map[string]any); ok && cc["is_mono_app"] == true {
				sawMonoFlag = true
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"conversation_id": "mono-conv-1", "job_id": "mono-job-1"})
		case r.Method == http.MethodGet && r.URL.Path == "/__api/mono/conversations/mono-conv-1/stream":
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprint(w, "event: heartbeat\ndata: {}\n\n")
			_, _ = fmt.Fprint(w, "event: activity\ndata: {\"label\":\"Composing\"}\n\n")
			_, _ = fmt.Fprint(w, "event: generated_title\ndata: {\"title\":\"Mono Dream\"}\n\n")
			_, _ = fmt.Fprint(w, "event: task_status\ndata: {\"state\":{\"status\":\"succeeded\"},\"clip_id\":\"mono-clip-1\"}\n\n")
			_, _ = fmt.Fprint(w, "event: run_ended\ndata: {\"outcome\":\"completed\"}\n\n")
		case r.Method == http.MethodPost && r.URL.Path == "/__api/clips":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"clips": []map[string]any{
					{"id": "mono-clip-1", "title": "Mono Dream", "audio_url": media.URL + "/mono.mp3", "duration": 64.0},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(upstream.Close)

	_, db, handler := newStudioTestServer(t, upstream.URL)
	if _, err := db.CreateAccount(context.Background(), domain.Account{
		Email:        "mono@example.test",
		ProtocolMode: "bearer",
		FlowBearer:   "mono-bearer",
	}); err != nil {
		t.Fatalf("CreateAccount() error = %v", err)
	}

	req := httptest.NewRequest(http.MethodPost, "/v1/music/generate", strings.NewReader(`{"model":"lyria-4","mode":"chat","protocol":"mono","prompt":"ambient chill"}`))
	req.Header.Set("Authorization", "Bearer studio-key")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("Mono generate status = %d body = %s", rec.Code, rec.Body.String())
	}
	if !sawMonoFlag {
		t.Fatalf("expected client_context.is_mono_app=true in Mono request")
	}
	if !strings.Contains(rec.Body.String(), "mono-clip-1") {
		t.Fatalf("expected mono-clip-1 in response, got: %s", rec.Body.String())
	}
}

func TestStudioStemsDownloadUploadCoverVideoAndSettings(t *testing.T) {
	var (
		modelsCalls atomic.Int32
		wmEnabled   atomic.Bool
	)
	wmEnabled.Store(true)

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/__api/stems/clip/clip-s1":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"stems": map[string]string{
					"vocals":       base64.StdEncoding.EncodeToString([]byte("vocals-m4a-bytes")),
					"instrumental": base64.StdEncoding.EncodeToString([]byte("inst-m4a-bytes")),
				},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/__api/download/audio/clip-s1":
			w.Header().Set("Content-Type", "audio/wav")
			_, _ = w.Write([]byte("RIFF-WAV-STREAM"))
		case r.Method == http.MethodPost && r.URL.Path == "/__api/producer/upload-audio":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"clip_id": "up-1", "operation_id": "op-up-1"})
		case r.Method == http.MethodGet && r.URL.Path == "/__api/producer/upload-audio/up-1/upload-check-status":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "complete", "decision": "allowed", "has_vocals": true, "has_cid_match": false})
		case r.Method == http.MethodPost && r.URL.Path == "/__api/producer/upload-audio/up-1/confirm":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"clip_id": "up-1"})
		case r.Method == http.MethodPost && r.URL.Path == "/__api/producer/upload-audio/up-1/remove-vocals":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"clip_id": "up-1-novocals", "status": "ok"})
		case r.Method == http.MethodGet && r.URL.Path == "/__api/v2/clip/up-1/transcription-status":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "complete", "lyrics": "hello world"})
		case r.Method == http.MethodPost && r.URL.Path == "/__api/generate/image":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"image_id": "img-77", "image_url": ""})
		case r.Method == http.MethodPost && r.URL.Path == "/__api/video/generate":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"job_id": "vjob-1"})
		case r.Method == http.MethodGet && r.URL.Path == "/__api/video/status/vjob-1":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "complete", "video_id": "vid-1", "video_url": ""})
		case r.Method == http.MethodGet && r.URL.Path == "/__api/music-video/social-quota":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"remaining": 5})
		case r.Method == http.MethodGet && r.URL.Path == "/__api/models":
			modelsCalls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"models": []map[string]any{{"public_name": "Lyria 4", "is_default": true}},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/__api/users/settings/enable-watermark":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"enable_watermark": wmEnabled.Load()})
		case r.Method == http.MethodPatch && r.URL.Path == "/__api/users/settings/enable-watermark":
			var body struct {
				EnableWatermark bool `json:"enable_watermark"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			wmEnabled.Store(body.EnableWatermark)
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodGet && r.URL.Path == "/__api/users/settings/safe-mode":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"safe_mode": false})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(upstream.Close)

	_, db, handler := newStudioTestServer(t, upstream.URL)
	if _, err := db.CreateAccount(context.Background(), domain.Account{
		Email:            "studio@example.test",
		ProtocolMode:     "bearer",
		FlowBearer:       "studio-bearer",
		SubscriptionTier: "member",
	}); err != nil {
		t.Fatalf("CreateAccount() error = %v", err)
	}

	// 1) Stems separation + local caching
	req := httptest.NewRequest(http.MethodGet, "/v1/music/clips/clip-s1/stems", nil)
	req.Header.Set("Authorization", "Bearer studio-key")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "https://cdn.example.test/tmp/") || !strings.Contains(rec.Body.String(), "vocals") {
		t.Fatalf("stems failed: status=%d body=%s", rec.Code, rec.Body.String())
	}

	// 2) Streaming WAV download
	dlReq := httptest.NewRequest(http.MethodGet, "/v1/music/clips/clip-s1/download?format=wav&api_key=studio-key", nil)
	dlRec := httptest.NewRecorder()
	handler.ServeHTTP(dlRec, dlReq)
	if dlRec.Code != http.StatusOK || dlRec.Body.String() != "RIFF-WAV-STREAM" {
		t.Fatalf("download failed: status=%d body=%q", dlRec.Code, dlRec.Body.String())
	}

	// 3) Audio Upload + Check + Confirm
	var formBuf bytes.Buffer
	mw := multipart.NewWriter(&formBuf)
	fw, _ := mw.CreateFormFile("file", "demo.mp3")
	_, _ = io.WriteString(fw, "fake-upload-audio")
	_ = mw.Close()
	upReq := httptest.NewRequest(http.MethodPost, "/v1/music/upload", &formBuf)
	upReq.Header.Set("Authorization", "Bearer studio-key")
	upReq.Header.Set("Content-Type", mw.FormDataContentType())
	upRec := httptest.NewRecorder()
	handler.ServeHTTP(upRec, upReq)
	if upRec.Code != http.StatusOK || !strings.Contains(upRec.Body.String(), `"clip_id":"up-1"`) {
		t.Fatalf("upload failed: status=%d body=%s", upRec.Code, upRec.Body.String())
	}

	// 4) Remove vocals & transcription
	rvReq := httptest.NewRequest(http.MethodPost, "/v1/music/clips/up-1/remove-vocals", strings.NewReader(`{}`))
	rvReq.Header.Set("Authorization", "Bearer studio-key")
	rvRec := httptest.NewRecorder()
	handler.ServeHTTP(rvRec, rvReq)
	if rvRec.Code != http.StatusOK || !strings.Contains(rvRec.Body.String(), "up-1-novocals") {
		t.Fatalf("remove-vocals failed: %d %s", rvRec.Code, rvRec.Body.String())
	}

	trReq := httptest.NewRequest(http.MethodGet, "/v1/music/clips/up-1/transcription", nil)
	trReq.Header.Set("Authorization", "Bearer studio-key")
	trRec := httptest.NewRecorder()
	handler.ServeHTTP(trRec, trReq)
	if trRec.Code != http.StatusOK || !strings.Contains(trRec.Body.String(), "hello world") {
		t.Fatalf("transcription failed: %d %s", trRec.Code, trRec.Body.String())
	}

	// 5) Cover image & Veo video & quota
	covReq := httptest.NewRequest(http.MethodPost, "/v1/images/generations", strings.NewReader(`{"prompt":"neon synth"}`))
	covReq.Header.Set("Authorization", "Bearer studio-key")
	covRec := httptest.NewRecorder()
	handler.ServeHTTP(covRec, covReq)
	if covRec.Code != http.StatusOK || !strings.Contains(covRec.Body.String(), "img-77") {
		t.Fatalf("cover image failed: %d %s", covRec.Code, covRec.Body.String())
	}

	vidReq := httptest.NewRequest(http.MethodPost, "/v1/video/generate", strings.NewReader(`{"image_id":"img-77","prompt":"slow zoom","wait":true}`))
	vidReq.Header.Set("Authorization", "Bearer studio-key")
	vidRec := httptest.NewRecorder()
	handler.ServeHTTP(vidRec, vidReq)
	if vidRec.Code != http.StatusOK || !strings.Contains(vidRec.Body.String(), "vid-1") {
		t.Fatalf("video generate failed: %d %s", vidRec.Code, vidRec.Body.String())
	}

	// 6) Upstream models cached across repeated requests
	for i := 0; i < 3; i++ {
		mReq := httptest.NewRequest(http.MethodGet, "/v1/models/upstream", nil)
		mReq.Header.Set("Authorization", "Bearer studio-key")
		mRec := httptest.NewRecorder()
		handler.ServeHTTP(mRec, mReq)
		if mRec.Code != http.StatusOK {
			t.Fatalf("upstream models failed: %d", mRec.Code)
		}
	}
	if modelsCalls.Load() != 1 {
		t.Fatalf("expected 1 cached upstream models call, got %d", modelsCalls.Load())
	}

	// 7) Watermark settings update
	setReq := httptest.NewRequest(http.MethodPatch, "/v1/account/settings", strings.NewReader(`{"enable_watermark":false}`))
	setReq.Header.Set("Authorization", "Bearer studio-key")
	setRec := httptest.NewRecorder()
	handler.ServeHTTP(setRec, setReq)
	if setRec.Code != http.StatusOK || !strings.Contains(setRec.Body.String(), `"enable_watermark":false`) {
		t.Fatalf("update settings failed: %d %s", setRec.Code, setRec.Body.String())
	}
}

func TestStudioRateLimitCooldownFailsOverWithoutBanning(t *testing.T) {
	media := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "audio/mpeg")
		_, _ = w.Write([]byte("ok-audio"))
	}))
	t.Cleanup(media.Close)

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		if auth == "Bearer bearer-limited" {
			w.Header().Set("X-RateLimit-Retry-After", "60")
			http.Error(w, "rate limited", http.StatusTooManyRequests)
			return
		}
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/__api/conversation":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"job_id": "job-ok"})
		case r.Method == http.MethodGet && r.URL.Path == "/__api/messages/job-ok/stream":
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprint(w, "event: part\ndata: {\"status\":\"end\",\"part\":{\"part_kind\":\"tool-return\",\"tool_name\":\"lyria__generate_song\",\"content\":{\"clip_id\":\"clip-ok\"}}}\n\nevent: final\ndata: {}\n\n")
		case r.Method == http.MethodPost && r.URL.Path == "/__api/clips":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"clips": []map[string]any{{"id": "clip-ok", "title": "Recovered", "audio_url": media.URL + "/ok.mp3"}}})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(upstream.Close)

	srv, db, handler := newStudioTestServer(t, upstream.URL)
	id1, _ := db.CreateAccount(context.Background(), domain.Account{Email: "limited@example.test", ProtocolMode: "bearer", FlowBearer: "bearer-limited"})
	_, _ = db.CreateAccount(context.Background(), domain.Account{Email: "healthy@example.test", ProtocolMode: "bearer", FlowBearer: "bearer-healthy"})

	req := httptest.NewRequest(http.MethodPost, "/v1/music/generations", strings.NewReader(`{"model":"lyria-4","prompt":"cool jazz"}`))
	req.Header.Set("Authorization", "Bearer studio-key")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "clip-ok") {
		t.Fatalf("expected failover to healthy account on 429, got %d %s", rec.Code, rec.Body.String())
	}

	// Verify account 1 is in cooldown, STILL active, and has 0 error_count!
	if _, cooling := srv.accounts.CooldownUntil(id1); !cooling {
		t.Fatalf("expected account %d to be placed in rate-limit cooldown", id1)
	}
	acc1, err := db.GetAccount(context.Background(), id1)
	if err != nil {
		t.Fatalf("GetAccount() error = %v", err)
	}
	if !acc1.IsActive || acc1.ErrorCount != 0 {
		t.Fatalf("rate-limited account should not be penalized or banned: %+v", acc1)
	}
}

func TestStudioRealtimeWebSocketBridge(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(r *http.Request) bool { return true }}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/ws/realtime" {
			http.NotFound(w, r)
			return
		}
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		var auth map[string]any
		if err := conn.ReadJSON(&auth); err != nil {
			return
		}
		if auth["type"] != "authenticate" || auth["token"] != "ws-jwt-token" {
			_ = conn.WriteJSON(map[string]any{"type": "error", "message": "bad auth"})
			return
		}
		_ = conn.WriteJSON(map[string]any{"type": "authenticated"})
		var cmd map[string]any
		if err := conn.ReadJSON(&cmd); err != nil {
			return
		}
		_ = conn.WriteJSON(map[string]any{"type": "state", "echo": cmd["type"]})
	}))
	t.Cleanup(upstream.Close)

	_, db, handler := newStudioTestServer(t, upstream.URL)
	if _, err := db.CreateAccount(context.Background(), domain.Account{
		Email:        "ws@example.test",
		ProtocolMode: "bearer",
		FlowBearer:   "ws-jwt-token",
	}); err != nil {
		t.Fatalf("CreateAccount() error = %v", err)
	}
	apiSrv := httptest.NewServer(handler)
	t.Cleanup(apiSrv.Close)

	wsURL := "ws" + strings.TrimPrefix(apiSrv.URL, "http") + "/v1/realtime/music?api_key=studio-key"
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("Dial(%s) error = %v", wsURL, err)
	}
	defer conn.Close()

	var first map[string]any
	if err := conn.ReadJSON(&first); err != nil {
		t.Fatalf("ReadJSON(auth) error = %v", err)
	}
	if first["type"] != "authenticated" {
		t.Fatalf("first WS message = %+v, want authenticated", first)
	}
	if err := conn.WriteJSON(map[string]any{"type": "setPrompts", "prompts": []map[string]any{{"text": "ambient", "weight": 1.0}}}); err != nil {
		t.Fatalf("WriteJSON(setPrompts) error = %v", err)
	}
	var second map[string]any
	if err := conn.ReadJSON(&second); err != nil {
		t.Fatalf("ReadJSON(echo) error = %v", err)
	}
	if second["type"] != "state" || second["echo"] != "setPrompts" {
		t.Fatalf("unexpected WS echo: %+v", second)
	}
}

func seedStudioTestAccount(t *testing.T, db *store.Store) {
	t.Helper()
	if _, err := db.CreateAccount(context.Background(), domain.Account{
		Email:        "qa@example.test",
		ProtocolMode: "bearer",
		FlowBearer:   "test-bearer-token",
		IsActive:     true,
		Credits:      100,
	}); err != nil {
		t.Fatalf("CreateAccount() error = %v", err)
	}
}

func TestStudioBatchDownloadStreamsZip(t *testing.T) {
	zipBytes := []byte("PK\x03\x04fake-zip-archive-payload")
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/__api/batch-download-clip" {
			http.NotFound(w, r)
			return
		}
		var body struct {
			ClipIDs []string `json:"clip_ids"`
			Format  string   `json:"format"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Fatalf("decode batch-download body: %v", err)
		}
		if len(body.ClipIDs) != 1 || body.ClipIDs[0] != "clip-zip-1" || body.Format != "mp3" {
			t.Fatalf("unexpected batch-download request: %+v", body)
		}
		w.Header().Set("Content-Type", "application/zip")
		w.Header().Set("Content-Disposition", `attachment; filename="tracks.zip"`)
		_, _ = w.Write(zipBytes)
	}))
	t.Cleanup(upstream.Close)

	_, db, handler := newStudioTestServer(t, upstream.URL)
	seedStudioTestAccount(t, db)

	req := httptest.NewRequest(http.MethodPost, "/v1/music/clips/batch-download", strings.NewReader(`{"clip_ids":["clip-zip-1"],"format":"mp3"}`))
	req.Header.Set("Authorization", "Bearer studio-key")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("batch-download status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "application/zip") {
		t.Fatalf("unexpected Content-Type = %q", ct)
	}
	if !bytes.Equal(rec.Body.Bytes(), zipBytes) {
		t.Fatalf("unexpected zip bytes: %x", rec.Body.Bytes())
	}

	// Invalid format must be rejected with 400.
	badReq := httptest.NewRequest(http.MethodPost, "/v1/music/clips/batch-download", strings.NewReader(`{"clip_ids":["clip-zip-1"],"format":"ogg"}`))
	badReq.Header.Set("Authorization", "Bearer studio-key")
	badRec := httptest.NewRecorder()
	handler.ServeHTTP(badRec, badReq)
	if badRec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for unsupported format, got %d", badRec.Code)
	}
}

func TestStudioCoverImageFallbackURL(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/__api/generate/image" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		// Upstream returns only image_id without url field.
		_, _ = w.Write([]byte(`{"image_id":"00000000-0000-0000-0000-000000000042"}`))
	}))
	t.Cleanup(upstream.Close)

	_, db, handler := newStudioTestServer(t, upstream.URL)
	seedStudioTestAccount(t, db)
	// Keep test offline/hermetic by disabling local media caching for this assertion.
	if err := db.UpdateCacheConfig(context.Background(), domain.CacheConfig{Enabled: false}); err != nil {
		t.Fatalf("UpdateCacheConfig() error = %v", err)
	}

	req := httptest.NewRequest(http.MethodPost, "/v1/music/cover", strings.NewReader(`{"prompt":"retro neon vinyl"}`))
	req.Header.Set("Authorization", "Bearer studio-key")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("cover status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var payload struct {
		ImageID string `json:"image_id"`
		URL     string `json:"url"`
		Data    []struct {
			ImageID     string `json:"image_id"`
			URL         string `json:"url"`
			OriginalURL string `json:"original_url"`
		} `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("unmarshal cover response: %v", err)
	}
	wantURL := "https://media.flowmusic.app/assets/00000000-0000-0000-0000-000000000042.jpg"
	if payload.URL != wantURL || len(payload.Data) != 1 || payload.Data[0].URL != wantURL || payload.Data[0].OriginalURL != wantURL {
		t.Fatalf("expected canonical CDN fallback URL %q, got %+v", wantURL, payload)
	}
}

func TestStudioMonoWaitsForDelayedClipAudio(t *testing.T) {
	var clipsCalls atomic.Int32
	media := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "audio/mp4")
		_, _ = w.Write([]byte("delayed-mono-audio"))
	}))
	t.Cleanup(media.Close)

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/__api/mono/conversation":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"conversation_id":"conv-mono-delay","job_id":"job-mono-delay"}`))
		case r.URL.Path == "/__api/mono/conversations/conv-mono-delay/stream":
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprint(w, "event: part_finalized\ndata: {\"part\":{\"part_kind\":\"tool-return\",\"tool_name\":\"lyria__generate_song_async\",\"content\":{\"clip_id_a\":\"clip-mono-delayed\",\"operation_id_a\":\"op-mono-delayed\",\"estimated_time\":35.0}}}\n\n")
			_, _ = fmt.Fprint(w, "event: complete\ndata: {\"type\":\"complete\"}\n\n")
		case r.URL.Path == "/__api/clips":
			n := clipsCalls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			if n == 1 {
				// First call: clip not yet written / audio not ready
				_, _ = w.Write([]byte(`{"clips":{}}`))
				return
			}
			_, _ = fmt.Fprintf(w, `{"clips":{"clip-mono-delayed":{"id":"clip-mono-delayed","title":"Delayed Mono","audio_url":"%s/delayed.m4a"}}}`, media.URL)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(upstream.Close)

	_, db, handler := newStudioTestServer(t, upstream.URL)
	seedStudioTestAccount(t, db)

	req := httptest.NewRequest(http.MethodPost, "/v1/music/generate", strings.NewReader(`{"model":"lyria-4","mode":"chat","protocol":"mono","prompt":"dreamy synthwave"}`))
	req.Header.Set("Authorization", "Bearer studio-key")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("mono delayed status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "clip-mono-delayed") || !strings.Contains(rec.Body.String(), "Delayed Mono") {
		t.Fatalf("expected delayed mono clip in response, got %s", rec.Body.String())
	}
	if clipsCalls.Load() < 2 {
		t.Fatalf("expected WaitForClipsReady to poll /__api/clips at least twice, got %d", clipsCalls.Load())
	}
}

func TestStudioDSPTrimAndTempoShift(t *testing.T) {
	media := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "audio/mp4")
		_, _ = w.Write([]byte("dsp-audio-bytes"))
	}))
	t.Cleanup(media.Close)

	var seenGraphs []string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/__api/producer/tool-call":
			var body struct {
				Part struct {
					ToolName string         `json:"tool_name"`
					Args     map[string]any `json:"args"`
				} `json:"part"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			if body.Part.ToolName != "audio__apply_effect" {
				t.Fatalf("unexpected tool_name %q", body.Part.ToolName)
			}
			rawArgs, _ := json.Marshal(body.Part.Args)
			seenGraphs = append(seenGraphs, string(rawArgs))
			jobID := fmt.Sprintf("dsp-job-%d", len(seenGraphs))
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"job_id": jobID, "conversation_id": "conv-dsp"})
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/__api/messages/dsp-job-"):
			idx := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/__api/messages/dsp-job-"), "/stream")
			w.Header().Set("Content-Type", "text/event-stream")
			// Emit stringified JSON tool-return content containing result_clip_id (matches live FlowMusic edge case).
			_, _ = fmt.Fprintf(w, "event: part\ndata: {\"status\":\"final\",\"part\":{\"part_kind\":\"tool-return\",\"tool_name\":\"audio__apply_effect\",\"content\":\"{\\\"result_clip_id\\\":\\\"clip-dsp-%s\\\"}\"}}\n\nevent: final\ndata: {}\n\n", idx)
		case r.Method == http.MethodPost && r.URL.Path == "/__api/clips":
			var body struct {
				ClipIDs []string `json:"clip_ids"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			clipsMap := map[string]any{}
			for _, id := range body.ClipIDs {
				clipsMap[id] = map[string]any{"id": id, "title": "DSP " + id, "audio_url": media.URL + "/" + id + ".m4a"}
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"clips": clipsMap})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(upstream.Close)

	_, db, handler := newStudioTestServer(t, upstream.URL)
	seedStudioTestAccount(t, db)

	// 1) POST /v1/music/clips/{id}/trim
	trimReq := httptest.NewRequest(http.MethodPost, "/v1/music/clips/clip-src-1/trim", strings.NewReader(`{"start_s":5.0,"end_s":20.5,"title":"Hook Cut"}`))
	trimReq.Header.Set("Authorization", "Bearer studio-key")
	trimRec := httptest.NewRecorder()
	handler.ServeHTTP(trimRec, trimReq)
	if trimRec.Code != http.StatusOK || !strings.Contains(trimRec.Body.String(), "clip-dsp-1") || !strings.Contains(trimRec.Body.String(), "conv-dsp") {
		t.Fatalf("trim failed: status=%d body=%s", trimRec.Code, trimRec.Body.String())
	}

	// 2) POST /v1/music/clips/{id}/tempo
	tempoReq := httptest.NewRequest(http.MethodPost, "/v1/music/clips/clip-src-1/tempo", strings.NewReader(`{"speed":1.15,"semitones":2,"title":"Nightcore"}`))
	tempoReq.Header.Set("Authorization", "Bearer studio-key")
	tempoRec := httptest.NewRecorder()
	handler.ServeHTTP(tempoRec, tempoReq)
	if tempoRec.Code != http.StatusOK || !strings.Contains(tempoRec.Body.String(), "clip-dsp-2") {
		t.Fatalf("tempo failed: status=%d body=%s", tempoRec.Code, tempoRec.Body.String())
	}

	// 3) POST /v1/music/edit with edit_mode: "trim" and "tempo"
	editTrimReq := httptest.NewRequest(http.MethodPost, "/v1/music/edit", strings.NewReader(`{"reference_clip_id":"clip-src-1","edit_mode":"trim","start_s":1,"end_s":10}`))
	editTrimReq.Header.Set("Authorization", "Bearer studio-key")
	editTrimRec := httptest.NewRecorder()
	handler.ServeHTTP(editTrimRec, editTrimReq)
	if editTrimRec.Code != http.StatusOK || !strings.Contains(editTrimRec.Body.String(), "clip-dsp-3") {
		t.Fatalf("edit trim failed: status=%d body=%s", editTrimRec.Code, editTrimRec.Body.String())
	}

	// 4) Validation corner cases must fail fast with 400 (not 502)
	for _, tc := range []struct {
		path string
		body string
	}{
		{"/v1/music/clips/clip-src-1/trim", `{"start_s":20,"end_s":10}`},
		{"/v1/music/clips/clip-src-1/trim", `{"start_s":-1,"end_s":10}`},
		{"/v1/music/clips/clip-src-1/tempo", `{"speed":9.5}`},
		{"/v1/music/clips/clip-src-1/tempo", `{"speed":1.0,"semitones":0}`},
	} {
		req := httptest.NewRequest(http.MethodPost, tc.path, strings.NewReader(tc.body))
		req.Header.Set("Authorization", "Bearer studio-key")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("%s %s expected 400, got %d (%s)", tc.path, tc.body, rec.Code, rec.Body.String())
		}
	}
	if len(seenGraphs) != 3 || !strings.Contains(seenGraphs[0], `"node_type":"Trim"`) || !strings.Contains(seenGraphs[1], `"node_type":"TempoShift"`) {
		t.Fatalf("unexpected DSP graphs sent upstream: %+v", seenGraphs)
	}
}

func TestStudioLibraryLifecycleAndConversations(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPatch && r.URL.Path == "/__api/clips/clip-lib-1":
			_ = json.NewEncoder(w).Encode(map[string]any{"clip": map[string]any{"id": "clip-lib-1", "title": "Renamed", "privacy": "unlisted"}})
		case r.Method == http.MethodPost && r.URL.Path == "/__api/v2/generations/favorite":
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		case r.Method == http.MethodGet && r.URL.Path == "/__api/clips/favorites":
			_ = json.NewEncoder(w).Encode(map[string]any{"clips": []map[string]any{{"id": "clip-lib-1", "title": "Renamed"}}})
		case r.Method == http.MethodGet && r.URL.Path == "/__api/mono/clips/clip-lib-1/lineage":
			_ = json.NewEncoder(w).Encode(map[string]any{"root_clip_id": "clip-root", "nodes": []string{"clip-root", "clip-lib-1"}})
		case r.Method == http.MethodGet && r.URL.Path == "/__api/mono/clips/clip-lib-1/versions":
			_ = json.NewEncoder(w).Encode(map[string]any{"versions": []string{"clip-lib-1"}})
		case r.Method == http.MethodPost && r.URL.Path == "/__api/search/clips":
			_ = json.NewEncoder(w).Encode([]map[string]any{{"id": "clip-lib-1", "title": "Renamed"}})
		case r.Method == http.MethodPost && r.URL.Path == "/__api/clips/delete":
			_ = json.NewEncoder(w).Encode(map[string]any{"deleted": true})
		case r.Method == http.MethodGet && r.URL.Path == "/__api/conversations":
			_ = json.NewEncoder(w).Encode([]map[string]any{{"id": "conv-1", "title": "Session 1"}})
		case r.Method == http.MethodGet && r.URL.Path == "/__api/conversations/conv-1":
			_ = json.NewEncoder(w).Encode(map[string]any{"id": "conv-1", "messages": []any{}})
		case r.Method == http.MethodGet && r.URL.Path == "/__api/conversations/conv-1/running-job":
			_ = json.NewEncoder(w).Encode(map[string]any{"job_id": "job-r1", "status": "idle"})
		case r.Method == http.MethodDelete && r.URL.Path == "/__api/conversations/conv-1":
			_ = json.NewEncoder(w).Encode(map[string]any{"deleted": "conv-1"})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(upstream.Close)

	_, db, handler := newStudioTestServer(t, upstream.URL)
	seedStudioTestAccount(t, db)

	call := func(method, path, body string) *httptest.ResponseRecorder {
		var rdr io.Reader
		if body != "" {
			rdr = strings.NewReader(body)
		}
		req := httptest.NewRequest(method, path, rdr)
		req.Header.Set("Authorization", "Bearer studio-key")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec
	}

	if rec := call(http.MethodPatch, "/v1/music/clips/clip-lib-1", `{"title":"Renamed","privacy":"unlisted"}`); rec.Code != 200 || !strings.Contains(rec.Body.String(), "Renamed") {
		t.Fatalf("patch clip failed: %d %s", rec.Code, rec.Body.String())
	}
	if rec := call(http.MethodPatch, "/v1/music/clips/clip-lib-1", `{"privacy":"secret"}`); rec.Code != 400 {
		t.Fatalf("invalid privacy expected 400, got %d", rec.Code)
	}
	if rec := call(http.MethodPost, "/v1/music/clips/clip-lib-1/favorite", `{"is_favorite":true}`); rec.Code != 200 {
		t.Fatalf("favorite failed: %d %s", rec.Code, rec.Body.String())
	}
	if rec := call(http.MethodGet, "/v1/music/clips/favorites?limit=10", ""); rec.Code != 200 || !strings.Contains(rec.Body.String(), "clip-lib-1") {
		t.Fatalf("favorites list failed: %d %s", rec.Code, rec.Body.String())
	}
	if rec := call(http.MethodGet, "/v1/music/clips/clip-lib-1/lineage", ""); rec.Code != 200 || !strings.Contains(rec.Body.String(), "clip-root") {
		t.Fatalf("lineage failed: %d %s", rec.Code, rec.Body.String())
	}
	if rec := call(http.MethodGet, "/v1/music/clips/clip-lib-1/versions", ""); rec.Code != 200 {
		t.Fatalf("versions failed: %d %s", rec.Code, rec.Body.String())
	}
	if rec := call(http.MethodPost, "/v1/music/search", `{"kind":"clips","query":"Renamed","limit":5}`); rec.Code != 200 || !strings.Contains(rec.Body.String(), "clip-lib-1") {
		t.Fatalf("search failed: %d %s", rec.Code, rec.Body.String())
	}
	if rec := call(http.MethodPost, "/v1/music/search", `{"kind":"invalid","query":"test"}`); rec.Code != 400 {
		t.Fatalf("invalid search kind expected 400, got %d", rec.Code)
	}
	if rec := call(http.MethodDelete, "/v1/music/clips/clip-lib-1", ""); rec.Code != 200 {
		t.Fatalf("delete clip failed: %d %s", rec.Code, rec.Body.String())
	}
	if rec := call(http.MethodPost, "/v1/music/clips/delete", `{"clip_ids":["clip-lib-1"]}`); rec.Code != 200 {
		t.Fatalf("batch delete failed: %d %s", rec.Code, rec.Body.String())
	}
	if rec := call(http.MethodGet, "/v1/music/conversations?limit=20", ""); rec.Code != 200 || !strings.Contains(rec.Body.String(), "conv-1") {
		t.Fatalf("list conversations failed: %d %s", rec.Code, rec.Body.String())
	}
	if rec := call(http.MethodGet, "/v1/music/conversations/conv-1", ""); rec.Code != 200 {
		t.Fatalf("get conversation failed: %d %s", rec.Code, rec.Body.String())
	}
	if rec := call(http.MethodGet, "/v1/music/conversations/conv-1/running-job", ""); rec.Code != 200 || !strings.Contains(rec.Body.String(), "job-r1") {
		t.Fatalf("running-job failed: %d %s", rec.Code, rec.Body.String())
	}
	if rec := call(http.MethodDelete, "/v1/music/conversations/conv-1", ""); rec.Code != 200 {
		t.Fatalf("delete conversation failed: %d %s", rec.Code, rec.Body.String())
	}
}

func TestStudioAudioAnalysisAndLyricsTools(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/__api/clips":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"clips": map[string]any{"clip-an-1": map[string]any{"id": "clip-an-1", "title": "Synth", "audio_url": "https://cdn.example/a.m4a"}}})
		case r.Method == http.MethodPost && r.URL.Path == "/__api/producer/tool-call":
			var body struct {
				Part struct {
					ToolName string `json:"tool_name"`
				} `json:"part"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"job_id": "job-" + body.Part.ToolName, "conversation_id": "conv-an"})
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/__api/messages/job-"):
			tool := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/__api/messages/job-"), "/stream")
			w.Header().Set("Content-Type", "text/event-stream")
			var content string
			switch tool {
			case "audio__caption":
				content = `{"caption":"Warm lo-fi synthwave with analog pads"}`
			case "audio__transcribe":
				content = `{"lyrics":"Midnight lights on the train"}`
			case "lyrics__create":
				content = `{"title":"Neon Rain","lyrics":"[Verse 1]\nNeon rain falls down"}`
			case "lyrics__register":
				content = `{"lyrics_id":"lyr-99"}`
			case "lyrics__edit":
				content = `{"lyrics":"[Verse 1]\nElectric rain falls fast"}`
			}
			_, _ = fmt.Fprintf(w, "event: part\ndata: {\"status\":\"final\",\"part\":{\"part_kind\":\"tool-return\",\"tool_name\":%q,\"content\":%s}}\n\nevent: final\ndata: {}\n\n", tool, content)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(upstream.Close)

	_, db, handler := newStudioTestServer(t, upstream.URL)
	seedStudioTestAccount(t, db)

	call := func(path, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer studio-key")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec
	}

	if rec := call("/v1/music/clips/clip-an-1/caption", `{}`); rec.Code != 200 || !strings.Contains(rec.Body.String(), "Warm lo-fi synthwave") {
		t.Fatalf("caption failed: %d %s", rec.Code, rec.Body.String())
	}
	if rec := call("/v1/music/clips/clip-an-1/transcribe", `{}`); rec.Code != 200 || !strings.Contains(rec.Body.String(), "Midnight lights") {
		t.Fatalf("transcribe failed: %d %s", rec.Code, rec.Body.String())
	}
	if rec := call("/v1/music/lyrics", `{"prompt":"cyberpunk ballad"}`); rec.Code != 200 || !strings.Contains(rec.Body.String(), "Neon Rain") {
		t.Fatalf("lyrics create failed: %d %s", rec.Code, rec.Body.String())
	}
	if rec := call("/v1/music/lyrics/edit", `{"lyrics":"Neon rain falls down","prompt":"make it faster"}`); rec.Code != 200 || !strings.Contains(rec.Body.String(), "Electric rain falls fast") {
		t.Fatalf("lyrics edit failed: %d %s", rec.Code, rec.Body.String())
	}
}

func TestStudioCornerCasesBudgetStatusAndHTMLGuard(t *testing.T) {
	var upstreamHits atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamHits.Add(1)
		switch {
		case r.URL.Path == "/__api/clips":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"clips":{}}`))
		case r.URL.Path == "/__api/download/audio/clip-html":
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			_, _ = w.Write([]byte("<html><body>WAF Challenge</body></html>"))
		case r.URL.Path == "/__api/mono/conversation":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"conversation_id":"conv-clarify","job_id":"job-clarify"}`))
		case r.URL.Path == "/__api/mono/conversations/conv-clarify/stream":
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprint(w, "event: part\ndata: {\"part\":{\"part_kind\":\"text\",\"content\":\"What tempo and mood would you like?\"}}\n\nevent: run_ended\ndata: {\"outcome\":\"completed\"}\n\n")
		case r.URL.Path == "/__api/conversations/conv-clarify/running-job":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{}`))
		default:
			http.Error(w, `{"detail":"not found upstream"}`, http.StatusNotFound)
		}
	}))
	t.Cleanup(upstream.Close)

	_, db, handler := newStudioTestServer(t, upstream.URL)
	seedStudioTestAccount(t, db)

	// 1) dry_run returns credit estimate without hitting upstream (deprecated lyria-pro resolves to lyria = 5 credits)
	dryReq := httptest.NewRequest(http.MethodPost, "/v1/music/generate", strings.NewReader(`{"model":"lyria-pro","prompt":"symphony","dry_run":true}`))
	dryReq.Header.Set("Authorization", "Bearer studio-key")
	dryRec := httptest.NewRecorder()
	handler.ServeHTTP(dryRec, dryReq)
	if dryRec.Code != http.StatusOK || !strings.Contains(dryRec.Body.String(), `"estimated_credits":5`) || !strings.Contains(dryRec.Body.String(), `"model":"lyria"`) || upstreamHits.Load() != 0 {
		t.Fatalf("dry_run failed: code=%d hits=%d body=%s", dryRec.Code, upstreamHits.Load(), dryRec.Body.String())
	}

	// 2) max_credits guard fails closed with 402 without hitting upstream
	budgetReq := httptest.NewRequest(http.MethodPost, "/v1/music/generate", strings.NewReader(`{"model":"lyria-4","prompt":"jazz","max_credits":1}`))
	budgetReq.Header.Set("Authorization", "Bearer studio-key")
	budgetRec := httptest.NewRecorder()
	handler.ServeHTTP(budgetRec, budgetReq)
	if budgetRec.Code != http.StatusPaymentRequired || upstreamHits.Load() != 0 {
		t.Fatalf("max_credits guard expected 402 & 0 hits, got code=%d hits=%d body=%s", budgetRec.Code, upstreamHits.Load(), budgetRec.Body.String())
	}

	// 3) Missing clip returns 404 (not 502)
	notFoundReq := httptest.NewRequest(http.MethodGet, "/v1/music/clips/00000000-0000-0000-0000-000000000000", nil)
	notFoundReq.Header.Set("Authorization", "Bearer studio-key")
	notFoundRec := httptest.NewRecorder()
	handler.ServeHTTP(notFoundRec, notFoundReq)
	if notFoundRec.Code != http.StatusNotFound {
		t.Fatalf("missing clip expected 404, got %d (%s)", notFoundRec.Code, notFoundRec.Body.String())
	}

	// 4) Download HTML error page must be rejected with 502 (never proxied as audio)
	htmlReq := httptest.NewRequest(http.MethodGet, "/v1/music/clips/clip-html/download?format=mp3", nil)
	htmlReq.Header.Set("Authorization", "Bearer studio-key")
	htmlRec := httptest.NewRecorder()
	handler.ServeHTTP(htmlRec, htmlReq)
	if htmlRec.Code != http.StatusBadGateway || !strings.Contains(htmlRec.Body.String(), "unexpected text/html") {
		t.Fatalf("HTML download guard failed: code=%d body=%s", htmlRec.Code, htmlRec.Body.String())
	}

	// 5) Mono chat clarifying question surfaces conversation_id & producer text
	monoReq := httptest.NewRequest(http.MethodPost, "/v1/music/generate", strings.NewReader(`{"model":"lyria-4","mode":"chat","protocol":"mono","prompt":"make something"}`))
	monoReq.Header.Set("Authorization", "Bearer studio-key")
	monoRec := httptest.NewRecorder()
	handler.ServeHTTP(monoRec, monoReq)
	if !strings.Contains(monoRec.Body.String(), "conv-clarify") || !strings.Contains(monoRec.Body.String(), "What tempo and mood") {
		t.Fatalf("expected mono clarifying question diagnostics, got %d %s", monoRec.Code, monoRec.Body.String())
	}
}

func TestStudioSongPlanConvertEditAndAudioGenerations(t *testing.T) {
	var mu sync.Mutex
	var toolCalls []struct {
		ToolName string
		Args     map[string]any
	}
	var upstreamBase string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/__api/producer/tool-call" || r.URL.Path == "/__api/mono/tool-call":
			var body struct {
				Part struct {
					ToolName string         `json:"tool_name"`
					Args     map[string]any `json:"args"`
				} `json:"part"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			toolName := body.Part.ToolName
			args := body.Part.Args
			mu.Lock()
			toolCalls = append(toolCalls, struct {
				ToolName string
				Args     map[string]any
			}{ToolName: toolName, Args: args})
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"conversation_id":"conv-spec","job_id":"job-%s"}`, toolName)
		case strings.HasPrefix(r.URL.Path, "/__api/messages/job-lyria__write_song_plan/stream"):
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprint(w, "event: part\ndata: {\"part\":{\"part_kind\":\"tool-return\",\"tool_name\":\"lyria__write_song_plan\",\"content\":{\"song_plan_id\":\"plan-777\",\"title\":\"Spec Plan\",\"lyrics\":\"[Verse] hello\"}}}\n\ndata: [DONE]\n\n")
		case strings.HasPrefix(r.URL.Path, "/__api/messages/job-lyria__generate_song/stream"):
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprint(w, "event: part\ndata: {\"part\":{\"part_kind\":\"tool-return\",\"tool_name\":\"lyria__generate_song\",\"content\":{\"clip_id\":\"clip-spec-1\"}}}\n\ndata: [DONE]\n\n")
		case strings.HasPrefix(r.URL.Path, "/__api/messages/job-audio__convert_format/stream"):
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprint(w, "event: part\ndata: {\"part\":{\"part_kind\":\"tool-return\",\"tool_name\":\"audio__convert_format\",\"content\":{\"clip_id\":\"clip-spec-wav\"}}}\n\ndata: [DONE]\n\n")
		case r.URL.Path == "/__api/clips":
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"clips":{
				"clip-spec-1":{"id":"clip-spec-1","title":"Spec Track","audio_url":"%s/spec.mp3","wav_url":"%s/spec.wav","duration":{"status":"completed","value":"42.0"}},
				"clip-spec-wav":{"id":"clip-spec-wav","title":"Spec Track WAV","audio_url":"%s/spec.mp3","wav_url":"%s/spec.wav","duration":{"status":"completed","value":"42.0"}}
			}}`, upstreamBase, upstreamBase, upstreamBase, upstreamBase)
		case r.URL.Path == "/spec.mp3" || r.URL.Path == "/spec.wav":
			w.Header().Set("Content-Type", "audio/mpeg")
			_, _ = w.Write([]byte("ID3mockaudio"))
		default:
			http.Error(w, `{"detail":"not found"}`, http.StatusNotFound)
		}
	}))
	upstreamBase = upstream.URL
	t.Cleanup(upstream.Close)

	_, db, handler := newStudioTestServer(t, upstream.URL)
	seedStudioTestAccount(t, db)

	// 1) POST /v1/music/song-plan
	planReq := httptest.NewRequest(http.MethodPost, "/v1/music/song-plan", strings.NewReader(`{
		"model":"lyria-4",
		"prompt":"cinematic synthwave",
		"duration_s":42.5,
		"negative_prompt":"heavy drums",
		"bpm":118
	}`))
	planReq.Header.Set("Authorization", "Bearer studio-key")
	planRec := httptest.NewRecorder()
	handler.ServeHTTP(planRec, planReq)
	if planRec.Code != http.StatusOK || !strings.Contains(planRec.Body.String(), `"song_plan_id":"plan-777"`) {
		t.Fatalf("POST /v1/music/song-plan failed: code=%d body=%s", planRec.Code, planRec.Body.String())
	}

	// 2) POST /v1/music/generate with song_plan_id skips lyria__write_song_plan and records request_logs
	genReq := httptest.NewRequest(http.MethodPost, "/v1/music/generate", strings.NewReader(`{
		"model":"lyria-4",
		"song_plan_id":"plan-777",
		"conversation_id":"conv-spec",
		"prompt_strength":0.85
	}`))
	genReq.Header.Set("Authorization", "Bearer studio-key")
	genRec := httptest.NewRecorder()
	handler.ServeHTTP(genRec, genReq)
	if genRec.Code != http.StatusOK || !strings.Contains(genRec.Body.String(), `"clip-spec-1"`) {
		t.Fatalf("POST /v1/music/generate with song_plan_id failed: code=%d body=%s", genRec.Code, genRec.Body.String())
	}

	// Verify request_logs entry was written for direct studio generation
	logs, err := db.GetLogs(context.Background(), 20)
	if err != nil {
		t.Fatalf("GetLogs() error = %v", err)
	}
	if len(logs) == 0 || logs[0].StatusCode != 200 || logs[0].StatusText != "success" {
		t.Fatalf("expected successful studio request_logs entry, got %+v", logs)
	}

	// 3) POST /v1/music/edit with multi-ref + start_s fallback + extend_s > 180 (up to 307s)
	editReq := httptest.NewRequest(http.MethodPost, "/v1/music/edit", strings.NewReader(`{
		"edit_mode":"extend",
		"reference_clip_ids":["clip-a","clip-b"],
		"start_s":60,
		"extend_s":240,
		"negative_prompt":"screeching guitar",
		"prompt":"smooth outro"
	}`))
	editReq.Header.Set("Authorization", "Bearer studio-key")
	editRec := httptest.NewRecorder()
	handler.ServeHTTP(editRec, editReq)
	if editRec.Code != http.StatusOK {
		t.Fatalf("POST /v1/music/edit failed: code=%d body=%s", editRec.Code, editRec.Body.String())
	}

	// 4) POST /v1/music/clips/{id}/convert
	convReq := httptest.NewRequest(http.MethodPost, "/v1/music/clips/clip-spec-1/convert", strings.NewReader(`{"format":"wav"}`))
	convReq.Header.Set("Authorization", "Bearer studio-key")
	convRec := httptest.NewRecorder()
	handler.ServeHTTP(convRec, convReq)
	if convRec.Code != http.StatusOK || !strings.Contains(convRec.Body.String(), `"format":"wav"`) {
		t.Fatalf("POST /v1/music/clips/{id}/convert failed: code=%d body=%s", convRec.Code, convRec.Body.String())
	}

	// 5) POST /v1/audio/generations forwards structured studio params (duration_s, negative_prompt, instrumental)
	audioReq := httptest.NewRequest(http.MethodPost, "/v1/audio/generations", strings.NewReader(`{
		"model":"lyria-4",
		"prompt":"lofi beats",
		"duration_s":35,
		"negative_prompt":"vocals",
		"instrumental":true
	}`))
	audioReq.Header.Set("Authorization", "Bearer studio-key")
	audioRec := httptest.NewRecorder()
	handler.ServeHTTP(audioRec, audioReq)
	if audioRec.Code != http.StatusOK || !strings.Contains(audioRec.Body.String(), `"clip-spec-1"`) {
		t.Fatalf("POST /v1/audio/generations structured params failed: code=%d body=%s", audioRec.Code, audioRec.Body.String())
	}

	// Inspect recorded upstream tool calls
	mu.Lock()
	defer mu.Unlock()
	// Sequence:
	// [0] song-plan: lyria__write_song_plan (with 42.5s / 43s + avoid: heavy drums + 118 BPM)
	// [1] generate(song_plan_id): lyria__generate_song (skipped write_song_plan!)
	// [2] edit(extend): lyria__write_song_plan (with 2 reference_clip_ids, 240s, avoid: screeching guitar)
	// [3] edit(extend): lyria__generate_song
	// [4] convert: audio__convert_format
	// [5] audio/generations: lyria__write_song_plan (with 35s + avoid: vocals + instrumental)
	// [6] audio/generations: lyria__generate_song
	if len(toolCalls) != 7 {
		t.Fatalf("expected 7 tool calls, got %d: %+v", len(toolCalls), toolCalls)
	}
	if toolCalls[0].ToolName != "lyria__write_song_plan" || toolCalls[1].ToolName != "lyria__generate_song" {
		t.Fatalf("expected song_plan_id generate to skip write_song_plan, got %+v", toolCalls[:2])
	}
	if gotPlan, _ := toolCalls[1].Args["song_plan_id"].(string); gotPlan != "plan-777" {
		t.Fatalf("expected song_plan_id=plan-777, got %+v", toolCalls[1].Args)
	}
	planIntent, _ := toolCalls[0].Args["user_intent"].(string)
	if !strings.Contains(planIntent, "avoid: heavy drums") || !strings.Contains(planIntent, "118 bpm") || !strings.Contains(planIntent, "length 0:43") {
		t.Fatalf("unexpected song-plan user_intent: %q", planIntent)
	}
	editRefs, _ := toolCalls[2].Args["reference_clip_ids"].([]any)
	editRegions, _ := toolCalls[2].Args["region_edits"].([]any)
	editIntent, _ := toolCalls[2].Args["user_intent"].(string)
	if len(editRefs) != 2 || len(editRegions) != 1 || !strings.Contains(editIntent, "avoid: screeching guitar") {
		t.Fatalf("unexpected edit args: refs=%+v regions=%+v intent=%q", editRefs, editRegions, editIntent)
	}
	region0, _ := editRegions[0].(map[string]any)
	if region0["start_s"] != float64(60) || region0["end_s"] != float64(300) {
		t.Fatalf("expected region_edits[0]={start_s:60,end_s:300}, got %+v", region0)
	}
	if toolCalls[4].ToolName != "audio__convert_format" {
		t.Fatalf("expected audio__convert_format at [4], got %+v", toolCalls[4])
	}
	audioIntent, _ := toolCalls[5].Args["user_intent"].(string)
	if !strings.Contains(audioIntent, "length 0:35") || !strings.Contains(audioIntent, "avoid: vocals") || !strings.Contains(audioIntent, "instrumental") {
		t.Fatalf("unexpected /v1/audio/generations user_intent: %q", audioIntent)
	}
}
