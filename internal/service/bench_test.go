package service

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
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

func BenchmarkExtractSupabaseJWT(b *testing.B) {
	session := map[string]any{
		"access_token":  "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiIxMjM0NTY3ODkwIiwiYXVkIjoiYXV0aGVudGljYXRlZCJ9.signature",
		"refresh_token": "refresh-token-value",
		"user": map[string]any{
			"id":    "3edf5c17-4869-4783-a8e8-a4bb1c8cfe84",
			"email": "bench@example.test",
		},
	}
	raw, _ := json.Marshal(session)
	full := "base64-" + base64.StdEncoding.EncodeToString(raw)
	mid := len(full) / 2
	cookie := fmt.Sprintf("mono_app=1; sb-sb-auth-token.0=%s; sb-sb-auth-token.1=%s", full[:mid], full[mid:])

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			tok := extractSupabaseJWT(cookie)
			if tok == "" {
				b.Fatal("empty jwt")
			}
		}
	})
}

func BenchmarkCompactMusicPrompt(b *testing.B) {
	prompt := "一首可爱猫猫电子流行歌曲，中文，轻快，副歌抓耳；必须直接生成音乐，不要只回复文字，不要解释，不要生成图片和封面，write a catchy chorus song."
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			out := compactMusicPrompt(prompt)
			if out == "" {
				b.Fatal("empty prompt")
			}
		}
	})
}

func BenchmarkParseConversationStreamEvent(b *testing.B) {
	data := `{"status":"end","part":{"part_kind":"tool-return","tool_name":"audio__create_song","args":{"title":"Neon Rain","sound_prompt":"dreamy synthwave 110 bpm"},"content":{"operation_id":"op-123456","clip_ids":["11111111-1111-1111-1111-111111111111","22222222-2222-2222-2222-222222222222"]}}}`
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			ev := parseConversationStreamEvent("part", data)
			if len(ev.ClipIDs) != 2 {
				b.Fatalf("unexpected clips: %+v", ev)
			}
		}
	})
}

func BenchmarkAccountAcquireLeaseContended(b *testing.B) {
	ctx := context.Background()
	dir := b.TempDir()
	cfg := config.Config{
		DataDir:              dir,
		CacheDir:             filepath.Join(dir, "tmp"),
		DatabaseDriver:       "sqlite",
		DatabaseURL:          filepath.Join(dir, "bench.db"),
		DefaultAdminUser:     "admin",
		DefaultAdminPassword: "admin",
		DefaultAPIKey:        "bench-key",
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
	for i := 0; i < 4; i++ {
		if _, err := db.CreateAccount(ctx, domain.Account{
			Email:        fmt.Sprintf("lease-%d@example.test", i),
			ProtocolMode: "bearer",
			FlowBearer:   fmt.Sprintf("bearer-%d", i),
		}); err != nil {
			b.Fatalf("CreateAccount() err=%v", err)
		}
	}
	accounts := NewAccountService(cfg, db, NewFlowMusicClient(cfg))

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			acc, release, err := accounts.AcquireLeaseExcluding(ctx, nil, 10*time.Second)
			if err != nil || acc == nil {
				b.Fatalf("AcquireLeaseExcluding() err=%v", err)
			}
			release()
		}
	})
}

func BenchmarkAccountAcquireReadContended(b *testing.B) {
	ctx := context.Background()
	dir := b.TempDir()
	cfg := config.Config{
		DataDir:              dir,
		CacheDir:             filepath.Join(dir, "tmp"),
		DatabaseDriver:       "sqlite",
		DatabaseURL:          filepath.Join(dir, "bench-read.db"),
		DefaultAdminUser:     "admin",
		DefaultAdminPassword: "admin",
		DefaultAPIKey:        "bench-key",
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
	for i := 0; i < 4; i++ {
		if _, err := db.CreateAccount(ctx, domain.Account{
			Email:        fmt.Sprintf("read-%d@example.test", i),
			ProtocolMode: "bearer",
			FlowBearer:   fmt.Sprintf("bearer-%d", i),
		}); err != nil {
			b.Fatalf("CreateAccount() err=%v", err)
		}
	}
	accounts := NewAccountService(cfg, db, NewFlowMusicClient(cfg))

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			acc, err := accounts.AcquireReadAccount(ctx, 0, nil)
			if err != nil || acc == nil {
				b.Fatalf("AcquireReadAccount() err=%v", err)
			}
		}
	})
}

func BenchmarkSanitizeOutboundCookie4KB(b *testing.B) {
	chunk0 := strings.Repeat("A", 1800)
	chunk1 := strings.Repeat("B", 1800)
	cookie := fmt.Sprintf(
		"mono_app=1; __cf_bm=abc123def456; _ga=GA1.1.123456.7890; sb-sb-auth-token.0=base64-%s; sb-sb-auth-token.1=%s; sb-refresh-token=ref123; cf_clearance=xyz789; locale=en-US",
		chunk0, chunk1,
	)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			out := sanitizeOutboundCookie(cookie)
			if out == "" {
				b.Fatal("empty cookie")
			}
		}
	})
}

func BenchmarkGetHTTPClientCacheHit(b *testing.B) {
	cfg := config.Config{UpstreamTimeout: 10 * time.Second}
	client := NewFlowMusicClient(cfg)
	proxyURL := "http://user:pass@10.10.10.1:8080"
	// Warm the cache once.
	if _, err := client.getHTTPClientForAccount(1, proxyURL); err != nil {
		b.Fatalf("warm getHTTPClientForAccount err=%v", err)
	}
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			c, err := client.getHTTPClientForAccount(1, proxyURL)
			if err != nil || c == nil {
				b.Fatalf("getHTTPClientForAccount err=%v", err)
			}
		}
	})
}

func BenchmarkStreamToolCallResult150Events(b *testing.B) {
	var sb strings.Builder
	sb.WriteString("event: conversation\ndata: {\"conversation_id\":\"conv-bench-1\"}\n\n")
	sb.WriteString("event: part\ndata: {\"status\":\"start\",\"part\":{\"part_kind\":\"tool-call\",\"tool_name\":\"audio__apply_effect\",\"args\":{\"title\":\"Bench FX\"}}}\n\n")
	for i := 0; i < 145; i++ {
		fmt.Fprintf(&sb, "event: part\ndata: {\"status\":\"delta\",\"delta\":\"processing step %d of audio dsp pipeline...\",\"part\":{\"part_kind\":\"text\"}}\n\n", i)
	}
	sb.WriteString("event: part\ndata: {\"status\":\"end\",\"part\":{\"part_kind\":\"tool-return\",\"tool_name\":\"audio__apply_effect\",\"content\":{\"result_clip_id\":\"11111111-1111-1111-1111-111111111111\",\"operation_id\":\"op-bench-1\"}}}\n\n")
	sb.WriteString("data: [DONE]\n\n")
	payload := []byte(sb.String())

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write(payload)
	}))
	defer srv.Close()

	cfg := config.Config{FlowMusicBaseURL: srv.URL, UpstreamTimeout: 5 * time.Second}
	client := NewFlowMusicClient(cfg)
	acc := domain.Account{ID: 1, FlowBearer: "test-token"}
	ctx := context.Background()

	var rawEventsJSONLen int
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := client.StreamToolCallResult(ctx, acc, "job-1", nil)
		if err != nil || len(res.ClipIDs) != 1 {
			b.Fatalf("StreamToolCallResult err=%v clips=%v", err, res.ClipIDs)
		}
		if i == 0 {
			out := GenerationOutput{
				ConversationID: res.ConversationID,
				JobID:          res.JobID,
				ClipIDs:        res.ClipIDs,
				OperationIDs:   res.OperationIDs,
				RawEvents:      res.RawEvents,
			}
			encoded, _ := json.Marshal(out)
			rawEventsJSONLen = len(encoded)
		}
	}
	b.ReportMetric(float64(rawEventsJSONLen), "response_json_B")
}
