package httpapi

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"flowmusic2api/internal/domain"
)

func TestStudioFallbackUsageAndRemoveVocals(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/__api/conversations/conv-401/usage":
			http.Error(w, `{"detail":"Unauthorized"}`, http.StatusUnauthorized)
		case r.Method == http.MethodGet && r.URL.Path == "/__api/conversations/conv-401":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id": "conv-401",
				"messages": []map[string]any{
					{"kind": "request"},
					{"kind": "response"},
					{"kind": "request"},
				},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/__api/conversations/conv-401/clip_count":
			_ = json.NewEncoder(w).Encode(map[string]any{"clip_count": 2})
		case r.Method == http.MethodPost && r.URL.Path == "/__api/v2/clips":
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{"id": "clip-gen-1", "title": "Gen Track"},
				{"id": "clip-gen-op", "title": "Gen Track With Op", "operation_id": "op-generate-1"},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/__api/producer/upload-audio/clip-gen-1/remove-vocals":
			http.Error(w, `{"status_code":10422,"message":"operation_id missing"}`, http.StatusUnprocessableEntity)
		case r.Method == http.MethodPost && r.URL.Path == "/__api/producer/upload-audio/clip-gen-op/remove-vocals":
			http.Error(w, `{"detail":"Unexpected operation type"}`, http.StatusInternalServerError)
		case r.Method == http.MethodGet && (r.URL.Path == "/__api/stems/clip/clip-gen-1" || r.URL.Path == "/__api/stems/clip/clip-gen-op"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"stems": map[string]string{
					"vocals": base64.StdEncoding.EncodeToString([]byte("vocal-audio")),
					"bass":   base64.StdEncoding.EncodeToString([]byte("bass-audio")),
					"drums":  base64.StdEncoding.EncodeToString([]byte("drums-audio")),
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(upstream.Close)

	_, db, handler := newStudioTestServer(t, upstream.URL)
	if _, err := db.CreateAccount(context.Background(), domain.Account{
		Email:        "fallback@example.test",
		ProtocolMode: "bearer",
		FlowBearer:   makeTestJWTWithSub("user-fallback"),
		IsActive:     true,
		Credits:      100,
	}); err != nil {
		t.Fatalf("CreateAccount() error = %v", err)
	}

	// 1. Conversation usage degrades cleanly on upstream 401
	req1 := httptest.NewRequest(http.MethodGet, "/v1/music/conversations/conv-401/usage", nil)
	req1.Header.Set("Authorization", "Bearer studio-key")
	rec1 := httptest.NewRecorder()
	handler.ServeHTTP(rec1, req1)
	if rec1.Code != http.StatusOK {
		t.Fatalf("usage status = %d, body = %s", rec1.Code, rec1.Body.String())
	}
	var usageResp struct {
		Success bool           `json:"success"`
		Usage   map[string]any `json:"usage"`
	}
	if err := json.Unmarshal(rec1.Body.Bytes(), &usageResp); err != nil {
		t.Fatalf("unmarshal usage: %v", err)
	}
	if usageResp.Usage["source"] != "derived_from_conversation" {
		t.Fatalf("expected derived_from_conversation, got %v", usageResp.Usage)
	}
	if usageResp.Usage["clip_count"] != float64(2) || usageResp.Usage["request_count"] != float64(2) || usageResp.Usage["message_count"] != float64(3) {
		t.Fatalf("unexpected derived usage counts: %v", usageResp.Usage)
	}

	// 2. RemoveVocals falls back to SplitStems on generated clip 422/404
	req2 := httptest.NewRequest(http.MethodPost, "/v1/music/clips/clip-gen-1/remove-vocals", strings.NewReader(`{}`))
	req2.Header.Set("Authorization", "Bearer studio-key")
	rec2 := httptest.NewRecorder()
	handler.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK {
		t.Fatalf("remove-vocals status = %d, body = %s", rec2.Code, rec2.Body.String())
	}
	var rvResp struct {
		Success bool           `json:"success"`
		Data    map[string]any `json:"data"`
	}
	if err := json.Unmarshal(rec2.Body.Bytes(), &rvResp); err != nil {
		t.Fatalf("unmarshal remove-vocals: %v", err)
	}
	if rvResp.Data["method"] != "stems_fallback" {
		t.Fatalf("expected stems_fallback, got %v", rvResp.Data)
	}
	inst, _ := rvResp.Data["instrumental_stems"].([]any)
	if len(inst) != 2 {
		t.Fatalf("expected 2 non-vocal stems (bass, drums), got %d: %v", len(inst), inst)
	}

	// 3. RemoveVocals also falls back when generated clip's operation_id triggers HTTP 500 Unexpected operation type
	req3 := httptest.NewRequest(http.MethodPost, "/v1/music/clips/clip-gen-op/remove-vocals", strings.NewReader(`{}`))
	req3.Header.Set("Authorization", "Bearer studio-key")
	rec3 := httptest.NewRecorder()
	handler.ServeHTTP(rec3, req3)
	if rec3.Code != http.StatusOK {
		t.Fatalf("remove-vocals (unexpected op) status = %d, body = %s", rec3.Code, rec3.Body.String())
	}
	var rvResp3 struct {
		Success bool           `json:"success"`
		Data    map[string]any `json:"data"`
	}
	if err := json.Unmarshal(rec3.Body.Bytes(), &rvResp3); err != nil {
		t.Fatalf("unmarshal remove-vocals (3): %v", err)
	}
	if rvResp3.Data["method"] != "stems_fallback" {
		t.Fatalf("expected stems_fallback on unexpected op type, got %v", rvResp3.Data)
	}
}
