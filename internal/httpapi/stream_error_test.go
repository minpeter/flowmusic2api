package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"flowmusic2api/internal/domain"
)

func TestUpstreamStreamErrorHTTPAndMCPMapping(t *testing.T) {
	mode := "tool_call_failure"
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/__api/producer/tool-call":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"conversation_id": "conv-stream-err",
				"job_id":          "job-stream-err",
			})
		case r.Method == http.MethodGet && r.URL.Path == "/__api/messages/job-stream-err/stream":
			w.Header().Set("Content-Type", "text/event-stream")
			if mode == "moderation" {
				_, _ = fmt.Fprint(w, "event: error\ndata: {\"type\":\"content_policy\",\"message\":\"Prompt flagged by moderation\"}\n\n")
				return
			}
			_, _ = fmt.Fprint(w,
				"event: begin\ndata: {\"data\":{}}\n\n"+
					"event: error\ndata: {\"type\":\"tool_call_failure\",\"message\":\"Error while streaming parts\"}\n\n",
			)
		default:
			http.NotFound(w, r)
		}
	}))
	defer upstream.Close()

	_, db, handler := newStudioTestServer(t, upstream.URL)

	ctx := context.Background()
	exp := time.Now().Add(time.Hour)
	if _, err := db.CreateAccount(ctx, domain.Account{
		Email:        "stream-err@test.local",
		IsActive:     true,
		ProtocolMode: "bearer",
		FlowBearer:   "jwt-ok",
		ATExpires:    &exp,
		Credits:      500,
	}); err != nil {
		t.Fatalf("CreateAccount: %v", err)
	}

	// 1) POST /v1/music/tools/lyria__write_song_plan must fail with HTTP 502 (not fake 200 success:true).
	toolReq := httptest.NewRequest(http.MethodPost, "/v1/music/tools/lyria__write_song_plan",
		bytes.NewBufferString(`{"model":"lyria-4","args":{"user_intent":"score inspired by Artist X"}}`))
	toolReq.Header.Set("Authorization", "Bearer studio-key")
	toolReq.Header.Set("Content-Type", "application/json")
	toolRec := httptest.NewRecorder()
	handler.ServeHTTP(toolRec, toolReq)
	if toolRec.Code != http.StatusBadGateway {
		t.Fatalf("RunTool tool_call_failure status = %d, want 502; body=%s", toolRec.Code, toolRec.Body.String())
	}
	if !strings.Contains(toolRec.Body.String(), "tool_call_failure") {
		t.Fatalf("RunTool error body missing tool_call_failure: %s", toolRec.Body.String())
	}

	// 2) MCP generate_music surfaces UPSTREAM_TOOL_FAILURE with fixable=true and rephrase hint,
	//    and request_logs records status_code=502 with upstream detail.
	mcpBody := `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"generate_music","arguments":{"prompt":"score inspired by Artist X","model":"lyria-4-fast","instrumental":true}}}`
	mcpReq := httptest.NewRequest(http.MethodPost, "/mcp", bytes.NewBufferString(mcpBody))
	mcpReq.Header.Set("Authorization", "Bearer studio-key")
	mcpReq.Header.Set("Content-Type", "application/json")
	mcpReq.Header.Set("Accept", "application/json")
	mcpReq.Header.Set("MCP-Protocol-Version", "2025-11-25")
	mcpRec := httptest.NewRecorder()
	handler.ServeHTTP(mcpRec, mcpReq)
	if mcpRec.Code != http.StatusOK {
		t.Fatalf("MCP HTTP status = %d, want 200; body=%s", mcpRec.Code, mcpRec.Body.String())
	}
	var rpcResp struct {
		Result struct {
			IsError bool `json:"isError"`
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
		} `json:"result"`
	}
	if err := json.Unmarshal(mcpRec.Body.Bytes(), &rpcResp); err != nil {
		t.Fatalf("decode MCP response: %v", err)
	}
	if !rpcResp.Result.IsError || len(rpcResp.Result.Content) == 0 {
		t.Fatalf("expected MCP tool error, got %s", mcpRec.Body.String())
	}
	var errPayload struct {
		Error struct {
			Code      string `json:"code"`
			Message   string `json:"message"`
			Fixable   bool   `json:"fixable"`
			Retryable bool   `json:"retryable"`
			RetryHint string `json:"retry_hint"`
		} `json:"error"`
	}
	if err := json.Unmarshal([]byte(rpcResp.Result.Content[0].Text), &errPayload); err != nil {
		t.Fatalf("decode MCP tool error payload: %v", err)
	}
	if errPayload.Error.Code != "UPSTREAM_TOOL_FAILURE" || !errPayload.Error.Fixable || !errPayload.Error.Retryable {
		t.Fatalf("unexpected MCP error envelope: %+v", errPayload.Error)
	}
	if !strings.Contains(errPayload.Error.Message, "tool_call_failure") {
		t.Fatalf("MCP error message missing tool_call_failure: %q", errPayload.Error.Message)
	}
	if !strings.Contains(strings.ToLower(errPayload.Error.RetryHint), "artists") {
		t.Fatalf("MCP retry_hint missing actionable rephrase guidance: %q", errPayload.Error.RetryHint)
	}

	logs, err := db.GetLogs(ctx, 10)
	if err != nil || len(logs) == 0 {
		t.Fatalf("GetLogs err=%v len=%d", err, len(logs))
	}
	if logs[0].StatusCode != http.StatusBadGateway || !strings.Contains(logs[0].ErrorSummary, "tool_call_failure") {
		t.Fatalf("request_logs[0] = status %d summary %q, want 502 with tool_call_failure", logs[0].StatusCode, logs[0].ErrorSummary)
	}

	// 3) Moderation SSE error maps to HTTP 400 and request_logs status_code=400.
	mode = "moderation"
	genReq := httptest.NewRequest(http.MethodPost, "/v1/music/generate",
		bytes.NewBufferString(`{"prompt":"restricted content","model":"lyria-4","instrumental":true}`))
	genReq.Header.Set("Authorization", "Bearer studio-key")
	genReq.Header.Set("Content-Type", "application/json")
	genRec := httptest.NewRecorder()
	handler.ServeHTTP(genRec, genReq)
	if genRec.Code != http.StatusBadRequest {
		t.Fatalf("moderation stream error HTTP status = %d, want 400; body=%s", genRec.Code, genRec.Body.String())
	}
	logs, _ = db.GetLogs(ctx, 10)
	if len(logs) < 2 || logs[0].StatusCode != http.StatusBadRequest {
		t.Fatalf("moderation request_logs[0] status = %d, want 400", logs[0].StatusCode)
	}
}
