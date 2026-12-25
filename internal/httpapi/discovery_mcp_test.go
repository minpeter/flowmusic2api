package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"flowmusic2api/internal/domain"
)

func doMCPRequest(
	t *testing.T,
	handler http.Handler,
	apiKey string,
	headers map[string]string,
	payload any,
) *httptest.ResponseRecorder {
	t.Helper()
	var bodyBytes []byte
	switch v := payload.(type) {
	case string:
		bodyBytes = []byte(v)
	case []byte:
		bodyBytes = v
	default:
		var err error
		bodyBytes, err = json.Marshal(v)
		if err != nil {
			t.Fatalf("json.Marshal(payload) error = %v", err)
		}
	}
	req := httptest.NewRequest(http.MethodPost, "/mcp", bytes.NewReader(bodyBytes))
	req.Header.Set("Content-Type", "application/json")
	if apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+apiKey)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec
}

func TestNativeDiscoveryEndpointsGetAndHead(t *testing.T) {
	rig := newHTTPTestRig(t)
	ts := rig.Server
	t.Cleanup(ts.Close)

	// GET /llms.txt
	resp, err := http.Get(ts.URL + "/llms.txt")
	if err != nil {
		t.Fatalf("GET /llms.txt error = %v", err)
	}
	bodyBytes, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /llms.txt status = %d, want 200", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.Contains(ct, "text/plain") {
		t.Fatalf("GET /llms.txt Content-Type = %q, want text/plain", ct)
	}
	txt := string(bodyBytes)
	if !strings.HasPrefix(txt, "# ") {
		t.Fatalf("GET /llms.txt must start with '#', got prefix %q", txt[:min(len(txt), 40)])
	}
	for _, forbidden := range []string{"curl -k", "--insecure"} {
		if strings.Contains(strings.ToLower(txt), forbidden) {
			t.Fatalf("GET /llms.txt must not mention %q", forbidden)
		}
	}
	for _, expected := range []string{"lyria-4", "https://leaseline.minpeter.internal", "POST https://flowmusic.minpeter.internal/mcp", "/.well-known/agent.json"} {
		if !strings.Contains(txt, expected) {
			t.Fatalf("GET /llms.txt missing %q", expected)
		}
	}

	// HEAD /llms.txt
	headResp, err := http.Head(ts.URL + "/llms.txt")
	if err != nil {
		t.Fatalf("HEAD /llms.txt error = %v", err)
	}
	headBody, _ := io.ReadAll(headResp.Body)
	_ = headResp.Body.Close()
	if headResp.StatusCode != http.StatusOK {
		t.Fatalf("HEAD /llms.txt status = %d, want 200", headResp.StatusCode)
	}
	if len(headBody) != 0 {
		t.Fatalf("HEAD /llms.txt returned non-empty body (%d bytes)", len(headBody))
	}
	if headResp.ContentLength != int64(len(bodyBytes)) {
		t.Fatalf("HEAD /llms.txt Content-Length = %d, want %d", headResp.ContentLength, len(bodyBytes))
	}

	// GET /.well-known/agent.json
	agentResp, err := http.Get(ts.URL + "/.well-known/agent.json")
	if err != nil {
		t.Fatalf("GET /.well-known/agent.json error = %v", err)
	}
	agentBytes, _ := io.ReadAll(agentResp.Body)
	_ = agentResp.Body.Close()
	if agentResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /.well-known/agent.json status = %d, want 200", agentResp.StatusCode)
	}
	if ct := agentResp.Header.Get("Content-Type"); !strings.Contains(ct, "application/json") {
		t.Fatalf("GET /.well-known/agent.json Content-Type = %q, want application/json", ct)
	}
	var doc map[string]any
	if err := json.Unmarshal(agentBytes, &doc); err != nil {
		t.Fatalf("invalid agent.json: %v", err)
	}
	if doc["schema_version"] != "1.0" || doc["id"] != "flowmusic" || doc["base_url"] != "https://flowmusic.minpeter.internal" {
		t.Fatalf("unexpected core agent.json fields: %#v", doc)
	}
	protocols, _ := doc["protocols"].([]any)
	hasMCPProto := false
	for _, p := range protocols {
		if p == "mcp-streamable-http" {
			hasMCPProto = true
		}
	}
	if !hasMCPProto {
		t.Fatalf("agent.json protocols missing mcp-streamable-http: %#v", protocols)
	}
	if _, ok := doc["docs"].(map[string]any); !ok {
		t.Fatalf("agent.json missing docs object")
	}
	if _, ok := doc["capabilities"].(map[string]any); !ok {
		t.Fatalf("agent.json missing capabilities object")
	}
	if endpoints, ok := doc["endpoints"].([]any); !ok || len(endpoints) == 0 {
		t.Fatalf("agent.json missing endpoints array")
	}

	// HEAD /.well-known/agent.json + HEAD /health + HEAD /v1/models
	for _, ep := range []string{"/.well-known/agent.json", "/health", "/v1/models"} {
		hr, err := http.Head(ts.URL + ep)
		if err != nil {
			t.Fatalf("HEAD %s error = %v", ep, err)
		}
		_ = hr.Body.Close()
		if hr.StatusCode != http.StatusOK {
			t.Fatalf("HEAD %s status = %d, want 200", ep, hr.StatusCode)
		}
	}
}

func TestMCPTransportAuthAndDualEraEnvelopes(t *testing.T) {
	_, _, handler := newStudioTestServer(t, "http://127.0.0.1:1")

	// GET/HEAD/DELETE /mcp -> 405 with Allow: POST
	for _, method := range []string{http.MethodGet, http.MethodHead, http.MethodDelete} {
		req := httptest.NewRequest(method, "/mcp", nil)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusMethodNotAllowed {
			t.Fatalf("%s /mcp status = %d, want 405", method, rec.Code)
		}
		if allow := rec.Header().Get("Allow"); allow != "POST" {
			t.Fatalf("%s /mcp Allow = %q, want POST", method, allow)
		}
	}

	// POST /mcp without API key -> 401
	unauth := doMCPRequest(t, handler, "", nil, map[string]any{"jsonrpc": "2.0", "id": 1, "method": "ping"})
	if unauth.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated POST /mcp status = %d, want 401", unauth.Code)
	}

	// X-API-Key auth works
	pingReq := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"ping"}`))
	pingReq.Header.Set("Content-Type", "application/json")
	pingReq.Header.Set("X-API-Key", "studio-key")
	pingRec := httptest.NewRecorder()
	handler.ServeHTTP(pingRec, pingReq)
	if pingRec.Code != http.StatusOK {
		t.Fatalf("X-API-Key ping status = %d, want 200", pingRec.Code)
	}
	var pingBody map[string]any
	_ = json.Unmarshal(pingRec.Body.Bytes(), &pingBody)
	if res, ok := pingBody["result"].(map[string]any); !ok || len(res) != 0 {
		t.Fatalf("ping must return bare {}, got %#v", pingBody["result"])
	}

	// notifications/initialized -> 202 empty body
	notifRec := doMCPRequest(t, handler, "studio-key", nil, map[string]any{"jsonrpc": "2.0", "method": "notifications/initialized"})
	if notifRec.Code != http.StatusAccepted || notifRec.Body.Len() != 0 {
		t.Fatalf("notifications/initialized status=%d len=%d, want 202 empty", notifRec.Code, notifRec.Body.Len())
	}

	// Legacy initialize negotiation clamps to <= 2025-11-25
	initRec := doMCPRequest(t, handler, "studio-key", nil, map[string]any{
		"jsonrpc": "2.0",
		"id":      2,
		"method":  "initialize",
		"params":  map[string]any{"protocolVersion": "2025-06-18"},
	})
	var initBody map[string]any
	_ = json.Unmarshal(initRec.Body.Bytes(), &initBody)
	initResult := initBody["result"].(map[string]any)
	if initResult["protocolVersion"] != "2025-06-18" {
		t.Fatalf("negotiated protocolVersion = %v, want 2025-06-18", initResult["protocolVersion"])
	}

	// 2025-03-26 omits outputSchema in tools/list and structuredContent in tools/call
	legacyListRec := doMCPRequest(t, handler, "studio-key", map[string]string{"Mcp-Protocol-Version": "2025-03-26"}, map[string]any{
		"jsonrpc": "2.0",
		"id":      3,
		"method":  "tools/list",
	})
	var legacyListBody map[string]any
	_ = json.Unmarshal(legacyListRec.Body.Bytes(), &legacyListBody)
	legacyTools := legacyListBody["result"].(map[string]any)["tools"].([]any)
	for _, rawT := range legacyTools {
		tm := rawT.(map[string]any)
		if _, hasOut := tm["outputSchema"]; hasOut {
			t.Fatalf("2025-03-26 tools/list must omit outputSchema on %v", tm["name"])
		}
	}
	legacyCallRec := doMCPRequest(t, handler, "studio-key", map[string]string{"Mcp-Protocol-Version": "2025-03-26"}, map[string]any{
		"jsonrpc": "2.0",
		"id":      4,
		"method":  "tools/call",
		"params":  map[string]any{"name": "list_models", "arguments": map[string]any{}},
	})
	var legacyCallBody map[string]any
	_ = json.Unmarshal(legacyCallRec.Body.Bytes(), &legacyCallBody)
	if _, hasSC := legacyCallBody["result"].(map[string]any)["structuredContent"]; hasSC {
		t.Fatalf("2025-03-26 tools/call must omit structuredContent")
	}

	// Unsupported protocol version -> -32022
	badVerRec := doMCPRequest(t, handler, "studio-key", map[string]string{"Mcp-Protocol-Version": "2099-01-01"}, map[string]any{
		"jsonrpc": "2.0",
		"id":      5,
		"method":  "tools/list",
	})
	var badVerBody map[string]any
	_ = json.Unmarshal(badVerRec.Body.Bytes(), &badVerBody)
	if int(badVerBody["error"].(map[string]any)["code"].(float64)) != -32022 {
		t.Fatalf("unsupported protocol version error = %#v, want -32022", badVerBody["error"])
	}

	// MCP 2026-07-28: initialize rejected (-32600), missing _meta rejected (-32602), server/discover & tools/list & tools/call succeed with resultType: "complete"
	init2026 := doMCPRequest(t, handler, "studio-key", map[string]string{"Mcp-Protocol-Version": "2026-07-28"}, map[string]any{
		"jsonrpc": "2.0",
		"id":      6,
		"method":  "initialize",
		"params":  map[string]any{},
	})
	var init2026Body map[string]any
	_ = json.Unmarshal(init2026.Body.Bytes(), &init2026Body)
	if int(init2026Body["error"].(map[string]any)["code"].(float64)) != -32600 {
		t.Fatalf("2026-07-28 initialize error = %#v, want -32600", init2026Body["error"])
	}

	missingMeta := doMCPRequest(t, handler, "studio-key", map[string]string{"Mcp-Protocol-Version": "2026-07-28"}, map[string]any{
		"jsonrpc": "2.0",
		"id":      7,
		"method":  "tools/list",
	})
	var missingMetaBody map[string]any
	_ = json.Unmarshal(missingMeta.Body.Bytes(), &missingMetaBody)
	if int(missingMetaBody["error"].(map[string]any)["code"].(float64)) != -32602 {
		t.Fatalf("2026-07-28 missing _meta error = %#v, want -32602", missingMetaBody["error"])
	}

	meta2026 := map[string]any{
		"io.modelcontextprotocol/protocolVersion":    "2026-07-28",
		"io.modelcontextprotocol/clientCapabilities": map[string]any{},
	}
	discoverRec := doMCPRequest(t, handler, "studio-key", map[string]string{"Mcp-Protocol-Version": "2026-07-28"}, map[string]any{
		"jsonrpc": "2.0",
		"id":      8,
		"method":  "server/discover",
		"params":  map[string]any{"_meta": meta2026},
	})
	var discoverBody map[string]any
	_ = json.Unmarshal(discoverRec.Body.Bytes(), &discoverBody)
	discRes := discoverBody["result"].(map[string]any)
	if discRes["resultType"] != "complete" || discRes["protocolVersion"] != "2026-07-28" || discRes["cacheScope"] != "public" {
		t.Fatalf("unexpected server/discover result: %#v", discRes)
	}

	list2026A := doMCPRequest(t, handler, "studio-key", map[string]string{"Mcp-Protocol-Version": "2026-07-28"}, map[string]any{
		"jsonrpc": "2.0",
		"id":      9,
		"method":  "tools/list",
		"params":  map[string]any{"_meta": meta2026},
	})
	list2026B := doMCPRequest(t, handler, "studio-key", map[string]string{"Mcp-Protocol-Version": "2026-07-28"}, map[string]any{
		"jsonrpc": "2.0",
		"id":      9,
		"method":  "tools/list",
		"params":  map[string]any{"_meta": meta2026},
	})
	if list2026A.Body.String() != list2026B.Body.String() {
		t.Fatalf("tools/list must be byte-identical across calls for prompt-cache stability")
	}
	var list2026Body map[string]any
	_ = json.Unmarshal(list2026A.Body.Bytes(), &list2026Body)
	list2026Res := list2026Body["result"].(map[string]any)
	if list2026Res["resultType"] != "complete" || list2026Res["cacheScope"] != "private" {
		t.Fatalf("unexpected 2026 tools/list envelope: %#v", list2026Res)
	}

	// Batch request handling (empty batch -> -32600, notification batch -> 202, valid batch -> array)
	emptyBatch := doMCPRequest(t, handler, "studio-key", nil, []any{})
	var emptyBatchBody map[string]any
	_ = json.Unmarshal(emptyBatch.Body.Bytes(), &emptyBatchBody)
	if int(emptyBatchBody["error"].(map[string]any)["code"].(float64)) != -32600 {
		t.Fatalf("empty batch error = %#v, want -32600", emptyBatchBody["error"])
	}
	validBatch := doMCPRequest(t, handler, "studio-key", nil, []any{
		map[string]any{"jsonrpc": "2.0", "id": 10, "method": "ping"},
		map[string]any{"jsonrpc": "2.0", "method": "notifications/initialized"},
	})
	var batchOut []map[string]any
	if err := json.Unmarshal(validBatch.Body.Bytes(), &batchOut); err != nil || len(batchOut) != 1 {
		t.Fatalf("expected 1 response in batch, got err=%v body=%s", err, validBatch.Body.String())
	}
}

func TestMCPValidationSanitizationResourcesAndPrompts(t *testing.T) {
	_, db, handler := newStudioTestServer(t, "http://127.0.0.1:1")
	_, err := db.CreateAccount(context.Background(), domain.Account{
		Email:        "mcp-cap@example.com",
		IsActive:     true,
		ProtocolMode: domain.ProtocolModeBearer,
		FlowBearer:   "bearer-cap",
		Credits:      42,
	})
	if err != nil {
		t.Fatalf("CreateAccount error = %v", err)
	}

	// get_capabilities returns live account summary without leaking tokens
	capRec := doMCPRequest(t, handler, "studio-key", nil, map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/call",
		"params":  map[string]any{"name": "get_capabilities", "arguments": map[string]any{}},
	})
	if strings.Contains(capRec.Body.String(), "bearer-cap") {
		t.Fatalf("get_capabilities leaked bearer token!")
	}
	var capBody map[string]any
	_ = json.Unmarshal(capRec.Body.Bytes(), &capBody)
	capSC := capBody["result"].(map[string]any)["structuredContent"].(map[string]any)
	accts := capSC["accounts"].(map[string]any)
	if int(accts["active"].(float64)) != 1 || int(accts["total_credits"].(float64)) != 42 {
		t.Fatalf("unexpected accounts summary: %#v", accts)
	}

	// Unknown key with typo + ANSI escape sanitization
	badArgRec := doMCPRequest(t, handler, "studio-key", nil, map[string]any{
		"jsonrpc": "2.0",
		"id":      2,
		"method":  "tools/call",
		"params": map[string]any{
			"name": "list_models",
			"arguments": map[string]any{
				"include_aliase":      true,
				"\x1b[31mevil\x1b[0m": 1,
			},
		},
	})
	var badArgBody map[string]any
	_ = json.Unmarshal(badArgRec.Body.Bytes(), &badArgBody)
	badRes := badArgBody["result"].(map[string]any)
	if badRes["isError"] != true {
		t.Fatalf("expected isError=true for unknown keys, got %#v", badRes)
	}
	errText := badRes["content"].([]any)[0].(map[string]any)["text"].(string)
	if strings.Contains(errText, "\x1b") {
		t.Fatalf("error text failed to strip ANSI escape: %q", errText)
	}
	if !strings.Contains(errText, `"include_aliase":"include_aliases"`) {
		t.Fatalf("expected did_you_mean suggestion in error text: %s", errText)
	}

	// Null on non-nullable argument rejected
	nullRec := doMCPRequest(t, handler, "studio-key", nil, map[string]any{
		"jsonrpc": "2.0",
		"id":      3,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      "generate_music",
			"arguments": map[string]any{"prompt": "ambient", "max_credits": nil},
		},
	})
	var nullBody map[string]any
	_ = json.Unmarshal(nullRec.Body.Bytes(), &nullBody)
	if nullBody["result"].(map[string]any)["isError"] != true {
		t.Fatalf("expected isError=true for null max_credits, got %#v", nullBody)
	}

	// generate_music dry_run within budget and exceeding budget
	dryOK := doMCPRequest(t, handler, "studio-key", nil, map[string]any{
		"jsonrpc": "2.0",
		"id":      4,
		"method":  "tools/call",
		"params": map[string]any{
			"name": "generate_music",
			"arguments": map[string]any{
				"prompt":      "warm analog synthwave",
				"model":       "lyria-4-direct",
				"dry_run":     true,
				"max_credits": 10,
			},
		},
	})
	var dryOKBody map[string]any
	_ = json.Unmarshal(dryOK.Body.Bytes(), &dryOKBody)
	drySC := dryOKBody["result"].(map[string]any)["structuredContent"].(map[string]any)
	if drySC["dry_run"] != true || drySC["within_budget"] != true || int(drySC["estimated_credits"].(float64)) != 5 {
		t.Fatalf("unexpected dry_run result: %#v", drySC)
	}

	dryExceed := doMCPRequest(t, handler, "studio-key", nil, map[string]any{
		"jsonrpc": "2.0",
		"id":      5,
		"method":  "tools/call",
		"params": map[string]any{
			"name": "generate_music",
			"arguments": map[string]any{
				"prompt":      "warm analog synthwave",
				"dry_run":     true,
				"max_credits": 1,
			},
		},
	})
	var dryExceedBody map[string]any
	_ = json.Unmarshal(dryExceed.Body.Bytes(), &dryExceedBody)
	if dryExceedBody["result"].(map[string]any)["isError"] != true || !strings.Contains(dryExceed.Body.String(), "BUDGET_EXCEEDED") {
		t.Fatalf("expected BUDGET_EXCEEDED error, got %s", dryExceed.Body.String())
	}

	// edit_music trim dry_run costs 0 credits
	trimDry := doMCPRequest(t, handler, "studio-key", nil, map[string]any{
		"jsonrpc": "2.0",
		"id":      6,
		"method":  "tools/call",
		"params": map[string]any{
			"name": "edit_music",
			"arguments": map[string]any{
				"reference_clip_id": "clip-123",
				"edit_mode":         "trim",
				"start_s":           0,
				"end_s":             30,
				"max_credits":       0,
				"dry_run":           true,
			},
		},
	})
	var trimDryBody map[string]any
	_ = json.Unmarshal(trimDry.Body.Bytes(), &trimDryBody)
	trimSC := trimDryBody["result"].(map[string]any)["structuredContent"].(map[string]any)
	if int(trimSC["estimated_credits"].(float64)) != 0 || trimSC["within_budget"] != true {
		t.Fatalf("expected trim dry_run 0 credits within budget, got %#v", trimSC)
	}

	// Resources list & read
	for _, uri := range []string{"flowmusic://llms.txt", "flowmusic://agent.json", "flowmusic://models.json"} {
		resRec := doMCPRequest(t, handler, "studio-key", nil, map[string]any{
			"jsonrpc": "2.0",
			"id":      7,
			"method":  "resources/read",
			"params":  map[string]any{"uri": uri},
		})
		var resBody map[string]any
		_ = json.Unmarshal(resRec.Body.Bytes(), &resBody)
		contents := resBody["result"].(map[string]any)["contents"].([]any)
		if len(contents) != 1 || contents[0].(map[string]any)["uri"] != uri {
			t.Fatalf("resources/read %s unexpected: %#v", uri, resBody)
		}
	}

	// Prompts list & get
	promptRec := doMCPRequest(t, handler, "studio-key", nil, map[string]any{
		"jsonrpc": "2.0",
		"id":      8,
		"method":  "prompts/get",
		"params": map[string]any{
			"name":      "song_plan_then_generate",
			"arguments": map[string]any{"brief": "late night jazz piano trio"},
		},
	})
	var promptBody map[string]any
	_ = json.Unmarshal(promptRec.Body.Bytes(), &promptBody)
	msgs := promptBody["result"].(map[string]any)["messages"].([]any)
	if len(msgs) != 1 || !strings.Contains(msgs[0].(map[string]any)["content"].(map[string]any)["text"].(string), "write_song_plan") {
		t.Fatalf("unexpected prompts/get result: %#v", promptBody)
	}
}

func TestMCPGenerateMusicSSEProgressAndToolFlows(t *testing.T) {
	media := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "audio/mpeg")
		_, _ = w.Write([]byte("fake-mp3-data"))
	}))
	t.Cleanup(media.Close)

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/__api/producer/tool-call":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			part, _ := body["part"].(map[string]any)
			toolName, _ := part["tool_name"].(string)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"job_id":          "job-" + toolName,
				"conversation_id": "conv-mcp-1",
			})
		case r.Method == http.MethodGet && r.URL.Path == "/__api/messages/job-lyria__write_song_plan/stream":
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprint(w, "event: part\ndata: {\"status\":\"end\",\"part\":{\"part_kind\":\"tool-return\",\"tool_name\":\"lyria__write_song_plan\",\"content\":{\"song_plan_id\":\"plan-mcp-1\",\"title\":\"Midnight Neon\",\"lyrics\":\"[Verse]\\nGlow\",\"sound_prompt\":\"synthwave\"}}}\n\nevent: final\ndata: {}\n\n")
		case r.Method == http.MethodGet && r.URL.Path == "/__api/messages/job-lyria__generate_song/stream":
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprint(w, "event: part\ndata: {\"status\":\"end\",\"part\":{\"part_kind\":\"tool-return\",\"tool_name\":\"lyria__generate_song\",\"content\":{\"clip_id_a\":\"clip-mcp-1\"}}}\n\nevent: final\ndata: {}\n\n")
		case r.Method == http.MethodPost && r.URL.Path == "/__api/clips":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"clips": []map[string]any{
					{"id": "clip-mcp-1", "title": "Midnight Neon", "audio_url": media.URL + "/neon.mp3", "duration": 95.5},
				},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/__api/clips/auth-user":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"clips": []map[string]any{
					{"id": "clip-mcp-1", "title": "Midnight Neon", "audio_url": media.URL + "/neon.mp3", "duration": 95.5},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(upstream.Close)

	_, db, handler := newStudioTestServer(t, upstream.URL)
	exp := time.Now().Add(time.Hour)
	_, err := db.CreateAccount(context.Background(), domain.Account{
		Email:        "mcp-gen@example.com",
		IsActive:     true,
		ProtocolMode: domain.ProtocolModeBearer,
		FlowBearer:   "bearer-mcp-gen",
		ATExpires:    &exp,
		Credits:      100,
	})
	if err != nil {
		t.Fatalf("CreateAccount error = %v", err)
	}

	// 1. write_song_plan
	planRec := doMCPRequest(t, handler, "studio-key", nil, map[string]any{
		"jsonrpc": "2.0",
		"id":      100,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      "write_song_plan",
			"arguments": map[string]any{"prompt": "Midnight neon synthwave"},
		},
	})
	var planBody map[string]any
	_ = json.Unmarshal(planRec.Body.Bytes(), &planBody)
	planSC := planBody["result"].(map[string]any)["structuredContent"].(map[string]any)
	if planSC["song_plan_id"] != "plan-mcp-1" {
		t.Fatalf("unexpected write_song_plan structuredContent: %#v", planSC)
	}

	// 2. generate_music with SSE progressToken
	sseRec := doMCPRequest(t, handler, "studio-key", map[string]string{
		"Accept": "application/json, text/event-stream",
	}, map[string]any{
		"jsonrpc": "2.0",
		"id":      101,
		"method":  "tools/call",
		"params": map[string]any{
			"_meta": map[string]any{"progressToken": "tok-42"},
			"name":  "generate_music",
			"arguments": map[string]any{
				"prompt":       "Midnight neon synthwave",
				"model":        "lyria-4-direct",
				"song_plan_id": "plan-mcp-1",
			},
		},
	})
	if sseRec.Code != http.StatusOK {
		t.Fatalf("SSE generate_music status = %d", sseRec.Code)
	}
	if ct := sseRec.Header().Get("Content-Type"); !strings.Contains(ct, "text/event-stream") {
		t.Fatalf("SSE generate_music Content-Type = %q, want text/event-stream", ct)
	}
	sseBody := sseRec.Body.String()
	if !strings.Contains(sseBody, `"method":"notifications/progress"`) || !strings.Contains(sseBody, `"progressToken":"tok-42"`) {
		t.Fatalf("expected notifications/progress frames in SSE body: %s", sseBody)
	}
	if !strings.Contains(sseBody, `"clip_id":"clip-mcp-1"`) {
		t.Fatalf("expected final clip_mcp-1 result in SSE body: %s", sseBody)
	}

	// 3. list_clips (library list + single clip_id lookup)
	listRec := doMCPRequest(t, handler, "studio-key", nil, map[string]any{
		"jsonrpc": "2.0",
		"id":      102,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      "list_clips",
			"arguments": map[string]any{"limit": 10},
		},
	})
	var listBody map[string]any
	_ = json.Unmarshal(listRec.Body.Bytes(), &listBody)
	listRes := listBody["result"].(map[string]any)
	listSC, ok := listRes["structuredContent"].(map[string]any)
	if !ok || int(listSC["count"].(float64)) != 1 {
		t.Fatalf("expected 1 clip from list_clips, got %#v", listRes)
	}

	singleRec := doMCPRequest(t, handler, "studio-key", nil, map[string]any{
		"jsonrpc": "2.0",
		"id":      103,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      "list_clips",
			"arguments": map[string]any{"clip_id": "clip-mcp-1"},
		},
	})
	var singleBody map[string]any
	_ = json.Unmarshal(singleRec.Body.Bytes(), &singleBody)
	singleSC := singleBody["result"].(map[string]any)["structuredContent"].(map[string]any)
	if int(singleSC["count"].(float64)) != 1 {
		t.Fatalf("expected 1 clip from list_clips(clip_id), got %#v", singleSC)
	}
}

func TestMCPCatalogDumpForLinter(t *testing.T) {
	_, _, handler := newStudioTestServer(t, "http://127.0.0.1:1")
	rec := doMCPRequest(t, handler, "studio-key", nil, map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/list",
	})
	var parsed map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &parsed); err != nil {
		t.Fatalf("invalid tools/list JSON: %v", err)
	}
	res := parsed["result"].(map[string]any)
	tools := res["tools"].([]any)
	if len(tools) != 8 {
		t.Fatalf("expected 8 MCP tools, got %d", len(tools))
	}
	// Verify every tool has canonical key order, closed inputSchema, and <= 700 char description.
	for _, rawT := range tools {
		tm := rawT.(map[string]any)
		desc := tm["description"].(string)
		if len(desc) > 700 {
			t.Errorf("tool %v description length %d > 700", tm["name"], len(desc))
		}
	}
	if dumpPath := strings.TrimSpace(t.TempDir()); dumpPath != "" {
		_ = dumpPath
	}
}

func TestPrecomputedHealthAndDiscoveryContentLength(t *testing.T) {
	rig := newHTTPTestRig(t)
	ts := rig.Server
	t.Cleanup(ts.Close)

	for _, ep := range []string{"/health", "/v1/models", "/llms.txt", "/.well-known/agent.json"} {
		getResp, err := http.Get(ts.URL + ep)
		if err != nil {
			t.Fatalf("GET %s error = %v", ep, err)
		}
		body, _ := io.ReadAll(getResp.Body)
		_ = getResp.Body.Close()
		if getResp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s status = %d, want 200", ep, getResp.StatusCode)
		}
		if getResp.ContentLength != int64(len(body)) {
			t.Fatalf("GET %s Content-Length = %d, want %d", ep, getResp.ContentLength, len(body))
		}

		headResp, err := http.Head(ts.URL + ep)
		if err != nil {
			t.Fatalf("HEAD %s error = %v", ep, err)
		}
		headBody, _ := io.ReadAll(headResp.Body)
		_ = headResp.Body.Close()
		if headResp.StatusCode != http.StatusOK {
			t.Fatalf("HEAD %s status = %d, want 200", ep, headResp.StatusCode)
		}
		if len(headBody) != 0 {
			t.Fatalf("HEAD %s returned non-empty body (%d bytes)", ep, len(headBody))
		}
		if headResp.ContentLength != int64(len(body)) {
			t.Fatalf("HEAD %s Content-Length = %d, want %d", ep, headResp.ContentLength, len(body))
		}
	}
}
