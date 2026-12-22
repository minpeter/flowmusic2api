package httpapi

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"regexp"
	"sort"
	"strings"
	"testing"
	"time"

	"flowmusic2api/internal/domain"
)

var (
	mcpConformanceToolNameRe     = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,64}$`)
	mcpConformanceExternalURIReg = regexp.MustCompile(`(?i)^(?:https?|file|urn):`)
	mcpConformanceBoundaryHintRe = regexp.MustCompile(`(?i)\b(?:do not use|don't use|not for|instead use|use .+ instead|never use)\b`)
	mcpConformanceControlBidiRe  = regexp.MustCompile(`(?:\x1b\[[0-9;?]*[ -/]*[@-~]|\x1b|[\x{200b}-\x{200d}\x{feff}\x{202a}-\x{202e}\x{2066}-\x{2069}])`)
)

func TestMCPCrossProviderSchemaConformanceAndBudgets(t *testing.T) {
	_, _, handler := newStudioTestServer(t, "http://127.0.0.1:1")

	meta2026 := map[string]any{
		"io.modelcontextprotocol/protocolVersion":    "2026-07-28",
		"io.modelcontextprotocol/clientCapabilities": map[string]any{},
	}

	// Fetch back-to-back tools/list and server/discover responses for C35 & C41.
	discA := doMCPRequest(t, handler, "studio-key", map[string]string{"Mcp-Protocol-Version": "2026-07-28"}, map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "server/discover",
		"params":  map[string]any{"_meta": meta2026},
	})
	discB := doMCPRequest(t, handler, "studio-key", map[string]string{"Mcp-Protocol-Version": "2026-07-28"}, map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "server/discover",
		"params":  map[string]any{"_meta": meta2026},
	})
	if discA.Body.String() != discB.Body.String() {
		t.Fatalf("server/discover responses are not byte-identical across calls")
	}

	listA := doMCPRequest(t, handler, "studio-key", map[string]string{"Mcp-Protocol-Version": "2026-07-28"}, map[string]any{
		"jsonrpc": "2.0",
		"id":      2,
		"method":  "tools/list",
		"params":  map[string]any{"_meta": meta2026},
	})
	listB := doMCPRequest(t, handler, "studio-key", map[string]string{"Mcp-Protocol-Version": "2026-07-28"}, map[string]any{
		"jsonrpc": "2.0",
		"id":      2,
		"method":  "tools/list",
		"params":  map[string]any{"_meta": meta2026},
	})
	if listA.Body.String() != listB.Body.String() {
		t.Fatalf("tools/list responses are not byte-identical across calls (C35)")
	}

	var listDoc map[string]any
	if err := json.Unmarshal(listA.Body.Bytes(), &listDoc); err != nil {
		t.Fatalf("unmarshal tools/list: %v", err)
	}
	res := listDoc["result"].(map[string]any)
	if res["resultType"] != "complete" || res["cacheScope"] != "private" {
		t.Fatalf("2026-07-28 tools/list missing C41 envelope fields: %#v", res)
	}
	if ttl, ok := res["ttlMs"].(float64); !ok || ttl <= 0 {
		t.Fatalf("2026-07-28 tools/list ttlMs invalid: %#v", res["ttlMs"])
	}

	rawTools := res["tools"].([]any)
	if len(rawTools) > 20 {
		t.Fatalf("catalog has %d tools (> 20 Anthropic strict tool limit)", len(rawTools))
	}

	seenNames := map[string]bool{}
	prevName := ""
	totalOptional := 0
	totalUnion := 0

	for idx, item := range rawTools {
		tool, ok := item.(map[string]any)
		if !ok {
			t.Fatalf("tools[%d] is not an object", idx)
		}
		name, _ := tool["name"].(string)
		if !mcpConformanceToolNameRe.MatchString(name) {
			t.Errorf("tool[%d] name %q violates ^[a-zA-Z0-9_-]{1,64}$", idx, name)
		}
		if seenNames[name] {
			t.Errorf("duplicate tool name %q", name)
		}
		seenNames[name] = true
		if prevName != "" && name < prevName {
			t.Errorf("tools/list not canonically sorted by name: %q came after %q", name, prevName)
		}
		prevName = name

		desc, _ := tool["description"].(string)
		if strings.TrimSpace(desc) == "" {
			t.Errorf("tool %s missing description", name)
		}
		if len(desc) > 700 {
			t.Errorf("tool %s description length %d > 700", name, len(desc))
		}
		if !mcpConformanceBoundaryHintRe.MatchString(desc) {
			t.Errorf("tool %s description missing 'Do not use ...' routing boundary", name)
		}

		// Verify all 4 MCP annotation hints exist with boolean values.
		ann, ok := tool["annotations"].(map[string]any)
		if !ok {
			t.Fatalf("tool %s missing annotations object", name)
		}
		for _, hintKey := range []string{"readOnlyHint", "destructiveHint", "idempotentHint", "openWorldHint"} {
			if _, ok := ann[hintKey].(bool); !ok {
				t.Errorf("tool %s annotations.%s must be boolean", name, hintKey)
			}
		}
		switch name {
		case "list_models", "get_capabilities":
			if ann["readOnlyHint"] != true || ann["openWorldHint"] != false || ann["idempotentHint"] != true || ann["destructiveHint"] != false {
				t.Errorf("tool %s unexpected local read-only annotations: %#v", name, ann)
			}
		case "list_clips":
			if ann["readOnlyHint"] != true || ann["openWorldHint"] != true || ann["idempotentHint"] != true || ann["destructiveHint"] != false {
				t.Errorf("tool %s unexpected external read-only annotations: %#v", name, ann)
			}
		default:
			if ann["readOnlyHint"] != false || ann["destructiveHint"] != false || ann["openWorldHint"] != true {
				t.Errorf("tool %s unexpected creative annotations: %#v", name, ann)
			}
		}

		// Check inputSchema structural invariants & provider budgets.
		inSchema, ok := tool["inputSchema"].(map[string]any)
		if !ok {
			t.Fatalf("tool %s missing inputSchema object", name)
		}
		if inSchema["type"] != "object" {
			t.Errorf("tool %s inputSchema root type must be object, got %v", name, inSchema["type"])
		}
		inBytes, err := json.Marshal(inSchema)
		if err != nil {
			t.Fatalf("marshal %s inputSchema: %v", name, err)
		}
		if len(inBytes) > 5000 {
			t.Errorf("tool %s inputSchema is %d bytes (> 5000B Codex compaction threshold C34)", name, len(inBytes))
		}

		optCount, unionCount := walkSchemaForConformance(t, name, "$", inSchema, 0, false)
		if optCount > 12 {
			t.Errorf("tool %s has %d optional params (> 12 AWS Bedrock strict per-schema limit)", name, optCount)
		}
		if unionCount > 16 {
			t.Errorf("tool %s has %d union params (> 16 Bedrock/Anthropic union limit)", name, unionCount)
		}
		totalOptional += optCount
		totalUnion += unionCount

		// Check outputSchema structural invariants.
		outSchema, ok := tool["outputSchema"].(map[string]any)
		if !ok {
			t.Fatalf("tool %s missing outputSchema on 2026-07-28", name)
		}
		if outSchema["type"] != "object" {
			t.Errorf("tool %s outputSchema root type must be object, got %v", name, outSchema["type"])
		}
		walkSchemaForConformance(t, name, "$output", outSchema, 0, true)

		// Check control/bidi characters across entire tool JSON.
		assertNoControlOrBidi(t, name, tool)
	}

	// Anthropic Messages strict catalog-wide budgets (C24).
	if totalOptional > 24 {
		t.Errorf("catalog has %d combined optional params (> 24 Anthropic strict limit C24)", totalOptional)
	}
	if totalUnion > 16 {
		t.Errorf("catalog has %d combined union params (> 16 Anthropic strict limit C24)", totalUnion)
	}

	// Catalog-wide byte budget (C35).
	toolsBytes, _ := json.Marshal(rawTools)
	catalogBytes := len(toolsBytes) + len(mcpServerInstructions)
	if catalogBytes > 65536 {
		t.Errorf("catalog + instructions is %d bytes (> 65536B C35 budget)", catalogBytes)
	}
	if mcpConformanceControlBidiRe.MatchString(mcpServerInstructions) {
		t.Errorf("mcpServerInstructions contains control/bidi characters")
	}
}

func walkSchemaForConformance(t *testing.T, toolName, path string, node map[string]any, depth int, isOutput bool) (optionalCount int, unionCount int) {
	t.Helper()
	if depth > 10 {
		t.Errorf("%s %s: nesting depth %d exceeds max 10", toolName, path, depth)
		return 0, 0
	}

	// Reject external $ref/$id/$dynamicRef (C19/C33).
	for _, refKey := range []string{"$ref", "$id", "$dynamicRef", "ref"} {
		if val, exists := node[refKey]; exists {
			s, ok := val.(string)
			if !ok {
				t.Errorf("%s %s: %s must be string", toolName, path, refKey)
			} else if mcpConformanceExternalURIReg.MatchString(strings.TrimSpace(s)) || (refKey != "$id" && !strings.HasPrefix(strings.TrimSpace(s), "#")) {
				t.Errorf("%s %s: forbidden external/non-local %s = %q", toolName, path, refKey, s)
			}
		}
	}

	if !isOutput {
		// Disallow DeepSeek-rejected length/item-count keywords and non-portable composition on inputSchema.
		for _, forbidden := range []string{"minLength", "maxLength", "minItems", "maxItems", "oneOf", "allOf", "not"} {
			if _, exists := node[forbidden]; exists {
				t.Errorf("%s %s: inputSchema uses non-portable keyword %q (enforce in Layer-4 runtime validator instead)", toolName, path, forbidden)
			}
		}
	}

	if _, hasAnyOf := node["anyOf"]; hasAnyOf {
		unionCount++
	}
	if typArr, isArr := node["type"].([]any); isArr && len(typArr) > 1 {
		unionCount++
	}

	if node["type"] == "object" || node["properties"] != nil {
		if !isOutput {
			if ap, ok := node["additionalProperties"].(bool); !ok || ap {
				t.Errorf("%s %s: object inputSchema must set additionalProperties: false", toolName, path)
			}
		}
		props, _ := node["properties"].(map[string]any)
		if path == "$" && !isOutput && props == nil {
			t.Errorf("%s %s: root inputSchema must explicitly include properties map", toolName, path)
		}
		reqSet := map[string]bool{}
		if rawReq, exists := node["required"]; exists {
			reqSlice, ok := rawReq.([]any)
			if !ok {
				t.Errorf("%s %s: required must be array", toolName, path)
			} else {
				for _, r := range reqSlice {
					rs, ok := r.(string)
					if !ok {
						t.Errorf("%s %s: non-string required entry %#v", toolName, path, r)
						continue
					}
					if reqSet[rs] {
						t.Errorf("%s %s: duplicate required entry %q", toolName, path, rs)
					}
					if _, exists := props[rs]; !exists {
						t.Errorf("%s %s: required entry %q missing from properties", toolName, path, rs)
					}
					reqSet[rs] = true
				}
			}
		}
		for propName, rawSub := range props {
			sub, ok := rawSub.(map[string]any)
			if !ok {
				t.Errorf("%s %s/properties/%s: schema must be object (no bare boolean schemas)", toolName, path, propName)
				continue
			}
			isOpt := !reqSet[propName]
			if isOpt && !isOutput {
				optionalCount++
				// C05 guard: disallow optional nullable fields on wire inputSchema so OpenAI strict compilation is always reversible.
				if typArr, isArr := sub["type"].([]any); isArr {
					for _, tv := range typArr {
						if tv == "null" {
							t.Errorf("%s %s/properties/%s: optional nullable field causes C05 state collapse on all-required targets", toolName, path, propName)
						}
					}
				}
			}
			subOpt, subUnion := walkSchemaForConformance(t, toolName, path+"/properties/"+propName, sub, depth+1, isOutput)
			optionalCount += subOpt
			unionCount += subUnion
		}
	}

	if node["type"] == "array" || node["items"] != nil {
		items, ok := node["items"].(map[string]any)
		if !ok {
			t.Errorf("%s %s: array schema must have single schema-valued items object", toolName, path)
		} else {
			subOpt, subUnion := walkSchemaForConformance(t, toolName, path+"/items", items, depth+1, isOutput)
			optionalCount += subOpt
			unionCount += subUnion
		}
	}

	return optionalCount, unionCount
}

func assertNoControlOrBidi(t *testing.T, label string, v any) {
	t.Helper()
	switch x := v.(type) {
	case string:
		if mcpConformanceControlBidiRe.MatchString(x) {
			t.Errorf("%s contains forbidden control/bidi characters: %q", label, x)
		}
	case map[string]any:
		for k, val := range x {
			if mcpConformanceControlBidiRe.MatchString(k) {
				t.Errorf("%s key contains forbidden control/bidi characters: %q", label, k)
			}
			assertNoControlOrBidi(t, label+"/"+k, val)
		}
	case []any:
		for i, item := range x {
			assertNoControlOrBidi(t, fmt.Sprintf("%s[%d]", label, i), item)
		}
	}
}

func TestMCPNullNoArgToleranceAndProtocolGuards(t *testing.T) {
	_, _, handler := newStudioTestServer(t, "http://127.0.0.1:1")

	// C01: Zero-required read-only tools accept arguments: null, "", omitted, and {}.
	for _, toolName := range []string{"get_capabilities", "list_models"} {
		for _, tc := range []struct {
			label  string
			params map[string]any
		}{
			{"null", map[string]any{"name": toolName, "arguments": nil}},
			{"empty_string", map[string]any{"name": toolName, "arguments": ""}},
			{"omitted", map[string]any{"name": toolName}},
			{"empty_obj", map[string]any{"name": toolName, "arguments": map[string]any{}}},
		} {
			rec := doMCPRequest(t, handler, "studio-key", nil, map[string]any{
				"jsonrpc": "2.0",
				"id":      1,
				"method":  "tools/call",
				"params":  tc.params,
			})
			var body map[string]any
			_ = json.Unmarshal(rec.Body.Bytes(), &body)
			res := body["result"].(map[string]any)
			if res["isError"] == true {
				t.Fatalf("%s(%s) unexpectedly failed: %s", toolName, tc.label, rec.Body.String())
			}
		}
	}

	// Tools WITH required parameters must reject arguments: null with retryable:false, fixable:true.
	for _, toolName := range []string{"split_stems", "write_song_plan", "edit_music", "generate_lyrics"} {
		rec := doMCPRequest(t, handler, "studio-key", nil, map[string]any{
			"jsonrpc": "2.0",
			"id":      2,
			"method":  "tools/call",
			"params":  map[string]any{"name": toolName, "arguments": nil},
		})
		errObj := extractMCPToolErrObj(t, rec.Body.Bytes())
		if errObj["code"] != "VALIDATION_ERROR" || errObj["retryable"] != false || errObj["fixable"] != true {
			t.Fatalf("%s(null) error = %#v, want VALIDATION_ERROR retryable=false fixable=true", toolName, errObj)
		}
	}

	// Missing or invalid jsonrpc version -> -32600.
	badRPC := doMCPRequest(t, handler, "studio-key", nil, map[string]any{
		"jsonrpc": "1.0",
		"id":      3,
		"method":  "ping",
	})
	var badRPCBody map[string]any
	_ = json.Unmarshal(badRPC.Body.Bytes(), &badRPCBody)
	if int(badRPCBody["error"].(map[string]any)["code"].(float64)) != -32600 {
		t.Fatalf("jsonrpc 1.0 error = %#v, want -32600", badRPCBody["error"])
	}

	// Mismatched Mcp-Protocol-Version header vs _meta -> -32602.
	mismatchRec := doMCPRequest(t, handler, "studio-key", map[string]string{"Mcp-Protocol-Version": "2025-11-25"}, map[string]any{
		"jsonrpc": "2.0",
		"id":      4,
		"method":  "tools/list",
		"params": map[string]any{
			"_meta": map[string]any{
				"io.modelcontextprotocol/protocolVersion":    "2026-07-28",
				"io.modelcontextprotocol/clientCapabilities": map[string]any{},
			},
		},
	})
	var mismatchBody map[string]any
	_ = json.Unmarshal(mismatchRec.Body.Bytes(), &mismatchBody)
	if int(mismatchBody["error"].(map[string]any)["code"].(float64)) != -32602 {
		t.Fatalf("protocol mismatch error = %#v, want -32602", mismatchBody["error"])
	}

	// Batch > mcpMaxBatchSize -> -32600.
	bigBatch := make([]map[string]any, mcpMaxBatchSize+1)
	for i := range bigBatch {
		bigBatch[i] = map[string]any{"jsonrpc": "2.0", "id": i + 1, "method": "ping"}
	}
	bigRec := doMCPRequest(t, handler, "studio-key", nil, bigBatch)
	var bigBody map[string]any
	_ = json.Unmarshal(bigRec.Body.Bytes(), &bigBody)
	if int(bigBody["error"].(map[string]any)["code"].(float64)) != -32600 {
		t.Fatalf("oversized batch error = %#v, want -32600", bigBody["error"])
	}
}

func TestMCPSecurityValidationFlagSmugglingTraversalAndC29C40(t *testing.T) {
	_, _, handler := newStudioTestServer(t, "http://127.0.0.1:1")

	// Flag smuggling & path traversal attempts rejected on all ID fields (C42).
	badIDs := []string{"--audit-tui", "-rf", "..", ".", "foo..bar", "../etc/passwd", ".hidden", "clip/sub"}
	for _, badID := range badIDs {
		for _, call := range []struct {
			name string
			args map[string]any
		}{
			{"split_stems", map[string]any{"clip_id": badID}},
			{"list_clips", map[string]any{"clip_id": badID}},
			{"edit_music", map[string]any{"reference_clip_id": badID, "edit_mode": "cover"}},
			{"generate_music", map[string]any{"song_plan_id": badID}},
			{"generate_music", map[string]any{"reference_clip_ids": []string{badID}}},
		} {
			rec := doMCPRequest(t, handler, "studio-key", nil, map[string]any{
				"jsonrpc": "2.0",
				"id":      1,
				"method":  "tools/call",
				"params":  map[string]any{"name": call.name, "arguments": call.args},
			})
			errObj := extractMCPToolErrObj(t, rec.Body.Bytes())
			if errObj["code"] != "VALIDATION_ERROR" || errObj["retryable"] != false || errObj["fixable"] != true {
				t.Fatalf("%s(%q) expected VALIDATION_ERROR retryable=false fixable=true, got %#v", call.name, badID, errObj)
			}
		}
	}

	// Length caps, array count cap, NUL byte, and mode-specific edit_music bounds.
	oversizedPrompt := strings.Repeat("a", mcpMaxPromptRunes+1)
	tooManyRefs := make([]string, mcpMaxReferenceClipIDs+1)
	for i := range tooManyRefs {
		tooManyRefs[i] = fmt.Sprintf("clip-%d", i)
	}
	for _, tc := range []struct {
		label string
		name  string
		args  map[string]any
	}{
		{"oversized_prompt", "write_song_plan", map[string]any{"prompt": oversizedPrompt}},
		{"nul_byte_prompt", "generate_lyrics", map[string]any{"prompt": "hello\x00world"}},
		{"too_many_refs", "generate_music", map[string]any{"reference_clip_ids": tooManyRefs}},
		{"trim_missing_bounds", "edit_music", map[string]any{"reference_clip_id": "clip-1", "edit_mode": "trim"}},
		{"replace_missing_bounds", "edit_music", map[string]any{"reference_clip_id": "clip-1", "edit_mode": "replace"}},
		{"trim_inverted_bounds", "edit_music", map[string]any{"reference_clip_id": "clip-1", "edit_mode": "trim", "start_s": 30, "end_s": 10}},
		{"extend_end_without_start", "edit_music", map[string]any{"reference_clip_id": "clip-1", "edit_mode": "extend", "end_s": 60}},
		{"extend_span_too_long", "edit_music", map[string]any{"reference_clip_id": "clip-1", "edit_mode": "extend", "start_s": 0, "end_s": 400}},
	} {
		rec := doMCPRequest(t, handler, "studio-key", nil, map[string]any{
			"jsonrpc": "2.0",
			"id":      2,
			"method":  "tools/call",
			"params":  map[string]any{"name": tc.name, "arguments": tc.args},
		})
		errObj := extractMCPToolErrObj(t, rec.Body.Bytes())
		if errObj["code"] != "VALIDATION_ERROR" || errObj["retryable"] != false || errObj["fixable"] != true {
			t.Fatalf("%s: expected VALIDATION_ERROR retryable=false fixable=true, got %#v", tc.label, errObj)
		}
	}

	// C29: Ambiguous mutation timeout vs retryable read timeout.
	mutTimeout := mapStudioErrToMCP(context.DeadlineExceeded, true)
	mutErr := extractMCPToolErrFromResult(t, mutTimeout)
	if mutErr["code"] != "UPSTREAM_TIMEOUT" || mutErr["retryable"] != false || mutErr["outcome"] != "ambiguous" {
		t.Fatalf("mutation timeout = %#v, want UPSTREAM_TIMEOUT retryable=false outcome=ambiguous", mutErr)
	}
	readTimeout := mapStudioErrToMCP(context.DeadlineExceeded, false)
	readErr := extractMCPToolErrFromResult(t, readTimeout)
	if readErr["code"] != "UPSTREAM_TIMEOUT" || readErr["retryable"] != true {
		t.Fatalf("read timeout = %#v, want UPSTREAM_TIMEOUT retryable=true", readErr)
	}

	// C40: Sanitize ANSI & bidi control chars from untrusted upstream output in TextContent.
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/__api/clips/auth-user" {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"clips": []map[string]any{
					{
						"id":        "clip-safe-1",
						"title":     "Track \x1b[31mEvil\x1b[0m \u202Eoverride",
						"audio_url": "https://cdn.example.com/safe.mp3",
						"duration":  42.0,
					},
				},
			})
			return
		}
		http.NotFound(w, r)
	}))
	t.Cleanup(upstream.Close)

	_, db, liveHandler := newStudioTestServer(t, upstream.URL)
	exp := time.Now().Add(time.Hour)
	_, err := db.CreateAccount(context.Background(), domain.Account{
		Email:        "c40@example.com",
		IsActive:     true,
		ProtocolMode: domain.ProtocolModeBearer,
		FlowBearer:   "bearer-c40",
		ATExpires:    &exp,
		Credits:      10,
	})
	if err != nil {
		t.Fatalf("CreateAccount error = %v", err)
	}

	clipsRec := doMCPRequest(t, liveHandler, "studio-key", nil, map[string]any{
		"jsonrpc": "2.0",
		"id":      3,
		"method":  "tools/call",
		"params":  map[string]any{"name": "list_clips", "arguments": map[string]any{"limit": 5}},
	})
	var clipsBody map[string]any
	_ = json.Unmarshal(clipsRec.Body.Bytes(), &clipsBody)
	textContent := clipsBody["result"].(map[string]any)["content"].([]any)[0].(map[string]any)["text"].(string)
	if mcpConformanceControlBidiRe.MatchString(textContent) {
		t.Fatalf("TextContent leaked ANSI/bidi control chars from upstream: %q", textContent)
	}
}

func TestMCPOutputSchemaRuntimeParity(t *testing.T) {
	_, _, handler := newStudioTestServer(t, "http://127.0.0.1:1")

	// Fetch declared outputSchemas from tools/list.
	listRec := doMCPRequest(t, handler, "studio-key", nil, map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/list",
	})
	var listBody map[string]any
	_ = json.Unmarshal(listRec.Body.Bytes(), &listBody)
	schemas := map[string]map[string]any{}
	for _, rawT := range listBody["result"].(map[string]any)["tools"].([]any) {
		tm := rawT.(map[string]any)
		schemas[tm["name"].(string)] = tm["outputSchema"].(map[string]any)
	}

	// Validate real structuredContent responses against their declared outputSchema.
	cases := []struct {
		tool string
		args map[string]any
	}{
		{"list_models", map[string]any{}},
		{"list_models", map[string]any{"include_aliases": true}},
		{"get_capabilities", map[string]any{}},
		{"generate_music", map[string]any{"prompt": "ambient pad", "model": "lyria-4-direct", "dry_run": true, "max_credits": 10}},
		{"edit_music", map[string]any{"reference_clip_id": "clip-1", "edit_mode": "trim", "start_s": 0, "end_s": 15, "dry_run": true, "max_credits": 0}},
		{"edit_music", map[string]any{"reference_clip_id": "clip-1", "edit_mode": "extend", "start_s": 20, "end_s": 50, "dry_run": true, "max_credits": 10}},
	}
	for i, tc := range cases {
		rec := doMCPRequest(t, handler, "studio-key", nil, map[string]any{
			"jsonrpc": "2.0",
			"id":      i + 10,
			"method":  "tools/call",
			"params":  map[string]any{"name": tc.tool, "arguments": tc.args},
		})
		var body map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatalf("%s response invalid JSON: %v", tc.tool, err)
		}
		res := body["result"].(map[string]any)
		if res["isError"] == true {
			t.Fatalf("%s(%#v) returned error: %s", tc.tool, tc.args, rec.Body.String())
		}
		sc, ok := res["structuredContent"].(map[string]any)
		if !ok {
			t.Fatalf("%s missing structuredContent", tc.tool)
		}
		var errs []string
		validateValueAgainstSchema(sc, schemas[tc.tool], "$", &errs)
		if len(errs) > 0 {
			sort.Strings(errs)
			t.Errorf("%s structuredContent failed outputSchema validation:\n%s", tc.tool, strings.Join(errs, "\n"))
		}
	}
}

func validateValueAgainstSchema(val any, schema map[string]any, path string, errs *[]string) {
	if schema == nil {
		return
	}
	if typ, ok := schema["type"]; ok && !matchesSchemaType(val, typ) {
		*errs = append(*errs, fmt.Sprintf("%s: expected type %v, got %T (%v)", path, typ, val, val))
		return
	}
	if enumRaw, ok := schema["enum"].([]any); ok {
		matched := false
		for _, ev := range enumRaw {
			if ev == val {
				matched = true
				break
			}
		}
		if !matched {
			*errs = append(*errs, fmt.Sprintf("%s: value %v not in enum %v", path, val, enumRaw))
		}
	}
	switch obj := val.(type) {
	case map[string]any:
		props, _ := schema["properties"].(map[string]any)
		if reqRaw, ok := schema["required"].([]any); ok {
			for _, rk := range reqRaw {
				key := rk.(string)
				if _, exists := obj[key]; !exists {
					*errs = append(*errs, fmt.Sprintf("%s: missing required property %q", path, key))
				}
			}
		}
		ap, apIsBool := schema["additionalProperties"].(bool)
		for k, v := range obj {
			if propSchema, exists := props[k].(map[string]any); exists {
				validateValueAgainstSchema(v, propSchema, path+"/"+k, errs)
			} else if apIsBool && !ap {
				*errs = append(*errs, fmt.Sprintf("%s/%s: unexpected additional property", path, k))
			}
		}
	case []any:
		if itemSchema, ok := schema["items"].(map[string]any); ok {
			for i, item := range obj {
				validateValueAgainstSchema(item, itemSchema, fmt.Sprintf("%s[%d]", path, i), errs)
			}
		}
	}
}

func matchesSchemaType(val any, expected any) bool {
	switch t := expected.(type) {
	case []any:
		for _, sub := range t {
			if matchesSchemaType(val, sub) {
				return true
			}
		}
		return false
	case string:
		switch t {
		case "null":
			return val == nil
		case "boolean":
			_, ok := val.(bool)
			return ok
		case "integer":
			f, ok := val.(float64)
			return ok && f == float64(int64(f))
		case "number":
			_, ok := val.(float64)
			return ok
		case "string":
			_, ok := val.(string)
			return ok
		case "array":
			_, ok := val.([]any)
			return ok
		case "object":
			_, ok := val.(map[string]any)
			return ok
		}
	}
	return true
}

func extractMCPToolErrObj(t *testing.T, raw []byte) map[string]any {
	t.Helper()
	var body map[string]any
	if err := json.Unmarshal(raw, &body); err != nil {
		t.Fatalf("unmarshal response: %v", err)
	}
	res, ok := body["result"].(map[string]any)
	if !ok {
		t.Fatalf("missing result in %s", string(raw))
	}
	return extractMCPToolErrFromResult(t, res)
}

func extractMCPToolErrFromResult(t *testing.T, res map[string]any) map[string]any {
	t.Helper()
	raw, err := json.Marshal(res)
	if err != nil {
		t.Fatalf("marshal result: %v", err)
	}
	var normalized map[string]any
	if err := json.Unmarshal(raw, &normalized); err != nil {
		t.Fatalf("unmarshal normalized result: %v", err)
	}
	if normalized["isError"] != true {
		t.Fatalf("expected isError=true, got %#v", normalized)
	}
	content := normalized["content"].([]any)
	text := content[0].(map[string]any)["text"].(string)
	var payload map[string]any
	if err := json.Unmarshal([]byte(text), &payload); err != nil {
		t.Fatalf("error text not JSON: %v (%s)", err, text)
	}
	return payload["error"].(map[string]any)
}
