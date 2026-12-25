package httpapi

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"flowmusic2api/internal/domain"
)

const (
	defaultPublicBaseURL  = "https://flowmusic.minpeter.internal"
	defaultGatewayBaseURL = "https://leaseline.minpeter.internal"
)

func (s *Server) publicBaseURL() string {
	base := strings.TrimRight(strings.TrimSpace(s.cfg.PublicBaseURL), "/")
	if base == "" {
		return defaultPublicBaseURL
	}
	return base
}

func (s *Server) recommendedGatewayURL() string {
	gw := strings.TrimRight(strings.TrimSpace(s.cfg.RecommendedGatewayURL), "/")
	if gw == "" {
		return defaultGatewayBaseURL
	}
	return gw
}

func (s *Server) buildLlmsTxt() string {
	baseURL := s.publicBaseURL()
	gatewayURL := s.recommendedGatewayURL()
	models := domain.GenerationModels()

	var modelLines strings.Builder
	for _, m := range models {
		suffix := ""
		if m.IsDefault {
			suffix = " (default)"
		} else if m.Direct {
			suffix = " (direct tool-call)"
		}
		fmt.Fprintf(&modelLines, "- `%s`%s: %s\n", m.ID, suffix, m.Description)
	}

	var toolLines strings.Builder
	for _, t := range mcpToolsList() {
		name := fmt.Sprint(t["name"])
		desc := fmt.Sprint(t["description"])
		firstSentence := desc
		if idx := strings.Index(desc, ". "); idx > 0 {
			firstSentence = desc[:idx+1]
		}
		fmt.Fprintf(&toolLines, "- `%s`: %s\n", name, firstSentence)
	}

	var resourceLines strings.Builder
	for _, res := range mcpResourcesList() {
		fmt.Fprintf(&resourceLines, "- `%s` (%s): %s\n", res["uri"], res["mimeType"], res["description"])
	}

	var promptLines strings.Builder
	for _, p := range mcpPromptsList() {
		fmt.Fprintf(&promptLines, "- `%s`: %s\n", p["name"], p["description"])
	}

	var b strings.Builder
	fmt.Fprintf(&b, "# FlowMusic2API (`flowmusic`) — Google Flow Music / Lyria Backend & Native MCP Server\n\n")
	fmt.Fprintf(&b, "> Upstream Google Flow Music (`flowmusic.app`) backend, CT 122 admin console, and native Streamable HTTP MCP server (`%s`).\n", baseURL)
	fmt.Fprintf(&b, "> Route production OpenAI/Vertex REST API traffic through **Leaseline** (`%s`) once registered. Direct `%s` serves the CT 122 operator admin console (`/manage`), health checks (`/health`), Studio APIs, and the native Streamable HTTP MCP server (`POST /mcp`).\n\n", gatewayURL, baseURL)

	b.WriteString("## Discovery, TLS & Auth\n")
	fmt.Fprintf(&b, "- **Internal Base URL**: `%s` (Strict TLS via `minpeter internal CA 2026`)\n", baseURL)
	fmt.Fprintf(&b, "- **Machine-Readable Descriptor**: `GET %s/.well-known/agent.json`\n", baseURL)
	fmt.Fprintf(&b, "- **Health Checks**: `GET %s/health`, `GET %s/healthz`\n", baseURL, baseURL)
	fmt.Fprintf(&b, "- **Recommended REST Gateway**: `%s` (`%s/llms.txt`)\n", gatewayURL, gatewayURL)
	b.WriteString("- **API Auth**: `Authorization: Bearer <api-key>`, `X-API-Key: <api-key>`, or `x-goog-api-key: <api-key>` (for `/v1/*`, `/v1beta/*`, and `POST /mcp`)\n")
	b.WriteString("- **Admin Auth**: Operator session at `/manage` (`/api/login` -> bearer JWT for `/api/*`)\n\n")

	fmt.Fprintf(&b, "## Models (%d Canonical Lyria 4 / 3.5 Profiles)\n", len(models))
	b.WriteString(modelLines.String())
	b.WriteString("\n")

	b.WriteString("## REST & Vertex AI Endpoints\n")
	b.WriteString("- `GET /v1/models` — List canonical Lyria models and capabilities (unauthenticated).\n")
	b.WriteString("- `GET /v1/models/aliases` & `GET /v1/models/{modelID}` — Model aliases and detail metadata.\n")
	b.WriteString("- `POST /v1/chat/completions` — OpenAI-compatible SSE and non-streaming music generation.\n")
	b.WriteString("- `POST /v1/audio/generations` & `POST /v1/music/generations` — Direct/Studio audio generation with optional `dry_run` and `max_credits`.\n")
	b.WriteString("- `POST /v1beta/models/{model}:predict` & `POST /v1/models/{model}:predict` — Google Vertex AI / Gemini Lyria `:predict` compatibility (returns base64 audio predictions).\n")
	b.WriteString("- `POST /v1/music/generate`, `POST /v1/music/song-plan`, `POST /v1/music/edit`, `POST /v1/music/stems`, `POST /v1/music/lyrics`, `GET /v1/music/clips`, `GET /v1/music/clips/{clipID}/download` — Full FlowMusic Studio operations.\n\n")

	b.WriteString("## Native Streamable HTTP MCP Server (`POST /mcp`)\n")
	fmt.Fprintf(&b, "- **Endpoint**: `POST %s/mcp` (JSON-RPC 2.0 stateless transport; `GET /mcp` returns `405`)\n", baseURL)
	b.WriteString("- **Auth**: `Authorization: Bearer <api-key>`, `X-API-Key: <api-key>`, or `x-goog-api-key: <api-key>`\n")
	fmt.Fprintf(&b, "- **Supported MCP Protocol Versions**: `%s` (dual-era stateless `2026-07-28` + legacy `<= 2025-11-25`)\n", strings.Join(mcpSupportedVersionsDesc, ", "))
	b.WriteString("- **Long-Running SSE Progress**: Send `Accept: application/json, text/event-stream` with `params._meta.progressToken` on `tools/call` (or `Accept: text/event-stream`) to receive real-time `notifications/progress` frames and keepalives during Lyria generation/editing.\n\n")

	fmt.Fprintf(&b, "### MCP Tools (%d)\n", len(mcpToolsList()))
	b.WriteString(toolLines.String())
	b.WriteString("\n")

	fmt.Fprintf(&b, "### MCP Resources (%d)\n", len(mcpResourcesList()))
	b.WriteString(resourceLines.String())
	b.WriteString("\n")

	fmt.Fprintf(&b, "### MCP Prompts (%d)\n", len(mcpPromptsList()))
	b.WriteString(promptLines.String())
	b.WriteString("\n")

	b.WriteString("## Guardrails & Operations\n")
	fmt.Fprintf(&b, "- **Disabled by default**: Video generation (`FLOWMUSIC_ENABLE_VIDEO=%t`), guest trial (`FLOWMUSIC_ENABLE_GUEST=%t`), realtime WS (`FLOWMUSIC_ENABLE_REALTIME_WS=%t`), and account settings API (`FLOWMUSIC_ENABLE_ACCOUNT_SETTINGS_API=%t`).\n",
		s.cfg.EnableVideo, s.cfg.EnableGuest, s.cfg.EnableRealtimeWS, s.cfg.EnableAccountSettingsAPI)
	fmt.Fprintf(&b, "- **Egress**: Per-account sticky egress via `global-egress` CT 301 is enforced (`FLOWMUSIC_STRICT_PROXY=%t`).\n", s.cfg.StrictProxy)
	fmt.Fprintf(&b, "- **Admin Web UI**: `GET %s/manage` (CT 122 operator console).\n", baseURL)
	return b.String()
}

func (s *Server) buildAgentJSON() map[string]any {
	baseURL := s.publicBaseURL()
	gatewayURL := s.recommendedGatewayURL()
	models := domain.GenerationModels()
	modelIDs := make([]string, 0, len(models))
	for _, m := range models {
		modelIDs = append(modelIDs, m.ID)
	}
	toolNames := make([]string, 0, len(mcpToolsList()))
	for _, t := range mcpToolsList() {
		toolNames = append(toolNames, fmt.Sprint(t["name"]))
	}
	resourceURIs := make([]string, 0, len(mcpResourcesList()))
	for _, r := range mcpResourcesList() {
		resourceURIs = append(resourceURIs, fmt.Sprint(r["uri"]))
	}
	promptNames := make([]string, 0, len(mcpPromptsList()))
	for _, p := range mcpPromptsList() {
		promptNames = append(promptNames, fmt.Sprint(p["name"]))
	}

	return map[string]any{
		"schema_version":      "1.0",
		"id":                  "flowmusic",
		"name":                "FlowMusic2API (Google Flow Music Upstream, Admin & Native MCP)",
		"category":            "ai-apps",
		"base_url":            baseURL,
		"recommended_gateway": gatewayURL,
		"auth":                "bearer-token",
		"protocols": []string{
			"mcp-streamable-http",
			"openai",
			"gemini",
			"rest",
			"sse",
			"web",
		},
		"description": "Upstream Google Flow Music (Lyria 4 / 3.5) API gateway, CT 122 admin console, and native Streamable HTTP MCP server (hardened Go + SQLite, wired to global-egress CT 301). Route production REST/OpenAI/Vertex calls through Leaseline; use POST /mcp for native FlowMusic MCP tools.",
		"docs": map[string]any{
			"llms_txt":         baseURL + "/llms.txt",
			"agent_json":       baseURL + "/.well-known/agent.json",
			"gateway_llms_txt": gatewayURL + "/llms.txt",
			"mcp":              baseURL + "/mcp",
		},
		"capabilities": map[string]any{
			"health_path":              "/health",
			"mcp_endpoint":             "/mcp",
			"mcp_protocol_versions":    append([]string(nil), mcpSupportedVersionsDesc...),
			"mcp_streaming_progress":   true,
			"mcp_tools":                toolNames,
			"mcp_resources":            resourceURIs,
			"mcp_prompts":              promptNames,
			"active_models_count":      len(models),
			"models":                   modelIDs,
			"gateway_only_recommended": true,
			"gateway_url":              gatewayURL,
			"read_endpoints": []string{
				"/health",
				"/healthz",
				"/llms.txt",
				"/.well-known/agent.json",
				"/v1/models",
			},
			"feature_flags": map[string]any{
				"strict_proxy":         s.cfg.StrictProxy,
				"video_enabled":        s.cfg.EnableVideo,
				"guest_enabled":        s.cfg.EnableGuest,
				"realtime_ws_enabled":  s.cfg.EnableRealtimeWS,
				"account_settings_api": s.cfg.EnableAccountSettingsAPI,
			},
			"streaming": true,
			"websocket": true,
		},
		"endpoints": []map[string]any{
			{
				"method":      "GET",
				"path":        "/health",
				"description": "CT 122 service and SQLite DB health check (supports GET and HEAD).",
			},
			{
				"method":      "GET",
				"path":        "/llms.txt",
				"description": "LLM-friendly Markdown service, model, and MCP guide (supports GET and HEAD).",
			},
			{
				"method":      "GET",
				"path":        "/.well-known/agent.json",
				"description": "Machine-readable service and MCP capability descriptor (supports GET and HEAD).",
			},
			{
				"method":      "POST",
				"path":        "/mcp",
				"description": "Native Streamable HTTP MCP JSON-RPC 2.0 server (dual-era 2026-07-28 + <= 2025-11-25, SSE progress).",
			},
			{
				"method":      "GET",
				"path":        "/v1/models",
				"description": "List canonical Lyria 4 / 3.5 models and capabilities.",
			},
			{
				"method":      "POST",
				"path":        "/v1/chat/completions",
				"description": "OpenAI-compatible SSE and non-streaming Lyria 4 / 3.5 music generation.",
			},
			{
				"method":      "POST",
				"path":        "/v1/audio/generations",
				"description": "Audio/music generation with dry_run credit estimation and max_credits budget guard.",
			},
			{
				"method":      "POST",
				"path":        "/v1beta/models/{model}:predict",
				"description": "Google Vertex AI / Gemini Lyria :predict compatibility returning base64 audio predictions.",
			},
			{
				"method":      "POST",
				"path":        "/v1/music/generate",
				"description": "FlowMusic Studio generation supporting song plans, lyrics, BPM, duration, and audio references.",
			},
			{
				"method":      "POST",
				"path":        "/v1/music/edit",
				"description": "Edit existing clips (extend, replace/inpaint, cover, stem, translate, modify, trim, tempo).",
			},
			{
				"method":      "GET",
				"path":        "/manage",
				"description": "CT 122 operator admin web console.",
			},
		},
	}
}

func (s *Server) ensureDiscoveryCache() {
	s.discoveryOnce.Do(func() {
		s.llmsTxt = s.buildLlmsTxt()
		s.llmsTxtBytes = []byte(s.llmsTxt)
		s.llmsTxtLen = strconv.Itoa(len(s.llmsTxtBytes))

		agentDoc := s.buildAgentJSON()
		if raw, err := json.Marshal(agentDoc); err == nil {
			s.agentJSONBytes = raw
			s.agentJSONLen = strconv.Itoa(len(raw))
		}
		if pretty, err := json.MarshalIndent(agentDoc, "", "  "); err == nil {
			s.agentJSONPretty = string(pretty)
		}
	})
}

func (s *Server) cachedLlmsTxt() string {
	s.ensureDiscoveryCache()
	return s.llmsTxt
}

func (s *Server) cachedAgentJSONPretty() string {
	s.ensureDiscoveryCache()
	return s.agentJSONPretty
}

func (s *Server) handleLlmsTxt(w http.ResponseWriter, r *http.Request) {
	s.ensureDiscoveryCache()
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("Content-Length", s.llmsTxtLen)
	w.WriteHeader(http.StatusOK)
	if r.Method == http.MethodHead {
		return
	}
	_, _ = w.Write(s.llmsTxtBytes)
}

func (s *Server) handleAgentJSON(w http.ResponseWriter, r *http.Request) {
	s.ensureDiscoveryCache()
	if len(s.agentJSONBytes) == 0 {
		raw, err := json.Marshal(s.buildAgentJSON())
		if err != nil {
			writeError(w, http.StatusInternalServerError, err)
			return
		}
		writePrecomputedJSON(w, r, http.StatusOK, raw, strconv.Itoa(len(raw)))
		return
	}
	writePrecomputedJSON(w, r, http.StatusOK, s.agentJSONBytes, s.agentJSONLen)
}
