package httpapi

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"

	"flowmusic2api/internal/domain"
	svc "flowmusic2api/internal/service"
	"flowmusic2api/internal/store"
)

const (
	mcpDefaultProtocolVersion   = "2025-11-25"
	mcpStatelessProtocolVersion = "2026-07-28"
	mcpLegacyNoStructuredVer    = "2025-03-26"
	mcpDiscoverTTLMs            = 300000
	mcpToolsListTTLMs           = 300000
	mcpMaxEchoLen               = 40
	mcpMaxClosestLen            = 128
	mcpMaxBatchSize             = 32
	mcpMaxPromptRunes           = 4000
	mcpMaxLyricsRunes           = 8000
	mcpMaxReferenceClipIDs      = 8
	mcpMaxTextContentRunes      = 4000
)

var (
	mcpLegacyProtocolVersions = []string{
		"2025-03-26",
		"2025-06-18",
		"2025-11-25",
	}
	mcpSupportedVersionsDesc = []string{
		"2026-07-28",
		"2025-11-25",
		"2025-06-18",
		"2025-03-26",
	}
	mcpProgressInterval = 5 * time.Second
	mcpANSICSIRe        = regexp.MustCompile(`\x1b\[[0-?]*[ -/]*[@-~]`)
	mcpANSIOSCRe        = regexp.MustCompile(`\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)`)
)

const mcpServerInstructions = "Native Streamable HTTP MCP server for FlowMusic2API (Google Flow Music / Lyria 4 & 3.5). " +
	"Inspect models with list_models and live health or account pool status with get_capabilities. " +
	"Plan songs with write_song_plan, generate tracks with generate_music (use dry_run: true or max_credits to bound spend), " +
	"refine existing clips with edit_music or split_stems, draft text with generate_lyrics, and browse clips with list_clips."

var (
	mcpServerInfo = map[string]any{
		"name":    "flowmusic2api",
		"version": "1.0.0",
	}
	mcpServerCapabilities = map[string]any{
		"prompts":   map[string]any{"listChanged": false},
		"resources": map[string]any{"listChanged": false, "subscribe": false},
		"tools":     map[string]any{"listChanged": false},
	}
	mcpReadOnlyLocalAnnotations = map[string]any{
		"destructiveHint": false,
		"idempotentHint":  true,
		"openWorldHint":   false,
		"readOnlyHint":    true,
	}
	mcpReadOnlyExternalAnnotations = map[string]any{
		"destructiveHint": false,
		"idempotentHint":  true,
		"openWorldHint":   true,
		"readOnlyHint":    true,
	}
	mcpCreativeAnnotations = map[string]any{
		"destructiveHint": false,
		"idempotentHint":  false,
		"openWorldHint":   true,
		"readOnlyHint":    false,
	}
	mcpCanonicalModelIDs = []string{
		"lyria-4",
		"lyria-4-fast",
		"lyria-4-direct",
		"lyria",
		"lyria-fast",
		"lyria-direct",
	}
	mcpEditModes = []string{
		"extend",
		"replace",
		"cover",
		"stem",
		"translate",
		"modify",
		"trim",
		"tempo",
	}
)

var (
	mcpClipItemOutputSchema = map[string]any{
		"type":                 "object",
		"additionalProperties": false,
		"properties": map[string]any{
			"audio_url":        map[string]any{"type": []string{"string", "null"}},
			"clip_id":          map[string]any{"type": "string"},
			"created_at":       map[string]any{"type": []string{"string", "null"}},
			"duration_seconds": map[string]any{"type": []string{"number", "null"}},
			"image_url":        map[string]any{"type": []string{"string", "null"}},
			"lyrics":           map[string]any{"type": []string{"string", "null"}},
			"sound_prompt":     map[string]any{"type": []string{"string", "null"}},
			"title":            map[string]any{"type": "string"},
			"wav_url":          map[string]any{"type": []string{"string", "null"}},
		},
		"required": []string{"clip_id", "title", "audio_url"},
	}

	mcpToolsOnce         sync.Once
	mcpToolsCached       []map[string]any
	mcpToolsLegacyCached []map[string]any
	mcpToolNamesArr      []string
	mcpToolHasReqMap     map[string]bool
	mcpResourcesOnce     sync.Once
	mcpResourcesCached   []map[string]any
	mcpPromptsOnce       sync.Once
	mcpPromptsCached     []map[string]any
)

func mcpToolsList() []map[string]any {
	mcpToolsOnce.Do(func() {
		tools := buildMCPToolDefinitions()
		sort.Slice(tools, func(i, j int) bool {
			return fmt.Sprint(tools[i]["name"]) < fmt.Sprint(tools[j]["name"])
		})
		mcpToolsCached = tools
		mcpToolsLegacyCached = make([]map[string]any, 0, len(mcpToolsCached))
		mcpToolNamesArr = make([]string, 0, len(mcpToolsCached))
		mcpToolHasReqMap = make(map[string]bool, len(mcpToolsCached))
		for _, t := range mcpToolsCached {
			name := fmt.Sprint(t["name"])
			mcpToolNamesArr = append(mcpToolNamesArr, name)
			if schema, ok := t["inputSchema"].(map[string]any); ok {
				if req, ok := schema["required"].([]string); ok && len(req) > 0 {
					mcpToolHasReqMap[name] = true
				}
			}
			cp := make(map[string]any, len(t))
			for k, v := range t {
				if k == "outputSchema" {
					continue
				}
				cp[k] = v
			}
			mcpToolsLegacyCached = append(mcpToolsLegacyCached, cp)
		}
	})
	return mcpToolsCached
}

func mcpToolNames() []string {
	mcpToolsList()
	return mcpToolNamesArr
}

func mcpToolHasRequiredFields(name string) bool {
	mcpToolsList()
	return mcpToolHasReqMap[name]
}

func buildMCPToolDefinitions() []map[string]any {
	return []map[string]any{
		{
			"name":  "edit_music",
			"title": "Edit Existing Music Clip",
			"description": "Edit an existing FlowMusic clip by reference_clip_id using extend, replace (inpaint), cover, stem, translate, modify, trim, or tempo modes. " +
				"Use to iterate on an already generated clip without starting from scratch, or dry_run to check credit cost. " +
				"Do not use to create a brand-new song without a reference clip (use generate_music) or to extract isolated stem files (use split_stems). " +
				"Returns resulting clip_ids, titles, audio/WAV URLs, durations, and conversation_id (or a dry_run credit estimate). " +
				"Trim and tempo edits cost 0 credits; generative Lyria 4 edits spend credits unless dry_run is true.",
			"annotations": mcpCreativeAnnotations,
			"inputSchema": map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"properties": map[string]any{
					"dry_run": map[string]any{
						"type":        "boolean",
						"default":     false,
						"description": "Optional boolean. Set true to estimate credits and verify max_credits without calling upstream.",
					},
					"edit_mode": map[string]any{
						"type":        "string",
						"enum":        mcpEditModes,
						"description": "Required edit operation: extend, replace, cover, stem, translate, modify, trim, or tempo.",
					},
					"end_s": map[string]any{
						"type":        "number",
						"minimum":     0,
						"maximum":     3600,
						"description": "Optional region end time in seconds (0 to 3600, must be > start_s). Required with start_s for replace or trim; optional target end for extend.",
					},
					"lyrics": map[string]any{
						"type":        "string",
						"description": "Optional updated lyrics (up to 8000 chars) for replace, cover, translate, or extend edits.",
					},
					"max_credits": map[string]any{
						"type":        "integer",
						"minimum":     0,
						"maximum":     1000000,
						"description": "Optional fail-closed credit ceiling; refuses execution if estimated cost exceeds this integer.",
					},
					"prompt": map[string]any{
						"type":        "string",
						"description": "Optional musical instruction (up to 4000 chars) for the edit, style transfer, or translation; include BPM or traits to avoid if needed.",
					},
					"reference_clip_id": map[string]any{
						"type":        "string",
						"description": "Required existing FlowMusic clip ID to edit (from generate_music or list_clips).",
					},
					"semitones": map[string]any{
						"type":        "number",
						"minimum":     -24,
						"maximum":     24,
						"description": "Optional pitch shift in semitones (-24 to 24) when edit_mode is tempo.",
					},
					"speed": map[string]any{
						"type":        "number",
						"minimum":     0.25,
						"maximum":     4.0,
						"description": "Optional playback speed multiplier (0.25 to 4.0) when edit_mode is tempo.",
					},
					"start_s": map[string]any{
						"type":        "number",
						"minimum":     0,
						"maximum":     3600,
						"description": "Optional region start time in seconds (0 to 3600). Required with end_s for replace or trim; optional extend-from timestamp for extend.",
					},
				},
				"required": []string{"reference_clip_id", "edit_mode"},
			},
			"outputSchema": map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"properties": map[string]any{
					"clips":             map[string]any{"type": "array", "items": mcpClipItemOutputSchema},
					"conversation_id":   map[string]any{"type": []string{"string", "null"}},
					"dry_run":           map[string]any{"type": "boolean"},
					"edit_mode":         map[string]any{"type": "string"},
					"estimated_credits": map[string]any{"type": []string{"integer", "null"}},
					"job_id":            map[string]any{"type": []string{"string", "null"}},
					"max_credits":       map[string]any{"type": []string{"integer", "null"}},
					"model":             map[string]any{"type": "string"},
					"within_budget":     map[string]any{"type": []string{"boolean", "null"}},
				},
				"required": []string{"dry_run", "model", "edit_mode"},
			},
		},
		{
			"name":  "generate_lyrics",
			"title": "Generate or Edit Song Lyrics",
			"description": "Draft original song lyrics from a creative prompt, or revise existing lyrics according to an edit instruction. " +
				"Use when you only need lyric text before calling generate_music or write_song_plan. " +
				"Do not use to create a Lyria 4 song_plan_id handle (use write_song_plan) or to synthesize audio (use generate_music). " +
				"Returns the generated or edited lyrics text, optional title, and mode (generate or edit). " +
				"Calls FlowMusic's upstream lyric assistant without rendering audio.",
			"annotations": mcpCreativeAnnotations,
			"inputSchema": map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"properties": map[string]any{
					"existing_lyrics": map[string]any{
						"type":        "string",
						"description": "Optional existing lyrics text (up to 8000 chars). When provided, revises these lyrics using prompt instead of drafting from scratch.",
					},
					"prompt": map[string]any{
						"type":        "string",
						"description": "Required lyric theme, mood, language, or revision instruction (up to 4000 chars).",
					},
				},
				"required": []string{"prompt"},
			},
			"outputSchema": map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"properties": map[string]any{
					"lyrics": map[string]any{"type": []string{"string", "null"}},
					"mode":   map[string]any{"type": "string", "enum": []string{"generate", "edit"}},
					"title":  map[string]any{"type": []string{"string", "null"}},
				},
				"required": []string{"mode", "lyrics"},
			},
		},
		{
			"name":  "generate_music",
			"title": "Generate Music with Lyria",
			"description": "Generate new music clips via Lyria 4 or Lyria 3.5 from a prompt, lyrics, reference clips, or a song_plan_id, or run a zero-cost credit dry_run. " +
				"Use to synthesize brand-new tracks or check credit budgets before spending. " +
				"Do not use to modify, extend, or replace sections of an existing clip (use edit_music), to separate stems (use split_stems), or to draft a plan without audio (use write_song_plan). " +
				"Returns generated clip_ids, titles, audio/WAV/cover URLs, durations, lyrics, and conversation_id (or a dry_run credit estimate). " +
				"Spends account credits unless dry_run is true and may take 30 to 180 seconds; send Accept: text/event-stream with progressToken for live progress.",
			"annotations": mcpCreativeAnnotations,
			"inputSchema": map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"properties": map[string]any{
					"dry_run": map[string]any{
						"type":        "boolean",
						"default":     false,
						"description": "Optional boolean. Set true to return estimated credit cost and budget check without spending credits or calling upstream.",
					},
					"instrumental": map[string]any{
						"type":        "boolean",
						"default":     false,
						"description": "Optional boolean. Set true to generate instrumental music with no vocals.",
					},
					"lyrics": map[string]any{
						"type":        "string",
						"description": "Optional song lyrics (up to 8000 chars) with section markers such as [Verse 1] and [Chorus].",
					},
					"max_credits": map[string]any{
						"type":        "integer",
						"minimum":     0,
						"maximum":     1000000,
						"description": "Optional fail-closed credit ceiling; refuses execution if estimated cost exceeds this integer.",
					},
					"model": map[string]any{
						"type":        "string",
						"enum":        mcpCanonicalModelIDs,
						"default":     "lyria-4",
						"description": "Optional canonical model ID: lyria-4 (default), lyria-4-fast, lyria-4-direct (direct tool-call), lyria, lyria-fast, or lyria-direct.",
					},
					"prompt": map[string]any{
						"type":        "string",
						"description": "Musical brief (up to 4000 chars): genre, mood, instruments, title, BPM, duration (5-307s Lyria 4; up to 240s Lyria 3.5), or traits to avoid. Required unless lyrics, song_plan_id, or reference_clip_ids is set.",
					},
					"reference_clip_ids": map[string]any{
						"type":        "array",
						"items":       map[string]any{"type": "string"},
						"description": "Optional list of up to 8 existing clip IDs to condition generation on reference audio (Lyria 4).",
					},
					"song_plan_id": map[string]any{
						"type":        "string",
						"description": "Optional opaque song_plan_id handle returned by write_song_plan.",
					},
				},
				"required": []string{},
			},
			"outputSchema": map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"properties": map[string]any{
					"clips":             map[string]any{"type": "array", "items": mcpClipItemOutputSchema},
					"conversation_id":   map[string]any{"type": []string{"string", "null"}},
					"dry_run":           map[string]any{"type": "boolean"},
					"estimated_credits": map[string]any{"type": []string{"integer", "null"}},
					"job_id":            map[string]any{"type": []string{"string", "null"}},
					"max_credits":       map[string]any{"type": []string{"integer", "null"}},
					"mode":              map[string]any{"type": "string"},
					"model":             map[string]any{"type": "string"},
					"within_budget":     map[string]any{"type": []string{"boolean", "null"}},
				},
				"required": []string{"dry_run", "model", "mode"},
			},
		},
		{
			"name":  "get_capabilities",
			"title": "Get FlowMusic Capabilities & Pool Health",
			"description": "Return live FlowMusic2API service health, database connectivity, feature flags, active account pool counts, total credits, and MCP metadata. " +
				"Use to verify service readiness or available credit headroom before starting paid music generation jobs. " +
				"Do not use to enumerate detailed model specifications (use list_models) or to list generated audio clips (use list_clips). " +
				"Returns status, account pool summary, active model count, and enabled feature flags. " +
				"Read-only local database snapshot that never leaks tokens, cookies, or credentials.",
			"annotations": mcpReadOnlyLocalAnnotations,
			"inputSchema": map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"properties":           map[string]any{},
				"required":             []string{},
			},
			"outputSchema": map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"properties": map[string]any{
					"accounts": map[string]any{
						"type":                 "object",
						"additionalProperties": false,
						"properties": map[string]any{
							"active":        map[string]any{"type": "integer"},
							"today_music":   map[string]any{"type": "integer"},
							"total":         map[string]any{"type": "integer"},
							"total_credits": map[string]any{"type": "integer"},
							"total_music":   map[string]any{"type": "integer"},
						},
						"required": []string{"total", "active", "total_credits"},
					},
					"active_models_count": map[string]any{"type": "integer"},
					"app":                 map[string]any{"type": "string"},
					"base_url":            map[string]any{"type": "string"},
					"db_ok":               map[string]any{"type": "boolean"},
					"feature_flags": map[string]any{
						"type":                 "object",
						"additionalProperties": false,
						"properties": map[string]any{
							"account_settings_api": map[string]any{"type": "boolean"},
							"guest_enabled":        map[string]any{"type": "boolean"},
							"realtime_ws_enabled":  map[string]any{"type": "boolean"},
							"strict_proxy":         map[string]any{"type": "boolean"},
							"video_enabled":        map[string]any{"type": "boolean"},
						},
						"required": []string{"strict_proxy", "video_enabled", "guest_enabled", "realtime_ws_enabled", "account_settings_api"},
					},
					"recommended_gateway": map[string]any{"type": "string"},
					"status":              map[string]any{"type": "string", "enum": []string{"ok", "degraded"}},
				},
				"required": []string{"status", "app", "db_ok", "base_url", "recommended_gateway", "active_models_count", "accounts", "feature_flags"},
			},
		},
		{
			"name":  "list_clips",
			"title": "List or Inspect FlowMusic Clips",
			"description": "List generated clips from the active FlowMusic library or fetch detailed metadata, lyrics, and audio URLs for one specific clip_id. " +
				"Use to discover reference_clip_id values before calling edit_music or split_stems, or to retrieve audio URLs for a known clip. " +
				"Do not use to check service health or account credits (use get_capabilities) or to list Lyria model options (use list_models). " +
				"Returns a count and normalized clip records containing clip_id, title, audio_url, wav_url, image_url, duration_seconds, and lyrics. " +
				"Read-only upstream library query that does not consume a generation concurrency slot.",
			"annotations": mcpReadOnlyExternalAnnotations,
			"inputSchema": map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"properties": map[string]any{
					"clip_id": map[string]any{
						"type":        "string",
						"description": "Optional exact FlowMusic clip ID to inspect a single clip. Omit to list library clips.",
					},
					"limit": map[string]any{
						"type":        "integer",
						"minimum":     1,
						"maximum":     50,
						"default":     20,
						"description": "Optional maximum number of clips to return (1 to 50, default 20).",
					},
					"offset": map[string]any{
						"type":        "integer",
						"minimum":     0,
						"maximum":     100000,
						"default":     0,
						"description": "Optional pagination offset (0 to 100000, default 0).",
					},
				},
				"required": []string{},
			},
			"outputSchema": map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"properties": map[string]any{
					"clips": map[string]any{"type": "array", "items": mcpClipItemOutputSchema},
					"count": map[string]any{"type": "integer"},
				},
				"required": []string{"count", "clips"},
			},
		},
		{
			"name":  "list_models",
			"title": "List FlowMusic Lyria Models",
			"description": "List canonical FlowMusic2API Lyria 4 and Lyria 3.5 model profiles with max duration, sample rate, output formats, direct mode flag, and capabilities. " +
				"Use before generating music when choosing between standard Producer chat, fast mode, or direct tool-call models. " +
				"Do not use for live health or account credit pool status (use get_capabilities) or to inspect existing tracks (use list_clips). " +
				"Returns model IDs, upstream model names, duration limits, and optional alias entries. " +
				"Pure local catalog lookup with no upstream network calls.",
			"annotations": mcpReadOnlyLocalAnnotations,
			"inputSchema": map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"properties": map[string]any{
					"include_aliases": map[string]any{
						"type":        "boolean",
						"default":     false,
						"description": "Optional boolean. Set true to include compatibility and deprecated aliases alongside canonical model IDs; defaults to false.",
					},
				},
				"required": []string{},
			},
			"outputSchema": map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"properties": map[string]any{
					"count":         map[string]any{"type": "integer"},
					"default_model": map[string]any{"type": "string"},
					"models": map[string]any{
						"type": "array",
						"items": map[string]any{
							"type":                 "object",
							"additionalProperties": false,
							"properties": map[string]any{
								"aliases":              map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
								"capabilities":         map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
								"deprecated":           map[string]any{"type": "boolean"},
								"description":          map[string]any{"type": "string"},
								"direct":               map[string]any{"type": "boolean"},
								"id":                   map[string]any{"type": "string"},
								"is_alias":             map[string]any{"type": "boolean"},
								"is_default":           map[string]any{"type": "boolean"},
								"max_duration_seconds": map[string]any{"type": "number"},
								"name":                 map[string]any{"type": "string"},
								"output_formats":       map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
								"sample_rate_hz":       map[string]any{"type": "integer"},
								"target":               map[string]any{"type": []string{"string", "null"}},
								"upstream_model":       map[string]any{"type": "string"},
							},
							"required": []string{"id", "description", "upstream_model", "max_duration_seconds", "sample_rate_hz"},
						},
					},
				},
				"required": []string{"count", "default_model", "models"},
			},
		},
		{
			"name":  "split_stems",
			"title": "Split Clip Audio Stems",
			"description": "Separate an existing FlowMusic clip into isolated audio stems such as vocals, drums, bass, and instrumental tracks. " +
				"Use when you need individual stem download URLs for remixing, vocal extraction, or post-production. " +
				"Do not use to regenerate or musically edit a clip (use edit_music) or to inspect clip metadata without stem separation (use list_clips). " +
				"Returns the clip_id and an array of stem objects with name, download url, content_type, and size in bytes. " +
				"Never embeds raw base64 audio blobs to keep MCP responses compact; requires an active FlowMusic account.",
			"annotations": mcpCreativeAnnotations,
			"inputSchema": map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"properties": map[string]any{
					"clip_id": map[string]any{
						"type":        "string",
						"description": "Required FlowMusic clip ID to separate into stems (from generate_music or list_clips).",
					},
				},
				"required": []string{"clip_id"},
			},
			"outputSchema": map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"properties": map[string]any{
					"clip_id": map[string]any{"type": "string"},
					"count":   map[string]any{"type": "integer"},
					"stems": map[string]any{
						"type": "array",
						"items": map[string]any{
							"type":                 "object",
							"additionalProperties": false,
							"properties": map[string]any{
								"content_type": map[string]any{"type": "string"},
								"name":         map[string]any{"type": "string"},
								"size":         map[string]any{"type": "integer"},
								"url":          map[string]any{"type": []string{"string", "null"}},
							},
							"required": []string{"name", "content_type", "size"},
						},
					},
				},
				"required": []string{"clip_id", "count", "stems"},
			},
		},
		{
			"name":  "write_song_plan",
			"title": "Write Lyria 4 Song Plan",
			"description": "Create a structured Lyria 4 song plan containing title, lyrics, sound prompt, and musical focus before rendering audio. " +
				"Use when you want to inspect or approve lyrics and arrangement structure before spending credits on full audio synthesis. " +
				"Do not use to render audio directly (use generate_music), to edit an existing clip (use edit_music), or to draft standalone lyrics without a plan handle (use generate_lyrics). " +
				"Returns an opaque song_plan_id handle, conversation_id, title, lyrics, and sound_prompt for chaining into generate_music within the same workflow. " +
				"Runs on Lyria 4 and requires an active FlowMusic account.",
			"annotations": mcpCreativeAnnotations,
			"inputSchema": map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"properties": map[string]any{
					"instrumental": map[string]any{
						"type":        "boolean",
						"default":     false,
						"description": "Optional boolean. Set true to request an instrumental arrangement without vocals.",
					},
					"lyrics": map[string]any{
						"type":        "string",
						"description": "Optional custom lyrics (up to 8000 chars) to incorporate into the song plan.",
					},
					"prompt": map[string]any{
						"type":        "string",
						"description": "Required musical brief (up to 4000 chars): genre, mood, instrumentation, vocals, title, BPM, duration (5-307s), or traits to avoid.",
					},
				},
				"required": []string{"prompt"},
			},
			"outputSchema": map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"properties": map[string]any{
					"conversation_id": map[string]any{"type": []string{"string", "null"}},
					"focus":           map[string]any{"type": []string{"string", "null"}},
					"lyrics":          map[string]any{"type": []string{"string", "null"}},
					"model":           map[string]any{"type": "string"},
					"song_plan_id":    map[string]any{"type": "string"},
					"sound_prompt":    map[string]any{"type": []string{"string", "null"}},
					"title":           map[string]any{"type": []string{"string", "null"}},
				},
				"required": []string{"song_plan_id", "model"},
			},
		},
	}
}

func mcpResourcesList() []map[string]any {
	mcpResourcesOnce.Do(func() {
		mcpResourcesCached = []map[string]any{
			{
				"description": "Machine-readable FlowMusic2API service metadata, feature flags, and capability descriptor.",
				"mimeType":    "application/json",
				"name":        "FlowMusic2API Agent Descriptor (agent.json)",
				"uri":         "flowmusic://agent.json",
			},
			{
				"description": "LLM-friendly Markdown guide for FlowMusic2API models, REST/Vertex endpoints, and MCP tools.",
				"mimeType":    "text/plain; charset=utf-8",
				"name":        "FlowMusic2API Guide (llms.txt)",
				"uri":         "flowmusic://llms.txt",
			},
			{
				"description": "Full Lyria 4 and Lyria 3.5 model catalog including aliases and capability lists.",
				"mimeType":    "application/json",
				"name":        "FlowMusic2API Model Catalog (models.json)",
				"uri":         "flowmusic://models.json",
			},
		}
	})
	return mcpResourcesCached
}

func mcpPromptsList() []map[string]any {
	mcpPromptsOnce.Do(func() {
		mcpPromptsCached = []map[string]any{
			{
				"arguments": []map[string]any{
					{
						"description": "Existing FlowMusic clip_id to inspect, extend or edit, and separate into stems.",
						"name":        "clip_id",
						"required":    true,
					},
					{
						"description": "Optional musical direction for the edit or extension.",
						"name":        "direction",
						"required":    false,
					},
				},
				"description": "Inspect an existing clip with list_clips, apply an edit_music operation, and extract stems with split_stems.",
				"name":        "clip_extend_and_stems",
			},
			{
				"arguments": []map[string]any{
					{
						"description": "Musical brief describing genre, mood, instruments, vocal style, and theme.",
						"name":        "brief",
						"required":    true,
					},
					{
						"description": "Optional Lyria 4 model profile (lyria-4, lyria-4-fast, or lyria-4-direct).",
						"name":        "model",
						"required":    false,
					},
				},
				"description": "Plan a Lyria 4 track with write_song_plan, verify budget via dry_run, then render audio with generate_music.",
				"name":        "song_plan_then_generate",
			},
		}
	})
	return mcpPromptsCached
}

func (s *Server) handleMCPMethodNotAllowed(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Allow", "POST")
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(http.StatusMethodNotAllowed)
	if r.Method == http.MethodHead {
		return
	}
	payload, _ := json.Marshal(map[string]any{
		"error":   "method_not_allowed",
		"message": "FlowMusic2API MCP is a stateless Streamable HTTP endpoint; send JSON-RPC 2.0 requests via POST /mcp.",
	})
	_, _ = w.Write(payload)
}

func (s *Server) handleMCP(w http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()
	body, err := io.ReadAll(io.LimitReader(r.Body, maxJSONBodyBytes+1))
	if err != nil {
		writeCanonicalJSON(w, http.StatusOK, mcpJSONRPCError(nil, -32700, "Failed to read request body", nil))
		return
	}
	if int64(len(body)) > maxJSONBodyBytes {
		writeCanonicalJSON(w, http.StatusRequestEntityTooLarge, mcpJSONRPCError(nil, -32600, "Request body exceeds maximum size", nil))
		return
	}
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 {
		writeCanonicalJSON(w, http.StatusOK, mcpJSONRPCError(nil, -32700, "Parse error: empty request body", nil))
		return
	}

	decoder := json.NewDecoder(bytes.NewReader(trimmed))
	decoder.UseNumber()
	var parsed any
	if err := decoder.Decode(&parsed); err != nil {
		writeCanonicalJSON(w, http.StatusOK, mcpJSONRPCError(nil, -32700, "Parse error: invalid JSON", nil))
		return
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		writeCanonicalJSON(w, http.StatusOK, mcpJSONRPCError(nil, -32700, "Parse error: trailing data after JSON payload", nil))
		return
	}

	headerVer := strings.TrimSpace(r.Header.Get("Mcp-Protocol-Version"))

	// Handle JSON-RPC batch array.
	if batch, ok := parsed.([]any); ok {
		if len(batch) == 0 {
			writeCanonicalJSON(w, http.StatusOK, mcpJSONRPCError(nil, -32600, "Invalid Request: empty batch", nil))
			return
		}
		if len(batch) > mcpMaxBatchSize {
			writeCanonicalJSON(w, http.StatusOK, mcpJSONRPCError(nil, -32600, fmt.Sprintf("Invalid Request: batch size %d exceeds maximum (%d)", len(batch), mcpMaxBatchSize), nil))
			return
		}
		responses := make([]map[string]any, 0, len(batch))
		for _, item := range batch {
			resp := s.handleSingleMCPRPC(r.Context(), item, headerVer, nil)
			if resp != nil {
				responses = append(responses, resp)
			}
		}
		if len(responses) == 0 {
			w.WriteHeader(http.StatusAccepted)
			return
		}
		writeCanonicalJSON(w, http.StatusOK, responses)
		return
	}

	// Single request: check if caller wants Streamable HTTP SSE progress on tools/call.
	reqMap, isObj := parsed.(map[string]any)
	if isObj && fmt.Sprint(reqMap["method"]) == "tools/call" {
		if _, hasID := reqMap["id"]; hasID {
			params, _ := reqMap["params"].(map[string]any)
			useSSE, progressToken := mcpWantsSSEStream(r, params)
			if useSSE {
				s.handleMCPSSEToolCall(w, r, reqMap, headerVer, progressToken)
				return
			}
		}
	}

	resp := s.handleSingleMCPRPC(r.Context(), parsed, headerVer, nil)
	if resp == nil {
		w.WriteHeader(http.StatusAccepted)
		return
	}
	writeCanonicalJSON(w, http.StatusOK, resp)
}

func (s *Server) handleMCPSSEToolCall(
	w http.ResponseWriter,
	r *http.Request,
	reqMap map[string]any,
	headerVer string,
	progressToken any,
) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)

	flusher, _ := w.(http.Flusher)
	bw := bufio.NewWriter(w)
	var writeMu sync.Mutex

	writeFrame := func(payload map[string]any) {
		raw, err := json.Marshal(payload)
		if err != nil {
			return
		}
		writeMu.Lock()
		_, _ = bw.WriteString("event: message\ndata: ")
		_, _ = bw.Write(raw)
		_, _ = bw.WriteString("\n\n")
		_ = bw.Flush()
		if flusher != nil {
			flusher.Flush()
		}
		writeMu.Unlock()
	}
	writeKeepalive := func() {
		writeMu.Lock()
		_, _ = bw.WriteString(": keepalive\n\n")
		_ = bw.Flush()
		if flusher != nil {
			flusher.Flush()
		}
		writeMu.Unlock()
	}

	params, _ := reqMap["params"].(map[string]any)
	toolName := strings.TrimSpace(fmt.Sprint(params["name"]))
	if progressToken != nil {
		writeFrame(mcpProgressNotification(progressToken, 0, 100, fmt.Sprintf("Starting %s...", sanitizeUntrustedText(toolName, 40))))
	}

	started := time.Now()
	done := make(chan map[string]any, 1)
	go func() {
		resp := s.handleSingleMCPRPC(r.Context(), reqMap, headerVer, func(progress svc.GenerationProgress) {
			if progressToken == nil {
				writeKeepalive()
				return
			}
			pct := progress.Progress
			if pct <= 0 {
				elapsed := time.Since(started).Seconds()
				pct = int(math.Round(90.0 * (1.0 - math.Exp(-elapsed/25.0))))
				if pct < 1 {
					pct = 1
				}
				if pct > 95 {
					pct = 95
				}
			}
			msg := sanitizeUntrustedText(progress.Message, 200)
			if msg == "" {
				msg = fmt.Sprintf("Running %s...", sanitizeUntrustedText(toolName, 40))
			}
			writeFrame(mcpProgressNotification(progressToken, pct, 100, msg))
		})
		done <- resp
	}()

	interval := mcpProgressInterval
	if interval <= 0 {
		interval = 5 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case resp := <-done:
			if progressToken != nil {
				writeFrame(mcpProgressNotification(progressToken, 100, 100, fmt.Sprintf("Completed %s", sanitizeUntrustedText(toolName, 40))))
			}
			if resp != nil {
				writeFrame(resp)
			}
			return
		case <-ticker.C:
			if progressToken != nil {
				elapsed := time.Since(started).Seconds()
				pct := int(math.Round(90.0 * (1.0 - math.Exp(-elapsed/25.0))))
				if pct < 1 {
					pct = 1
				}
				if pct > 95 {
					pct = 95
				}
				writeFrame(mcpProgressNotification(progressToken, pct, 100, fmt.Sprintf("Running %s (%.0fs)...", sanitizeUntrustedText(toolName, 40), elapsed)))
			} else {
				writeKeepalive()
			}
		}
	}
}

func mcpWantsSSEStream(r *http.Request, params map[string]any) (bool, any) {
	accept := strings.ToLower(strings.TrimSpace(r.Header.Get("Accept")))
	var progressToken any
	if params != nil {
		if meta, ok := params["_meta"].(map[string]any); ok {
			switch tok := meta["progressToken"].(type) {
			case string:
				if strings.TrimSpace(tok) != "" {
					progressToken = tok
				}
			case json.Number:
				if i, err := tok.Int64(); err == nil {
					progressToken = i
				}
			case float64:
				if tok == math.Trunc(tok) && !math.IsNaN(tok) && !math.IsInf(tok, 0) {
					progressToken = int64(tok)
				}
			}
		}
	}
	acceptsSSE := strings.Contains(accept, "text/event-stream")
	acceptsJSON := accept == "" || strings.Contains(accept, "application/json") || strings.Contains(accept, "*/*")
	useSSE := acceptsSSE && (progressToken != nil || !acceptsJSON)
	return useSSE, progressToken
}

func mcpProgressNotification(token any, progress, total int, message string) map[string]any {
	return map[string]any{
		"jsonrpc": "2.0",
		"method":  "notifications/progress",
		"params": map[string]any{
			"message":       message,
			"progress":      progress,
			"progressToken": token,
			"total":         total,
		},
	}
}

func (s *Server) handleSingleMCPRPC(
	ctx context.Context,
	raw any,
	headerVer string,
	onProgress svc.ProgressFunc,
) map[string]any {
	req, ok := raw.(map[string]any)
	if !ok {
		return mcpJSONRPCError(nil, -32600, "Invalid Request", nil)
	}
	rawID, hasID := req["id"]
	id := normalizeMCPRPCID(rawID)

	if ver, ok := req["jsonrpc"].(string); !ok || ver != "2.0" {
		return mcpJSONRPCError(id, -32600, `Invalid Request: jsonrpc must be "2.0"`, nil)
	}

	method, _ := req["method"].(string)
	method = strings.TrimSpace(method)
	if method == "" {
		return mcpJSONRPCError(id, -32600, "Invalid Request: missing method", nil)
	}

	// Notifications without an id require no JSON-RPC response payload.
	if !hasID && strings.HasPrefix(method, "notifications/") {
		return nil
	}

	var params map[string]any
	if rawParams, exists := req["params"]; exists && rawParams != nil {
		pMap, ok := rawParams.(map[string]any)
		if !ok {
			return mcpJSONRPCError(id, -32602, "Invalid params: expected JSON object", nil)
		}
		params = pMap
	}

	protoErr, resolvedVer, isStateless2026 := validateMCPProtocolEnvelope(method, params, headerVer)
	if protoErr != nil {
		return mcpJSONRPCError(id, protoErr.code, protoErr.message, protoErr.data)
	}

	switch method {
	case "initialize":
		var clientVer any
		if params != nil {
			clientVer = params["protocolVersion"]
		}
		negotiated := negotiateMCPInitializeVersion(clientVer)
		return mcpJSONRPCResult(id, map[string]any{
			"capabilities":    mcpServerCapabilities,
			"instructions":    mcpServerInstructions,
			"protocolVersion": negotiated,
			"serverInfo":      mcpServerInfo,
		})

	case "server/discover":
		return mcpJSONRPCResult(id, map[string]any{
			"cacheScope":        "public",
			"capabilities":      mcpServerCapabilities,
			"instructions":      mcpServerInstructions,
			"protocolVersion":   mcpStatelessProtocolVersion,
			"resultType":        "complete",
			"serverInfo":        mcpServerInfo,
			"supportedVersions": append([]string(nil), mcpSupportedVersionsDesc...),
			"ttlMs":             mcpDiscoverTTLMs,
		})

	case "ping":
		return mcpJSONRPCResult(id, map[string]any{})

	case "tools/list":
		tools := mcpToolsForProtocol(resolvedVer)
		if isStateless2026 {
			return mcpJSONRPCResult(id, map[string]any{
				"cacheScope": "private",
				"resultType": "complete",
				"tools":      tools,
				"ttlMs":      mcpToolsListTTLMs,
			})
		}
		return mcpJSONRPCResult(id, map[string]any{"tools": tools})

	case "resources/list":
		res := map[string]any{"resources": mcpResourcesList()}
		if isStateless2026 {
			res["resultType"] = "complete"
		}
		return mcpJSONRPCResult(id, res)

	case "resources/read":
		uri, _ := params["uri"].(string)
		switch strings.TrimSpace(uri) {
		case "flowmusic://llms.txt":
			res := map[string]any{
				"contents": []map[string]any{
					{
						"mimeType": "text/plain; charset=utf-8",
						"text":     s.cachedLlmsTxt(),
						"uri":      "flowmusic://llms.txt",
					},
				},
			}
			if isStateless2026 {
				res["resultType"] = "complete"
			}
			return mcpJSONRPCResult(id, res)
		case "flowmusic://agent.json":
			res := map[string]any{
				"contents": []map[string]any{
					{
						"mimeType": "application/json",
						"text":     s.cachedAgentJSONPretty(),
						"uri":      "flowmusic://agent.json",
					},
				},
			}
			if isStateless2026 {
				res["resultType"] = "complete"
			}
			return mcpJSONRPCResult(id, res)
		case "flowmusic://models.json":
			res := map[string]any{
				"contents": []map[string]any{
					{
						"mimeType": "application/json",
						"text":     precomputedModelsPrettyText,
						"uri":      "flowmusic://models.json",
					},
				},
			}
			if isStateless2026 {
				res["resultType"] = "complete"
			}
			return mcpJSONRPCResult(id, res)
		default:
			return mcpJSONRPCError(id, -32602, fmt.Sprintf("Unknown resource URI '%s'. Allowed URIs: flowmusic://llms.txt, flowmusic://agent.json, flowmusic://models.json", sanitizeUntrustedText(uri, mcpMaxEchoLen)), nil)
		}

	case "prompts/list":
		res := map[string]any{"prompts": mcpPromptsList()}
		if isStateless2026 {
			res["resultType"] = "complete"
		}
		return mcpJSONRPCResult(id, res)

	case "prompts/get":
		promptName, _ := params["name"].(string)
		promptName = strings.TrimSpace(promptName)
		var pArgs map[string]any
		if rawArgs, ok := params["arguments"].(map[string]any); ok {
			pArgs = rawArgs
		} else {
			pArgs = map[string]any{}
		}
		promptResult, errMsg := renderMCPPrompt(promptName, pArgs)
		if errMsg != "" {
			return mcpJSONRPCError(id, -32602, errMsg, nil)
		}
		if isStateless2026 {
			promptResult["resultType"] = "complete"
		}
		return mcpJSONRPCResult(id, promptResult)

	case "tools/call":
		if params == nil {
			return mcpJSONRPCError(id, -32602, fmt.Sprintf("Invalid params: missing tool name. Available tools: %s", strings.Join(mcpToolNames(), ", ")), nil)
		}
		name, _ := params["name"].(string)
		name = strings.TrimSpace(name)
		if name == "" {
			return mcpJSONRPCError(id, -32602, fmt.Sprintf("Invalid params: missing tool name. Available tools: %s", strings.Join(mcpToolNames(), ", ")), nil)
		}
		if !containsString(mcpToolNames(), name) {
			hint := ""
			if closest := findClosestMatch(name, mcpToolNames()); closest != "" {
				hint = fmt.Sprintf(" Did you mean '%s'?", closest)
			}
			return mcpJSONRPCError(id, -32602, fmt.Sprintf("Unknown tool '%s'.%s Available tools: %s", sanitizeUntrustedText(name, mcpMaxEchoLen), hint, strings.Join(mcpToolNames(), ", ")), nil)
		}

		rawArgs, hasArgs := params["arguments"]
		var args map[string]any
		switch {
		case !hasArgs:
			args = map[string]any{}
		case rawArgs == nil:
			if !mcpToolHasRequiredFields(name) {
				args = map[string]any{}
			} else {
				errRes := mcpToolErr(mcpErrOpts{
					Code:      "VALIDATION_ERROR",
					Message:   "Tool arguments must be a JSON object (null is only accepted for tools with no required parameters).",
					Retryable: false,
					Fixable:   true,
					RetryHint: "Pass a JSON object matching the tool's inputSchema.",
				})
				return mcpJSONRPCResult(id, mcpWrapToolResult(errRes, resolvedVer, isStateless2026))
			}
		default:
			if m, ok := rawArgs.(map[string]any); ok {
				args = m
			} else if s, ok := rawArgs.(string); ok && strings.TrimSpace(s) == "" && !mcpToolHasRequiredFields(name) {
				args = map[string]any{}
			} else {
				errRes := mcpToolErr(mcpErrOpts{
					Code:      "VALIDATION_ERROR",
					Message:   "Tool arguments must be a JSON object.",
					Retryable: false,
					Fixable:   true,
					RetryHint: "Pass a JSON object matching the tool's inputSchema.",
				})
				return mcpJSONRPCResult(id, mcpWrapToolResult(errRes, resolvedVer, isStateless2026))
			}
		}

		toolRes := s.executeMCPTool(ctx, name, args, onProgress)
		return mcpJSONRPCResult(id, mcpWrapToolResult(toolRes, resolvedVer, isStateless2026))

	default:
		if !hasID {
			return nil
		}
		return mcpJSONRPCError(id, -32601, fmt.Sprintf("Method not found: %s", sanitizeUntrustedText(method, mcpMaxEchoLen)), nil)
	}
}

type mcpProtoErr struct {
	code    int
	message string
	data    any
}

func validateMCPProtocolEnvelope(method string, params map[string]any, headerVer string) (*mcpProtoErr, string, bool) {
	if headerVer != "" && !containsString(mcpSupportedVersionsDesc, headerVer) {
		safe := sanitizeUntrustedText(headerVer, mcpMaxEchoLen)
		return &mcpProtoErr{
			code:    -32022,
			message: fmt.Sprintf("Unsupported protocol version '%s'. Supported versions: %s.", safe, strings.Join(mcpSupportedVersionsDesc, ", ")),
			data: map[string]any{
				"requested": safe,
				"supported": append([]string(nil), mcpSupportedVersionsDesc...),
			},
		}, mcpDefaultProtocolVersion, false
	}

	var meta map[string]any
	if params != nil {
		if m, ok := params["_meta"].(map[string]any); ok {
			meta = m
		}
	}
	var rawMetaVer any
	hasMetaVer := false
	if meta != nil {
		rawMetaVer, hasMetaVer = meta["io.modelcontextprotocol/protocolVersion"]
	}
	metaVerStr := ""
	if hasMetaVer {
		s, ok := rawMetaVer.(string)
		if !ok || !containsString(mcpSupportedVersionsDesc, s) {
			safe := sanitizeUntrustedText(fmt.Sprint(rawMetaVer), mcpMaxEchoLen)
			return &mcpProtoErr{
				code:    -32022,
				message: fmt.Sprintf("Unsupported protocol version '%s'. Supported versions: %s.", safe, strings.Join(mcpSupportedVersionsDesc, ", ")),
				data: map[string]any{
					"requested": safe,
					"supported": append([]string(nil), mcpSupportedVersionsDesc...),
				},
			}, mcpDefaultProtocolVersion, false
		}
		metaVerStr = s
	}

	if headerVer != "" && metaVerStr != "" && headerVer != metaVerStr {
		return &mcpProtoErr{
			code:    -32602,
			message: fmt.Sprintf("Mismatched MCP protocol version between Mcp-Protocol-Version header ('%s') and params._meta ('%s').", headerVer, metaVerStr),
		}, mcpDefaultProtocolVersion, false
	}

	isStateless2026 := headerVer == mcpStatelessProtocolVersion || metaVerStr == mcpStatelessProtocolVersion
	if !isStateless2026 {
		resolved := headerVer
		if resolved == "" {
			resolved = metaVerStr
		}
		if resolved == "" {
			resolved = mcpDefaultProtocolVersion
		}
		return nil, resolved, false
	}

	if method == "initialize" {
		return &mcpProtoErr{
			code:    -32600,
			message: "MCP 2026-07-28 is stateless and does not use initialize; call server/discover or tools/* directly, or negotiate <= 2025-11-25 without the 2026-07-28 header.",
		}, mcpStatelessProtocolVersion, true
	}
	if method == "ping" {
		return nil, mcpStatelessProtocolVersion, true
	}
	var clientCapsOk bool
	if meta != nil {
		if _, ok := meta["io.modelcontextprotocol/clientCapabilities"].(map[string]any); ok {
			clientCapsOk = true
		}
	}
	if metaVerStr != mcpStatelessProtocolVersion || !clientCapsOk {
		return &mcpProtoErr{
			code:    -32602,
			message: `MCP 2026-07-28 requests require params._meta["io.modelcontextprotocol/protocolVersion"] = "2026-07-28" and an object params._meta["io.modelcontextprotocol/clientCapabilities"].`,
		}, mcpStatelessProtocolVersion, true
	}
	return nil, mcpStatelessProtocolVersion, true
}

func negotiateMCPInitializeVersion(clientVer any) string {
	s, ok := clientVer.(string)
	if !ok {
		return mcpDefaultProtocolVersion
	}
	s = strings.TrimSpace(s)
	if containsString(mcpLegacyProtocolVersions, s) {
		return s
	}
	return mcpDefaultProtocolVersion
}

func mcpToolsForProtocol(resolvedVer string) []map[string]any {
	base := mcpToolsList()
	if resolvedVer != mcpLegacyNoStructuredVer {
		return base
	}
	return mcpToolsLegacyCached
}

func mcpWrapToolResult(res map[string]any, resolvedVer string, isStateless2026 bool) map[string]any {
	out := make(map[string]any, len(res)+1)
	for k, v := range res {
		if resolvedVer == mcpLegacyNoStructuredVer && k == "structuredContent" {
			continue
		}
		out[k] = v
	}
	if isStateless2026 {
		out["resultType"] = "complete"
	}
	return out
}

func renderMCPPrompt(name string, args map[string]any) (map[string]any, string) {
	switch name {
	case "song_plan_then_generate":
		brief := sanitizeUntrustedText(stringFromMap(args, "brief"), 400)
		if brief == "" {
			return nil, "Missing required prompt argument 'brief'."
		}
		model := sanitizeUntrustedText(stringFromMap(args, "model"), 32)
		if model == "" {
			model = "lyria-4"
		}
		text := fmt.Sprintf(
			"Plan and generate a Lyria 4 track for this brief: %s\n"+
				"1. Call write_song_plan(prompt=...) and review the returned song_plan_id, lyrics, and sound_prompt.\n"+
				"2. Call generate_music(song_plan_id=..., model='%s', dry_run=true) to inspect estimated credits.\n"+
				"3. Call generate_music(song_plan_id=..., model='%s', max_credits=10) to synthesize the final audio clips.",
			brief, model, model,
		)
		return map[string]any{
			"description": "Plan a Lyria 4 track with write_song_plan, verify budget via dry_run, then render audio with generate_music.",
			"messages": []map[string]any{
				{
					"content": map[string]any{"text": text, "type": "text"},
					"role":    "user",
				},
			},
		}, ""
	case "clip_extend_and_stems":
		clipID := sanitizeUntrustedText(stringFromMap(args, "clip_id"), 128)
		if clipID == "" {
			return nil, "Missing required prompt argument 'clip_id'."
		}
		direction := sanitizeUntrustedText(stringFromMap(args, "direction"), 300)
		if direction == "" {
			direction = "extend the outro with higher energy while preserving vocal tone"
		}
		text := fmt.Sprintf(
			"Iterate on clip %s with direction: %s\n"+
				"1. Call list_clips(clip_id='%s') to inspect duration, lyrics, and audio URLs.\n"+
				"2. Call edit_music(reference_clip_id='%s', edit_mode='extend', prompt=..., dry_run=true) to confirm credits, then run with dry_run=false.\n"+
				"3. Call split_stems(clip_id=<new_clip_id>) to obtain isolated vocal/instrumental stem URLs.",
			clipID, direction, clipID, clipID,
		)
		return map[string]any{
			"description": "Inspect an existing clip with list_clips, apply an edit_music operation, and extract stems with split_stems.",
			"messages": []map[string]any{
				{
					"content": map[string]any{"text": text, "type": "text"},
					"role":    "user",
				},
			},
		}, ""
	default:
		return nil, fmt.Sprintf("Unknown prompt '%s'. Available prompts: song_plan_then_generate, clip_extend_and_stems", sanitizeUntrustedText(name, mcpMaxEchoLen))
	}
}

func (s *Server) executeMCPTool(ctx context.Context, name string, args map[string]any, onProgress svc.ProgressFunc) map[string]any {
	switch name {
	case "list_models":
		return s.mcpToolListModels(args)
	case "get_capabilities":
		return s.mcpToolGetCapabilities(ctx, args)
	case "write_song_plan":
		return s.mcpToolWriteSongPlan(ctx, args)
	case "generate_music":
		return s.mcpToolGenerateMusic(ctx, args, onProgress)
	case "edit_music":
		return s.mcpToolEditMusic(ctx, args, onProgress)
	case "split_stems":
		return s.mcpToolSplitStems(ctx, args)
	case "generate_lyrics":
		return s.mcpToolGenerateLyrics(ctx, args)
	case "list_clips":
		return s.mcpToolListClips(ctx, args)
	default:
		return mcpToolErr(mcpErrOpts{
			Code:          "VALIDATION_ERROR",
			Message:       fmt.Sprintf("Unknown tool '%s'.", sanitizeUntrustedText(name, mcpMaxEchoLen)),
			Retryable:     false,
			Fixable:       true,
			AllowedValues: mcpToolNames(),
			RetryHint:     fmt.Sprintf("Call one of the published tools: %s.", strings.Join(mcpToolNames(), ", ")),
		})
	}
}

func (s *Server) mcpToolListModels(args map[string]any) map[string]any {
	if errRes := rejectUnknownKeys(args, []string{"include_aliases"}); errRes != nil {
		return errRes
	}
	includeAliases, errRes := parseOptBool(args, "include_aliases", false)
	if errRes != nil {
		return errRes
	}

	defs := domain.GenerationModels()
	items := make([]map[string]any, 0, len(defs))
	for _, m := range defs {
		items = append(items, map[string]any{
			"aliases":              nonNilStringSlice(m.Aliases),
			"capabilities":         nonNilStringSlice(m.Capabilities),
			"deprecated":           false,
			"description":          m.Description,
			"direct":               m.Direct,
			"id":                   m.ID,
			"is_alias":             false,
			"is_default":           m.IsDefault,
			"max_duration_seconds": m.MaxDurationSeconds,
			"name":                 m.Name,
			"output_formats":       nonNilStringSlice(m.OutputFormats),
			"sample_rate_hz":       m.SampleRateHz,
			"target":               nil,
			"upstream_model":       m.SelectedModel,
		})
		if includeAliases {
			for _, alias := range m.Aliases {
				items = append(items, map[string]any{
					"aliases":              []string{},
					"capabilities":         nonNilStringSlice(m.Capabilities),
					"deprecated":           false,
					"description":          "Alias of " + m.ID,
					"direct":               m.Direct,
					"id":                   alias,
					"is_alias":             true,
					"is_default":           false,
					"max_duration_seconds": m.MaxDurationSeconds,
					"name":                 m.Name,
					"output_formats":       nonNilStringSlice(m.OutputFormats),
					"sample_rate_hz":       m.SampleRateHz,
					"target":               m.ID,
					"upstream_model":       m.SelectedModel,
				})
			}
			for _, alias := range m.DeprecatedAliases {
				items = append(items, map[string]any{
					"aliases":              []string{},
					"capabilities":         nonNilStringSlice(m.Capabilities),
					"deprecated":           true,
					"description":          "Deprecated alias of " + m.ID,
					"direct":               m.Direct,
					"id":                   alias,
					"is_alias":             true,
					"is_default":           false,
					"max_duration_seconds": m.MaxDurationSeconds,
					"name":                 m.Name,
					"output_formats":       nonNilStringSlice(m.OutputFormats),
					"sample_rate_hz":       m.SampleRateHz,
					"target":               m.ID,
					"upstream_model":       m.SelectedModel,
				})
			}
		}
	}

	structured := map[string]any{
		"count":         len(items),
		"default_model": domain.DefaultGenerationModelID,
		"models":        items,
	}
	var lines []string
	lines = append(lines, fmt.Sprintf("%d FlowMusic model(s) (default: %s):", len(items), domain.DefaultGenerationModelID))
	for _, it := range items {
		lines = append(lines, fmt.Sprintf("- %s (%s, %.0fs, %dHz): %s", it["id"], it["upstream_model"], it["max_duration_seconds"], it["sample_rate_hz"], it["description"]))
	}
	return mcpToolOk(structured, strings.Join(lines, "\n"))
}

func (s *Server) mcpToolGetCapabilities(ctx context.Context, args map[string]any) map[string]any {
	if errRes := rejectUnknownKeys(args, []string{}); errRes != nil {
		return errRes
	}
	dbOK := s.db.Ping(ctx) == nil
	status := "ok"
	if !dbOK {
		status = "degraded"
	}

	totalAccounts, activeAccounts, totalCredits, totalMusic, todayMusic := 0, 0, 0, 0, 0
	if dbOK {
		if stats, err := s.db.GetDashboardStats(ctx); err == nil {
			totalAccounts = stats.TotalTokens
			activeAccounts = stats.ActiveTokens
			totalMusic = stats.TotalMusic
			todayMusic = stats.TodayMusic
		}
		if accts, err := s.db.ListAccounts(ctx); err == nil {
			for _, a := range accts {
				if a.IsActive && a.Credits > 0 {
					totalCredits += a.Credits
				}
			}
		}
	}

	modelsCount := len(domain.GenerationModels())
	structured := map[string]any{
		"accounts": map[string]any{
			"active":        activeAccounts,
			"today_music":   todayMusic,
			"total":         totalAccounts,
			"total_credits": totalCredits,
			"total_music":   totalMusic,
		},
		"active_models_count": modelsCount,
		"app":                 s.cfg.AppName,
		"base_url":            s.publicBaseURL(),
		"db_ok":               dbOK,
		"feature_flags": map[string]any{
			"account_settings_api": s.cfg.EnableAccountSettingsAPI,
			"guest_enabled":        s.cfg.EnableGuest,
			"realtime_ws_enabled":  s.cfg.EnableRealtimeWS,
			"strict_proxy":         s.cfg.StrictProxy,
			"video_enabled":        s.cfg.EnableVideo,
		},
		"recommended_gateway": s.recommendedGatewayURL(),
		"status":              status,
	}
	text := fmt.Sprintf(
		"%s status=%s db_ok=%t models=%d accounts=%d/%d active (credits=%d, today_music=%d, total_music=%d) base=%s",
		s.cfg.AppName, status, dbOK, modelsCount, activeAccounts, totalAccounts, totalCredits, todayMusic, totalMusic, s.publicBaseURL(),
	)
	return mcpToolOk(structured, text)
}

func (s *Server) mcpToolWriteSongPlan(ctx context.Context, args map[string]any) map[string]any {
	allowed := []string{"instrumental", "lyrics", "prompt"}
	if errRes := rejectUnknownKeys(args, allowed); errRes != nil {
		return errRes
	}
	prompt, errRes := parseReqStringWithCap(args, "prompt", mcpMaxPromptRunes)
	if errRes != nil {
		return errRes
	}
	lyrics, errRes := parseOptStringWithCap(args, "lyrics", mcpMaxLyricsRunes)
	if errRes != nil {
		return errRes
	}
	instrumental, errRes := parseOptBool(args, "instrumental", false)
	if errRes != nil {
		return errRes
	}

	req := svc.StudioSongPlanRequest{
		Prompt:       prompt,
		Model:        domain.DefaultGenerationModelID,
		Lyrics:       lyrics,
		Instrumental: instrumental,
	}

	res, err := s.studio.WriteSongPlan(ctx, req)
	if err != nil {
		return mapStudioErrToMCP(err, true)
	}
	resModel := firstNonEmpty(res.Model, domain.DefaultGenerationModelID)
	structured := map[string]any{
		"conversation_id": nullableString(res.ConversationID),
		"focus":           nullableString(res.Focus),
		"lyrics":          nullableString(res.Lyrics),
		"model":           resModel,
		"song_plan_id":    res.SongPlanID,
		"sound_prompt":    nullableString(res.SoundPrompt),
		"title":           nullableString(res.Title),
	}
	safeTitle := sanitizeUntrustedText(firstNonEmpty(res.Title, "Untitled"), 120)
	text := fmt.Sprintf("Created Lyria 4 song plan song_plan_id=%s title=%q model=%s.", sanitizeUntrustedText(res.SongPlanID, 128), safeTitle, resModel)
	return mcpToolOk(structured, text)
}

func (s *Server) mcpToolGenerateMusic(ctx context.Context, args map[string]any, onProgress svc.ProgressFunc) map[string]any {
	allowed := []string{
		"dry_run", "instrumental", "lyrics", "max_credits",
		"model", "prompt", "reference_clip_ids", "song_plan_id",
	}
	if errRes := rejectUnknownKeys(args, allowed); errRes != nil {
		return errRes
	}
	prompt, errRes := parseOptStringWithCap(args, "prompt", mcpMaxPromptRunes)
	if errRes != nil {
		return errRes
	}
	lyrics, errRes := parseOptStringWithCap(args, "lyrics", mcpMaxLyricsRunes)
	if errRes != nil {
		return errRes
	}
	songPlanID, errRes := parseOptStringWithCap(args, "song_plan_id", 128)
	if errRes != nil {
		return errRes
	}
	if songPlanID != "" {
		if err := validateClipID(songPlanID); err != nil {
			return mcpToolErr(mcpErrOpts{
				Code:      "VALIDATION_ERROR",
				Message:   fmt.Sprintf("Invalid song_plan_id '%s': must start with an alphanumeric character and match ^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$ without '..'.", sanitizeUntrustedText(songPlanID, mcpMaxEchoLen)),
				Retryable: false,
				Fixable:   true,
				RetryHint: "Pass a song_plan_id returned by write_song_plan.",
			})
		}
	}
	refIDs, errRes := parseOptClipIDSlice(args, "reference_clip_ids")
	if errRes != nil {
		return errRes
	}
	if prompt == "" && lyrics == "" && songPlanID == "" && len(refIDs) == 0 {
		return mcpToolErr(mcpErrOpts{
			Code:      "VALIDATION_ERROR",
			Message:   "At least one of 'prompt', 'lyrics', 'song_plan_id', or 'reference_clip_ids' is required.",
			Retryable: false,
			Fixable:   true,
			RetryHint: "Provide a musical 'prompt' (or a 'song_plan_id' from write_song_plan) and retry.",
		})
	}
	model, errRes := parseOptEnum(args, "model", mcpCanonicalModelIDs, domain.DefaultGenerationModelID)
	if errRes != nil {
		return errRes
	}
	instrumental, errRes := parseOptBool(args, "instrumental", false)
	if errRes != nil {
		return errRes
	}
	maxCreditsPtr, errRes := parseOptInt(args, "max_credits", 0, 1000000)
	if errRes != nil {
		return errRes
	}
	dryRun, errRes := parseOptBool(args, "dry_run", false)
	if errRes != nil {
		return errRes
	}

	var maxCredits *int
	if maxCreditsPtr != nil {
		v := int(*maxCreditsPtr)
		maxCredits = &v
	}

	dispatchMode := ""
	outMode := "auto"
	if isLyria4DirectModel(model) || model == "lyria-direct" || songPlanID != "" || len(refIDs) > 0 || lyrics != "" || instrumental {
		dispatchMode = "direct"
		outMode = "direct"
	}

	if dryRun {
		est := svc.EstimateMusicCredits(model, "")
		within := svc.CheckCreditBudget(est, maxCredits) == nil
		var maxCredVal any
		if maxCredits != nil {
			maxCredVal = *maxCredits
		}
		structured := map[string]any{
			"clips":             []map[string]any{},
			"conversation_id":   nil,
			"dry_run":           true,
			"estimated_credits": est,
			"job_id":            nil,
			"max_credits":       maxCredVal,
			"mode":              outMode,
			"model":             model,
			"within_budget":     within,
		}
		text := fmt.Sprintf("Dry run for model=%s mode=%s: estimated_credits=%d within_budget=%t.", model, outMode, est, within)
		if !within {
			return mcpToolErr(mcpErrOpts{
				Code:      "BUDGET_EXCEEDED",
				Message:   fmt.Sprintf("Estimated cost (%d credits) exceeds max_credits (%d).", est, *maxCredits),
				Retryable: false,
				Fixable:   true,
				RetryHint: fmt.Sprintf("Increase max_credits to at least %d or omit max_credits to proceed.", est),
			})
		}
		return mcpToolOk(structured, text)
	}

	req := svc.StudioGenerateRequest{
		Prompt:           prompt,
		Model:            model,
		Mode:             dispatchMode,
		SongPlanID:       songPlanID,
		Lyrics:           lyrics,
		Instrumental:     instrumental,
		ReferenceClipIDs: refIDs,
		MaxCredits:       maxCredits,
	}

	out, err := s.studio.GenerateMusic(ctx, req, onProgress)
	if err != nil {
		return mapStudioErrToMCP(err, true)
	}
	clips := formatMCPClipsFromOutput(out.Clips)
	structured := map[string]any{
		"clips":             clips,
		"conversation_id":   nullableString(out.ConversationID),
		"dry_run":           false,
		"estimated_credits": nil,
		"job_id":            nullableString(out.JobID),
		"max_credits":       nullableIntPtr(maxCredits),
		"mode":              outMode,
		"model":             model,
		"within_budget":     nil,
	}
	text := summarizeMCPClips(fmt.Sprintf("Generated %d clip(s) with %s", len(clips), model), clips)
	return mcpToolOk(structured, text)
}

func (s *Server) mcpToolEditMusic(ctx context.Context, args map[string]any, onProgress svc.ProgressFunc) map[string]any {
	allowed := []string{
		"dry_run", "edit_mode", "end_s", "lyrics", "max_credits",
		"prompt", "reference_clip_id", "semitones", "speed", "start_s",
	}
	if errRes := rejectUnknownKeys(args, allowed); errRes != nil {
		return errRes
	}
	refClipID, errRes := parseReqStringWithCap(args, "reference_clip_id", 128)
	if errRes != nil {
		return errRes
	}
	if err := validateClipID(refClipID); err != nil {
		return mcpToolErr(mcpErrOpts{
			Code:      "VALIDATION_ERROR",
			Message:   fmt.Sprintf("Invalid reference_clip_id '%s': must start with an alphanumeric character and match ^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$ without '..'.", sanitizeUntrustedText(refClipID, mcpMaxEchoLen)),
			Retryable: false,
			Fixable:   true,
			RetryHint: "Pass a clip_id returned by generate_music or list_clips.",
		})
	}
	editMode, errRes := parseReqEnum(args, "edit_mode", mcpEditModes)
	if errRes != nil {
		return errRes
	}
	model := domain.DefaultGenerationModelID
	prompt, errRes := parseOptStringWithCap(args, "prompt", mcpMaxPromptRunes)
	if errRes != nil {
		return errRes
	}
	lyrics, errRes := parseOptStringWithCap(args, "lyrics", mcpMaxLyricsRunes)
	if errRes != nil {
		return errRes
	}
	startS, errRes := parseOptFloat(args, "start_s", 0, 3600)
	if errRes != nil {
		return errRes
	}
	endS, errRes := parseOptFloat(args, "end_s", 0, 3600)
	if errRes != nil {
		return errRes
	}
	if startS != nil && endS != nil && *endS <= *startS {
		return mcpToolErr(mcpErrOpts{
			Code:      "VALIDATION_ERROR",
			Message:   "Argument 'end_s' must be strictly greater than 'start_s'.",
			Retryable: false,
			Fixable:   true,
			RetryHint: "Pass start_s < end_s in seconds.",
		})
	}
	if (editMode == "trim" || editMode == "replace") && (startS == nil || endS == nil) {
		return mcpToolErr(mcpErrOpts{
			Code:      "VALIDATION_ERROR",
			Message:   fmt.Sprintf("edit_mode '%s' requires both 'start_s' and 'end_s' with end_s > start_s.", editMode),
			Retryable: false,
			Fixable:   true,
			RetryHint: "Provide numeric start_s and end_s in seconds (for example start_s: 0, end_s: 30).",
		})
	}
	var extendS float64
	if editMode == "extend" && endS != nil {
		if startS == nil {
			return mcpToolErr(mcpErrOpts{
				Code:      "VALIDATION_ERROR",
				Message:   "Argument 'end_s' for edit_mode 'extend' requires 'start_s' to compute the extension span.",
				Retryable: false,
				Fixable:   true,
				RetryHint: "Provide both start_s and end_s (1 to 307 seconds apart), or omit end_s to extend by the default 30 seconds.",
			})
		}
		span := *endS - *startS
		if span < 1 || span > 307 {
			return mcpToolErr(mcpErrOpts{
				Code:      "VALIDATION_ERROR",
				Message:   fmt.Sprintf("Extension span (end_s - start_s = %g) must be between 1 and 307 seconds.", span),
				Retryable: false,
				Fixable:   true,
				RetryHint: "Adjust start_s and end_s so end_s - start_s is between 1 and 307 seconds.",
			})
		}
		extendS = span
	}
	speed, errRes := parseOptFloat(args, "speed", 0.25, 4.0)
	if errRes != nil {
		return errRes
	}
	semitones, errRes := parseOptFloat(args, "semitones", -24, 24)
	if errRes != nil {
		return errRes
	}
	maxCreditsPtr, errRes := parseOptInt(args, "max_credits", 0, 1000000)
	if errRes != nil {
		return errRes
	}
	dryRun, errRes := parseOptBool(args, "dry_run", false)
	if errRes != nil {
		return errRes
	}

	var maxCredits *int
	if maxCreditsPtr != nil {
		v := int(*maxCreditsPtr)
		maxCredits = &v
	}

	if dryRun {
		est := svc.EstimateMusicCredits(model, editMode)
		within := svc.CheckCreditBudget(est, maxCredits) == nil
		if !within {
			return mcpToolErr(mcpErrOpts{
				Code:      "BUDGET_EXCEEDED",
				Message:   fmt.Sprintf("Estimated cost (%d credits) exceeds max_credits (%d).", est, *maxCredits),
				Retryable: false,
				Fixable:   true,
				RetryHint: fmt.Sprintf("Increase max_credits to at least %d or use trim/tempo (0 credits).", est),
			})
		}
		structured := map[string]any{
			"clips":             []map[string]any{},
			"conversation_id":   nil,
			"dry_run":           true,
			"edit_mode":         editMode,
			"estimated_credits": est,
			"job_id":            nil,
			"max_credits":       nullableIntPtr(maxCredits),
			"model":             model,
			"within_budget":     within,
		}
		text := fmt.Sprintf("Dry run for edit_mode=%s model=%s: estimated_credits=%d within_budget=%t.", editMode, model, est, within)
		return mcpToolOk(structured, text)
	}

	req := svc.StudioEditRequest{
		ReferenceClipID: refClipID,
		EditMode:        editMode,
		Prompt:          prompt,
		Model:           model,
		Lyrics:          lyrics,
		StartS:          startS,
		EndS:            endS,
		ExtendS:         extendS,
		Speed:           speed,
		Semitones:       semitones,
		MaxCredits:      maxCredits,
	}

	out, err := s.studio.EditMusic(ctx, req, onProgress)
	if err != nil {
		return mapStudioErrToMCP(err, true)
	}
	clips := formatMCPClipsFromOutput(out.Clips)
	structured := map[string]any{
		"clips":             clips,
		"conversation_id":   nullableString(out.ConversationID),
		"dry_run":           false,
		"edit_mode":         editMode,
		"estimated_credits": nil,
		"job_id":            nullableString(out.JobID),
		"max_credits":       nullableIntPtr(maxCredits),
		"model":             model,
		"within_budget":     nil,
	}
	text := summarizeMCPClips(fmt.Sprintf("Edited clip %s (%s) -> %d clip(s)", refClipID, editMode, len(clips)), clips)
	return mcpToolOk(structured, text)
}

func (s *Server) mcpToolSplitStems(ctx context.Context, args map[string]any) map[string]any {
	if errRes := rejectUnknownKeys(args, []string{"clip_id"}); errRes != nil {
		return errRes
	}
	clipID, errRes := parseReqStringWithCap(args, "clip_id", 128)
	if errRes != nil {
		return errRes
	}
	if err := validateClipID(clipID); err != nil {
		return mcpToolErr(mcpErrOpts{
			Code:      "VALIDATION_ERROR",
			Message:   fmt.Sprintf("Invalid clip_id '%s': must start with an alphanumeric character and match ^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$ without '..'.", sanitizeUntrustedText(clipID, mcpMaxEchoLen)),
			Retryable: false,
			Fixable:   true,
			RetryHint: "Pass a clip_id returned by generate_music or list_clips.",
		})
	}
	stems, err := s.studio.SplitStems(ctx, clipID, false)
	if err != nil {
		return mapStudioErrToMCP(err, true)
	}
	items := make([]map[string]any, 0, len(stems))
	var names []string
	for _, st := range stems {
		items = append(items, map[string]any{
			"content_type": st.ContentType,
			"name":         st.Name,
			"size":         st.Size,
			"url":          nullableString(st.URL),
		})
		names = append(names, sanitizeUntrustedText(st.Name, 40))
	}
	structured := map[string]any{
		"clip_id": clipID,
		"count":   len(items),
		"stems":   items,
	}
	text := fmt.Sprintf("Split clip %s into %d stem(s): %s.", clipID, len(items), strings.Join(names, ", "))
	return mcpToolOk(structured, text)
}

func (s *Server) mcpToolGenerateLyrics(ctx context.Context, args map[string]any) map[string]any {
	if errRes := rejectUnknownKeys(args, []string{"existing_lyrics", "prompt"}); errRes != nil {
		return errRes
	}
	prompt, errRes := parseReqStringWithCap(args, "prompt", mcpMaxPromptRunes)
	if errRes != nil {
		return errRes
	}
	existing, errRes := parseOptStringWithCap(args, "existing_lyrics", mcpMaxLyricsRunes)
	if errRes != nil {
		return errRes
	}
	var (
		res  map[string]any
		err  error
		mode = "generate"
	)
	if existing != "" {
		mode = "edit"
		res, err = s.studio.EditLyrics(ctx, existing, prompt)
	} else {
		res, err = s.studio.GenerateLyrics(ctx, prompt)
	}
	if err != nil {
		return mapStudioErrToMCP(err, false)
	}
	lyricsText := firstNonEmpty(stringFromMap(res, "lyrics"), stringFromMap(res, "text"), stringFromMap(res, "content"))
	titleText := stringFromMap(res, "title")
	structured := map[string]any{
		"lyrics": nullableString(lyricsText),
		"mode":   mode,
		"title":  nullableString(titleText),
	}
	text := sanitizeMultilineOutput(lyricsText, mcpMaxTextContentRunes)
	if text == "" {
		text = fmt.Sprintf("Lyrics %s completed.", mode)
	}
	return mcpToolOk(structured, text)
}

func (s *Server) mcpToolListClips(ctx context.Context, args map[string]any) map[string]any {
	if errRes := rejectUnknownKeys(args, []string{"clip_id", "limit", "offset"}); errRes != nil {
		return errRes
	}
	clipID, errRes := parseOptStringWithCap(args, "clip_id", 128)
	if errRes != nil {
		return errRes
	}
	limitPtr, errRes := parseOptInt(args, "limit", 1, 50)
	if errRes != nil {
		return errRes
	}
	offsetPtr, errRes := parseOptInt(args, "offset", 0, 100000)
	if errRes != nil {
		return errRes
	}

	if clipID != "" {
		if err := validateClipID(clipID); err != nil {
			return mcpToolErr(mcpErrOpts{
				Code:      "VALIDATION_ERROR",
				Message:   fmt.Sprintf("Invalid clip_id '%s': must start with an alphanumeric character and match ^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$ without '..'.", sanitizeUntrustedText(clipID, mcpMaxEchoLen)),
				Retryable: false,
				Fixable:   true,
				RetryHint: "Pass a valid clip_id or omit clip_id to list library clips.",
			})
		}
		clip, err := s.studio.GetClipByID(ctx, clipID)
		if err != nil {
			return mapStudioErrToMCP(err, false)
		}
		if clip == nil {
			return mcpToolErr(mcpErrOpts{
				Code:      "NOT_FOUND",
				Message:   fmt.Sprintf("Clip '%s' was not found.", sanitizeUntrustedText(clipID, mcpMaxEchoLen)),
				Retryable: false,
				Fixable:   true,
				RetryHint: "Call list_clips without clip_id to list available clip IDs.",
			})
		}
		items := []map[string]any{formatMCPClipFromResult(*clip)}
		structured := map[string]any{
			"clips": items,
			"count": 1,
		}
		return mcpToolOk(structured, summarizeMCPClips("Found 1 clip", items))
	}

	limit := 20
	if limitPtr != nil {
		limit = int(*limitPtr)
	}
	offset := 0
	if offsetPtr != nil {
		offset = int(*offsetPtr)
	}
	clips, err := s.studio.ListAccountClips(ctx, limit, offset, "")
	if err != nil {
		return mapStudioErrToMCP(err, false)
	}
	items := make([]map[string]any, 0, len(clips))
	for _, c := range clips {
		items = append(items, formatMCPClipFromResult(c))
	}
	structured := map[string]any{
		"clips": items,
		"count": len(items),
	}
	return mcpToolOk(structured, summarizeMCPClips(fmt.Sprintf("Listed %d clip(s)", len(items)), items))
}

func formatMCPClipsFromOutput(clips []svc.ClipOutput) []map[string]any {
	items := make([]map[string]any, 0, len(clips))
	for _, c := range clips {
		var wavURL any
		if c.Wav != nil && strings.TrimSpace(c.Wav.URL) != "" {
			wavURL = c.Wav.URL
		}
		var imgURL any
		if c.Image != nil && strings.TrimSpace(c.Image.URL) != "" {
			imgURL = c.Image.URL
		}
		var dur any
		if c.DurationSeconds > 0 {
			dur = c.DurationSeconds
		}
		items = append(items, map[string]any{
			"audio_url":        nullableString(c.Audio.URL),
			"clip_id":          c.ID,
			"created_at":       nullableString(c.CreatedAt),
			"duration_seconds": dur,
			"image_url":        imgURL,
			"lyrics":           nullableString(c.Lyrics),
			"sound_prompt":     nullableString(c.SoundPrompt),
			"title":            firstNonEmpty(c.Title, c.ID),
			"wav_url":          wavURL,
		})
	}
	return items
}

func formatMCPClipFromResult(c svc.ClipResult) map[string]any {
	var dur any
	if c.DurationSeconds > 0 {
		dur = c.DurationSeconds
	}
	return map[string]any{
		"audio_url":        nullableString(c.AudioURL),
		"clip_id":          c.ID,
		"created_at":       nullableString(c.CreatedAt),
		"duration_seconds": dur,
		"image_url":        nullableString(c.ImageURL),
		"lyrics":           nullableString(c.Lyrics),
		"sound_prompt":     nullableString(c.SoundPrompt),
		"title":            firstNonEmpty(c.Title, c.ID),
		"wav_url":          nullableString(c.WavURL),
	}
}

func summarizeMCPClips(header string, clips []map[string]any) string {
	if len(clips) == 0 {
		return sanitizeUntrustedText(header, 200) + "."
	}
	lines := []string{sanitizeUntrustedText(header, 200) + ":"}
	for _, c := range clips {
		urlStr := ""
		if u, ok := c["audio_url"].(string); ok && u != "" {
			urlStr = " | audio=" + sanitizeUntrustedText(u, 256)
		}
		cid := sanitizeUntrustedText(fmt.Sprint(c["clip_id"]), 128)
		title := sanitizeUntrustedText(fmt.Sprint(c["title"]), 120)
		lines = append(lines, fmt.Sprintf("- %s: %s%s", cid, title, urlStr))
	}
	return sanitizeMultilineOutput(strings.Join(lines, "\n"), mcpMaxTextContentRunes)
}

func mapStudioErrToMCP(err error, isMutation bool) map[string]any {
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		if isMutation {
			return mcpToolErr(mcpErrOpts{
				Code:      "UPSTREAM_TIMEOUT",
				Message:   "Upstream music operation timed out before completion; side-effect state is ambiguous.",
				Retryable: false,
				Fixable:   false,
				Outcome:   "ambiguous",
				RetryHint: "The upstream job may still have completed; call list_clips to verify before re-running.",
			})
		}
		return mcpToolErr(mcpErrOpts{
			Code:      "UPSTREAM_TIMEOUT",
			Message:   "Upstream read query timed out.",
			Retryable: true,
			Fixable:   false,
			RetryHint: "Retry the read call or check service health via get_capabilities.",
		})
	case errors.Is(err, svc.ErrCreditBudgetExceeded):
		return mcpToolErr(mcpErrOpts{
			Code:      "BUDGET_EXCEEDED",
			Message:   sanitizeUntrustedText(err.Error(), 200),
			Retryable: false,
			Fixable:   true,
			RetryHint: "Increase max_credits or run with dry_run: true to inspect estimated credit cost.",
		})
	case errors.Is(err, svc.ErrInvalidInput), svc.IsModerationError(err):
		return mcpToolErr(mcpErrOpts{
			Code:      "VALIDATION_ERROR",
			Message:   sanitizeUntrustedText(err.Error(), 240),
			Retryable: false,
			Fixable:   true,
			RetryHint: "Adjust the prompt or parameters to satisfy FlowMusic constraints and retry.",
		})
	case errors.Is(err, store.ErrNotFound):
		return mcpToolErr(mcpErrOpts{
			Code:      "NOT_FOUND",
			Message:   sanitizeUntrustedText(err.Error(), 200),
			Retryable: false,
			Fixable:   true,
			RetryHint: "Verify the clip_id or call list_clips to inspect available resources.",
		})
	}
	if streamErr, ok := svc.IsUpstreamStreamError(err); ok {
		if streamErr.IsToolCallFailure() {
			return mcpToolErr(mcpErrOpts{
				Code:      "UPSTREAM_TOOL_FAILURE",
				Message:   sanitizeUntrustedText(streamErr.Error(), 240),
				Retryable: true,
				Fixable:   true,
				RetryHint: "Upstream FlowMusic direct tool execution failed. Prompts referencing specific artists, copyrighted works, or restricted phrasing commonly trigger this failure; rephrase using pure musical descriptors (genre, tempo, instruments, mood) and retry.",
			})
		}
		return mcpToolErr(mcpErrOpts{
			Code:      "UPSTREAM_UNAVAILABLE",
			Message:   sanitizeUntrustedText(streamErr.Error(), 240),
			Retryable: true,
			Fixable:   false,
			RetryHint: "Check service and account pool health with get_capabilities, then retry.",
		})
	}
	if code, ok := svc.UpstreamStatusCode(err); ok {
		switch code {
		case http.StatusTooManyRequests:
			return mcpToolErr(mcpErrOpts{
				Code:      "RATE_LIMITED",
				Message:   sanitizeUntrustedText(err.Error(), 200),
				Retryable: true,
				Fixable:   false,
				RetryHint: "Wait briefly and retry, or check account pool health via get_capabilities.",
			})
		case http.StatusPaymentRequired:
			return mcpToolErr(mcpErrOpts{
				Code:      "INSUFFICIENT_CREDITS",
				Message:   sanitizeUntrustedText(err.Error(), 200),
				Retryable: false,
				Fixable:   false,
				RetryHint: "Check active account credit balances via get_capabilities.",
			})
		case http.StatusNotFound:
			return mcpToolErr(mcpErrOpts{
				Code:      "NOT_FOUND",
				Message:   sanitizeUntrustedText(err.Error(), 200),
				Retryable: false,
				Fixable:   true,
				RetryHint: "Verify the referenced clip_id or song_plan_id exists.",
			})
		case http.StatusBadRequest, http.StatusUnprocessableEntity:
			return mcpToolErr(mcpErrOpts{
				Code:      "VALIDATION_ERROR",
				Message:   sanitizeUntrustedText(err.Error(), 200),
				Retryable: false,
				Fixable:   true,
				RetryHint: "Fix the rejected input parameter and retry.",
			})
		}
	}
	return mcpToolErr(mcpErrOpts{
		Code:      "UPSTREAM_UNAVAILABLE",
		Message:   sanitizeUntrustedText(err.Error(), 200),
		Retryable: true,
		Fixable:   false,
		RetryHint: "Check service and account pool health with get_capabilities, then retry.",
	})
}

type mcpErrOpts struct {
	Code          string
	Message       string
	Retryable     bool
	Fixable       bool
	Outcome       string
	RetryHint     string
	AllowedValues []string
	AllowedKeys   []string
	DidYouMean    any
}

func mcpToolOk(structured map[string]any, text string) map[string]any {
	return map[string]any{
		"content":           []map[string]any{{"text": text, "type": "text"}},
		"structuredContent": structured,
	}
}

func mcpToolErr(opts mcpErrOpts) map[string]any {
	errObj := map[string]any{
		"code":       opts.Code,
		"fixable":    opts.Fixable,
		"message":    opts.Message,
		"retry_hint": opts.RetryHint,
		"retryable":  opts.Retryable,
	}
	if opts.Outcome != "" {
		errObj["outcome"] = opts.Outcome
	}
	if len(opts.AllowedValues) > 0 {
		errObj["allowed_values"] = opts.AllowedValues
	}
	if len(opts.AllowedKeys) > 0 {
		errObj["allowed_keys"] = opts.AllowedKeys
	}
	if opts.DidYouMean != nil {
		errObj["did_you_mean"] = opts.DidYouMean
	}
	payload := map[string]any{
		"error":   errObj,
		"success": false,
	}
	raw, _ := json.Marshal(payload)
	return map[string]any{
		"content": []map[string]any{{"text": string(raw), "type": "text"}},
		"isError": true,
	}
}

func rejectUnknownKeys(args map[string]any, allowed []string) map[string]any {
	allowedSet := make(map[string]struct{}, len(allowed))
	for _, k := range allowed {
		allowedSet[k] = struct{}{}
	}
	var unknown []string
	for k := range args {
		if _, ok := allowedSet[k]; !ok {
			unknown = append(unknown, k)
		}
	}
	if len(unknown) == 0 {
		return nil
	}
	sort.Strings(unknown)
	sanitized := make([]string, 0, len(unknown))
	suggestions := map[string]string{}
	for _, k := range unknown {
		clean := sanitizeUntrustedText(k, mcpMaxEchoLen)
		sanitized = append(sanitized, clean)
		if match := findClosestMatch(k, allowed); match != "" {
			suggestions[clean] = match
		}
	}
	hint := "This tool accepts no arguments; pass an empty object {}."
	if len(allowed) > 0 {
		hint = fmt.Sprintf("Remove unknown keys and use only allowed parameters: %s.", strings.Join(allowed, ", "))
	}
	var dym any
	if len(suggestions) > 0 {
		dym = suggestions
	}
	return mcpToolErr(mcpErrOpts{
		Code:        "VALIDATION_ERROR",
		Message:     fmt.Sprintf("Unexpected argument key(s): %s.", strings.Join(sanitized, ", ")),
		Retryable:   false,
		Fixable:     true,
		AllowedKeys: allowed,
		DidYouMean:  dym,
		RetryHint:   hint,
	})
}

func parseReqStringWithCap(args map[string]any, key string, maxRunes int) (string, map[string]any) {
	raw, exists := args[key]
	if !exists {
		return "", mcpToolErr(mcpErrOpts{
			Code:      "VALIDATION_ERROR",
			Message:   fmt.Sprintf("Missing required argument '%s'.", key),
			Retryable: false,
			Fixable:   true,
			RetryHint: fmt.Sprintf("Provide a non-empty string for '%s'.", key),
		})
	}
	s, ok := raw.(string)
	if !ok || strings.TrimSpace(s) == "" {
		return "", mcpToolErr(mcpErrOpts{
			Code:      "VALIDATION_ERROR",
			Message:   fmt.Sprintf("Argument '%s' must be a non-empty string (null is not allowed).", key),
			Retryable: false,
			Fixable:   true,
			RetryHint: fmt.Sprintf("Pass a non-empty string for '%s'.", key),
		})
	}
	if strings.ContainsRune(s, 0) {
		return "", mcpToolErr(mcpErrOpts{
			Code:      "VALIDATION_ERROR",
			Message:   fmt.Sprintf("Argument '%s' contains an invalid NUL character.", key),
			Retryable: false,
			Fixable:   true,
			RetryHint: fmt.Sprintf("Remove control characters from '%s' and retry.", key),
		})
	}
	trimmed := strings.TrimSpace(s)
	if maxRunes > 0 && len([]rune(trimmed)) > maxRunes {
		return "", mcpToolErr(mcpErrOpts{
			Code:      "VALIDATION_ERROR",
			Message:   fmt.Sprintf("Argument '%s' exceeds maximum length of %d characters.", key, maxRunes),
			Retryable: false,
			Fixable:   true,
			RetryHint: fmt.Sprintf("Shorten '%s' to at most %d characters.", key, maxRunes),
		})
	}
	return trimmed, nil
}

func parseOptStringWithCap(args map[string]any, key string, maxRunes int) (string, map[string]any) {
	raw, exists := args[key]
	if !exists {
		return "", nil
	}
	s, ok := raw.(string)
	if !ok {
		return "", mcpToolErr(mcpErrOpts{
			Code:      "VALIDATION_ERROR",
			Message:   fmt.Sprintf("Argument '%s' must be a string when provided (null is not allowed).", key),
			Retryable: false,
			Fixable:   true,
			RetryHint: fmt.Sprintf("Pass a string for '%s' or omit it.", key),
		})
	}
	if strings.ContainsRune(s, 0) {
		return "", mcpToolErr(mcpErrOpts{
			Code:      "VALIDATION_ERROR",
			Message:   fmt.Sprintf("Argument '%s' contains an invalid NUL character.", key),
			Retryable: false,
			Fixable:   true,
			RetryHint: fmt.Sprintf("Remove control characters from '%s' and retry.", key),
		})
	}
	trimmed := strings.TrimSpace(s)
	if maxRunes > 0 && len([]rune(trimmed)) > maxRunes {
		return "", mcpToolErr(mcpErrOpts{
			Code:      "VALIDATION_ERROR",
			Message:   fmt.Sprintf("Argument '%s' exceeds maximum length of %d characters.", key, maxRunes),
			Retryable: false,
			Fixable:   true,
			RetryHint: fmt.Sprintf("Shorten '%s' to at most %d characters.", key, maxRunes),
		})
	}
	return trimmed, nil
}

func parseReqEnum(args map[string]any, key string, allowed []string) (string, map[string]any) {
	val, errRes := parseReqStringWithCap(args, key, 64)
	if errRes != nil {
		return "", errRes
	}
	low := strings.ToLower(val)
	if !containsString(allowed, low) {
		var dym any
		if c := findClosestMatch(low, allowed); c != "" {
			dym = c
		}
		return "", mcpToolErr(mcpErrOpts{
			Code:          "VALIDATION_ERROR",
			Message:       fmt.Sprintf("Invalid value '%s' for '%s'.", sanitizeUntrustedText(val, mcpMaxEchoLen), key),
			Retryable:     false,
			Fixable:       true,
			AllowedValues: allowed,
			DidYouMean:    dym,
			RetryHint:     fmt.Sprintf("Set '%s' to one of: %s.", key, strings.Join(allowed, ", ")),
		})
	}
	return low, nil
}

func parseOptEnum(args map[string]any, key string, allowed []string, fallback string) (string, map[string]any) {
	raw, exists := args[key]
	if !exists {
		return fallback, nil
	}
	s, ok := raw.(string)
	if !ok || strings.TrimSpace(s) == "" {
		return "", mcpToolErr(mcpErrOpts{
			Code:          "VALIDATION_ERROR",
			Message:       fmt.Sprintf("Argument '%s' must be a non-empty string when provided (null is not allowed).", key),
			Retryable:     false,
			Fixable:       true,
			AllowedValues: allowed,
			RetryHint:     fmt.Sprintf("Set '%s' to one of (%s) or omit it.", key, strings.Join(allowed, ", ")),
		})
	}
	low := strings.ToLower(strings.TrimSpace(s))
	if !containsString(allowed, low) {
		var dym any
		if c := findClosestMatch(low, allowed); c != "" {
			dym = c
		}
		return "", mcpToolErr(mcpErrOpts{
			Code:          "VALIDATION_ERROR",
			Message:       fmt.Sprintf("Invalid value '%s' for '%s'.", sanitizeUntrustedText(s, mcpMaxEchoLen), key),
			Retryable:     false,
			Fixable:       true,
			AllowedValues: allowed,
			DidYouMean:    dym,
			RetryHint:     fmt.Sprintf("Set '%s' to one of (%s) or omit it.", key, strings.Join(allowed, ", ")),
		})
	}
	return low, nil
}

func parseOptBool(args map[string]any, key string, fallback bool) (bool, map[string]any) {
	raw, exists := args[key]
	if !exists {
		return fallback, nil
	}
	b, ok := raw.(bool)
	if !ok {
		return false, mcpToolErr(mcpErrOpts{
			Code:          "VALIDATION_ERROR",
			Message:       fmt.Sprintf("Argument '%s' must be a boolean (true or false; null is not allowed).", key),
			Retryable:     false,
			Fixable:       true,
			AllowedValues: []string{"true", "false"},
			RetryHint:     fmt.Sprintf("Pass true or false for '%s', or omit it.", key),
		})
	}
	return b, nil
}

func parseOptInt(args map[string]any, key string, minVal, maxVal int64) (*int64, map[string]any) {
	raw, exists := args[key]
	if !exists {
		return nil, nil
	}
	var parsed int64
	switch v := raw.(type) {
	case json.Number:
		i, err := v.Int64()
		if err != nil {
			return nil, mcpToolErr(mcpErrOpts{
				Code:      "VALIDATION_ERROR",
				Message:   fmt.Sprintf("Argument '%s' must be an integer (null and floats are not allowed).", key),
				Retryable: false,
				Fixable:   true,
				RetryHint: fmt.Sprintf("Pass an integer between %d and %d for '%s'.", minVal, maxVal, key),
			})
		}
		parsed = i
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) || v != math.Trunc(v) {
			return nil, mcpToolErr(mcpErrOpts{
				Code:      "VALIDATION_ERROR",
				Message:   fmt.Sprintf("Argument '%s' must be a finite integer.", key),
				Retryable: false,
				Fixable:   true,
				RetryHint: fmt.Sprintf("Pass an integer between %d and %d for '%s'.", minVal, maxVal, key),
			})
		}
		parsed = int64(v)
	default:
		return nil, mcpToolErr(mcpErrOpts{
			Code:      "VALIDATION_ERROR",
			Message:   fmt.Sprintf("Argument '%s' must be an integer (null is not allowed).", key),
			Retryable: false,
			Fixable:   true,
			RetryHint: fmt.Sprintf("Pass an integer for '%s' or omit it.", key),
		})
	}
	if parsed < minVal || parsed > maxVal {
		return nil, mcpToolErr(mcpErrOpts{
			Code:      "VALIDATION_ERROR",
			Message:   fmt.Sprintf("Argument '%s' (%d) is out of range [%d, %d].", key, parsed, minVal, maxVal),
			Retryable: false,
			Fixable:   true,
			RetryHint: fmt.Sprintf("Pass an integer between %d and %d for '%s'.", minVal, maxVal, key),
		})
	}
	return &parsed, nil
}

func parseOptFloat(args map[string]any, key string, minVal, maxVal float64) (*float64, map[string]any) {
	raw, exists := args[key]
	if !exists {
		return nil, nil
	}
	var parsed float64
	switch v := raw.(type) {
	case json.Number:
		f, err := v.Float64()
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			return nil, mcpToolErr(mcpErrOpts{
				Code:      "VALIDATION_ERROR",
				Message:   fmt.Sprintf("Argument '%s' must be a finite number.", key),
				Retryable: false,
				Fixable:   true,
				RetryHint: fmt.Sprintf("Pass a number between %g and %g for '%s'.", minVal, maxVal, key),
			})
		}
		parsed = f
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return nil, mcpToolErr(mcpErrOpts{
				Code:      "VALIDATION_ERROR",
				Message:   fmt.Sprintf("Argument '%s' must be a finite number.", key),
				Retryable: false,
				Fixable:   true,
				RetryHint: fmt.Sprintf("Pass a number between %g and %g for '%s'.", minVal, maxVal, key),
			})
		}
		parsed = v
	default:
		return nil, mcpToolErr(mcpErrOpts{
			Code:      "VALIDATION_ERROR",
			Message:   fmt.Sprintf("Argument '%s' must be a number (null is not allowed).", key),
			Retryable: false,
			Fixable:   true,
			RetryHint: fmt.Sprintf("Pass a number between %g and %g for '%s', or omit it.", minVal, maxVal, key),
		})
	}
	if parsed < minVal || parsed > maxVal {
		return nil, mcpToolErr(mcpErrOpts{
			Code:      "VALIDATION_ERROR",
			Message:   fmt.Sprintf("Argument '%s' (%g) is out of range [%g, %g].", key, parsed, minVal, maxVal),
			Retryable: false,
			Fixable:   true,
			RetryHint: fmt.Sprintf("Pass a number between %g and %g for '%s'.", minVal, maxVal, key),
		})
	}
	return &parsed, nil
}

func parseOptClipIDSlice(args map[string]any, key string) ([]string, map[string]any) {
	raw, exists := args[key]
	if !exists {
		return nil, nil
	}
	arr, ok := raw.([]any)
	if !ok {
		return nil, mcpToolErr(mcpErrOpts{
			Code:      "VALIDATION_ERROR",
			Message:   fmt.Sprintf("Argument '%s' must be an array of clip ID strings (null is not allowed).", key),
			Retryable: false,
			Fixable:   true,
			RetryHint: fmt.Sprintf("Pass an array of valid clip IDs for '%s', or omit it.", key),
		})
	}
	if len(arr) > mcpMaxReferenceClipIDs {
		return nil, mcpToolErr(mcpErrOpts{
			Code:      "VALIDATION_ERROR",
			Message:   fmt.Sprintf("Argument '%s' exceeds maximum of %d clip IDs.", key, mcpMaxReferenceClipIDs),
			Retryable: false,
			Fixable:   true,
			RetryHint: fmt.Sprintf("Pass at most %d clip IDs in '%s'.", mcpMaxReferenceClipIDs, key),
		})
	}
	out := make([]string, 0, len(arr))
	for i, item := range arr {
		s, ok := item.(string)
		if !ok || strings.TrimSpace(s) == "" {
			return nil, mcpToolErr(mcpErrOpts{
				Code:      "VALIDATION_ERROR",
				Message:   fmt.Sprintf("Element %s[%d] must be a non-empty clip ID string.", key, i),
				Retryable: false,
				Fixable:   true,
				RetryHint: "Pass only non-empty clip_id strings returned by generate_music or list_clips.",
			})
		}
		trimmed := strings.TrimSpace(s)
		if err := validateClipID(trimmed); err != nil {
			return nil, mcpToolErr(mcpErrOpts{
				Code:      "VALIDATION_ERROR",
				Message:   fmt.Sprintf("Element %s[%d] ('%s') has invalid clip_id format.", key, i, sanitizeUntrustedText(trimmed, mcpMaxEchoLen)),
				Retryable: false,
				Fixable:   true,
				RetryHint: "Clip IDs must start with an alphanumeric character and match ^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$ without '..'.",
			})
		}
		out = append(out, trimmed)
	}
	return out, nil
}

func nonNilStringSlice(s []string) []string {
	if s == nil {
		return []string{}
	}
	return s
}

func sanitizeMultilineOutput(raw string, maxRunes int) string {
	cleaned := mcpANSICSIRe.ReplaceAllString(raw, "")
	cleaned = mcpANSIOSCRe.ReplaceAllString(cleaned, "")
	var b strings.Builder
	b.Grow(len(cleaned))
	for _, r := range cleaned {
		if (r >= 0x202A && r <= 0x202E) ||
			(r >= 0x2066 && r <= 0x2069) ||
			(r >= 0x200B && r <= 0x200F) ||
			r == 0x061C || r == 0xFEFF {
			continue
		}
		if unicode.IsControl(r) && r != '\n' && r != '\t' {
			continue
		}
		b.WriteRune(r)
	}
	out := strings.TrimSpace(b.String())
	runes := []rune(out)
	if maxRunes > 0 && len(runes) > maxRunes {
		const suffix = "\n...[truncated]"
		if maxRunes <= len(suffix) {
			return string(runes[:maxRunes])
		}
		return string(runes[:maxRunes-len(suffix)]) + suffix
	}
	return out
}

func nullableString(s string) any {
	if strings.TrimSpace(s) == "" {
		return nil
	}
	return s
}

func nullableIntPtr(p *int) any {
	if p == nil {
		return nil
	}
	return *p
}

func normalizeMCPRPCID(raw any) any {
	switch v := raw.(type) {
	case string:
		return v
	case json.Number:
		if i, err := v.Int64(); err == nil {
			return i
		}
		if f, err := v.Float64(); err == nil {
			return f
		}
		return v.String()
	case int, int64, float64:
		return v
	default:
		return nil
	}
}

func mcpJSONRPCResult(id any, result map[string]any) map[string]any {
	return map[string]any{
		"id":      id,
		"jsonrpc": "2.0",
		"result":  result,
	}
}

func mcpJSONRPCError(id any, code int, message string, data any) map[string]any {
	errObj := map[string]any{
		"code":    code,
		"message": message,
	}
	if data != nil {
		errObj["data"] = data
	}
	return map[string]any{
		"error":   errObj,
		"id":      id,
		"jsonrpc": "2.0",
	}
}

func writeCanonicalJSON(w http.ResponseWriter, status int, payload any) {
	raw, err := json.Marshal(payload)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Content-Length", strconv.Itoa(len(raw)))
	w.WriteHeader(status)
	_, _ = w.Write(raw)
}

func sanitizeUntrustedText(raw string, maxLen int) string {
	cleaned := mcpANSICSIRe.ReplaceAllString(raw, "")
	cleaned = mcpANSIOSCRe.ReplaceAllString(cleaned, "")
	var b strings.Builder
	b.Grow(len(cleaned))
	prevSpace := false
	for _, r := range cleaned {
		// Strip bidi overrides/isolates, zero-width chars, BOM, and control runes.
		if (r >= 0x202A && r <= 0x202E) ||
			(r >= 0x2066 && r <= 0x2069) ||
			(r >= 0x200B && r <= 0x200F) ||
			r == 0x061C || r == 0xFEFF {
			continue
		}
		if unicode.IsControl(r) {
			if !prevSpace {
				b.WriteByte(' ')
				prevSpace = true
			}
			continue
		}
		if unicode.IsSpace(r) {
			if !prevSpace {
				b.WriteByte(' ')
				prevSpace = true
			}
			continue
		}
		b.WriteRune(r)
		prevSpace = false
	}
	out := strings.TrimSpace(b.String())
	runes := []rune(out)
	if maxLen > 0 && len(runes) > maxLen {
		if maxLen <= 3 {
			return string(runes[:maxLen])
		}
		return string(runes[:maxLen-3]) + "..."
	}
	return out
}

func containsString(slice []string, needle string) bool {
	for _, s := range slice {
		if s == needle {
			return true
		}
	}
	return false
}

func findClosestMatch(raw string, candidates []string) string {
	if raw == "" || len(raw) > mcpMaxClosestLen || len(candidates) == 0 {
		return ""
	}
	needle := strings.ToLower(strings.TrimSpace(raw))
	if needle == "" || len(needle) > mcpMaxClosestLen {
		return ""
	}
	best := ""
	bestScore := math.Inf(1)
	for _, cand := range candidates {
		low := strings.ToLower(cand)
		if low == needle {
			return cand
		}
		if strings.HasPrefix(low, needle) || strings.HasPrefix(needle, low) {
			score := math.Abs(float64(len(low)-len(needle))) * 0.25
			if score < bestScore {
				bestScore = score
				best = cand
			}
			continue
		}
		maxL := len(needle)
		if len(low) > maxL {
			maxL = len(low)
		}
		threshold := int(math.Floor(float64(maxL) * 0.45))
		if threshold < 2 {
			threshold = 2
		}
		if absInt(len(needle)-len(low)) > threshold {
			continue
		}
		dist := levenshteinDist(needle, low)
		if dist <= threshold && float64(dist) < bestScore {
			bestScore = float64(dist)
			best = cand
		}
	}
	return best
}

func absInt(x int) int {
	if x < 0 {
		return -x
	}
	return x
}

func levenshteinDist(a, b string) int {
	ar := []rune(a)
	br := []rune(b)
	if len(ar) == 0 {
		return len(br)
	}
	if len(br) == 0 {
		return len(ar)
	}
	prev := make([]int, len(br)+1)
	curr := make([]int, len(br)+1)
	for j := range prev {
		prev[j] = j
	}
	for i := 1; i <= len(ar); i++ {
		curr[0] = i
		for j := 1; j <= len(br); j++ {
			cost := 1
			if ar[i-1] == br[j-1] {
				cost = 0
			}
			del := prev[j] + 1
			ins := curr[j-1] + 1
			sub := prev[j-1] + cost
			m := del
			if ins < m {
				m = ins
			}
			if sub < m {
				m = sub
			}
			curr[j] = m
		}
		prev, curr = curr, prev
	}
	return prev[len(br)]
}
