package service

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	"flowmusic2api/internal/domain"
)

// AllowedDSPNodeTypes lists all 22 non-generative I/O, routing, and DSP nodes
// supported by FlowMusic's audio__apply_effect graph engine (from bundle mod 70505).
var AllowedDSPNodeTypes = map[string]bool{
	"Input":             true,
	"Output":            true,
	"Join":              true,
	"Mix":               true,
	"Gain":              true,
	"Equalizer":         true,
	"AdvancedEqualizer": true,
	"Reverb":            true,
	"Distortion":        true,
	"Compressor":        true,
	"Limiter":           true,
	"Delay":             true,
	"LowPass":           true,
	"HighPass":          true,
	"Chorus":            true,
	"PitchShift":        true,
	"TempoShift":        true,
	"Trim":              true,
	"Reverse":           true,
	"Fade":              true,
	"Pan":               true,
	"Bitcrusher":        true,
}

// AllowedRecipeNodeTypes extends AllowedDSPNodeTypes with all 5 generative edit nodes
// supported by POST /__api/recipes/create + audio__render_edit.
var AllowedRecipeNodeTypes = map[string]bool{
	"ReplaceSection":  true,
	"ExtendSection":   true,
	"CoverSong":       true,
	"AdvancedInpaint": true,
	"StemSplit":       true,
}

// AllowedProducerTools defines safe Producer tools callable via POST /v1/music/tools/{toolName}.
// Video tools require EnableVideo=true; account-mutation tools require EnableAccountSettingsAPI=true.
var AllowedProducerTools = map[string]string{
	"lyria__write_song_plan":       "Write a structured Lyria 4 song plan.",
	"lyria__generate_song":         "Generate a song from a song_plan_id.",
	"audio__create_song":           "Create a song directly (Lyria 3.x).",
	"audio__modify_song":           "Modify an existing clip following an instruction.",
	"audio__plan_edit":             "Plan an audio edit recipe.",
	"audio__render_edit":           "Render an audio edit recipe by recipe_id.",
	"audio__apply_effect":          "Apply a 0-credit DSP effect graph to clip(s).",
	"audio__convert_format":        "Convert a clip to another audio format.",
	"audio__split_stems":           "Split a clip into separated stems.",
	"audio__caption":               "Describe the style, instruments, and mood of audio.",
	"audio__transcribe":            "Transcribe lyrics from audio.",
	"lyrics__create":               "Write lyrics from a prompt.",
	"lyrics__edit":                 "Edit registered lyrics by lyrics_id.",
	"lyrics__register":             "Register raw lyrics text and obtain lyrics_id.",
	"image__create_image":          "Generate cover art with optional aspect_ratio and reference image_urls.",
	"image__caption":               "Describe an image.",
	"songs__get_lyrics_timestamps": "Fetch per-line/word lyric timestamps.",
	"songs__get_metadata":          "Read clip metadata.",
	"songs__list_songs":            "List songs via Producer tool.",
	"songs__list_trending":         "List trending songs.",
	"playlists__list":              "List playlists via Producer tool.",
	"playlists__get_details":       "Inspect playlist details.",
	"history__search":              "Search earlier Producer work.",
}

var videoGatedTools = map[string]bool{
	"video__propose_music_video": true,
	"video__create_music_video":  true,
	"video__create_social_video": true,
	"video__create_video_clip":   true,
}

// ReadImageUploadBytes reads at most ImageUploadLimitBytes (5 MB) from r.
func ReadImageUploadBytes(r io.Reader) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(r, ImageUploadLimitBytes+1))
	if err != nil {
		return nil, err
	}
	if len(data) > ImageUploadLimitBytes {
		return nil, fmt.Errorf("%w: image file exceeds 5MB upload limit", ErrInvalidInput)
	}
	if len(data) == 0 {
		return nil, fmt.Errorf("%w: image file is empty", ErrInvalidInput)
	}
	return data, nil
}

func validateDSPGraph(graph []map[string]any, allowGenerative bool) (string, error) {
	if len(graph) < 2 {
		return "", fmt.Errorf("%w: graph must contain at least Input and Output nodes", ErrInvalidInput)
	}
	var primaryClipID string
	var hasInput, hasOutput bool
	for i, node := range graph {
		nt := strings.TrimSpace(getString(node, "node_type"))
		if nt == "" {
			return "", fmt.Errorf("%w: graph[%d].node_type is required", ErrInvalidInput, i)
		}
		allowed := AllowedDSPNodeTypes[nt] || (allowGenerative && AllowedRecipeNodeTypes[nt])
		if !allowed {
			return "", fmt.Errorf("%w: unsupported graph[%d].node_type %q", ErrInvalidInput, i, nt)
		}
		if nt == "Input" {
			hasInput = true
			if primaryClipID == "" {
				primaryClipID = firstNonEmpty(getString(node, "track_id"), getString(node, "clip_id"))
			}
		}
		if nt == "Output" {
			hasOutput = true
		}
	}
	if !hasInput || !hasOutput {
		return "", fmt.Errorf("%w: graph must include both Input and Output nodes", ErrInvalidInput)
	}
	return primaryClipID, nil
}

// ApplyDSPEffectGraph executes an arbitrary 0-credit DSP effect graph (Reverb, Fade, Reverse,
// Gain, Equalizer, Compressor, Limiter, Delay, LowPass, HighPass, Chorus, PitchShift,
// TempoShift, Trim, Pan, Bitcrusher, Join, Mix, etc.) via audio__apply_effect.
func (s *StudioService) ApplyDSPEffectGraph(ctx context.Context, graph []map[string]any, title string, onProgress ProgressFunc) (GenerationOutput, error) {
	primaryClipID, err := validateDSPGraph(graph, false)
	if err != nil {
		return GenerationOutput{}, err
	}
	if strings.TrimSpace(title) == "" {
		title = "DSP Effect"
	}
	return s.applyAudioEffect(ctx, primaryClipID, graph, title, onProgress)
}

// ApplyClipDSPEffects chains one or more DSP effect nodes onto a single clip automatically
// (`[Input(clipID), fx_0, fx_1, ..., Output]`) at 0 credits.
func (s *StudioService) ApplyClipDSPEffects(ctx context.Context, clipID string, effects []map[string]any, title string, onProgress ProgressFunc) (GenerationOutput, error) {
	clipID = strings.TrimSpace(clipID)
	if clipID == "" {
		return GenerationOutput{}, fmt.Errorf("%w: clip_id is required", ErrInvalidInput)
	}
	if len(effects) == 0 {
		return GenerationOutput{}, fmt.Errorf("%w: effects array must contain at least one DSP node", ErrInvalidInput)
	}
	graph := make([]map[string]any, 0, len(effects)+2)
	graph = append(graph, map[string]any{
		"node_type": "Input",
		"node_id":   "input",
		"track_id":  clipID,
	})
	prevID := "input"
	for i, fx := range effects {
		nt := strings.TrimSpace(getString(fx, "node_type"))
		if !AllowedDSPNodeTypes[nt] || nt == "Input" || nt == "Output" {
			return GenerationOutput{}, fmt.Errorf("%w: unsupported DSP effect node_type %q at effects[%d]", ErrInvalidInput, nt, i)
		}
		node := make(map[string]any, len(fx)+2)
		for k, v := range fx {
			node[k] = v
		}
		nodeID := strings.TrimSpace(getString(node, "node_id"))
		if nodeID == "" {
			nodeID = fmt.Sprintf("fx_%d", i)
			node["node_id"] = nodeID
		}
		if _, exists := node["input_ids"]; !exists {
			node["input_ids"] = []string{prevID}
		}
		graph = append(graph, node)
		prevID = nodeID
	}
	graph = append(graph, map[string]any{
		"node_type": "Output",
		"input_ids": []string{prevID},
	})
	if strings.TrimSpace(title) == "" {
		title = fmt.Sprintf("DSP %s", getString(effects[0], "node_type"))
	}
	return s.applyAudioEffect(ctx, clipID, graph, title, onProgress)
}

// RenderEditRecipe registers a full 27-node audio recipe DAG via POST /__api/recipes/create
// and renders it via audio__render_edit.
func (s *StudioService) RenderEditRecipe(ctx context.Context, nodes []map[string]any, instruction, title, imageID string, onProgress ProgressFunc) (GenerationOutput, error) {
	primaryClipID, err := validateDSPGraph(nodes, true)
	if err != nil {
		return GenerationOutput{}, err
	}
	if strings.TrimSpace(title) == "" {
		title = "Rendered Edit"
	}
	var emitMu sync.Mutex
	emit := func(stage, message string, progress int) {
		if onProgress == nil || strings.TrimSpace(message) == "" {
			return
		}
		emitMu.Lock()
		onProgress(GenerationProgress{Stage: stage, Message: message, Progress: progress})
		emitMu.Unlock()
	}
	runtime := s.generation.effectiveGenerationRuntimeConfig(ctx)
	if runtime.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, runtime.Timeout)
		defer cancel()
	}
	emit("started", "正在创建音频 Recipe 图并渲染...", 0)

	var output GenerationOutput
	var rawClips []ClipResult
	var accountProxyURL string
	err = s.withPreferredAccount(ctx, primaryClipID, runtime.Timeout, true, func(account *domain.Account, release func()) error {
		output = GenerationOutput{AccountID: account.ID}
		accountProxyURL = account.ProxyURL
		recipe := map[string]any{"nodes": nodes}
		if strings.TrimSpace(instruction) != "" {
			recipe["instruction"] = strings.TrimSpace(instruction)
		}
		recipeID, err := s.client.CreateEditRecipe(ctx, *account, recipe)
		if err != nil {
			return err
		}
		emit("rendering", fmt.Sprintf("Recipe 已注册 (%s)，调用 audio__render_edit...", recipeID), 25)
		args := map[string]any{
			"recipe_id": recipeID,
			"title":     strings.TrimSpace(title),
		}
		if strings.TrimSpace(imageID) != "" {
			args["image_id"] = strings.TrimSpace(imageID)
		} else {
			args["image_id"] = nil
		}
		convID, jobID, err := s.client.SendToolCall(ctx, *account, "", "audio__render_edit", args, "lyria-4", false)
		if err != nil {
			return err
		}
		output.ConversationID = convID
		output.JobID = jobID
		res, err := s.client.StreamToolCallResult(ctx, *account, jobID, func(ev ConversationStreamEvent) {
			for _, m := range ev.ProgressMessages() {
				emit("upstream_stream", m, 50)
			}
		})
		if err != nil {
			return err
		}
		if res.ConversationID != "" {
			output.ConversationID = res.ConversationID
		}
		output.RawEvents = res.RawEvents
		output.OperationIDs = res.OperationIDs
		for _, cid := range res.ClipIDs {
			if cid != "" && cid != primaryClipID {
				output.ClipIDs = appendUnique(output.ClipIDs, cid)
			}
		}
		if len(output.ClipIDs) == 0 && len(output.OperationIDs) > 0 {
			clipIDs, err := s.client.PollClipsWithProgress(ctx, *account, output.OperationIDs, time.Now().Add(runtime.PollTimeout), func(st ClipPollStatus) {
				emit("polling", st.ProgressMessage(), 65)
			})
			if err != nil {
				return err
			}
			output.ClipIDs = clipIDs
		}
		if len(output.ClipIDs) == 0 {
			if detail := res.FailureDetail(); detail != "" {
				return fmt.Errorf("audio__render_edit completed without clip_outputs (%s)", detail)
			}
			return fmt.Errorf("audio__render_edit completed without clip_outputs")
		}
		if s.db != nil {
			_ = s.db.RecordClipOwners(context.WithoutCancel(ctx), output.ClipIDs, account.ID)
		}
		clips, err := s.client.WaitForClipsReady(ctx, *account, output.ClipIDs, time.Now().Add(runtime.PollTimeout), func(stage, msg string) {
			emit(stage, msg, 80)
		})
		if err != nil {
			return err
		}
		release()
		rawClips = clips
		return nil
	})
	if err != nil {
		return output, err
	}
	builtClips, err := s.generation.buildClipOutputsParallel(ctx, rawClips, accountProxyURL, runtime.MaxAttempts, emit)
	if err != nil {
		return output, err
	}
	output.Clips = builtClips
	emit("completed", "Recipe 渲染完成", 100)
	return output, nil
}

// ModifyClip runs FlowMusic's Producer agent with current_song_id context to invoke
// audio__modify_song for free-form natural-language clip modification.
func (s *StudioService) ModifyClip(ctx context.Context, clipID, prompt, title string, onProgress ProgressFunc) (GenerationOutput, error) {
	clipID = strings.TrimSpace(clipID)
	prompt = collapsePromptWhitespace(prompt)
	if clipID == "" {
		return GenerationOutput{}, fmt.Errorf("%w: clip_id is required", ErrInvalidInput)
	}
	if prompt == "" {
		return GenerationOutput{}, fmt.Errorf("%w: prompt is required", ErrInvalidInput)
	}
	var emitMu sync.Mutex
	emit := func(stage, message string, progress int) {
		if onProgress == nil || strings.TrimSpace(message) == "" {
			return
		}
		emitMu.Lock()
		onProgress(GenerationProgress{Stage: stage, Message: message, Progress: progress})
		emitMu.Unlock()
	}
	runtime := s.generation.effectiveGenerationRuntimeConfig(ctx)
	if runtime.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, runtime.Timeout)
		defer cancel()
	}
	emit("started", "正在调用 audio__modify_song 修改歌曲...", 0)

	instruction := fmt.Sprintf("Call audio__modify_song on the current song with the prompt %q. Do it now without asking questions.", prompt)
	if t := strings.TrimSpace(title); t != "" {
		instruction += fmt.Sprintf(" Set the title to %q.", t)
	}

	var output GenerationOutput
	var rawClips []ClipResult
	var accountProxyURL string
	err := s.withPreferredAccount(ctx, clipID, runtime.Timeout, true, func(account *domain.Account, release func()) error {
		output = GenerationOutput{AccountID: account.ID}
		accountProxyURL = account.ProxyURL
		convID, jobID, err := s.client.StartConversationWithSongContext(ctx, *account, "", instruction, clipID, "lyria-4")
		if err != nil {
			return err
		}
		output.ConversationID = convID
		output.JobID = jobID
		res, err := s.client.StreamToolCallResult(ctx, *account, jobID, func(ev ConversationStreamEvent) {
			for _, m := range ev.ProgressMessages() {
				emit("upstream_stream", m, 50)
			}
		})
		if err != nil {
			return err
		}
		if res.ConversationID != "" {
			output.ConversationID = res.ConversationID
		}
		output.RawEvents = res.RawEvents
		output.OperationIDs = res.OperationIDs
		for _, cid := range res.ClipIDs {
			if cid != "" && cid != clipID {
				output.ClipIDs = appendUnique(output.ClipIDs, cid)
			}
		}
		if len(output.ClipIDs) == 0 && len(output.OperationIDs) > 0 {
			clipIDs, err := s.client.PollClipsWithProgress(ctx, *account, output.OperationIDs, time.Now().Add(runtime.PollTimeout), func(st ClipPollStatus) {
				emit("polling", st.ProgressMessage(), 65)
			})
			if err != nil {
				return err
			}
			for _, cid := range clipIDs {
				if cid != "" && cid != clipID {
					output.ClipIDs = appendUnique(output.ClipIDs, cid)
				}
			}
		}
		if len(output.ClipIDs) == 0 {
			if detail := res.FailureDetail(); detail != "" {
				return fmt.Errorf("audio__modify_song did not produce a new clip (%s)", detail)
			}
			return fmt.Errorf("audio__modify_song completed without clip_id")
		}
		if s.db != nil {
			_ = s.db.RecordClipOwners(context.WithoutCancel(ctx), output.ClipIDs, account.ID)
		}
		clips, err := s.client.WaitForClipsReady(ctx, *account, output.ClipIDs, time.Now().Add(runtime.PollTimeout), func(stage, msg string) {
			emit(stage, msg, 80)
		})
		if err != nil {
			return err
		}
		release()
		rawClips = clips
		return nil
	})
	if err != nil {
		return output, err
	}
	builtClips, err := s.generation.buildClipOutputsParallel(ctx, rawClips, accountProxyURL, runtime.MaxAttempts, emit)
	if err != nil {
		return output, err
	}
	output.Clips = builtClips
	emit("completed", "歌曲修改完成", 100)
	return output, nil
}

// ListProducerTools returns both our curated allowlist and optional live upstream schemas.
func (s *StudioService) ListProducerTools(ctx context.Context, includeUpstream bool) (map[string]any, error) {
	names := make([]string, 0, len(AllowedProducerTools))
	for name := range AllowedProducerTools {
		names = append(names, name)
	}
	sort.Strings(names)
	catalog := make([]map[string]string, 0, len(names))
	for _, n := range names {
		catalog = append(catalog, map[string]string{"name": n, "description": AllowedProducerTools[n]})
	}
	out := map[string]any{
		"allowed_tools": catalog,
		"dsp_nodes":     sortedBoolMapKeys(AllowedDSPNodeTypes),
		"recipe_nodes":  sortedBoolMapKeys(AllowedRecipeNodeTypes),
	}
	if includeUpstream {
		var upstream any
		err := s.withReadAccount(ctx, "", func(account *domain.Account) error {
			var err error
			upstream, err = s.client.GetProducerTools(ctx, *account)
			return err
		})
		if err != nil {
			var httpErr *upstreamHTTPError
			if errors.As(err, &httpErr) && (httpErr.StatusCode == 404 || httpErr.StatusCode == 401 || httpErr.StatusCode == 403) {
				out["upstream_available"] = false
				out["upstream_error"] = err.Error()
				return out, nil
			}
			return nil, err
		}
		out["upstream_available"] = true
		out["upstream_tools"] = upstream
	}
	return out, nil
}

func sortedBoolMapKeys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k, v := range m {
		if v {
			out = append(out, k)
		}
	}
	sort.Strings(out)
	return out
}

// RunProducerTool executes an allowlisted Producer direct tool call and returns structured output.
func (s *StudioService) RunProducerTool(ctx context.Context, toolName string, args map[string]any, model, conversationID string, mono bool) (map[string]any, error) {
	toolName = strings.TrimSpace(toolName)
	if toolName == "" {
		return nil, fmt.Errorf("%w: tool_name is required", ErrInvalidInput)
	}
	if videoGatedTools[toolName] {
		if !s.cfg.EnableVideo {
			return nil, fmt.Errorf("%w: video tool %q is disabled (set FLOWMUSIC_ENABLE_VIDEO=true to enable)", ErrInvalidInput, toolName)
		}
	} else if _, ok := AllowedProducerTools[toolName]; !ok {
		return nil, fmt.Errorf("%w: tool %q is not in the allowed Producer tool catalog", ErrInvalidInput, toolName)
	}
	if args == nil {
		args = map[string]any{}
	}
	if strings.TrimSpace(model) == "" {
		model = "lyria-4"
	}
	var out map[string]any
	err := s.withPreferredAccount(ctx, firstNonEmpty(getString(args, "clip_id"), getString(args, "source_clip_id")), 3*time.Minute, false, func(account *domain.Account, _ func()) error {
		convID, jobID, err := s.client.SendToolCall(ctx, *account, strings.TrimSpace(conversationID), toolName, args, model, mono)
		if err != nil {
			return err
		}
		res, err := s.client.StreamToolCallResult(ctx, *account, jobID, nil)
		if err != nil {
			return err
		}
		if res.ConversationID != "" {
			convID = res.ConversationID
		}
		if len(res.ClipIDs) > 0 && s.db != nil {
			_ = s.db.RecordClipOwners(context.WithoutCancel(ctx), res.ClipIDs, account.ID)
		}
		out = map[string]any{
			"tool_name":       toolName,
			"conversation_id": convID,
			"job_id":          jobID,
			"clip_ids":        res.ClipIDs,
			"operation_ids":   res.OperationIDs,
			"result":          res.ReturnContent,
		}
		if res.SongPlanID != "" {
			out["song_plan_id"] = res.SongPlanID
		}
		if res.LyricsID != "" {
			out["lyrics_id"] = res.LyricsID
		}
		return nil
	})
	return out, err
}

// UploadImage uploads cover/reference image bytes (<= 5MB) via POST /__api/image/upload.
func (s *StudioService) UploadImage(ctx context.Context, filename, contentType string, data []byte, imageType string) (ImageUploadResult, error) {
	var out ImageUploadResult
	err := s.withPreferredAccount(ctx, "", 2*time.Minute, false, func(account *domain.Account, _ func()) error {
		res, err := s.client.UploadImage(ctx, *account, filename, contentType, bytes.NewReader(data), imageType)
		if err != nil {
			return err
		}
		out = res
		return nil
	})
	return out, err
}

// GenerateCoverImageAdvanced generates cover art; when aspect_ratio or image_urls is supplied,
// uses the Producer `image__create_image` tool call (supporting 1:1, 16:9, 9:16 & reference images).
func (s *StudioService) GenerateCoverImageAdvanced(ctx context.Context, prompt, aspectRatio string, imageURLs []string) (CoverImageResult, error) {
	aspectRatio = strings.TrimSpace(aspectRatio)
	if aspectRatio == "" && len(imageURLs) == 0 {
		return s.GenerateCoverImage(ctx, prompt)
	}
	prompt = strings.TrimSpace(prompt)
	if prompt == "" {
		return CoverImageResult{}, fmt.Errorf("%w: prompt is required", ErrInvalidInput)
	}
	if aspectRatio != "" {
		switch aspectRatio {
		case "1:1", "16:9", "9:16", "4:3", "3:4":
		default:
			return CoverImageResult{}, fmt.Errorf("%w: unsupported aspect_ratio %q (allowed: 1:1, 16:9, 9:16, 4:3, 3:4)", ErrInvalidInput, aspectRatio)
		}
	} else {
		aspectRatio = "1:1"
	}
	var out CoverImageResult
	var accountProxyURL string
	err := s.withLeasedAccount(ctx, 2*time.Minute, func(account *domain.Account, release func()) error {
		accountProxyURL = account.ProxyURL
		var refArg any
		if len(imageURLs) > 0 {
			refArg = imageURLs
		}
		args := map[string]any{
			"prompt":       prompt,
			"aspect_ratio": aspectRatio,
			"image_urls":   refArg,
		}
		_, jobID, err := s.client.SendToolCall(ctx, *account, "", "image__create_image", args, "lyria-4", false)
		if err != nil {
			return err
		}
		res, err := s.client.StreamToolCallResult(ctx, *account, jobID, nil)
		if err != nil {
			return err
		}
		release()
		imageID := firstNonEmpty(findString(res.ReturnContent, "image_id"), findString(res.ReturnContent, "id"))
		imgURL := firstNonEmpty(findString(res.ReturnContent, "image_url"), findString(res.ReturnContent, "url"), findString(res.ReturnContent, "asset_url"))
		if imgURL == "" && imageID != "" {
			imgURL = "https://media.flowmusic.app/assets/" + url.PathEscape(imageID) + ".jpg"
		}
		if imgURL == "" && imageID == "" {
			if detail := res.FailureDetail(); detail != "" {
				return fmt.Errorf("image__create_image did not return image_url or image_id (%s)", detail)
			}
			return fmt.Errorf("image__create_image did not return image_url or image_id")
		}
		out = CoverImageResult{
			ImageID:     imageID,
			ImageURL:    imgURL,
			OriginalURL: imgURL,
		}
		return nil
	})
	if err != nil {
		return out, err
	}
	if out.ImageURL != "" && s.cache != nil {
		if ref, err := s.cache.CacheURLWithProxy(ctx, out.ImageURL, accountProxyURL); err == nil && ref.URL != "" {
			out.ImageURL = ref.URL
		}
	}
	return out, nil
}

func (s *StudioService) SetClipPreference(ctx context.Context, clipID string, preference *string) (map[string]any, error) {
	var out map[string]any
	err := s.withPreferredAccount(ctx, clipID, time.Minute, false, func(account *domain.Account, _ func()) error {
		var err error
		out, err = s.client.SetClipPreference(ctx, *account, clipID, preference)
		return err
	})
	return out, err
}

func (s *StudioService) GetConversationUsage(ctx context.Context, conversationID string) (any, error) {
	var out any
	err := s.withReadAccount(ctx, "", func(account *domain.Account) error {
		res, err := s.client.GetConversationUsage(ctx, *account, conversationID)
		if err == nil {
			out = res
			return nil
		}
		if status, ok := UpstreamStatusCode(err); ok && (status == http.StatusUnauthorized || status == http.StatusForbidden) {
			conv, convErr := s.client.GetConversation(ctx, *account, conversationID)
			if convErr != nil {
				return err
			}
			clipCount := 0
			if cc, ccErr := s.client.GetConversationClipCount(ctx, *account, conversationID); ccErr == nil {
				if v, ok := cc["clip_count"].(float64); ok {
					clipCount = int(v)
				}
			}
			messageCount := 0
			requestCount := 0
			if convMap, ok := conv.(map[string]any); ok {
				if msgs, ok := convMap["messages"].([]any); ok {
					messageCount = len(msgs)
					for _, item := range msgs {
						if m, ok := item.(map[string]any); ok {
							if strings.EqualFold(strings.TrimSpace(getString(m, "kind")), "request") {
								requestCount++
							}
						}
					}
				}
			}
			out = map[string]any{
				"source":                    "derived_from_conversation",
				"upstream_usage_restricted": true,
				"conversation_id":           conversationID,
				"clip_count":                clipCount,
				"message_count":             messageCount,
				"request_count":             requestCount,
				"cost_by_model":             []any{},
			}
			return nil
		}
		return err
	})
	return out, err
}

func (s *StudioService) GetConversationClipCount(ctx context.Context, conversationID string) (map[string]any, error) {
	var out map[string]any
	err := s.withReadAccount(ctx, "", func(account *domain.Account) error {
		var err error
		out, err = s.client.GetConversationClipCount(ctx, *account, conversationID)
		return err
	})
	return out, err
}

// ---------------- Playlists ----------------

func (s *StudioService) ListPlaylists(ctx context.Context, limit, offset int, publicOnly bool) (any, error) {
	var out any
	err := s.withReadAccount(ctx, "", func(account *domain.Account) error {
		var err error
		out, err = s.client.ListUserPlaylists(ctx, *account, limit, offset, publicOnly)
		return err
	})
	return out, err
}

func (s *StudioService) CreatePlaylist(ctx context.Context, name, description, privacy string) (map[string]any, error) {
	var out map[string]any
	err := s.withPreferredAccount(ctx, "", time.Minute, false, func(account *domain.Account, _ func()) error {
		var err error
		out, err = s.client.CreatePlaylist(ctx, *account, name, description, privacy)
		return err
	})
	return out, err
}

func (s *StudioService) GetPlaylist(ctx context.Context, playlistID string, limit, offset int) (map[string]any, error) {
	var out map[string]any
	err := s.withReadAccount(ctx, "", func(account *domain.Account) error {
		var err error
		out, err = s.client.GetPlaylist(ctx, *account, playlistID, limit, offset)
		return err
	})
	return out, err
}

func (s *StudioService) UpdatePlaylist(ctx context.Context, playlistID string, fields map[string]any) (map[string]any, error) {
	var out map[string]any
	err := s.withPreferredAccount(ctx, "", time.Minute, false, func(account *domain.Account, _ func()) error {
		var err error
		out, err = s.client.UpdatePlaylist(ctx, *account, playlistID, fields)
		return err
	})
	return out, err
}

func (s *StudioService) DeletePlaylist(ctx context.Context, playlistID string) (map[string]any, error) {
	var out map[string]any
	err := s.withPreferredAccount(ctx, "", time.Minute, false, func(account *domain.Account, _ func()) error {
		var err error
		out, err = s.client.DeletePlaylist(ctx, *account, playlistID)
		return err
	})
	return out, err
}

func (s *StudioService) AddClipsToPlaylist(ctx context.Context, playlistID string, clipIDs []string) (map[string]any, error) {
	var out map[string]any
	err := s.withPreferredAccount(ctx, "", time.Minute, false, func(account *domain.Account, _ func()) error {
		var err error
		out, err = s.client.AddClipsToPlaylist(ctx, *account, playlistID, clipIDs)
		return err
	})
	return out, err
}

func (s *StudioService) RemoveClipsFromPlaylist(ctx context.Context, playlistID string, clipIDs []string) (map[string]any, error) {
	var out map[string]any
	err := s.withPreferredAccount(ctx, "", time.Minute, false, func(account *domain.Account, _ func()) error {
		var err error
		out, err = s.client.RemoveClipsFromPlaylist(ctx, *account, playlistID, clipIDs)
		return err
	})
	return out, err
}

func (s *StudioService) ReorderPlaylistClips(ctx context.Context, playlistID string, clipIDs []string) (map[string]any, error) {
	var out map[string]any
	err := s.withPreferredAccount(ctx, "", time.Minute, false, func(account *domain.Account, _ func()) error {
		var err error
		out, err = s.client.ReorderPlaylistClips(ctx, *account, playlistID, clipIDs)
		return err
	})
	return out, err
}

func (s *StudioService) SetPlaylistFavorite(ctx context.Context, playlistID string, isFavorite bool) (map[string]any, error) {
	var out map[string]any
	err := s.withPreferredAccount(ctx, "", time.Minute, false, func(account *domain.Account, _ func()) error {
		var err error
		out, err = s.client.SetPlaylistFavorite(ctx, *account, playlistID, isFavorite)
		return err
	})
	return out, err
}

// ---------------- Projects ----------------

func (s *StudioService) ListProjects(ctx context.Context, limit, offset int) (any, error) {
	var out any
	err := s.withReadAccount(ctx, "", func(account *domain.Account) error {
		var err error
		out, err = s.client.ListProjects(ctx, *account, limit, offset)
		return err
	})
	return out, err
}

func (s *StudioService) CreateProject(ctx context.Context, title, description string) (map[string]any, error) {
	var out map[string]any
	err := s.withPreferredAccount(ctx, "", time.Minute, false, func(account *domain.Account, _ func()) error {
		var err error
		out, err = s.client.CreateProject(ctx, *account, title, description)
		return err
	})
	return out, err
}

func (s *StudioService) GetProject(ctx context.Context, projectID string) (map[string]any, error) {
	var out map[string]any
	err := s.withReadAccount(ctx, "", func(account *domain.Account) error {
		var err error
		out, err = s.client.GetProject(ctx, *account, projectID)
		return err
	})
	return out, err
}

func (s *StudioService) UpdateProject(ctx context.Context, projectID string, fields map[string]any) (map[string]any, error) {
	var out map[string]any
	err := s.withPreferredAccount(ctx, "", time.Minute, false, func(account *domain.Account, _ func()) error {
		var err error
		out, err = s.client.UpdateProject(ctx, *account, projectID, fields)
		return err
	})
	return out, err
}

func (s *StudioService) DeleteProject(ctx context.Context, projectID string) (map[string]any, error) {
	var out map[string]any
	err := s.withPreferredAccount(ctx, "", time.Minute, false, func(account *domain.Account, _ func()) error {
		var err error
		out, err = s.client.DeleteProject(ctx, *account, projectID)
		return err
	})
	return out, err
}

func (s *StudioService) GetProjectClipIDs(ctx context.Context, projectID string) (any, error) {
	var out any
	err := s.withReadAccount(ctx, "", func(account *domain.Account) error {
		var err error
		out, err = s.client.GetProjectClipIDs(ctx, *account, projectID)
		return err
	})
	return out, err
}

func (s *StudioService) GetProjectConversations(ctx context.Context, projectID string) (any, error) {
	var out any
	err := s.withReadAccount(ctx, "", func(account *domain.Account) error {
		var err error
		out, err = s.client.GetProjectConversations(ctx, *account, projectID)
		return err
	})
	return out, err
}

// ---------------- Discovery ----------------

func (s *StudioService) GetTrendingPlaylists(ctx context.Context, period string, limit, offset int) (any, error) {
	var out any
	err := s.withReadAccount(ctx, "", func(account *domain.Account) error {
		var err error
		out, err = s.client.GetTrendingPlaylists(ctx, *account, period, limit, offset)
		return err
	})
	return out, err
}

func (s *StudioService) GetFeaturedPlaylists(ctx context.Context) (any, error) {
	var out any
	err := s.withReadAccount(ctx, "", func(account *domain.Account) error {
		var err error
		out, err = s.client.GetFeaturedPlaylists(ctx, *account)
		return err
	})
	return out, err
}

func (s *StudioService) GetFeaturedClips(ctx context.Context, filter string, limit, offset int) (any, error) {
	var out any
	err := s.withReadAccount(ctx, "", func(account *domain.Account) error {
		var err error
		out, err = s.client.GetFeaturedClips(ctx, *account, filter, limit, offset)
		return err
	})
	return out, err
}

func (s *StudioService) GetSuggestions(ctx context.Context) (any, error) {
	var out any
	err := s.withReadAccount(ctx, "", func(account *domain.Account) error {
		var err error
		out, err = s.client.GetSuggestions(ctx, *account)
		return err
	})
	return out, err
}

// ---------------- Mono Extended & Account Preferences ----------------

func (s *StudioService) GetMonoAudioLibrary(ctx context.Context, assetType string, limit int) (any, error) {
	var out any
	err := s.withReadAccount(ctx, "", func(account *domain.Account) error {
		var err error
		out, err = s.client.GetMonoAudioLibrary(ctx, *account, assetType, limit)
		return err
	})
	return out, err
}

func (s *StudioService) GetMonoTextLibrary(ctx context.Context, assetType string, limit int) (any, error) {
	var out any
	err := s.withReadAccount(ctx, "", func(account *domain.Account) error {
		var err error
		out, err = s.client.GetMonoTextLibrary(ctx, *account, assetType, limit)
		return err
	})
	return out, err
}

func (s *StudioService) GetMonoPersona(ctx context.Context) (any, error) {
	var out any
	err := s.withReadAccount(ctx, "", func(account *domain.Account) error {
		var err error
		out, err = s.client.GetMonoPersona(ctx, *account)
		return err
	})
	return out, err
}

func (s *StudioService) UpdateMonoPersona(ctx context.Context, body map[string]any) (any, error) {
	var out any
	err := s.withPreferredAccount(ctx, "", time.Minute, false, func(account *domain.Account, _ func()) error {
		var err error
		out, err = s.client.UpdateMonoPersona(ctx, *account, body)
		return err
	})
	return out, err
}

func (s *StudioService) GetCustomInstructions(ctx context.Context) (map[string]any, error) {
	var out map[string]any
	err := s.withReadAccount(ctx, "", func(account *domain.Account) error {
		var err error
		out, err = s.client.GetCustomInstructions(ctx, *account)
		return err
	})
	return out, err
}

func (s *StudioService) UpdateCustomInstructions(ctx context.Context, instructions string) (map[string]any, error) {
	var out map[string]any
	err := s.withPreferredAccount(ctx, "", time.Minute, false, func(account *domain.Account, _ func()) error {
		var err error
		out, err = s.client.UpdateCustomInstructions(ctx, *account, instructions)
		return err
	})
	return out, err
}
