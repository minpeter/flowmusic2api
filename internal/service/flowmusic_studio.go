package service

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"flowmusic2api/internal/domain"

	"github.com/gorilla/websocket"
)

// ToolCallStreamResult captures the structured output of a direct FlowMusic
// tool call (POST /__api/producer/tool-call or /__api/mono/tool-call).
type ToolCallStreamResult struct {
	JobID          string
	ConversationID string
	OperationIDs   []string
	ClipIDs        []string
	SongPlanID     string
	LyricsID       string
	Lyrics         string
	ReturnContent  map[string]any
	ReturnText     string
	TextReply      string
	StreamError    *UpstreamStreamError
	RawEvents      []string
}

// FailureDetail returns the best available upstream error or diagnostic message
// when a tool call finishes without its expected output IDs.
func (r ToolCallStreamResult) FailureDetail() string {
	if r.StreamError != nil {
		return truncate(strings.TrimSpace(r.StreamError.Error()), 240)
	}
	if r.ReturnContent != nil {
		if msg := strings.TrimSpace(firstNonEmpty(
			getString(r.ReturnContent, "error"),
			getString(r.ReturnContent, "detail"),
			getString(r.ReturnContent, "message"),
			getString(r.ReturnContent, "reason"),
		)); msg != "" {
			return truncate(msg, 240)
		}
	}
	if msg := strings.TrimSpace(r.ReturnText); msg != "" {
		return truncate(msg, 240)
	}
	if msg := strings.TrimSpace(r.TextReply); msg != "" {
		return truncate(msg, 240)
	}
	return ""
}

// MonoStreamResult captures the result of a Mono conversation SSE run.
type MonoStreamResult struct {
	ConversationID string
	JobID          string
	OperationIDs   []string
	ClipIDs        []string
	GeneratedTitle string
	AssistantText  string
	Outcome        string
	RawEvents      []string
}

// AudioUploadResult mirrors /__api/producer/upload-audio lifecycle results.
type AudioUploadResult struct {
	ClipID         string         `json:"clip_id"`
	OperationID    string         `json:"operation_id,omitempty"`
	Status         string         `json:"status"`
	Decision       string         `json:"decision,omitempty"`
	HasVocals      bool           `json:"has_vocals"`
	HasCIDMatch    bool           `json:"has_cid_match"`
	HasMinorVocals bool           `json:"has_minor_vocals"`
	Reason         string         `json:"reason,omitempty"`
	Raw            map[string]any `json:"raw,omitempty"`
}

// CoverImageResult mirrors POST /__api/generate/image.
type CoverImageResult struct {
	ImageID     string `json:"image_id"`
	ImageURL    string `json:"image_url"`
	OriginalURL string `json:"original_url,omitempty"`
}

// VideoJobStatus mirrors GET /__api/video/status/{id} and /__api/video/clip/{id}/status.
type VideoJobStatus struct {
	JobID     string         `json:"job_id,omitempty"`
	Status    string         `json:"status"`
	Progress  any            `json:"progress,omitempty"`
	VideoID   string         `json:"video_id,omitempty"`
	VideoURL  string         `json:"video_url,omitempty"`
	ImageURL  string         `json:"image_url,omitempty"`
	StartedAt string         `json:"started_at,omitempty"`
	Raw       map[string]any `json:"raw,omitempty"`
}

// UserSafetySettings mirrors /__api/users/settings/{enable-watermark,safe-mode}.
type UserSafetySettings struct {
	EnableWatermark *bool `json:"enable_watermark,omitempty"`
	SafeMode        *bool `json:"safe_mode,omitempty"`
}

func newToolCallUUID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	s := hex.EncodeToString(b[:])
	return s[0:8] + "-" + s[8:12] + "-" + s[12:16] + "-" + s[16:20] + "-" + s[20:32]
}

// ResolveAccountBearer returns the effective Supabase JWT or FlowBearer for an account.
// Explicit AT/FlowBearer takes precedence over stale Cookies JWT.
func (c *FlowMusicClient) ResolveAccountBearer(account domain.Account) string {
	if bearer := normalizeBearerToken(firstNonEmpty(account.AT, account.FlowBearer)); bearer != "" {
		return bearer
	}
	return extractSupabaseJWT(account.Cookies)
}

// StopConversation asks FlowMusic to cancel an in-flight generation conversation.
func (c *FlowMusicClient) StopConversation(ctx context.Context, account domain.Account, conversationID string, mono bool) error {
	conversationID = strings.TrimSpace(conversationID)
	if conversationID == "" {
		return nil
	}
	endpoint := c.cfg.FlowMusicBaseURL + "/__api/conversations/" + url.PathEscape(conversationID) + "/stop"
	if mono {
		endpoint = c.cfg.FlowMusicBaseURL + "/__api/mono/conversations/" + url.PathEscape(conversationID) + "/stop"
	}
	return c.doJSON(ctx, account.ProxyURL, http.MethodPost, endpoint, &account, map[string]any{}, nil, nil)
}

// SendToolCall invokes POST /__api/producer/tool-call (or /__api/mono/tool-call)
// to bypass the conversational LLM and directly execute a FlowMusic studio tool.
func (c *FlowMusicClient) SendToolCall(
	ctx context.Context,
	account domain.Account,
	conversationID string,
	toolName string,
	args map[string]any,
	model string,
	mono bool,
) (string, string, error) {
	modelSpec := flowModelSpec(model)
	clientCtx := map[string]any{
		"ghostwriter_version":  modelSpec.GhostwriterVersion,
		"selected_model":       modelSpec.SelectedModel,
		"song_queue":           []any{},
		"lyrics_id_map":        map[string]any{},
		"client_platform":      "web",
		"clarifying_questions": defaultClarifyingQuestionsOff(),
	}
	if mono {
		clientCtx["is_mono_app"] = true
	}
	var convVal any
	if strings.TrimSpace(conversationID) != "" {
		convVal = strings.TrimSpace(conversationID)
	}
	body := map[string]any{
		"conversation_id": convVal,
		"part": map[string]any{
			"tool_name":    toolName,
			"args":         args,
			"tool_call_id": newToolCallUUID(),
			"part_kind":    "tool-call",
		},
		"client_context": clientCtx,
	}
	endpoint := c.cfg.FlowMusicBaseURL + "/__api/producer/tool-call"
	if mono {
		endpoint = c.cfg.FlowMusicBaseURL + "/__api/mono/tool-call"
	}
	var payload map[string]any
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodPost, endpoint, &account, body, &payload, nil); err != nil {
		return "", "", err
	}
	jobID := firstNonEmpty(findString(payload, "job_id"), findString(payload, "jobId"))
	convID := firstNonEmpty(findString(payload, "conversation_id"), findString(payload, "conversationId"), conversationID)
	if jobID == "" {
		return convID, "", fmt.Errorf("tool-call %s response missing job_id", toolName)
	}
	return convID, jobID, nil
}

// StreamToolCallResult reads the SSE stream for a direct tool-call job and extracts
// song_plan_id, lyrics_id, operation_ids, clip_ids, and tool-return content.
func (c *FlowMusicClient) StreamToolCallResult(
	ctx context.Context,
	account domain.Account,
	jobID string,
	onEvent func(ConversationStreamEvent),
) (ToolCallStreamResult, error) {
	out := ToolCallStreamResult{JobID: jobID}
	streamRes, err := c.streamMessages(ctx, account, jobID, func(ev ConversationStreamEvent) {
		if onEvent != nil {
			onEvent(ev)
		}
		if ev.Event == "conversation_id" {
			var p struct {
				ID             string `json:"id"`
				ConversationID string `json:"conversation_id"`
			}
			if json.Unmarshal([]byte(ev.Data), &p) == nil {
				if id := firstNonEmpty(strings.TrimSpace(p.ID), strings.TrimSpace(p.ConversationID)); id != "" {
					out.ConversationID = id
				}
			}
			return
		}
		// Skip streaming text-delta frames that carry no tool-return or metadata IDs.
		if ev.Status == "delta" && (ev.PartKind == "text" || ev.PartKind == "") &&
			!strings.Contains(ev.Data, "tool-return") &&
			!strings.Contains(ev.Data, "song_plan") &&
			!strings.Contains(ev.Data, "lyrics_id") &&
			!strings.Contains(ev.Data, "conversation_id") {
			return
		}
		var payload map[string]any
		if json.Unmarshal([]byte(ev.Data), &payload) != nil {
			return
		}
		if cid := findString(payload, "conversation_id"); cid != "" && out.ConversationID == "" {
			out.ConversationID = cid
		}
		// Direct tool-call SSE may emit either "part" or "message" events containing tool-return content.
		extractToolReturn := func(node any) {
			var m map[string]any
			switch typed := node.(type) {
			case map[string]any:
				m = typed
			case string:
				trimmed := strings.TrimSpace(typed)
				if strings.HasPrefix(trimmed, "{") {
					_ = json.Unmarshal([]byte(trimmed), &m)
				}
				if m == nil && trimmed != "" && !strings.Contains(trimmed, "<ui-hidden>") {
					out.ReturnText = firstNonEmpty(out.ReturnText, truncate(trimmed, 300))
				}
			}
			if m == nil {
				return
			}
			if sp := firstNonEmpty(findString(m, "song_plan_id"), findString(m, "songPlanId")); sp != "" {
				out.SongPlanID = sp
			}
			if lid := firstNonEmpty(findString(m, "lyrics_id"), findString(m, "lyricsId")); lid != "" {
				out.LyricsID = lid
			}
			if lyr := getString(m, "lyrics"); lyr != "" {
				out.Lyrics = lyr
			}
			for _, cid := range findClipIDs(m) {
				out.ClipIDs = appendUnique(out.ClipIDs, cid)
			}
			for _, oid := range findOperationIDs(m) {
				out.OperationIDs = appendUnique(out.OperationIDs, oid)
			}
			if out.ReturnContent == nil {
				out.ReturnContent = m
			} else {
				for k, v := range m {
					out.ReturnContent[k] = v
				}
			}
		}
		if part, ok := payload["part"].(map[string]any); ok {
			pk := getString(part, "part_kind")
			if pk == "tool-return" || ev.Status == "end" || ev.Status == "final" {
				if content, exists := part["content"]; exists && content != nil {
					extractToolReturn(content)
				}
			} else if pk == "retry-prompt" {
				if msg := strings.TrimSpace(scalarString(part["content"])); msg != "" {
					out.ReturnText = firstNonEmpty(out.ReturnText, truncate(msg, 300))
				}
			}
		}
		if parts, ok := payload["parts"].([]any); ok {
			for _, item := range parts {
				pm, ok := item.(map[string]any)
				if !ok {
					continue
				}
				switch getString(pm, "part_kind") {
				case "tool-return":
					if content, exists := pm["content"]; exists && content != nil {
						extractToolReturn(content)
					}
				case "retry-prompt":
					if msg := strings.TrimSpace(scalarString(pm["content"])); msg != "" {
						out.ReturnText = firstNonEmpty(out.ReturnText, truncate(msg, 300))
					}
				}
			}
		}
		if sp := findString(payload, "song_plan_id"); sp != "" && out.SongPlanID == "" {
			out.SongPlanID = sp
		}
		if lid := findString(payload, "lyrics_id"); lid != "" && out.LyricsID == "" {
			out.LyricsID = lid
		}
	}, onEvent != nil)
	out.RawEvents = streamRes.RawEvents
	out.TextReply = streamRes.TextReply
	out.StreamError = streamRes.StreamError
	out.OperationIDs = uniqueStrings(append(out.OperationIDs, streamRes.OperationIDs...))
	out.ClipIDs = uniqueStrings(append(out.ClipIDs, streamRes.ClipIDs...))
	if err == nil && out.StreamError != nil {
		return out, out.StreamError
	}
	return out, err
}

// GetOrCreateMonoMainChat fetches or initializes the account's persistent Mono chat.
func (c *FlowMusicClient) GetOrCreateMonoMainChat(ctx context.Context, account domain.Account) (string, error) {
	var payload map[string]any
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodPost, c.cfg.FlowMusicBaseURL+"/__api/mono/main-chat", &account, map[string]any{}, &payload, nil); err != nil {
		return "", err
	}
	id := firstNonEmpty(findString(payload, "conversation_id"), findString(payload, "id"))
	if id == "" {
		return "", fmt.Errorf("mono main-chat response missing conversation_id")
	}
	return id, nil
}

// StartMonoConversation submits a prompt using the new Mono dual-track endpoint
// POST /__api/mono/conversation with is_mono_app=true.
func (c *FlowMusicClient) StartMonoConversation(ctx context.Context, account domain.Account, conversationID, prompt, model string) (MonoStreamResult, error) {
	modelSpec := flowModelSpec(model)
	clientCtx := map[string]any{
		"is_mono_app":          true,
		"song_queue":           []any{},
		"selected_model":       modelSpec.SelectedModel,
		"lyrics_id_map":        map[string]any{},
		"ghostwriter_version":  modelSpec.GhostwriterVersion,
		"client_platform":      "web",
		"clarifying_questions": defaultClarifyingQuestionsOff(),
	}
	body := map[string]any{
		"parts": []ConversationPart{
			{Content: buildMusicGenerationPrompt(prompt), PartKind: "user-prompt"},
		},
		"client_context": clientCtx,
		"model_name":     modelSpec.FlowMusicModelName,
		"mode":           modelSpec.FlowMusicMode,
		"client_send_id": newToolCallUUID(),
	}
	if strings.TrimSpace(conversationID) != "" {
		body["conversation_id"] = strings.TrimSpace(conversationID)
	}
	var payload map[string]any
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodPost, c.cfg.FlowMusicBaseURL+"/__api/mono/conversation", &account, body, &payload, nil); err != nil {
		return MonoStreamResult{}, err
	}
	res := MonoStreamResult{
		ConversationID: firstNonEmpty(findString(payload, "conversation_id"), findString(payload, "id"), conversationID),
		JobID:          firstNonEmpty(findString(payload, "job_id"), findString(payload, "jobId")),
		OperationIDs:   findOperationIDs(payload),
		ClipIDs:        findClipIDs(payload),
	}
	if res.ConversationID == "" && res.JobID == "" {
		return res, fmt.Errorf("mono conversation response missing conversation_id and job_id")
	}
	return res, nil
}

// StreamMonoConversation consumes the typed persistent SSE stream at
// GET /__api/mono/conversations/{id}/stream until run_ended/complete/final.
func (c *FlowMusicClient) StreamMonoConversation(
	ctx context.Context,
	account domain.Account,
	conversationID string,
	onProgress func(stage, message string),
) (MonoStreamResult, error) {
	result := MonoStreamResult{ConversationID: conversationID}
	var cancel context.CancelFunc
	var idleTimedOut atomic.Bool
	idleTimeout := c.cfg.StreamIdleTimeout
	if idleTimeout > 0 {
		ctx, cancel = context.WithCancel(ctx)
		defer cancel()
	}
	streamURL := c.cfg.FlowMusicBaseURL + "/__api/mono/conversations/" + url.PathEscape(conversationID) + "/stream?last_id=0&heartbeat=true&activity=true&typed_stream=true&task_events=true"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, streamURL, nil)
	if err != nil {
		return result, err
	}
	c.applyFlowHeaders(req, &account)
	streamClient, err := c.getStreamHTTPClientForAccount(account.ID, account.ProxyURL)
	if err != nil {
		return result, err
	}
	resp, err := streamClient.Do(req)
	if err != nil {
		return result, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		uerr := &upstreamHTTPError{
			Operation:  "mono stream conversation",
			StatusCode: resp.StatusCode,
			Body:       string(body),
		}
		if resp.StatusCode == http.StatusTooManyRequests {
			uerr.RetryAfter = parseRateLimitRetryAfter(resp.Header)
		}
		return result, uerr
	}
	var idleTimer *time.Timer
	if idleTimeout > 0 {
		idleTimer = time.AfterFunc(idleTimeout, func() {
			idleTimedOut.Store(true)
			cancel()
		})
		defer idleTimer.Stop()
	}
	resetIdle := func() {
		if idleTimer == nil {
			return
		}
		if !idleTimer.Stop() && idleTimedOut.Load() {
			return
		}
		idleTimer.Reset(idleTimeout)
	}

	scanner := bufio.NewScanner(resp.Body)
	scanner.Split(scanSSELines)
	scanner.Buffer(make([]byte, 0, 64*1024), 8*1024*1024)
	var currentEvent string
	var singleData string
	var multiData []string
	var hasData bool
	var firstLine = true
	var sawTerminal bool
	dispatchMono := func(eventName, data string) (done bool, retErr error) {
		trimmed := strings.TrimSpace(data)
		if trimmed == "[DONE]" {
			sawTerminal = true
			return true, nil
		}
		if trimmed == "" || eventName == "heartbeat" {
			if eventName == "run_ended" || eventName == "complete" || eventName == "final" {
				sawTerminal = true
				result.Outcome = firstNonEmpty(result.Outcome, "completed")
				return true, nil
			}
			return false, nil
		}
		result.RawEvents = append(result.RawEvents, trimmed)
		var parsed any
		if json.Unmarshal([]byte(trimmed), &parsed) != nil {
			if eventName == "error" {
				return true, parseUpstreamStreamError(nil, trimmed)
			}
			return false, nil
		}
		convTmp := ConversationResult{OperationIDs: result.OperationIDs, ClipIDs: result.ClipIDs}
		collectIDsFromValue(parsed, &convTmp)
		result.OperationIDs = convTmp.OperationIDs
		result.ClipIDs = convTmp.ClipIDs

		payloadMap, _ := parsed.(map[string]any)
		switch eventName {
		case "activity":
			if msg := firstNonEmpty(findString(payloadMap, "label"), findString(payloadMap, "title"), findString(payloadMap, "message")); msg != "" && onProgress != nil {
				onProgress("mono_activity", "Mono 状态: "+truncate(msg, 120))
			}
		case "part_started", "part_finalized", "part":
			ev := parseConversationStreamEventFromMap("part", trimmed, payloadMap)
			if ev.PartKind == "text" && ev.TextContent != "" {
				result.AssistantText = ev.TextContent
			} else if ev.TextDelta != "" && (ev.PartKind == "" || ev.PartKind == "text") {
				result.AssistantText += ev.TextDelta
			}
			if onProgress != nil {
				for _, m := range ev.ProgressMessages() {
					onProgress("upstream_stream", m)
				}
			}
		case "task_status":
			status := firstNonEmpty(getNestedString(payloadMap, "state", "status"), findString(payloadMap, "status"))
			if onProgress != nil && status != "" {
				onProgress("polling", "Mono 任务状态: "+status)
			}
			if len(result.ClipIDs) > 0 && (status == "succeeded" || status == "complete" || status == "completed") {
				result.Outcome = "completed"
				sawTerminal = true
				return true, nil
			}
		case "generated_title", "generated-title":
			if title := findString(payloadMap, "title"); title != "" {
				result.GeneratedTitle = title
				if onProgress != nil {
					onProgress("upstream_stream", "已生成歌曲标题: "+truncate(title, 120))
				}
			}
		case "error":
			return true, parseUpstreamStreamError(payloadMap, trimmed)
		case "run_ended", "complete", "final":
			result.Outcome = firstNonEmpty(findString(payloadMap, "outcome"), "completed")
			sawTerminal = true
			return true, nil
		}
		return false, nil
	}
	for scanner.Scan() {
		line := scanner.Text()
		if firstLine {
			line = strings.TrimPrefix(line, "\uFEFF")
			firstLine = false
		}
		resetIdle()
		if line == "" {
			if hasData {
				var data string
				if len(multiData) > 0 {
					data = strings.Join(multiData, "\n")
					multiData = multiData[:0]
				} else {
					data = singleData
				}
				evName := currentEvent
				currentEvent = ""
				singleData = ""
				hasData = false
				done, derr := dispatchMono(evName, data)
				if derr != nil {
					return result, derr
				}
				if done {
					return result, nil
				}
			} else {
				currentEvent = ""
			}
			continue
		}
		if strings.HasPrefix(line, ":") {
			continue
		}
		if strings.HasPrefix(line, "event:") {
			currentEvent = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
			continue
		}
		if strings.HasPrefix(line, "data:") {
			val := strings.TrimPrefix(line, "data:")
			if strings.HasPrefix(val, " ") {
				val = val[1:]
			}
			if !hasData {
				singleData = val
				hasData = true
			} else {
				if len(multiData) == 0 {
					multiData = append(multiData, singleData)
				}
				multiData = append(multiData, val)
			}
			continue
		}
	}
	if scanner.Err() == nil && hasData && len(multiData) == 0 && strings.TrimSpace(singleData) == "[DONE]" {
		sawTerminal = true
	}
	if err := scanner.Err(); err != nil {
		if idleTimedOut.Load() {
			return result, fmt.Errorf("mono stream idle timeout after %s", idleTimeout)
		}
		return result, err
	}
	if !sawTerminal {
		return result, fmt.Errorf("mono SSE stream ended before terminal event")
	}
	return result, nil
}

// DownloadClipAudio streams GET /__api/download/audio/{clipID}?format=mp3|wav|m4a
// directly from FlowMusic using the pooled HTTP/2 client. Caller must close Resp.Body.
func (c *FlowMusicClient) DownloadClipAudio(ctx context.Context, account domain.Account, clipID, format string) (*http.Response, error) {
	clipID = strings.TrimSpace(clipID)
	if clipID == "" {
		return nil, fmt.Errorf("clip_id is required")
	}
	format = strings.ToLower(strings.TrimSpace(format))
	switch format {
	case "", "mp3", "wav", "m4a":
	default:
		return nil, fmt.Errorf("unsupported audio format %q (allowed: mp3, wav, m4a)", format)
	}
	if format == "" {
		format = "mp3"
	}
	endpoint := c.cfg.FlowMusicBaseURL + "/__api/download/audio/" + url.PathEscape(clipID) + "?format=" + url.QueryEscape(format)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, err
	}
	c.applyFlowHeaders(req, &account)
	streamClient, err := c.getStreamHTTPClientForAccount(account.ID, account.ProxyURL)
	if err != nil {
		return nil, err
	}
	resp, err := streamClient.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
		uerr := &upstreamHTTPError{
			Operation:  "download clip audio",
			StatusCode: resp.StatusCode,
			Body:       string(body),
		}
		if resp.StatusCode == http.StatusTooManyRequests {
			uerr.RetryAfter = parseRateLimitRetryAfter(resp.Header)
		}
		return nil, uerr
	}
	if ct := strings.ToLower(strings.TrimSpace(resp.Header.Get("Content-Type"))); strings.HasPrefix(ct, "text/html") {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		_ = resp.Body.Close()
		return nil, &upstreamHTTPError{
			Operation:  "download clip audio",
			StatusCode: http.StatusBadGateway,
			Body:       "unexpected text/html response: " + truncate(string(body), 200),
		}
	}
	return resp, nil
}

// BatchDownloadClips invokes POST /__api/batch-download-clip and returns the raw
// upstream HTTP response (typically application/zip binary archive). Caller must close Resp.Body.
func (c *FlowMusicClient) BatchDownloadClips(ctx context.Context, account domain.Account, clipIDs []string, format string) (*http.Response, error) {
	if len(clipIDs) == 0 {
		return nil, fmt.Errorf("clip_ids is required")
	}
	format = strings.ToLower(strings.TrimSpace(format))
	switch format {
	case "", "mp3", "wav", "m4a":
	default:
		return nil, fmt.Errorf("unsupported audio format %q (allowed: mp3, wav, m4a)", format)
	}
	body := map[string]any{"clip_ids": clipIDs}
	if format != "" {
		body["format"] = format
	}
	rawBody, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}
	endpoint := c.cfg.FlowMusicBaseURL + "/__api/batch-download-clip"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(rawBody))
	if err != nil {
		return nil, err
	}
	c.applyFlowHeaders(req, &account)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/zip, application/octet-stream, application/json")
	streamClient, err := c.getStreamHTTPClientForAccount(account.ID, account.ProxyURL)
	if err != nil {
		return nil, err
	}
	resp, err := streamClient.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
		uerr := &upstreamHTTPError{
			Operation:  "batch download clips",
			StatusCode: resp.StatusCode,
			Body:       string(errBody),
		}
		if resp.StatusCode == http.StatusTooManyRequests {
			uerr.RetryAfter = parseRateLimitRetryAfter(resp.Header)
		}
		return nil, uerr
	}
	if ct := strings.ToLower(strings.TrimSpace(resp.Header.Get("Content-Type"))); strings.HasPrefix(ct, "text/html") {
		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		_ = resp.Body.Close()
		return nil, &upstreamHTTPError{
			Operation:  "batch download clips",
			StatusCode: http.StatusBadGateway,
			Body:       "unexpected text/html response: " + truncate(string(errBody), 200),
		}
	}
	return resp, nil
}

// UploadAudio uploads an audio file via multipart POST /__api/producer/upload-audio.
func (c *FlowMusicClient) UploadAudio(ctx context.Context, account domain.Account, filename, fileType string, data io.Reader, selectedModel string) (AudioUploadResult, error) {
	if strings.TrimSpace(filename) == "" {
		filename = "upload.mp3"
	}
	if strings.TrimSpace(fileType) == "" {
		fileType = "audio/mpeg"
	}
	var buf bytes.Buffer
	writer := multipart.NewWriter(&buf)
	part, err := writer.CreateFormFile("file", filename)
	if err != nil {
		return AudioUploadResult{}, err
	}
	if _, err := io.Copy(part, data); err != nil {
		return AudioUploadResult{}, err
	}
	_ = writer.WriteField("file_type", fileType)
	_ = writer.WriteField("filename", filename)
	if strings.TrimSpace(selectedModel) != "" {
		_ = writer.WriteField("selected_model", strings.TrimSpace(selectedModel))
	}
	if err := writer.Close(); err != nil {
		return AudioUploadResult{}, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.cfg.FlowMusicBaseURL+"/__api/producer/upload-audio", &buf)
	if err != nil {
		return AudioUploadResult{}, err
	}
	c.applyFlowHeaders(req, &account)
	req.Header.Set("Content-Type", writer.FormDataContentType())
	httpClient, err := c.getHTTPClientForAccount(account.ID, account.ProxyURL)
	if err != nil {
		return AudioUploadResult{}, err
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return AudioUploadResult{}, err
	}
	defer resp.Body.Close()
	respBody, err := io.ReadAll(io.LimitReader(resp.Body, 4*1024*1024))
	if err != nil {
		return AudioUploadResult{}, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		uerr := &upstreamHTTPError{
			Operation:  "upload audio",
			StatusCode: resp.StatusCode,
			Body:       string(respBody),
		}
		if resp.StatusCode == http.StatusTooManyRequests {
			uerr.RetryAfter = parseRateLimitRetryAfter(resp.Header)
		}
		return AudioUploadResult{}, uerr
	}
	var payload map[string]any
	if err := json.Unmarshal(respBody, &payload); err != nil {
		return AudioUploadResult{}, err
	}
	return AudioUploadResult{
		ClipID:      firstNonEmpty(findString(payload, "clip_id"), findString(payload, "id")),
		OperationID: firstNonEmpty(findString(payload, "operation_id"), findString(payload, "op_id")),
		Status:      firstNonEmpty(findString(payload, "status"), "pending"),
		Raw:         payload,
	}, nil
}

// GetUploadCheckStatus polls GET /__api/producer/upload-audio/{clipID}/upload-check-status.
func (c *FlowMusicClient) GetUploadCheckStatus(ctx context.Context, account domain.Account, clipID, operationID string) (AudioUploadResult, error) {
	endpoint := c.cfg.FlowMusicBaseURL + "/__api/producer/upload-audio/" + url.PathEscape(strings.TrimSpace(clipID)) + "/upload-check-status"
	if strings.TrimSpace(operationID) != "" {
		endpoint += "?operation_id=" + url.QueryEscape(strings.TrimSpace(operationID))
	}
	var payload map[string]any
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodGet, endpoint, &account, nil, &payload, nil); err != nil {
		return AudioUploadResult{}, err
	}
	return AudioUploadResult{
		ClipID:         firstNonEmpty(findString(payload, "clip_id"), clipID),
		OperationID:    firstNonEmpty(findString(payload, "operation_id"), operationID),
		Status:         findString(payload, "status"),
		Decision:       findString(payload, "decision"),
		HasVocals:      findBool(payload, "has_vocals"),
		HasCIDMatch:    findBool(payload, "has_cid_match"),
		HasMinorVocals: findBool(payload, "has_minor_vocals"),
		Reason:         findString(payload, "reason"),
		Raw:            payload,
	}, nil
}

// ConfirmAudioUpload invokes POST /__api/producer/upload-audio/{clipID}/confirm.
func (c *FlowMusicClient) ConfirmAudioUpload(ctx context.Context, account domain.Account, clipID, operationID string) (AudioUploadResult, error) {
	endpoint := c.cfg.FlowMusicBaseURL + "/__api/producer/upload-audio/" + url.PathEscape(strings.TrimSpace(clipID)) + "/confirm"
	body := map[string]any{}
	if strings.TrimSpace(operationID) != "" {
		body["operation_id"] = strings.TrimSpace(operationID)
	}
	var payload map[string]any
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodPost, endpoint, &account, body, &payload, nil); err != nil {
		return AudioUploadResult{}, err
	}
	return AudioUploadResult{
		ClipID:      firstNonEmpty(findString(payload, "clip_id"), clipID),
		OperationID: operationID,
		Status:      "uploaded",
		Decision:    "allowed",
		Raw:         payload,
	}, nil
}

// RemoveVocals invokes POST /__api/producer/upload-audio/{clipID}/remove-vocals.
func (c *FlowMusicClient) RemoveVocals(ctx context.Context, account domain.Account, clipID string, opts map[string]any) (map[string]any, error) {
	clipID = strings.TrimSpace(clipID)
	if clipID == "" {
		return nil, fmt.Errorf("clip_id is required")
	}
	if opts == nil {
		opts = map[string]any{}
	}
	var payload map[string]any
	endpoint := c.cfg.FlowMusicBaseURL + "/__api/producer/upload-audio/" + url.PathEscape(clipID) + "/remove-vocals"
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodPost, endpoint, &account, opts, &payload, nil); err != nil {
		return nil, err
	}
	return payload, nil
}

// GetClipTranscriptionStatus queries GET /__api/v2/clip/{clipID}/transcription-status.
func (c *FlowMusicClient) GetClipTranscriptionStatus(ctx context.Context, account domain.Account, clipID string) (map[string]any, error) {
	clipID = strings.TrimSpace(clipID)
	if clipID == "" {
		return nil, fmt.Errorf("clip_id is required")
	}
	var payload map[string]any
	endpoint := c.cfg.FlowMusicBaseURL + "/__api/v2/clip/" + url.PathEscape(clipID) + "/transcription-status"
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodGet, endpoint, &account, nil, &payload, nil); err != nil {
		return nil, err
	}
	return payload, nil
}

// GenerateCoverImage invokes POST /__api/generate/image.
func (c *FlowMusicClient) GenerateCoverImage(ctx context.Context, account domain.Account, prompt, imgType string) (CoverImageResult, error) {
	prompt = strings.TrimSpace(prompt)
	if prompt == "" {
		return CoverImageResult{}, fmt.Errorf("prompt is required")
	}
	if strings.TrimSpace(imgType) == "" {
		imgType = "clip"
	}
	var payload map[string]any
	body := map[string]any{
		"prompt": prompt,
		"type":   imgType,
	}
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodPost, c.cfg.FlowMusicBaseURL+"/__api/generate/image", &account, body, &payload, nil); err != nil {
		return CoverImageResult{}, err
	}
	imageID := firstNonEmpty(findString(payload, "image_id"), findString(payload, "id"))
	imgURL := firstNonEmpty(findString(payload, "image_url"), findString(payload, "url"), findString(payload, "src"), findString(payload, "asset_url"))
	if imgURL == "" && imageID != "" {
		imgURL = "https://media.flowmusic.app/assets/" + url.PathEscape(imageID) + ".jpg"
	}
	return CoverImageResult{
		ImageID:     imageID,
		ImageURL:    imgURL,
		OriginalURL: imgURL,
	}, nil
}

// GenerateVideo invokes POST /__api/video/generate (Veo 3.1 Fast).
func (c *FlowMusicClient) GenerateVideo(ctx context.Context, account domain.Account, imageID, prompt string) (string, error) {
	body := map[string]any{
		"prompt": strings.TrimSpace(prompt),
	}
	if strings.TrimSpace(imageID) != "" {
		body["image_id"] = strings.TrimSpace(imageID)
	}
	var payload map[string]any
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodPost, c.cfg.FlowMusicBaseURL+"/__api/video/generate", &account, body, &payload, nil); err != nil {
		return "", err
	}
	jobID := firstNonEmpty(findString(payload, "job_id"), findString(payload, "id"))
	if jobID == "" {
		return "", fmt.Errorf("video/generate response missing job_id")
	}
	return jobID, nil
}

// GetVideoStatus polls GET /__api/video/status/{jobID}.
func (c *FlowMusicClient) GetVideoStatus(ctx context.Context, account domain.Account, jobID string) (VideoJobStatus, error) {
	var payload map[string]any
	endpoint := c.cfg.FlowMusicBaseURL + "/__api/video/status/" + url.PathEscape(strings.TrimSpace(jobID))
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodGet, endpoint, &account, nil, &payload, nil); err != nil {
		return VideoJobStatus{}, err
	}
	return VideoJobStatus{
		JobID:     jobID,
		Status:    findString(payload, "status"),
		Progress:  findValue(payload, "progress"),
		VideoID:   findString(payload, "video_id"),
		VideoURL:  firstNonEmpty(findString(payload, "video_url"), findString(payload, "url")),
		ImageURL:  findString(payload, "image_url"),
		StartedAt: findString(payload, "started_at"),
		Raw:       payload,
	}, nil
}

// DownloadClipVideo invokes POST /__api/video/clip to render a clip's music video.
func (c *FlowMusicClient) DownloadClipVideo(ctx context.Context, account domain.Account, clipID string, opts map[string]any) (VideoJobStatus, error) {
	clipID = strings.TrimSpace(clipID)
	if clipID == "" {
		return VideoJobStatus{}, fmt.Errorf("clip_id is required")
	}
	body := map[string]any{"clip_id": clipID}
	for k, v := range opts {
		if k != "clip_id" {
			body[k] = v
		}
	}
	var payload map[string]any
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodPost, c.cfg.FlowMusicBaseURL+"/__api/video/clip", &account, body, &payload, nil); err != nil {
		return VideoJobStatus{}, err
	}
	return VideoJobStatus{
		JobID:    firstNonEmpty(findString(payload, "job_id"), findString(payload, "id")),
		Status:   firstNonEmpty(findString(payload, "status"), "generating"),
		VideoURL: firstNonEmpty(findString(payload, "video_url"), findString(payload, "url")),
		Raw:      payload,
	}, nil
}

// GetClipVideoStatus polls GET /__api/video/clip/{jobID}/status.
func (c *FlowMusicClient) GetClipVideoStatus(ctx context.Context, account domain.Account, jobID string) (VideoJobStatus, error) {
	var payload map[string]any
	endpoint := c.cfg.FlowMusicBaseURL + "/__api/video/clip/" + url.PathEscape(strings.TrimSpace(jobID)) + "/status"
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodGet, endpoint, &account, nil, &payload, nil); err != nil {
		return VideoJobStatus{}, err
	}
	return VideoJobStatus{
		JobID:    jobID,
		Status:   findString(payload, "status"),
		Progress: findValue(payload, "progress"),
		VideoURL: firstNonEmpty(findString(payload, "video_url"), findString(payload, "url")),
		Raw:      payload,
	}, nil
}

// GetMusicVideoStatus queries GET /__api/music-video/{id}/status.
func (c *FlowMusicClient) GetMusicVideoStatus(ctx context.Context, account domain.Account, id string) (map[string]any, error) {
	var payload map[string]any
	endpoint := c.cfg.FlowMusicBaseURL + "/__api/music-video/" + url.PathEscape(strings.TrimSpace(id)) + "/status"
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodGet, endpoint, &account, nil, &payload, nil); err != nil {
		return nil, err
	}
	return payload, nil
}

// GetSocialVideoQuota queries GET /__api/music-video/social-quota.
func (c *FlowMusicClient) GetSocialVideoQuota(ctx context.Context, account domain.Account) (map[string]any, error) {
	var payload map[string]any
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodGet, c.cfg.FlowMusicBaseURL+"/__api/music-video/social-quota", &account, nil, &payload, nil); err != nil {
		return nil, err
	}
	return payload, nil
}

// GetAuthUserClips fetches generated clips from GET /__api/clips/auth-user.
func (c *FlowMusicClient) GetAuthUserClips(ctx context.Context, account domain.Account, limit, offset int, filter string) ([]ClipResult, error) {
	if limit <= 0 || limit > 100 {
		limit = 30
	}
	if offset < 0 {
		offset = 0
	}
	q := url.Values{}
	q.Set("limit", strconv.Itoa(limit))
	q.Set("offset", strconv.Itoa(offset))
	if strings.TrimSpace(filter) != "" {
		q.Set("filter", strings.TrimSpace(filter))
	}
	var payload map[string]any
	endpoint := c.cfg.FlowMusicBaseURL + "/__api/clips/auth-user?" + q.Encode()
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodGet, endpoint, &account, nil, &payload, nil); err != nil {
		return nil, err
	}
	return clipsFromPayload(payload), nil
}

// RefreshBillingSubscription triggers POST /__api/billing/subscription/refresh.
func (c *FlowMusicClient) RefreshBillingSubscription(ctx context.Context, account domain.Account) (map[string]any, error) {
	var payload map[string]any
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodPost, c.cfg.FlowMusicBaseURL+"/__api/billing/subscription/refresh", &account, map[string]any{}, &payload, nil); err != nil {
		return nil, err
	}
	return payload, nil
}

// GetBillingSummary queries GET /__api/billing/summary.
func (c *FlowMusicClient) GetBillingSummary(ctx context.Context, account domain.Account) (map[string]any, error) {
	var payload map[string]any
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodGet, c.cfg.FlowMusicBaseURL+"/__api/billing/summary", &account, nil, &payload, nil); err != nil {
		return nil, err
	}
	return payload, nil
}

// GetUserSafetySettings concurrently fetches watermark and safe-mode settings.
func (c *FlowMusicClient) GetUserSafetySettings(ctx context.Context, account domain.Account) (UserSafetySettings, error) {
	var (
		wmPayload map[string]any
		smPayload map[string]any
		wmErr     error
		smErr     error
	)
	done := make(chan struct{})
	go func() {
		defer close(done)
		wmErr = c.doJSON(ctx, account.ProxyURL, http.MethodGet, c.cfg.FlowMusicBaseURL+"/__api/users/settings/enable-watermark", &account, nil, &wmPayload, nil)
	}()
	smErr = c.doJSON(ctx, account.ProxyURL, http.MethodGet, c.cfg.FlowMusicBaseURL+"/__api/users/settings/safe-mode", &account, nil, &smPayload, nil)
	<-done
	if wmErr != nil && smErr != nil {
		return UserSafetySettings{}, wmErr
	}
	var out UserSafetySettings
	if wmErr == nil && wmPayload != nil {
		v := findBool(wmPayload, "enable_watermark")
		out.EnableWatermark = &v
	}
	if smErr == nil && smPayload != nil {
		v := findBool(smPayload, "safe_mode")
		out.SafeMode = &v
	}
	return out, nil
}

// UpdateUserSafetySettings updates watermark and/or safe-mode settings on FlowMusic.
func (c *FlowMusicClient) UpdateUserSafetySettings(ctx context.Context, account domain.Account, settings UserSafetySettings) (UserSafetySettings, error) {
	if settings.EnableWatermark != nil {
		body := map[string]any{"enable_watermark": *settings.EnableWatermark}
		if err := c.doJSON(ctx, account.ProxyURL, http.MethodPatch, c.cfg.FlowMusicBaseURL+"/__api/users/settings/enable-watermark", &account, body, nil, nil); err != nil {
			return UserSafetySettings{}, err
		}
	}
	if settings.SafeMode != nil {
		body := map[string]any{"safe_mode": *settings.SafeMode}
		if err := c.doJSON(ctx, account.ProxyURL, http.MethodPatch, c.cfg.FlowMusicBaseURL+"/__api/users/settings/safe-mode", &account, body, nil, nil); err != nil {
			return UserSafetySettings{}, err
		}
	}
	return c.GetUserSafetySettings(ctx, account)
}

// UpstreamWebSocketURL resolves the upstream WebSocket URL (wss://wb.flowmusic.app<path>
// in production, or matching the configured base host/scheme for local test servers).
func (c *FlowMusicClient) UpstreamWebSocketURL(wsPath string) string {
	if !strings.HasPrefix(wsPath, "/") {
		wsPath = "/" + wsPath
	}
	parsed, err := url.Parse(strings.TrimSpace(c.cfg.FlowMusicBaseURL))
	if err != nil || parsed.Host == "" {
		return "wss://wb.flowmusic.app" + wsPath
	}
	scheme := "wss"
	if parsed.Scheme == "http" {
		scheme = "ws"
	}
	host := parsed.Host
	if strings.EqualFold(host, "www.flowmusic.app") || strings.EqualFold(host, "flowmusic.app") {
		host = "wb.flowmusic.app"
	}
	return scheme + "://" + host + wsPath
}

// DialUpstreamWebSocket opens a proxy-aware WebSocket connection to FlowMusic's
// realtime backend (/ws/realtime or /ws).
func (c *FlowMusicClient) DialUpstreamWebSocket(ctx context.Context, account domain.Account, wsPath string) (*websocket.Conn, error) {
	parsedProxy, err := ParseAndValidateProxyURL(account.ProxyURL, c.cfg.StrictProxy)
	if err != nil {
		return nil, err
	}
	dialer := websocket.Dialer{
		HandshakeTimeout: 20 * time.Second,
		TLSClientConfig:  &tls.Config{InsecureSkipVerify: c.cfg.TLSInsecureSkipVerify},
	}
	if parsedProxy != nil {
		dialer.Proxy = http.ProxyURL(parsedProxy)
	} else if !c.cfg.StrictProxy {
		dialer.Proxy = http.ProxyFromEnvironment
	}
	headers := http.Header{}
	headers.Set("Origin", c.cfg.FlowMusicBaseURL)
	headers.Set("User-Agent", defaultChromeUserAgent)
	if bearer := c.ResolveAccountBearer(account); bearer != "" {
		headers.Set("Authorization", "Bearer "+bearer)
	}
	conn, _, err := dialer.DialContext(ctx, c.UpstreamWebSocketURL(wsPath), headers)
	if err != nil {
		return nil, err
	}
	return conn, nil
}

// UpdateClip updates a clip's title and/or privacy ("public" | "unlisted" | "private") via PATCH /__api/clips/{clipID}.
func (c *FlowMusicClient) UpdateClip(ctx context.Context, account domain.Account, clipID, title, privacy string) (map[string]any, error) {
	clipID = strings.TrimSpace(clipID)
	if clipID == "" {
		return nil, fmt.Errorf("%w: clip_id is required", ErrInvalidInput)
	}
	body := map[string]any{}
	if strings.TrimSpace(title) != "" {
		body["title"] = strings.TrimSpace(title)
	}
	if strings.TrimSpace(privacy) != "" {
		p := strings.ToLower(strings.TrimSpace(privacy))
		switch p {
		case "public", "unlisted", "private":
			body["privacy"] = p
		default:
			return nil, fmt.Errorf("%w: unsupported privacy %q (allowed: public, unlisted, private)", ErrInvalidInput, privacy)
		}
	}
	if len(body) == 0 {
		return nil, fmt.Errorf("%w: at least one of title or privacy is required", ErrInvalidInput)
	}
	var payload map[string]any
	endpoint := c.cfg.FlowMusicBaseURL + "/__api/clips/" + url.PathEscape(clipID)
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodPatch, endpoint, &account, body, &payload, nil); err != nil {
		return nil, err
	}
	return payload, nil
}

// DeleteClips permanently deletes one or more clips via POST /__api/clips/delete.
func (c *FlowMusicClient) DeleteClips(ctx context.Context, account domain.Account, clipIDs []string) (map[string]any, error) {
	cleaned := uniqueStrings(clipIDs)
	if len(cleaned) == 0 {
		return nil, fmt.Errorf("%w: clip_ids is required", ErrInvalidInput)
	}
	var payload map[string]any
	endpoint := c.cfg.FlowMusicBaseURL + "/__api/clips/delete"
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodPost, endpoint, &account, map[string]any{"clip_ids": cleaned}, &payload, nil); err != nil {
		return nil, err
	}
	if payload == nil {
		payload = map[string]any{"deleted": cleaned}
	}
	return payload, nil
}

// SetClipFavorite toggles favorite status via POST /__api/v2/generations/favorite.
func (c *FlowMusicClient) SetClipFavorite(ctx context.Context, account domain.Account, clipID string, isFavorite bool) (map[string]any, error) {
	clipID = strings.TrimSpace(clipID)
	if clipID == "" {
		return nil, fmt.Errorf("%w: clip_id is required", ErrInvalidInput)
	}
	var payload map[string]any
	endpoint := c.cfg.FlowMusicBaseURL + "/__api/v2/generations/favorite"
	body := map[string]any{"clip_id": clipID, "is_favorite": isFavorite}
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodPost, endpoint, &account, body, &payload, nil); err != nil {
		return nil, err
	}
	if payload == nil {
		payload = map[string]any{"clip_id": clipID, "is_favorite": isFavorite}
	}
	return payload, nil
}

// GetFavoriteClips lists favorited clips via GET /__api/clips/favorites.
func (c *FlowMusicClient) GetFavoriteClips(ctx context.Context, account domain.Account, limit int) ([]ClipResult, error) {
	if limit <= 0 || limit > 100 {
		limit = 50
	}
	var payload map[string]any
	endpoint := c.cfg.FlowMusicBaseURL + "/__api/clips/favorites?limit=" + strconv.Itoa(limit)
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodGet, endpoint, &account, nil, &payload, nil); err != nil {
		return nil, err
	}
	return clipsFromPayload(payload), nil
}

// GetClipLineage fetches the ancestry/derivation graph of a clip via GET /__api/mono/clips/{clipID}/lineage.
func (c *FlowMusicClient) GetClipLineage(ctx context.Context, account domain.Account, clipID string) (any, error) {
	clipID = strings.TrimSpace(clipID)
	if clipID == "" {
		return nil, fmt.Errorf("%w: clip_id is required", ErrInvalidInput)
	}
	var payload any
	endpoint := c.cfg.FlowMusicBaseURL + "/__api/mono/clips/" + url.PathEscape(clipID) + "/lineage"
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodGet, endpoint, &account, nil, &payload, nil); err != nil {
		return nil, err
	}
	return payload, nil
}

// GetClipVersions fetches sibling/version clips via GET /__api/mono/clips/{clipID}/versions.
func (c *FlowMusicClient) GetClipVersions(ctx context.Context, account domain.Account, clipID string) (any, error) {
	clipID = strings.TrimSpace(clipID)
	if clipID == "" {
		return nil, fmt.Errorf("%w: clip_id is required", ErrInvalidInput)
	}
	var payload any
	endpoint := c.cfg.FlowMusicBaseURL + "/__api/mono/clips/" + url.PathEscape(clipID) + "/versions"
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodGet, endpoint, &account, nil, &payload, nil); err != nil {
		return nil, err
	}
	return payload, nil
}

// SearchLibrary queries POST /__api/search/{kind} where kind is clips, playlists, or users.
func (c *FlowMusicClient) SearchLibrary(ctx context.Context, account domain.Account, kind, query string, limit int) (any, error) {
	kind = strings.ToLower(strings.TrimSpace(kind))
	if kind == "" {
		kind = "clips"
	}
	switch kind {
	case "clips", "playlists", "users":
	default:
		return nil, fmt.Errorf("%w: unsupported search kind %q (allowed: clips, playlists, users)", ErrInvalidInput, kind)
	}
	query = strings.TrimSpace(query)
	if query == "" {
		return nil, fmt.Errorf("%w: query is required", ErrInvalidInput)
	}
	if limit <= 0 || limit > 100 {
		limit = 20
	}
	var payload any
	endpoint := c.cfg.FlowMusicBaseURL + "/__api/search/" + kind
	body := map[string]any{"query": query, "limit": limit}
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodPost, endpoint, &account, body, &payload, nil); err != nil {
		return nil, err
	}
	return payload, nil
}

// ListConversations queries GET /__api/conversations?limit=...&offset=...
func (c *FlowMusicClient) ListConversations(ctx context.Context, account domain.Account, limit, offset int) (any, error) {
	if limit <= 0 || limit > 100 {
		limit = 50
	}
	if offset < 0 {
		offset = 0
	}
	var payload any
	endpoint := fmt.Sprintf("%s/__api/conversations?limit=%d&offset=%d", c.cfg.FlowMusicBaseURL, limit, offset)
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodGet, endpoint, &account, nil, &payload, nil); err != nil {
		return nil, err
	}
	return payload, nil
}

// GetConversation queries GET /__api/conversations/{conversationID}.
func (c *FlowMusicClient) GetConversation(ctx context.Context, account domain.Account, conversationID string) (any, error) {
	conversationID = strings.TrimSpace(conversationID)
	if conversationID == "" {
		return nil, fmt.Errorf("%w: conversation_id is required", ErrInvalidInput)
	}
	var payload any
	endpoint := c.cfg.FlowMusicBaseURL + "/__api/conversations/" + url.PathEscape(conversationID)
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodGet, endpoint, &account, nil, &payload, nil); err != nil {
		return nil, err
	}
	return payload, nil
}

// DeleteConversation deletes a conversation via DELETE /__api/conversations/{conversationID}.
func (c *FlowMusicClient) DeleteConversation(ctx context.Context, account domain.Account, conversationID string) (any, error) {
	conversationID = strings.TrimSpace(conversationID)
	if conversationID == "" {
		return nil, fmt.Errorf("%w: conversation_id is required", ErrInvalidInput)
	}
	var payload any
	endpoint := c.cfg.FlowMusicBaseURL + "/__api/conversations/" + url.PathEscape(conversationID)
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodDelete, endpoint, &account, map[string]any{}, &payload, nil); err != nil {
		return nil, err
	}
	if payload == nil {
		payload = map[string]any{"deleted": conversationID}
	}
	return payload, nil
}

// GetConversationRunningJob queries GET /__api/conversations/{conversationID}/running-job.
func (c *FlowMusicClient) GetConversationRunningJob(ctx context.Context, account domain.Account, conversationID string) (map[string]any, error) {
	conversationID = strings.TrimSpace(conversationID)
	if conversationID == "" {
		return nil, fmt.Errorf("%w: conversation_id is required", ErrInvalidInput)
	}
	var payload map[string]any
	endpoint := c.cfg.FlowMusicBaseURL + "/__api/conversations/" + url.PathEscape(conversationID) + "/running-job"
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodGet, endpoint, &account, nil, &payload, nil); err != nil {
		return nil, err
	}
	return payload, nil
}

func findBool(value any, key string) bool {
	if raw := findValue(value, key); raw != nil {
		switch v := raw.(type) {
		case bool:
			return v
		case string:
			return strings.EqualFold(strings.TrimSpace(v), "true")
		case float64:
			return v != 0
		}
	}
	return false
}
