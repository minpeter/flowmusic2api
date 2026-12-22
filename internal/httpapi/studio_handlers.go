package httpapi

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	svc "flowmusic2api/internal/service"
	"flowmusic2api/internal/store"

	"github.com/go-chi/chi/v5"
)

var validClipIDPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)

func validateClipID(clipID string) error {
	trimmed := strings.TrimSpace(clipID)
	if !validClipIDPattern.MatchString(trimmed) || strings.Contains(trimmed, "..") {
		return fmt.Errorf("invalid clip_id format")
	}
	return nil
}

// writeStudioError maps typed validation/budget/not-found and upstream 4xx errors
// to accurate HTTP status codes instead of collapsing everything to 502 Bad Gateway.
func writeStudioError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, svc.ErrInvalidInput), svc.IsModerationForbidden(err):
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	case errors.Is(err, svc.ErrCreditBudgetExceeded):
		writeOpenAIError(w, http.StatusPaymentRequired, err)
		return
	case errors.Is(err, store.ErrNotFound):
		writeOpenAIError(w, http.StatusNotFound, err)
		return
	}
	if code, ok := svc.UpstreamStatusCode(err); ok {
		switch code {
		case http.StatusBadRequest, http.StatusPaymentRequired, http.StatusNotFound, http.StatusUnprocessableEntity, http.StatusTooManyRequests:
			writeOpenAIError(w, code, err)
			return
		}
	}
	writeOpenAIError(w, http.StatusBadGateway, err)
}

func writeDryRunEstimate(w http.ResponseWriter, model, mode, protocol, editMode string, maxCredits *int) {
	est := svc.EstimateMusicCredits(model, editMode)
	within := svc.CheckCreditBudget(est, maxCredits) == nil
	mode = strings.TrimSpace(mode)
	if mode == "" {
		mode = "auto"
	}
	protocol = strings.TrimSpace(protocol)
	if protocol == "" {
		protocol = "classic"
	}
	status := http.StatusOK
	if !within {
		status = http.StatusPaymentRequired
	}
	writeJSON(w, status, svc.DryRunEstimate{
		DryRun:           true,
		Model:            model,
		Mode:             mode,
		Protocol:         protocol,
		EditMode:         strings.TrimSpace(editMode),
		EstimatedCredits: est,
		MaxCredits:       maxCredits,
		WithinBudget:     within,
	})
}

func (s *Server) handleStudioGenerate(w http.ResponseWriter, r *http.Request) {
	var req struct {
		svc.StudioGenerateRequest
		Stream bool `json:"stream"`
	}
	if err := readJSON(r, &req); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	model, err := normalizeGenerationModel(req.Model)
	if err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	req.Model = model
	if strings.TrimSpace(req.Prompt) == "" && strings.TrimSpace(req.Lyrics) == "" && strings.TrimSpace(req.SongPlanID) == "" && len(req.ReferenceClipIDs) == 0 {
		writeOpenAIError(w, http.StatusBadRequest, fmt.Errorf("prompt, lyrics, song_plan_id, or reference_clip_ids is required"))
		return
	}
	if req.DryRun {
		writeDryRunEstimate(w, req.Model, req.Mode, req.Protocol, "", req.MaxCredits)
		return
	}
	if req.Stream {
		if err := svc.CheckCreditBudget(svc.EstimateMusicCredits(req.Model, ""), req.MaxCredits); err != nil {
			writeStudioError(w, err)
			return
		}
		s.streamStudioOperation(r, w, func(onProgress svc.ProgressFunc) (svc.GenerationOutput, error) {
			return s.studio.GenerateMusic(r.Context(), req.StudioGenerateRequest, onProgress)
		})
		return
	}
	out, err := s.studio.GenerateMusic(r.Context(), req.StudioGenerateRequest, nil)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"created":         time.Now().Unix(),
		"model":           model,
		"conversation_id": out.ConversationID,
		"data":            audioGenerationData(out),
		"clips":           audioGenerationData(out),
		"flowmusic":       out,
	})
}

func (s *Server) handleStudioWriteSongPlan(w http.ResponseWriter, r *http.Request) {
	var req svc.StudioSongPlanRequest
	if err := readJSON(r, &req); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	if req.Model != "" {
		model, err := normalizeGenerationModel(req.Model)
		if err != nil {
			writeOpenAIError(w, http.StatusBadRequest, err)
			return
		}
		req.Model = model
	}
	for _, cid := range req.ReferenceClipIDs {
		if err := validateClipID(cid); err != nil {
			writeOpenAIError(w, http.StatusBadRequest, fmt.Errorf("reference_clip_ids: %w", err))
			return
		}
	}
	res, err := s.studio.WriteSongPlan(r.Context(), req)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"success":         true,
		"song_plan_id":    res.SongPlanID,
		"conversation_id": res.ConversationID,
		"model":           res.Model,
		"title":           res.Title,
		"lyrics":          res.Lyrics,
		"sound_prompt":    res.SoundPrompt,
		"focus":           res.Focus,
		"data":            res,
	})
}

func (s *Server) handleStudioConvertClipFormat(w http.ResponseWriter, r *http.Request) {
	clipID := strings.TrimSpace(chi.URLParam(r, "clipID"))
	if err := validateClipID(clipID); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	var req struct {
		Format string `json:"format"`
		Title  string `json:"title,omitempty"`
	}
	if err := readJSON(r, &req); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	out, err := s.studio.ConvertClipFormat(r.Context(), clipID, req.Format, req.Title)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"created":         time.Now().Unix(),
		"conversation_id": out.ConversationID,
		"data":            audioGenerationData(out),
		"clips":           audioGenerationData(out),
		"flowmusic":       out,
	})
}

func (s *Server) handleStudioEdit(w http.ResponseWriter, r *http.Request) {
	var req struct {
		svc.StudioEditRequest
		Stream bool `json:"stream"`
	}
	if err := readJSON(r, &req); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	if strings.TrimSpace(req.ReferenceClipID) == "" && len(req.ReferenceClipIDs) == 0 {
		writeOpenAIError(w, http.StatusBadRequest, fmt.Errorf("reference_clip_id or reference_clip_ids is required"))
		return
	}
	if strings.TrimSpace(req.ReferenceClipID) != "" {
		if err := validateClipID(req.ReferenceClipID); err != nil {
			writeOpenAIError(w, http.StatusBadRequest, fmt.Errorf("reference_clip_id: %w", err))
			return
		}
	}
	for _, cid := range req.ReferenceClipIDs {
		if err := validateClipID(cid); err != nil {
			writeOpenAIError(w, http.StatusBadRequest, fmt.Errorf("reference_clip_ids: %w", err))
			return
		}
	}
	if req.Model != "" {
		model, err := normalizeGenerationModel(req.Model)
		if err != nil {
			writeOpenAIError(w, http.StatusBadRequest, err)
			return
		}
		req.Model = model
	}
	if req.DryRun {
		model := req.Model
		if model == "" {
			model = "lyria-4"
		}
		editMode := strings.ToLower(strings.TrimSpace(req.EditMode))
		if editMode == "" {
			editMode = "cover"
		}
		est := svc.EstimateMusicCredits(model, editMode)
		within := svc.CheckCreditBudget(est, req.MaxCredits) == nil
		proto := strings.TrimSpace(req.Protocol)
		if proto == "" {
			proto = "classic"
		}
		status := http.StatusOK
		if !within {
			status = http.StatusPaymentRequired
		}
		writeJSON(w, status, svc.DryRunEstimate{
			DryRun:           true,
			Model:            model,
			Mode:             "direct",
			Protocol:         proto,
			EditMode:         editMode,
			EstimatedCredits: est,
			MaxCredits:       req.MaxCredits,
			WithinBudget:     within,
		})
		return
	}
	if req.Stream {
		model := req.Model
		if model == "" {
			model = "lyria-4"
		}
		if err := svc.CheckCreditBudget(svc.EstimateMusicCredits(model, req.EditMode), req.MaxCredits); err != nil {
			writeStudioError(w, err)
			return
		}
		s.streamStudioOperation(r, w, func(onProgress svc.ProgressFunc) (svc.GenerationOutput, error) {
			return s.studio.EditMusic(r.Context(), req.StudioEditRequest, onProgress)
		})
		return
	}
	out, err := s.studio.EditMusic(r.Context(), req.StudioEditRequest, nil)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"created":         time.Now().Unix(),
		"conversation_id": out.ConversationID,
		"data":            audioGenerationData(out),
		"clips":           audioGenerationData(out),
		"flowmusic":       out,
	})
}

func (s *Server) streamStudioOperation(r *http.Request, w http.ResponseWriter, run func(onProgress svc.ProgressFunc) (svc.GenerationOutput, error)) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no")
	var mu sync.Mutex
	bw := bufio.NewWriter(w)
	flusher, _ := w.(http.Flusher)
	flushLocked := func() {
		_ = bw.Flush()
		if flusher != nil {
			flusher.Flush()
		}
	}
	writePing := func() {
		mu.Lock()
		_, _ = bw.WriteString(": ping\n\n")
		flushLocked()
		mu.Unlock()
	}
	send := func(event string, payload any) {
		raw, err := json.Marshal(payload)
		if err != nil {
			return
		}
		mu.Lock()
		_, _ = bw.WriteString("event: " + event + "\ndata: ")
		_, _ = bw.Write(raw)
		_, _ = bw.WriteString("\n\n")
		flushLocked()
		mu.Unlock()
	}

	interval := sseKeepaliveInterval
	if interval <= 0 {
		interval = 15 * time.Second
	}
	// Flush an initial SSE keepalive frame immediately so reverse proxies / gateways
	// observe response headers right away and commit the stream before generation starts.
	writePing()
	keepaliveDone := make(chan struct{})
	keepaliveStopped := make(chan struct{})
	go func() {
		defer close(keepaliveStopped)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-keepaliveDone:
				return
			case <-r.Context().Done():
				return
			case <-ticker.C:
				writePing()
			}
		}
	}()
	stopKeepalive := func() {
		close(keepaliveDone)
		<-keepaliveStopped
	}

	out, err := run(func(p svc.GenerationProgress) {
		send("progress", map[string]any{
			"stage":    p.Stage,
			"message":  p.Message,
			"progress": p.Progress,
		})
	})
	stopKeepalive()
	if err != nil {
		send("error", map[string]any{"error": err.Error()})
		mu.Lock()
		_, _ = bw.WriteString("data: [DONE]\n\n")
		flushLocked()
		mu.Unlock()
		return
	}
	send("result", map[string]any{
		"created":   time.Now().Unix(),
		"data":      audioGenerationData(out),
		"clips":     audioGenerationData(out),
		"flowmusic": out,
		"markdown":  renderGenerationMarkdown(out),
	})
	mu.Lock()
	_, _ = bw.WriteString("data: [DONE]\n\n")
	flushLocked()
	mu.Unlock()
}

func (s *Server) handleStudioSplitStems(w http.ResponseWriter, r *http.Request) {
	clipID := strings.TrimSpace(chi.URLParam(r, "clipID"))
	includeBase64 := strings.EqualFold(r.URL.Query().Get("include_base64"), "true") || r.URL.Query().Get("include_base64") == "1"
	if clipID == "" && r.Method == http.MethodPost {
		var req struct {
			ClipID        string `json:"clip_id"`
			IncludeBase64 bool   `json:"include_base64"`
		}
		if err := readJSON(r, &req); err != nil {
			writeOpenAIError(w, http.StatusBadRequest, err)
			return
		}
		clipID = strings.TrimSpace(req.ClipID)
		includeBase64 = includeBase64 || req.IncludeBase64
	}
	if clipID == "" {
		writeOpenAIError(w, http.StatusBadRequest, fmt.Errorf("clip_id is required"))
		return
	}
	stems, err := s.studio.SplitStems(r.Context(), clipID, includeBase64)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"success": true,
		"clip_id": clipID,
		"stems":   stems,
	})
}

func (s *Server) handleStudioDownloadAudio(w http.ResponseWriter, r *http.Request) {
	clipID := strings.TrimSpace(chi.URLParam(r, "clipID"))
	if err := validateClipID(clipID); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	format := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("format")))
	if format == "" {
		format = "mp3"
	}
	switch format {
	case "mp3", "wav", "m4a":
	default:
		writeOpenAIError(w, http.StatusBadRequest, fmt.Errorf("unsupported audio format %q (allowed: mp3, wav, m4a)", format))
		return
	}
	resp, cleanup, err := s.studio.DownloadClipAudio(r.Context(), clipID, format)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	defer cleanup()
	ct := resp.Header.Get("Content-Type")
	if ct == "" {
		switch format {
		case "wav":
			ct = "audio/wav"
		case "m4a":
			ct = "audio/mp4"
		default:
			ct = "audio/mpeg"
		}
	}
	w.Header().Set("Content-Type", ct)
	if cl := resp.Header.Get("Content-Length"); cl != "" {
		w.Header().Set("Content-Length", cl)
	}
	if disp := mime.FormatMediaType("attachment", map[string]string{"filename": clipID + "." + format}); disp != "" {
		w.Header().Set("Content-Disposition", disp)
	}
	w.WriteHeader(http.StatusOK)
	_, _ = io.Copy(w, resp.Body)
}

func (s *Server) handleStudioBatchDownload(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ClipIDs []string `json:"clip_ids"`
		Format  string   `json:"format"`
	}
	if err := readJSON(r, &req); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	if len(req.ClipIDs) == 0 {
		writeOpenAIError(w, http.StatusBadRequest, fmt.Errorf("clip_ids is required"))
		return
	}
	for _, cid := range req.ClipIDs {
		if err := validateClipID(cid); err != nil {
			writeOpenAIError(w, http.StatusBadRequest, err)
			return
		}
	}
	format := strings.ToLower(strings.TrimSpace(req.Format))
	switch format {
	case "", "mp3", "wav", "m4a":
	default:
		writeOpenAIError(w, http.StatusBadRequest, fmt.Errorf("unsupported audio format %q (allowed: mp3, wav, m4a)", format))
		return
	}
	resp, cleanup, err := s.studio.BatchDownloadClips(r.Context(), req.ClipIDs, format)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	defer cleanup()
	ct := resp.Header.Get("Content-Type")
	if ct == "" {
		ct = "application/zip"
	}
	w.Header().Set("Content-Type", ct)
	if cl := resp.Header.Get("Content-Length"); cl != "" {
		w.Header().Set("Content-Length", cl)
	}
	if !strings.Contains(strings.ToLower(ct), "application/json") {
		if disp := resp.Header.Get("Content-Disposition"); disp != "" {
			w.Header().Set("Content-Disposition", disp)
		} else {
			w.Header().Set("Content-Disposition", `attachment; filename="clips.zip"`)
		}
	}
	w.WriteHeader(http.StatusOK)
	_, _ = io.Copy(w, resp.Body)
}

func (s *Server) handleStudioUploadAudio(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, svc.UploadAudioLimitBytes+(2<<20))
	if err := r.ParseMultipartForm(32 << 20); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, fmt.Errorf("multipart form required: %w", err))
		return
	}
	defer func() {
		if r.MultipartForm != nil {
			_ = r.MultipartForm.RemoveAll()
		}
	}()
	file, header, err := r.FormFile("file")
	if err != nil {
		writeOpenAIError(w, http.StatusBadRequest, fmt.Errorf("file field is required: %w", err))
		return
	}
	defer file.Close()
	data, err := svc.ReadUploadBytes(file)
	if err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	fileType := strings.TrimSpace(header.Header.Get("Content-Type"))
	if fileType == "" || fileType == "application/octet-stream" {
		fileType = http.DetectContentType(data)
	}
	model := strings.TrimSpace(r.FormValue("model"))
	if model == "" {
		model = "lyria-4"
	}
	res, err := s.studio.UploadAudioAndConfirm(r.Context(), header.Filename, fileType, data, model)
	if err != nil {
		writeOpenAIError(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"success": true,
		"upload":  res,
		"clip_id": res.ClipID,
	})
}

func (s *Server) handleStudioRemoveVocals(w http.ResponseWriter, r *http.Request) {
	clipID := strings.TrimSpace(chi.URLParam(r, "clipID"))
	if err := validateClipID(clipID); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	var opts map[string]any
	if r.Body != nil && r.ContentLength != 0 {
		_ = readJSON(r, &opts)
	}
	res, err := s.studio.RemoveVocals(r.Context(), clipID, opts)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "clip_id": clipID, "data": res})
}

func (s *Server) handleStudioClipTranscription(w http.ResponseWriter, r *http.Request) {
	clipID := strings.TrimSpace(chi.URLParam(r, "clipID"))
	if err := validateClipID(clipID); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	res, err := s.studio.GetClipTranscription(r.Context(), clipID)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "clip_id": clipID, "data": res})
}

func (s *Server) handleStudioGenerateCover(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Prompt      string   `json:"prompt"`
		AspectRatio string   `json:"aspect_ratio,omitempty"`
		ImageURLs   []string `json:"image_urls,omitempty"`
	}
	if err := readJSON(r, &req); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	res, err := s.studio.GenerateCoverImageAdvanced(r.Context(), req.Prompt, req.AspectRatio, req.ImageURLs)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"created":  time.Now().Unix(),
		"image_id": res.ImageID,
		"url":      res.ImageURL,
		"data": []map[string]any{
			{
				"image_id":     res.ImageID,
				"url":          res.ImageURL,
				"original_url": res.OriginalURL,
			},
		},
	})
}

func (s *Server) handleStudioGenerateVideo(w http.ResponseWriter, r *http.Request) {
	var req svc.StudioVideoRequest
	if err := readJSON(r, &req); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	if strings.TrimSpace(req.Prompt) == "" && strings.TrimSpace(req.ImageID) == "" {
		writeOpenAIError(w, http.StatusBadRequest, fmt.Errorf("prompt or image_id is required"))
		return
	}
	res, err := s.studio.GenerateVideo(r.Context(), req)
	if err != nil {
		writeOpenAIError(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "video": res})
}

func (s *Server) handleStudioGenerateClipVideo(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ClipID string         `json:"clip_id"`
		Preset string         `json:"preset,omitempty"`
		Wait   bool           `json:"wait"`
		Opts   map[string]any `json:"options,omitempty"`
	}
	if err := readJSON(r, &req); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	if strings.TrimSpace(req.ClipID) == "" {
		writeOpenAIError(w, http.StatusBadRequest, fmt.Errorf("clip_id is required"))
		return
	}
	opts := map[string]any{}
	for k, v := range req.Opts {
		opts[k] = v
	}
	if strings.TrimSpace(req.Preset) != "" {
		opts["preset"] = strings.TrimSpace(req.Preset)
	}
	res, err := s.studio.GenerateClipVideo(r.Context(), req.ClipID, opts, req.Wait)
	if err != nil {
		writeOpenAIError(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "video": res})
}

func (s *Server) handleStudioVideoStatus(w http.ResponseWriter, r *http.Request) {
	jobID := strings.TrimSpace(chi.URLParam(r, "jobID"))
	res, err := s.studio.GetVideoStatus(r.Context(), jobID)
	if err != nil {
		writeOpenAIError(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "video": res})
}

func (s *Server) handleStudioMusicVideoStatus(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(chi.URLParam(r, "videoID"))
	res, err := s.studio.GetMusicVideoStatus(r.Context(), id)
	if err != nil {
		writeOpenAIError(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "data": res})
}

func (s *Server) handleStudioSocialVideoQuota(w http.ResponseWriter, r *http.Request) {
	res, err := s.studio.GetSocialVideoQuota(r.Context())
	if err != nil {
		writeOpenAIError(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "quota": res})
}

func (s *Server) handleStudioUpstreamModels(w http.ResponseWriter, r *http.Request) {
	force := r.URL.Query().Get("refresh") == "1" || strings.EqualFold(r.URL.Query().Get("refresh"), "true")
	models, err := s.studio.GetUpstreamModelsCached(r.Context(), force)
	if err != nil {
		writeOpenAIError(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"success": true,
		"models":  models,
	})
}

func (s *Server) handleStudioListClips(w http.ResponseWriter, r *http.Request) {
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	offset, _ := strconv.Atoi(r.URL.Query().Get("offset"))
	filter := strings.TrimSpace(r.URL.Query().Get("filter"))
	clips, err := s.studio.ListAccountClips(r.Context(), limit, offset, filter)
	if err != nil {
		writeOpenAIError(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "clips": clips})
}

func (s *Server) handleStudioGetClip(w http.ResponseWriter, r *http.Request) {
	clipID := strings.TrimSpace(chi.URLParam(r, "clipID"))
	if err := validateClipID(clipID); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	clip, err := s.studio.GetClipByID(r.Context(), clipID)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "clip": clip})
}

func (s *Server) handleStudioUpdateClip(w http.ResponseWriter, r *http.Request) {
	clipID := strings.TrimSpace(chi.URLParam(r, "clipID"))
	if err := validateClipID(clipID); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	var req struct {
		Title   string `json:"title"`
		Privacy string `json:"privacy"`
	}
	if err := readJSON(r, &req); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	res, err := s.studio.UpdateClip(r.Context(), clipID, req.Title, req.Privacy)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "clip_id": clipID, "data": res})
}

func (s *Server) handleStudioDeleteClip(w http.ResponseWriter, r *http.Request) {
	clipID := strings.TrimSpace(chi.URLParam(r, "clipID"))
	if err := validateClipID(clipID); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	res, err := s.studio.DeleteClips(r.Context(), []string{clipID})
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "deleted": []string{clipID}, "data": res})
}

func (s *Server) handleStudioBatchDeleteClips(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ClipIDs []string `json:"clip_ids"`
	}
	if err := readJSON(r, &req); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	if len(req.ClipIDs) == 0 {
		writeOpenAIError(w, http.StatusBadRequest, fmt.Errorf("clip_ids is required"))
		return
	}
	for _, cid := range req.ClipIDs {
		if err := validateClipID(cid); err != nil {
			writeOpenAIError(w, http.StatusBadRequest, err)
			return
		}
	}
	res, err := s.studio.DeleteClips(r.Context(), req.ClipIDs)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "deleted": req.ClipIDs, "data": res})
}

func (s *Server) handleStudioTrimClip(w http.ResponseWriter, r *http.Request) {
	clipID := strings.TrimSpace(chi.URLParam(r, "clipID"))
	if err := validateClipID(clipID); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	var req struct {
		StartS *float64 `json:"start_s"`
		EndS   *float64 `json:"end_s"`
		Title  string   `json:"title"`
		Stream bool     `json:"stream"`
	}
	if err := readJSON(r, &req); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	if req.StartS == nil || req.EndS == nil {
		writeOpenAIError(w, http.StatusBadRequest, fmt.Errorf("start_s and end_s are required"))
		return
	}
	if req.Stream {
		s.streamStudioOperation(r, w, func(onProgress svc.ProgressFunc) (svc.GenerationOutput, error) {
			return s.studio.TrimClip(r.Context(), clipID, *req.StartS, *req.EndS, req.Title, onProgress)
		})
		return
	}
	out, err := s.studio.TrimClip(r.Context(), clipID, *req.StartS, *req.EndS, req.Title, nil)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"created":         time.Now().Unix(),
		"conversation_id": out.ConversationID,
		"data":            audioGenerationData(out),
		"clips":           audioGenerationData(out),
		"flowmusic":       out,
	})
}

func (s *Server) handleStudioTempoShiftClip(w http.ResponseWriter, r *http.Request) {
	clipID := strings.TrimSpace(chi.URLParam(r, "clipID"))
	if err := validateClipID(clipID); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	var req struct {
		Speed     *float64 `json:"speed"`
		Semitones *float64 `json:"semitones"`
		Title     string   `json:"title"`
		Stream    bool     `json:"stream"`
	}
	if err := readJSON(r, &req); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	speed := 1.0
	if req.Speed != nil {
		speed = *req.Speed
	}
	semitones := 0.0
	if req.Semitones != nil {
		semitones = *req.Semitones
	}
	if req.Stream {
		s.streamStudioOperation(r, w, func(onProgress svc.ProgressFunc) (svc.GenerationOutput, error) {
			return s.studio.TempoShiftClip(r.Context(), clipID, speed, semitones, req.Title, onProgress)
		})
		return
	}
	out, err := s.studio.TempoShiftClip(r.Context(), clipID, speed, semitones, req.Title, nil)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"created":         time.Now().Unix(),
		"conversation_id": out.ConversationID,
		"data":            audioGenerationData(out),
		"clips":           audioGenerationData(out),
		"flowmusic":       out,
	})
}

func (s *Server) handleStudioFavoriteClip(w http.ResponseWriter, r *http.Request) {
	clipID := strings.TrimSpace(chi.URLParam(r, "clipID"))
	if err := validateClipID(clipID); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	var req struct {
		IsFavorite *bool `json:"is_favorite"`
	}
	if r.Body != nil && r.ContentLength != 0 {
		if err := readJSON(r, &req); err != nil {
			writeOpenAIError(w, http.StatusBadRequest, err)
			return
		}
	}
	isFav := true
	if req.IsFavorite != nil {
		isFav = *req.IsFavorite
	}
	res, err := s.studio.SetClipFavorite(r.Context(), clipID, isFav)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "clip_id": clipID, "is_favorite": isFav, "data": res})
}

func (s *Server) handleStudioListFavoriteClips(w http.ResponseWriter, r *http.Request) {
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	clips, err := s.studio.ListFavoriteClips(r.Context(), limit)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "clips": clips})
}

func (s *Server) handleStudioClipLineage(w http.ResponseWriter, r *http.Request) {
	clipID := strings.TrimSpace(chi.URLParam(r, "clipID"))
	if err := validateClipID(clipID); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	res, err := s.studio.GetClipLineage(r.Context(), clipID)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "clip_id": clipID, "data": res})
}

func (s *Server) handleStudioClipVersions(w http.ResponseWriter, r *http.Request) {
	clipID := strings.TrimSpace(chi.URLParam(r, "clipID"))
	if err := validateClipID(clipID); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	res, err := s.studio.GetClipVersions(r.Context(), clipID)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "clip_id": clipID, "data": res})
}

func (s *Server) handleStudioCaptionClip(w http.ResponseWriter, r *http.Request) {
	clipID := strings.TrimSpace(chi.URLParam(r, "clipID"))
	if err := validateClipID(clipID); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	var req struct {
		Prompt string `json:"prompt"`
	}
	if r.Body != nil && r.ContentLength != 0 {
		if err := readJSON(r, &req); err != nil {
			writeOpenAIError(w, http.StatusBadRequest, err)
			return
		}
	}
	res, err := s.studio.CaptionClip(r.Context(), clipID, req.Prompt)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "clip_id": clipID, "data": res})
}

func (s *Server) handleStudioTranscribeClip(w http.ResponseWriter, r *http.Request) {
	clipID := strings.TrimSpace(chi.URLParam(r, "clipID"))
	if err := validateClipID(clipID); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	res, err := s.studio.TranscribeClip(r.Context(), clipID)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "clip_id": clipID, "data": res})
}

func (s *Server) handleStudioGenerateLyrics(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Prompt string `json:"prompt"`
	}
	if err := readJSON(r, &req); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	res, err := s.studio.GenerateLyrics(r.Context(), req.Prompt)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "data": res})
}

func (s *Server) handleStudioEditLyrics(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Lyrics string `json:"lyrics"`
		Prompt string `json:"prompt"`
	}
	if err := readJSON(r, &req); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	res, err := s.studio.EditLyrics(r.Context(), req.Lyrics, req.Prompt)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "data": res})
}

func (s *Server) handleStudioSearchLibrary(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Kind  string `json:"kind"`
		Query string `json:"query"`
		Limit int    `json:"limit"`
	}
	if err := readJSON(r, &req); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	res, err := s.studio.SearchLibrary(r.Context(), req.Kind, req.Query, req.Limit)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	kind := strings.ToLower(strings.TrimSpace(req.Kind))
	if kind == "" {
		kind = "clips"
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "kind": kind, "query": strings.TrimSpace(req.Query), "results": res})
}

func (s *Server) handleStudioListConversations(w http.ResponseWriter, r *http.Request) {
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	offset, _ := strconv.Atoi(r.URL.Query().Get("offset"))
	res, err := s.studio.ListConversations(r.Context(), limit, offset)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "conversations": res})
}

func (s *Server) handleStudioGetConversation(w http.ResponseWriter, r *http.Request) {
	convID := strings.TrimSpace(chi.URLParam(r, "conversationID"))
	if err := validateClipID(convID); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, fmt.Errorf("invalid conversation_id format"))
		return
	}
	res, err := s.studio.GetConversation(r.Context(), convID)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "conversation_id": convID, "data": res})
}

func (s *Server) handleStudioDeleteConversation(w http.ResponseWriter, r *http.Request) {
	convID := strings.TrimSpace(chi.URLParam(r, "conversationID"))
	if err := validateClipID(convID); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, fmt.Errorf("invalid conversation_id format"))
		return
	}
	res, err := s.studio.DeleteConversation(r.Context(), convID)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "deleted": convID, "data": res})
}

func (s *Server) handleStudioConversationRunningJob(w http.ResponseWriter, r *http.Request) {
	convID := strings.TrimSpace(chi.URLParam(r, "conversationID"))
	if err := validateClipID(convID); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, fmt.Errorf("invalid conversation_id format"))
		return
	}
	res, err := s.studio.GetConversationRunningJob(r.Context(), convID)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "conversation_id": convID, "running_job": res})
}

func (s *Server) handleStudioClipLyricsTimestamps(w http.ResponseWriter, r *http.Request) {
	clipID := strings.TrimSpace(chi.URLParam(r, "clipID"))
	if err := validateClipID(clipID); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	res, err := s.studio.GetClipLyricsTimestamps(r.Context(), clipID)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "clip_id": clipID, "data": res})
}

func (s *Server) handleStudioGetAccountSettings(w http.ResponseWriter, r *http.Request) {
	settings, err := s.studio.GetAccountSettings(r.Context())
	if err != nil {
		writeOpenAIError(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "settings": settings})
}

func (s *Server) handleStudioUpdateAccountSettings(w http.ResponseWriter, r *http.Request) {
	var req svc.UserSafetySettings
	if err := readJSON(r, &req); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	settings, err := s.studio.UpdateAccountSettings(r.Context(), req)
	if err != nil {
		writeOpenAIError(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "settings": settings})
}

func (s *Server) handleAdminRefreshSubscription(w http.ResponseWriter, r *http.Request) {
	id, err := routeID(r, "tokenID")
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	res, err := s.studio.RefreshAccountSubscription(r.Context(), id)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "detail": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "subscription": res})
}

func (s *Server) handleAdminBillingSummary(w http.ResponseWriter, r *http.Request) {
	id, err := routeID(r, "tokenID")
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	res, err := s.studio.GetAccountBillingSummary(r.Context(), id)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "detail": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "summary": res})
}
