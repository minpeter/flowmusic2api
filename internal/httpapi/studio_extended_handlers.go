package httpapi

import (
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	svc "flowmusic2api/internal/service"

	"github.com/go-chi/chi/v5"
)

func (s *Server) handleStudioApplyDSPEffect(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Graph  []map[string]any `json:"graph"`
		Title  string           `json:"title"`
		Stream bool             `json:"stream"`
	}
	if err := readJSON(r, &req); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	if req.Stream {
		s.streamStudioOperation(r, w, func(onProgress svc.ProgressFunc) (svc.GenerationOutput, error) {
			return s.studio.ApplyDSPEffectGraph(r.Context(), req.Graph, req.Title, onProgress)
		})
		return
	}
	out, err := s.studio.ApplyDSPEffectGraph(r.Context(), req.Graph, req.Title, nil)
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

func (s *Server) handleStudioClipDSPEffect(w http.ResponseWriter, r *http.Request) {
	clipID := strings.TrimSpace(chi.URLParam(r, "clipID"))
	if err := validateClipID(clipID); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	var req struct {
		Effects []map[string]any `json:"effects"`
		Title   string           `json:"title"`
		Stream  bool             `json:"stream"`
	}
	if err := readJSON(r, &req); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	if req.Stream {
		s.streamStudioOperation(r, w, func(onProgress svc.ProgressFunc) (svc.GenerationOutput, error) {
			return s.studio.ApplyClipDSPEffects(r.Context(), clipID, req.Effects, req.Title, onProgress)
		})
		return
	}
	out, err := s.studio.ApplyClipDSPEffects(r.Context(), clipID, req.Effects, req.Title, nil)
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

func (s *Server) handleStudioRenderRecipe(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Nodes       []map[string]any `json:"nodes"`
		Instruction string           `json:"instruction"`
		Title       string           `json:"title"`
		ImageID     string           `json:"image_id"`
		MaxCredits  *int             `json:"max_credits,omitempty"`
		Stream      bool             `json:"stream"`
	}
	if err := readJSON(r, &req); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	if err := svc.CheckCreditBudget(svc.EstimateMusicCredits("lyria-4", "cover"), req.MaxCredits); err != nil {
		writeStudioError(w, err)
		return
	}
	if req.Stream {
		s.streamStudioOperation(r, w, func(onProgress svc.ProgressFunc) (svc.GenerationOutput, error) {
			return s.studio.RenderEditRecipe(r.Context(), req.Nodes, req.Instruction, req.Title, req.ImageID, onProgress)
		})
		return
	}
	out, err := s.studio.RenderEditRecipe(r.Context(), req.Nodes, req.Instruction, req.Title, req.ImageID, nil)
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

func (s *Server) handleStudioModifyClip(w http.ResponseWriter, r *http.Request) {
	clipID := strings.TrimSpace(chi.URLParam(r, "clipID"))
	if err := validateClipID(clipID); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	var req struct {
		Prompt      string `json:"prompt"`
		Instruction string `json:"instruction"`
		Title       string `json:"title"`
		MaxCredits  *int   `json:"max_credits,omitempty"`
		Stream      bool   `json:"stream"`
	}
	if err := readJSON(r, &req); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	prompt := strings.TrimSpace(req.Prompt)
	if prompt == "" {
		prompt = strings.TrimSpace(req.Instruction)
	}
	if err := svc.CheckCreditBudget(svc.EstimateMusicCredits("lyria-4", "cover"), req.MaxCredits); err != nil {
		writeStudioError(w, err)
		return
	}
	if req.Stream {
		s.streamStudioOperation(r, w, func(onProgress svc.ProgressFunc) (svc.GenerationOutput, error) {
			return s.studio.ModifyClip(r.Context(), clipID, prompt, req.Title, onProgress)
		})
		return
	}
	out, err := s.studio.ModifyClip(r.Context(), clipID, prompt, req.Title, nil)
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

func (s *Server) handleStudioListTools(w http.ResponseWriter, r *http.Request) {
	includeUpstream := r.URL.Query().Get("upstream") == "1" || strings.EqualFold(r.URL.Query().Get("upstream"), "true")
	res, err := s.studio.ListProducerTools(r.Context(), includeUpstream)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "data": res})
}

func (s *Server) handleStudioRunTool(w http.ResponseWriter, r *http.Request) {
	toolName := strings.TrimSpace(chi.URLParam(r, "toolName"))
	var req struct {
		Args           map[string]any `json:"args"`
		Model          string         `json:"model"`
		ConversationID string         `json:"conversation_id"`
		Protocol       string         `json:"protocol"`
	}
	if err := readJSON(r, &req); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	res, err := s.studio.RunProducerTool(r.Context(), toolName, req.Args, req.Model, req.ConversationID, strings.EqualFold(req.Protocol, "mono"))
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "data": res})
}

func (s *Server) handleStudioUploadImage(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, svc.ImageUploadLimitBytes+(1<<20))
	if err := r.ParseMultipartForm(8 << 20); err != nil {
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
		file, header, err = r.FormFile("image")
	}
	if err != nil {
		writeOpenAIError(w, http.StatusBadRequest, fmt.Errorf("file or image field is required: %w", err))
		return
	}
	defer file.Close()
	data, err := svc.ReadImageUploadBytes(file)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	ct := strings.TrimSpace(header.Header.Get("Content-Type"))
	if ct == "" || ct == "application/octet-stream" {
		ct = http.DetectContentType(data)
	}
	if !strings.HasPrefix(strings.ToLower(ct), "image/") {
		writeOpenAIError(w, http.StatusBadRequest, fmt.Errorf("unsupported image content type %q", ct))
		return
	}
	imageType := strings.TrimSpace(r.FormValue("image_type"))
	if imageType == "" {
		imageType = "clip"
	}
	res, err := s.studio.UploadImage(r.Context(), header.Filename, ct, data, imageType)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"success":   true,
		"image_id":  res.ImageID,
		"image_url": res.ImageURL,
		"data":      res,
	})
}

func (s *Server) handleStudioClipPreference(w http.ResponseWriter, r *http.Request) {
	clipID := strings.TrimSpace(chi.URLParam(r, "clipID"))
	if err := validateClipID(clipID); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	var req struct {
		PreferenceState *string `json:"preference_state"`
	}
	if err := readJSON(r, &req); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	res, err := s.studio.SetClipPreference(r.Context(), clipID, req.PreferenceState)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "clip_id": clipID, "data": res})
}

func (s *Server) handleStudioConversationUsage(w http.ResponseWriter, r *http.Request) {
	convID := strings.TrimSpace(chi.URLParam(r, "conversationID"))
	if err := validateClipID(convID); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, fmt.Errorf("invalid conversation_id format"))
		return
	}
	res, err := s.studio.GetConversationUsage(r.Context(), convID)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "conversation_id": convID, "usage": res})
}

func (s *Server) handleStudioConversationClipCount(w http.ResponseWriter, r *http.Request) {
	convID := strings.TrimSpace(chi.URLParam(r, "conversationID"))
	if err := validateClipID(convID); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, fmt.Errorf("invalid conversation_id format"))
		return
	}
	res, err := s.studio.GetConversationClipCount(r.Context(), convID)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "conversation_id": convID, "data": res})
}

// ---------------- Playlists ----------------

func (s *Server) handleStudioListPlaylists(w http.ResponseWriter, r *http.Request) {
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	offset, _ := strconv.Atoi(r.URL.Query().Get("offset"))
	publicOnly := r.URL.Query().Get("public") == "1" || strings.EqualFold(r.URL.Query().Get("public"), "true")
	res, err := s.studio.ListPlaylists(r.Context(), limit, offset, publicOnly)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "data": res})
}

func (s *Server) handleStudioCreatePlaylist(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Name        string `json:"name"`
		Description string `json:"description"`
		Privacy     string `json:"privacy"`
	}
	if err := readJSON(r, &req); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	res, err := s.studio.CreatePlaylist(r.Context(), req.Name, req.Description, req.Privacy)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "data": res})
}

func (s *Server) handleStudioGetPlaylist(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(chi.URLParam(r, "playlistID"))
	if err := validateClipID(id); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, fmt.Errorf("invalid playlist_id format"))
		return
	}
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	offset, _ := strconv.Atoi(r.URL.Query().Get("offset"))
	res, err := s.studio.GetPlaylist(r.Context(), id, limit, offset)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "playlist_id": id, "data": res})
}

func (s *Server) handleStudioUpdatePlaylist(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(chi.URLParam(r, "playlistID"))
	if err := validateClipID(id); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, fmt.Errorf("invalid playlist_id format"))
		return
	}
	var fields map[string]any
	if err := readJSON(r, &fields); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	res, err := s.studio.UpdatePlaylist(r.Context(), id, fields)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "playlist_id": id, "data": res})
}

func (s *Server) handleStudioDeletePlaylist(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(chi.URLParam(r, "playlistID"))
	if err := validateClipID(id); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, fmt.Errorf("invalid playlist_id format"))
		return
	}
	res, err := s.studio.DeletePlaylist(r.Context(), id)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "deleted": id, "data": res})
}

func (s *Server) handleStudioAddPlaylistClips(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(chi.URLParam(r, "playlistID"))
	if err := validateClipID(id); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, fmt.Errorf("invalid playlist_id format"))
		return
	}
	var req struct {
		ClipIDs []string `json:"clip_ids"`
	}
	if err := readJSON(r, &req); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	for _, cid := range req.ClipIDs {
		if err := validateClipID(cid); err != nil {
			writeOpenAIError(w, http.StatusBadRequest, err)
			return
		}
	}
	res, err := s.studio.AddClipsToPlaylist(r.Context(), id, req.ClipIDs)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "playlist_id": id, "data": res})
}

func (s *Server) handleStudioRemovePlaylistClips(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(chi.URLParam(r, "playlistID"))
	if err := validateClipID(id); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, fmt.Errorf("invalid playlist_id format"))
		return
	}
	var req struct {
		ClipIDs []string `json:"clip_ids"`
	}
	if err := readJSON(r, &req); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	res, err := s.studio.RemoveClipsFromPlaylist(r.Context(), id, req.ClipIDs)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "playlist_id": id, "data": res})
}

func (s *Server) handleStudioReorderPlaylistClips(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(chi.URLParam(r, "playlistID"))
	if err := validateClipID(id); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, fmt.Errorf("invalid playlist_id format"))
		return
	}
	var req struct {
		ClipIDs []string `json:"clip_ids"`
	}
	if err := readJSON(r, &req); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	res, err := s.studio.ReorderPlaylistClips(r.Context(), id, req.ClipIDs)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "playlist_id": id, "data": res})
}

func (s *Server) handleStudioFavoritePlaylist(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(chi.URLParam(r, "playlistID"))
	if err := validateClipID(id); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, fmt.Errorf("invalid playlist_id format"))
		return
	}
	var req struct {
		IsFavorite  *bool `json:"is_favorite"`
		Favorite    *bool `json:"favorite"`
		SetFavorite *bool `json:"set_favorite"`
	}
	if r.Body != nil && r.ContentLength != 0 {
		if err := readJSON(r, &req); err != nil {
			writeOpenAIError(w, http.StatusBadRequest, err)
			return
		}
	}
	fav := true
	switch {
	case req.IsFavorite != nil:
		fav = *req.IsFavorite
	case req.Favorite != nil:
		fav = *req.Favorite
	case req.SetFavorite != nil:
		fav = *req.SetFavorite
	}
	res, err := s.studio.SetPlaylistFavorite(r.Context(), id, fav)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "playlist_id": id, "is_favorite": fav, "data": res})
}

// ---------------- Projects ----------------

func (s *Server) handleStudioListProjects(w http.ResponseWriter, r *http.Request) {
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	offset, _ := strconv.Atoi(r.URL.Query().Get("offset"))
	res, err := s.studio.ListProjects(r.Context(), limit, offset)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "data": res})
}

func (s *Server) handleStudioCreateProject(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Title       string `json:"title"`
		Name        string `json:"name"`
		Description string `json:"description"`
	}
	if err := readJSON(r, &req); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	title := strings.TrimSpace(req.Title)
	if title == "" {
		title = strings.TrimSpace(req.Name)
	}
	res, err := s.studio.CreateProject(r.Context(), title, req.Description)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "data": res})
}

func (s *Server) handleStudioGetProject(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(chi.URLParam(r, "projectID"))
	if err := validateClipID(id); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, fmt.Errorf("invalid project_id format"))
		return
	}
	res, err := s.studio.GetProject(r.Context(), id)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "project_id": id, "data": res})
}

func (s *Server) handleStudioUpdateProject(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(chi.URLParam(r, "projectID"))
	if err := validateClipID(id); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, fmt.Errorf("invalid project_id format"))
		return
	}
	var fields map[string]any
	if err := readJSON(r, &fields); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	res, err := s.studio.UpdateProject(r.Context(), id, fields)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "project_id": id, "data": res})
}

func (s *Server) handleStudioDeleteProject(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(chi.URLParam(r, "projectID"))
	if err := validateClipID(id); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, fmt.Errorf("invalid project_id format"))
		return
	}
	res, err := s.studio.DeleteProject(r.Context(), id)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "deleted": id, "data": res})
}

func (s *Server) handleStudioProjectClips(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(chi.URLParam(r, "projectID"))
	if err := validateClipID(id); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, fmt.Errorf("invalid project_id format"))
		return
	}
	res, err := s.studio.GetProjectClipIDs(r.Context(), id)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "project_id": id, "data": res})
}

func (s *Server) handleStudioProjectConversations(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(chi.URLParam(r, "projectID"))
	if err := validateClipID(id); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, fmt.Errorf("invalid project_id format"))
		return
	}
	res, err := s.studio.GetProjectConversations(r.Context(), id)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "project_id": id, "data": res})
}

// ---------------- Discovery ----------------

func (s *Server) handleStudioTrendingPlaylists(w http.ResponseWriter, r *http.Request) {
	period := strings.TrimSpace(r.URL.Query().Get("period"))
	if period == "" {
		period = strings.TrimSpace(chi.URLParam(r, "period"))
	}
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	offset, _ := strconv.Atoi(r.URL.Query().Get("offset"))
	res, err := s.studio.GetTrendingPlaylists(r.Context(), period, limit, offset)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "data": res})
}

func (s *Server) handleStudioFeaturedPlaylists(w http.ResponseWriter, r *http.Request) {
	res, err := s.studio.GetFeaturedPlaylists(r.Context())
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "data": res})
}

func (s *Server) handleStudioFeaturedClips(w http.ResponseWriter, r *http.Request) {
	filter := strings.TrimSpace(r.URL.Query().Get("filter"))
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	offset, _ := strconv.Atoi(r.URL.Query().Get("offset"))
	res, err := s.studio.GetFeaturedClips(r.Context(), filter, limit, offset)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "data": res})
}

func (s *Server) handleStudioSuggestions(w http.ResponseWriter, r *http.Request) {
	res, err := s.studio.GetSuggestions(r.Context())
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "data": res})
}

// ---------------- Mono Extended & Account Preferences ----------------

func (s *Server) handleStudioMonoAudioLibrary(w http.ResponseWriter, r *http.Request) {
	assetType := strings.TrimSpace(r.URL.Query().Get("asset_type"))
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	res, err := s.studio.GetMonoAudioLibrary(r.Context(), assetType, limit)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "data": res})
}

func (s *Server) handleStudioMonoTextLibrary(w http.ResponseWriter, r *http.Request) {
	assetType := strings.TrimSpace(r.URL.Query().Get("asset_type"))
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	res, err := s.studio.GetMonoTextLibrary(r.Context(), assetType, limit)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "data": res})
}

func (s *Server) handleStudioGetMonoPersona(w http.ResponseWriter, r *http.Request) {
	res, err := s.studio.GetMonoPersona(r.Context())
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "persona": res})
}

func (s *Server) handleStudioUpdateMonoPersona(w http.ResponseWriter, r *http.Request) {
	var body map[string]any
	if err := readJSON(r, &body); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	res, err := s.studio.UpdateMonoPersona(r.Context(), body)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "persona": res})
}

func (s *Server) handleStudioGetCustomInstructions(w http.ResponseWriter, r *http.Request) {
	res, err := s.studio.GetCustomInstructions(r.Context())
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "data": res})
}

func (s *Server) handleStudioUpdateCustomInstructions(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Instructions string `json:"instructions"`
	}
	if err := readJSON(r, &req); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	res, err := s.studio.UpdateCustomInstructions(r.Context(), req.Instructions)
	if err != nil {
		writeStudioError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "data": res})
}
