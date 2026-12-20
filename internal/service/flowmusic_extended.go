package service

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"flowmusic2api/internal/domain"
)

var (
	jwtSubjectCache     sync.Map
	jwtSubjectCacheSize atomic.Int64
)

// ImageUploadLimitBytes matches FlowMusic web's 5 MB image upload limit.
const ImageUploadLimitBytes = 5 << 20

// ImageUploadResult mirrors POST /__api/image/upload.
type ImageUploadResult struct {
	ImageID     string         `json:"image_id"`
	ImageURL    string         `json:"image_url"`
	OriginalURL string         `json:"original_url,omitempty"`
	Raw         map[string]any `json:"raw,omitempty"`
}

// extractJWTSubject decodes the JWT payload and extracts its `sub` claim (FlowMusic user UUID).
func extractJWTSubject(jwt string) string {
	trimmed := strings.TrimSpace(jwt)
	if trimmed == "" {
		return ""
	}
	if cached, ok := jwtSubjectCache.Load(trimmed); ok {
		return cached.(string)
	}
	parts := strings.SplitN(trimmed, ".", 3)
	if len(parts) < 2 {
		return ""
	}
	raw := parts[1]
	data, err := base64.RawURLEncoding.DecodeString(strings.TrimRight(raw, "="))
	if err != nil {
		pad := (4 - len(raw)%4) % 4
		data, err = base64.StdEncoding.DecodeString(raw + strings.Repeat("=", pad))
		if err != nil {
			return ""
		}
	}
	var claims struct {
		Sub string `json:"sub"`
	}
	if err := json.Unmarshal(data, &claims); err != nil {
		return ""
	}
	sub := strings.TrimSpace(claims.Sub)
	if sub != "" && jwtSubjectCacheSize.Load() < maxSupabaseJWTCacheEntries {
		if _, loaded := jwtSubjectCache.LoadOrStore(trimmed, sub); !loaded {
			jwtSubjectCacheSize.Add(1)
		}
	}
	return sub
}

// ResolveAccountUserID resolves the Supabase/FlowMusic user UUID from JWT `sub`,
// falling back to GET /__api/users/me if unavailable.
func (c *FlowMusicClient) ResolveAccountUserID(ctx context.Context, account domain.Account) (string, error) {
	if sub := extractJWTSubject(c.ResolveAccountBearer(account)); sub != "" {
		return sub, nil
	}
	var payload map[string]any
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodGet, c.cfg.FlowMusicBaseURL+"/__api/users/me", &account, nil, &payload, nil); err != nil {
		return "", err
	}
	uid := firstNonEmpty(findString(payload, "id"), findString(payload, "user_id"))
	if uid == "" {
		return "", fmt.Errorf("users/me response missing user id")
	}
	return uid, nil
}

// GetProducerTools queries GET /__api/producer/tools for live upstream tool definitions.
func (c *FlowMusicClient) GetProducerTools(ctx context.Context, account domain.Account) (any, error) {
	var payload any
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodGet, c.cfg.FlowMusicBaseURL+"/__api/producer/tools", &account, nil, &payload, nil); err != nil {
		return nil, err
	}
	return payload, nil
}

// CreateEditRecipe invokes POST /__api/recipes/create to register an audio edit DAG.
func (c *FlowMusicClient) CreateEditRecipe(ctx context.Context, account domain.Account, recipe map[string]any) (string, error) {
	if len(recipe) == 0 {
		return "", fmt.Errorf("%w: recipe is required", ErrInvalidInput)
	}
	var payload map[string]any
	body := map[string]any{"recipe": recipe}
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodPost, c.cfg.FlowMusicBaseURL+"/__api/recipes/create", &account, body, &payload, nil); err != nil {
		return "", err
	}
	recipeID := firstNonEmpty(findString(payload, "recipe_id"), findString(payload, "id"))
	if recipeID == "" {
		return "", fmt.Errorf("recipes/create response missing recipe_id")
	}
	return recipeID, nil
}

// UploadImage uploads a cover/reference image via multipart POST /__api/image/upload
// using the web client's exact form fields (`image` + `image_type`).
func (c *FlowMusicClient) UploadImage(ctx context.Context, account domain.Account, filename, contentType string, data io.Reader, imageType string) (ImageUploadResult, error) {
	filename = strings.TrimSpace(filename)
	if filename == "" {
		filename = "image.jpg"
	}
	contentType = strings.TrimSpace(contentType)
	if contentType == "" {
		contentType = "image/jpeg"
	}
	imageType = strings.ToLower(strings.TrimSpace(imageType))
	if imageType == "" {
		imageType = "clip"
	}
	switch imageType {
	case "clip", "project", "playlist", "user":
	default:
		return ImageUploadResult{}, fmt.Errorf("%w: unsupported image_type %q (allowed: clip, project, playlist, user)", ErrInvalidInput, imageType)
	}

	var buf bytes.Buffer
	writer := multipart.NewWriter(&buf)
	h := make(textproto.MIMEHeader)
	h.Set("Content-Disposition", fmt.Sprintf(`form-data; name="image"; filename="%s"`, strings.ReplaceAll(filename, `"`, `_`)))
	h.Set("Content-Type", contentType)
	part, err := writer.CreatePart(h)
	if err != nil {
		return ImageUploadResult{}, err
	}
	if _, err := io.Copy(part, data); err != nil {
		return ImageUploadResult{}, err
	}
	_ = writer.WriteField("image_type", imageType)
	if err := writer.Close(); err != nil {
		return ImageUploadResult{}, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.cfg.FlowMusicBaseURL+"/__api/image/upload", &buf)
	if err != nil {
		return ImageUploadResult{}, err
	}
	c.applyFlowHeaders(req, &account)
	req.Header.Set("Content-Type", writer.FormDataContentType())
	httpClient, err := c.getHTTPClientForAccount(account.ID, account.ProxyURL)
	if err != nil {
		return ImageUploadResult{}, err
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return ImageUploadResult{}, err
	}
	defer resp.Body.Close()
	respBody, err := io.ReadAll(io.LimitReader(resp.Body, 4*1024*1024))
	if err != nil {
		return ImageUploadResult{}, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		uerr := &upstreamHTTPError{
			Operation:  "upload image",
			StatusCode: resp.StatusCode,
			Body:       string(respBody),
		}
		if resp.StatusCode == http.StatusTooManyRequests {
			uerr.RetryAfter = parseRateLimitRetryAfter(resp.Header)
		}
		return ImageUploadResult{}, uerr
	}
	var payload map[string]any
	if err := json.Unmarshal(respBody, &payload); err != nil {
		return ImageUploadResult{}, err
	}
	imageID := firstNonEmpty(findString(payload, "image_id"), findString(payload, "id"))
	imgURL := firstNonEmpty(findString(payload, "image_url"), findString(payload, "url"), findString(payload, "asset_url"))
	if imgURL == "" && imageID != "" {
		imgURL = "https://media.flowmusic.app/assets/" + url.PathEscape(imageID) + ".jpg"
	}
	return ImageUploadResult{
		ImageID:     imageID,
		ImageURL:    imgURL,
		OriginalURL: imgURL,
		Raw:         payload,
	}, nil
}

// SetClipPreference sets or clears like/dislike state via POST /__api/v2/generations/user_clip_state_preference.
func (c *FlowMusicClient) SetClipPreference(ctx context.Context, account domain.Account, clipID string, preference *string) (map[string]any, error) {
	clipID = strings.TrimSpace(clipID)
	if clipID == "" {
		return nil, fmt.Errorf("%w: clip_id is required", ErrInvalidInput)
	}
	var prefVal any
	if preference != nil {
		p := strings.ToLower(strings.TrimSpace(*preference))
		switch p {
		case "":
			prefVal = nil
		case "liked", "disliked":
			prefVal = p
		default:
			return nil, fmt.Errorf("%w: unsupported preference_state %q (allowed: liked, disliked, or null)", ErrInvalidInput, *preference)
		}
	}
	var payload map[string]any
	body := map[string]any{"clip_id": clipID, "preference_state": prefVal}
	endpoint := c.cfg.FlowMusicBaseURL + "/__api/v2/generations/user_clip_state_preference"
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodPost, endpoint, &account, body, &payload, nil); err != nil {
		return nil, err
	}
	if payload == nil {
		payload = map[string]any{"clip_id": clipID, "preference_state": prefVal}
	}
	return payload, nil
}

// GetConversationUsage queries GET /__api/conversations/{conversationID}/usage.
func (c *FlowMusicClient) GetConversationUsage(ctx context.Context, account domain.Account, conversationID string) (any, error) {
	conversationID = strings.TrimSpace(conversationID)
	if conversationID == "" {
		return nil, fmt.Errorf("%w: conversation_id is required", ErrInvalidInput)
	}
	var payload any
	endpoint := c.cfg.FlowMusicBaseURL + "/__api/conversations/" + url.PathEscape(conversationID) + "/usage"
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodGet, endpoint, &account, nil, &payload, nil); err != nil {
		return nil, err
	}
	return payload, nil
}

// GetConversationClipCount queries GET /__api/conversations/{conversationID}/clip_count.
func (c *FlowMusicClient) GetConversationClipCount(ctx context.Context, account domain.Account, conversationID string) (map[string]any, error) {
	conversationID = strings.TrimSpace(conversationID)
	if conversationID == "" {
		return nil, fmt.Errorf("%w: conversation_id is required", ErrInvalidInput)
	}
	var payload map[string]any
	endpoint := c.cfg.FlowMusicBaseURL + "/__api/conversations/" + url.PathEscape(conversationID) + "/clip_count"
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodGet, endpoint, &account, nil, &payload, nil); err != nil {
		return nil, err
	}
	return payload, nil
}

// ---------------- Playlists ----------------

func (c *FlowMusicClient) ListUserPlaylists(ctx context.Context, account domain.Account, limit, offset int, publicOnly bool) (any, error) {
	uid, err := c.ResolveAccountUserID(ctx, account)
	if err != nil {
		return nil, err
	}
	if limit <= 0 || limit > 100 {
		limit = 50
	}
	if offset < 0 {
		offset = 0
	}
	q := url.Values{}
	q.Set("limit", strconv.Itoa(limit))
	q.Set("offset", strconv.Itoa(offset))
	q.Set("public", strconv.FormatBool(publicOnly))
	q.Set("favorites", "false")
	var payload any
	endpoint := c.cfg.FlowMusicBaseURL + "/__api/users/" + url.PathEscape(uid) + "/playlists?" + q.Encode()
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodGet, endpoint, &account, nil, &payload, nil); err != nil {
		return nil, err
	}
	return payload, nil
}

func (c *FlowMusicClient) CreatePlaylist(ctx context.Context, account domain.Account, name, description, privacy string) (map[string]any, error) {
	name = strings.TrimSpace(name)
	if name == "" {
		return nil, fmt.Errorf("%w: name is required", ErrInvalidInput)
	}
	body := map[string]any{"name": name}
	if strings.TrimSpace(description) != "" {
		body["description"] = strings.TrimSpace(description)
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
	var payload map[string]any
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodPost, c.cfg.FlowMusicBaseURL+"/__api/playlists", &account, body, &payload, nil); err != nil {
		return nil, err
	}
	return payload, nil
}

func (c *FlowMusicClient) GetPlaylist(ctx context.Context, account domain.Account, playlistID string, limit, offset int) (map[string]any, error) {
	playlistID = strings.TrimSpace(playlistID)
	if playlistID == "" {
		return nil, fmt.Errorf("%w: playlist_id is required", ErrInvalidInput)
	}
	if limit <= 0 || limit > 200 {
		limit = 100
	}
	if offset < 0 {
		offset = 0
	}
	var payload map[string]any
	endpoint := fmt.Sprintf("%s/__api/playlists/%s?limit=%d&offset=%d", c.cfg.FlowMusicBaseURL, url.PathEscape(playlistID), limit, offset)
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodGet, endpoint, &account, nil, &payload, nil); err != nil {
		return nil, err
	}
	return payload, nil
}

func (c *FlowMusicClient) UpdatePlaylist(ctx context.Context, account domain.Account, playlistID string, fields map[string]any) (map[string]any, error) {
	playlistID = strings.TrimSpace(playlistID)
	if playlistID == "" {
		return nil, fmt.Errorf("%w: playlist_id is required", ErrInvalidInput)
	}
	if len(fields) == 0 {
		return nil, fmt.Errorf("%w: at least one updatable field is required", ErrInvalidInput)
	}
	if rawP, ok := fields["privacy"].(string); ok && strings.TrimSpace(rawP) != "" {
		p := strings.ToLower(strings.TrimSpace(rawP))
		switch p {
		case "public", "unlisted", "private":
			fields["privacy"] = p
		default:
			return nil, fmt.Errorf("%w: unsupported privacy %q (allowed: public, unlisted, private)", ErrInvalidInput, rawP)
		}
	}
	var payload map[string]any
	endpoint := c.cfg.FlowMusicBaseURL + "/__api/playlists/" + url.PathEscape(playlistID)
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodPatch, endpoint, &account, fields, &payload, nil); err != nil {
		return nil, err
	}
	return payload, nil
}

func (c *FlowMusicClient) DeletePlaylist(ctx context.Context, account domain.Account, playlistID string) (map[string]any, error) {
	playlistID = strings.TrimSpace(playlistID)
	if playlistID == "" {
		return nil, fmt.Errorf("%w: playlist_id is required", ErrInvalidInput)
	}
	var payload map[string]any
	endpoint := c.cfg.FlowMusicBaseURL + "/__api/playlists/" + url.PathEscape(playlistID)
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodDelete, endpoint, &account, nil, &payload, nil); err != nil {
		return nil, err
	}
	if payload == nil {
		payload = map[string]any{"deleted": playlistID}
	}
	return payload, nil
}

func (c *FlowMusicClient) AddClipsToPlaylist(ctx context.Context, account domain.Account, playlistID string, clipIDs []string) (map[string]any, error) {
	playlistID = strings.TrimSpace(playlistID)
	cleaned := uniqueStrings(clipIDs)
	if playlistID == "" || len(cleaned) == 0 {
		return nil, fmt.Errorf("%w: playlist_id and clip_ids are required", ErrInvalidInput)
	}
	var payload map[string]any
	body := map[string]any{"playlist_id": playlistID, "clip_ids": cleaned}
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodPost, c.cfg.FlowMusicBaseURL+"/__api/playlists/add", &account, body, &payload, nil); err != nil {
		return nil, err
	}
	if payload == nil {
		payload = map[string]any{"playlist_id": playlistID, "clip_ids": cleaned}
	}
	return payload, nil
}

func (c *FlowMusicClient) RemoveClipsFromPlaylist(ctx context.Context, account domain.Account, playlistID string, clipIDs []string) (map[string]any, error) {
	playlistID = strings.TrimSpace(playlistID)
	cleaned := uniqueStrings(clipIDs)
	if playlistID == "" || len(cleaned) == 0 {
		return nil, fmt.Errorf("%w: playlist_id and clip_ids are required", ErrInvalidInput)
	}
	var payload map[string]any
	endpoint := c.cfg.FlowMusicBaseURL + "/__api/playlists/" + url.PathEscape(playlistID) + "/songs"
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodDelete, endpoint, &account, map[string]any{"clip_ids": cleaned}, &payload, nil); err != nil {
		return nil, err
	}
	if payload == nil {
		payload = map[string]any{"playlist_id": playlistID, "removed": cleaned}
	}
	return payload, nil
}

func (c *FlowMusicClient) ReorderPlaylistClips(ctx context.Context, account domain.Account, playlistID string, clipIDs []string) (map[string]any, error) {
	playlistID = strings.TrimSpace(playlistID)
	cleaned := uniqueStrings(clipIDs)
	if playlistID == "" || len(cleaned) == 0 {
		return nil, fmt.Errorf("%w: playlist_id and clip_ids are required", ErrInvalidInput)
	}
	var payload map[string]any
	body := map[string]any{"playlist_id": playlistID, "clip_ids": cleaned}
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodPost, c.cfg.FlowMusicBaseURL+"/__api/playlists/clips/reorder", &account, body, &payload, nil); err != nil {
		return nil, err
	}
	if payload == nil {
		payload = map[string]any{"playlist_id": playlistID, "clip_ids": cleaned}
	}
	return payload, nil
}

func (c *FlowMusicClient) SetPlaylistFavorite(ctx context.Context, account domain.Account, playlistID string, isFavorite bool) (map[string]any, error) {
	playlistID = strings.TrimSpace(playlistID)
	if playlistID == "" {
		return nil, fmt.Errorf("%w: playlist_id is required", ErrInvalidInput)
	}
	var payload map[string]any
	body := map[string]any{"playlist_id": playlistID, "set_favorite": isFavorite}
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodPost, c.cfg.FlowMusicBaseURL+"/__api/playlist/favorite", &account, body, &payload, nil); err != nil {
		return nil, err
	}
	if payload == nil {
		payload = map[string]any{"playlist_id": playlistID, "is_favorite": isFavorite}
	}
	return payload, nil
}

// ---------------- Projects ----------------

func (c *FlowMusicClient) ListProjects(ctx context.Context, account domain.Account, limit, offset int) (any, error) {
	if limit <= 0 || limit > 100 {
		limit = 50
	}
	if offset < 0 {
		offset = 0
	}
	var payload any
	endpoint := fmt.Sprintf("%s/__api/projects?limit=%d&offset=%d", c.cfg.FlowMusicBaseURL, limit, offset)
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodGet, endpoint, &account, nil, &payload, nil); err != nil {
		return nil, err
	}
	return payload, nil
}

func (c *FlowMusicClient) CreateProject(ctx context.Context, account domain.Account, title, description string) (map[string]any, error) {
	title = strings.TrimSpace(title)
	if title == "" {
		return nil, fmt.Errorf("%w: title is required", ErrInvalidInput)
	}
	var payload map[string]any
	body := map[string]any{"title": title, "description": strings.TrimSpace(description)}
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodPost, c.cfg.FlowMusicBaseURL+"/__api/projects", &account, body, &payload, nil); err != nil {
		return nil, err
	}
	return payload, nil
}

func (c *FlowMusicClient) GetProject(ctx context.Context, account domain.Account, projectID string) (map[string]any, error) {
	projectID = strings.TrimSpace(projectID)
	if projectID == "" {
		return nil, fmt.Errorf("%w: project_id is required", ErrInvalidInput)
	}
	var payload map[string]any
	endpoint := c.cfg.FlowMusicBaseURL + "/__api/projects/" + url.PathEscape(projectID)
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodGet, endpoint, &account, nil, &payload, nil); err != nil {
		return nil, err
	}
	return payload, nil
}

func (c *FlowMusicClient) UpdateProject(ctx context.Context, account domain.Account, projectID string, fields map[string]any) (map[string]any, error) {
	projectID = strings.TrimSpace(projectID)
	if projectID == "" || len(fields) == 0 {
		return nil, fmt.Errorf("%w: project_id and updatable fields are required", ErrInvalidInput)
	}
	var payload map[string]any
	endpoint := c.cfg.FlowMusicBaseURL + "/__api/projects/" + url.PathEscape(projectID)
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodPatch, endpoint, &account, fields, &payload, nil); err != nil {
		return nil, err
	}
	return payload, nil
}

func (c *FlowMusicClient) DeleteProject(ctx context.Context, account domain.Account, projectID string) (map[string]any, error) {
	projectID = strings.TrimSpace(projectID)
	if projectID == "" {
		return nil, fmt.Errorf("%w: project_id is required", ErrInvalidInput)
	}
	var payload map[string]any
	endpoint := c.cfg.FlowMusicBaseURL + "/__api/projects/" + url.PathEscape(projectID)
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodDelete, endpoint, &account, nil, &payload, nil); err != nil {
		return nil, err
	}
	if payload == nil {
		payload = map[string]any{"deleted": projectID}
	}
	return payload, nil
}

func (c *FlowMusicClient) GetProjectClipIDs(ctx context.Context, account domain.Account, projectID string) (any, error) {
	projectID = strings.TrimSpace(projectID)
	if projectID == "" {
		return nil, fmt.Errorf("%w: project_id is required", ErrInvalidInput)
	}
	var payload any
	endpoint := c.cfg.FlowMusicBaseURL + "/__api/projects/" + url.PathEscape(projectID) + "/clips/ids"
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodGet, endpoint, &account, nil, &payload, nil); err != nil {
		return nil, err
	}
	return payload, nil
}

func (c *FlowMusicClient) GetProjectConversations(ctx context.Context, account domain.Account, projectID string) (any, error) {
	projectID = strings.TrimSpace(projectID)
	if projectID == "" {
		return nil, fmt.Errorf("%w: project_id is required", ErrInvalidInput)
	}
	var payload any
	endpoint := c.cfg.FlowMusicBaseURL + "/__api/projects/" + url.PathEscape(projectID) + "/conversations"
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodGet, endpoint, &account, nil, &payload, nil); err != nil {
		return nil, err
	}
	return payload, nil
}

// ---------------- Discovery ----------------

func (c *FlowMusicClient) GetTrendingPlaylists(ctx context.Context, account domain.Account, period string, limit, offset int) (any, error) {
	period = strings.ToLower(strings.TrimSpace(period))
	if period == "" {
		period = "weekly"
	}
	switch period {
	case "daily", "weekly", "monthly":
	default:
		return nil, fmt.Errorf("%w: unsupported period %q (allowed: daily, weekly, monthly)", ErrInvalidInput, period)
	}
	if limit <= 0 || limit > 100 {
		limit = 20
	}
	if offset < 0 {
		offset = 0
	}
	var payload any
	endpoint := fmt.Sprintf("%s/__api/playlists/trending/%s?limit=%d&offset=%d", c.cfg.FlowMusicBaseURL, period, limit, offset)
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodGet, endpoint, &account, nil, &payload, nil); err != nil {
		return nil, err
	}
	return payload, nil
}

func (c *FlowMusicClient) GetFeaturedPlaylists(ctx context.Context, account domain.Account) (any, error) {
	var payload any
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodGet, c.cfg.FlowMusicBaseURL+"/__api/featured/playlists", &account, nil, &payload, nil); err != nil {
		return nil, err
	}
	return payload, nil
}

func (c *FlowMusicClient) GetFeaturedClips(ctx context.Context, account domain.Account, filter string, limit, offset int) (any, error) {
	filter = strings.ToLower(strings.TrimSpace(filter))
	if filter == "" {
		filter = "featured"
	}
	switch filter {
	case "live", "featured", "following", "today", "week", "month", "all":
	default:
		return nil, fmt.Errorf("%w: unsupported discover filter %q (allowed: live, featured, following, today, week, month, all)", ErrInvalidInput, filter)
	}
	if limit <= 0 || limit > 100 {
		limit = 20
	}
	if offset < 0 {
		offset = 0
	}
	var payload any
	endpoint := fmt.Sprintf("%s/__api/featured/clips/%s?limit=%d&offset=%d", c.cfg.FlowMusicBaseURL, filter, limit, offset)
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodGet, endpoint, &account, nil, &payload, nil); err != nil {
		return nil, err
	}
	return payload, nil
}

func (c *FlowMusicClient) GetSuggestions(ctx context.Context, account domain.Account) (any, error) {
	var payload any
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodGet, c.cfg.FlowMusicBaseURL+"/__api/suggestions", &account, nil, &payload, nil); err != nil {
		return nil, err
	}
	return payload, nil
}

// ---------------- Mono Extended & Account Preferences ----------------

// StartConversationWithSongContext sends a Producer chat turn anchored to currentSongID
// via client_context.current_song_id + song_queue (required for agent-driven tools like audio__modify_song).
func (c *FlowMusicClient) StartConversationWithSongContext(
	ctx context.Context,
	account domain.Account,
	conversationID string,
	prompt string,
	currentSongID string,
	model string,
) (string, string, error) {
	spec := flowModelSpec(model)
	clientCtx := map[string]any{
		"current_song_id":      nil,
		"song_queue":           []any{},
		"project_id":           nil,
		"selected_model":       spec.SelectedModel,
		"lyrics_id_map":        map[string]any{},
		"ghostwriter_version":  spec.GhostwriterVersion,
		"enable_lyria_agent":   false,
		"clarifying_questions": defaultClarifyingQuestionsOff(),
	}
	if cid := strings.TrimSpace(currentSongID); cid != "" {
		clientCtx["current_song_id"] = cid
		clientCtx["song_queue"] = []map[string]any{{"id": cid}}
	}
	body := map[string]any{
		"parts":          []ConversationPart{{Content: prompt, PartKind: "user-prompt"}},
		"client_context": clientCtx,
		"model_name":     spec.FlowMusicModelName,
		"mode":           spec.FlowMusicMode,
	}
	if convID := strings.TrimSpace(conversationID); convID != "" {
		body["conversation_id"] = convID
	}
	var payload map[string]any
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodPost, c.cfg.FlowMusicBaseURL+"/__api/conversation", &account, body, &payload, nil); err != nil {
		return "", "", err
	}
	convID := firstNonEmpty(getString(payload, "conversation_id"), strings.TrimSpace(conversationID))
	jobID := getString(payload, "job_id")
	if jobID == "" {
		return convID, "", fmt.Errorf("FlowMusic conversation did not return job_id")
	}
	return convID, jobID, nil
}

func (c *FlowMusicClient) GetMonoAudioLibrary(ctx context.Context, account domain.Account, assetType string, limit int) (any, error) {
	assetType = strings.TrimSpace(assetType)
	if assetType == "" {
		assetType = "Sound"
	}
	switch assetType {
	case "Sound", "Vocal", "Stem":
	default:
		return nil, fmt.Errorf("%w: unsupported asset_type %q (allowed: Sound, Vocal, Stem)", ErrInvalidInput, assetType)
	}
	if limit <= 0 || limit > 100 {
		limit = 30
	}
	q := url.Values{}
	q.Set("limit", strconv.Itoa(limit))
	q.Set("asset_type", assetType)
	var payload any
	endpoint := c.cfg.FlowMusicBaseURL + "/__api/mono/library/audio?" + q.Encode()
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodGet, endpoint, &account, nil, &payload, nil); err != nil {
		return nil, err
	}
	return payload, nil
}

func (c *FlowMusicClient) GetMonoTextLibrary(ctx context.Context, account domain.Account, assetType string, limit int) (any, error) {
	assetType = strings.TrimSpace(assetType)
	if assetType == "" {
		assetType = "Lyrics"
	}
	switch assetType {
	case "Lyrics":
	default:
		return nil, fmt.Errorf("%w: unsupported asset_type %q (allowed: Lyrics)", ErrInvalidInput, assetType)
	}
	if limit <= 0 || limit > 100 {
		limit = 30
	}
	q := url.Values{}
	q.Set("limit", strconv.Itoa(limit))
	q.Set("asset_type", assetType)
	var payload any
	endpoint := c.cfg.FlowMusicBaseURL + "/__api/mono/library/text?" + q.Encode()
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodGet, endpoint, &account, nil, &payload, nil); err != nil {
		return nil, err
	}
	return payload, nil
}

func (c *FlowMusicClient) GetMonoPersona(ctx context.Context, account domain.Account) (any, error) {
	var payload any
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodGet, c.cfg.FlowMusicBaseURL+"/__api/mono/persona", &account, nil, &payload, nil); err != nil {
		return nil, err
	}
	return payload, nil
}

func (c *FlowMusicClient) UpdateMonoPersona(ctx context.Context, account domain.Account, body map[string]any) (any, error) {
	if len(body) == 0 {
		return nil, fmt.Errorf("%w: persona payload is required", ErrInvalidInput)
	}
	var payload any
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodPatch, c.cfg.FlowMusicBaseURL+"/__api/mono/persona", &account, body, &payload, nil); err != nil {
		return nil, err
	}
	return payload, nil
}

func (c *FlowMusicClient) GetCustomInstructions(ctx context.Context, account domain.Account) (map[string]any, error) {
	var payload map[string]any
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodGet, c.cfg.FlowMusicBaseURL+"/__api/users/settings/custom-instructions", &account, nil, &payload, nil); err != nil {
		return nil, err
	}
	return payload, nil
}

func (c *FlowMusicClient) UpdateCustomInstructions(ctx context.Context, account domain.Account, instructions string) (map[string]any, error) {
	if len(instructions) > 10000 {
		return nil, fmt.Errorf("%w: instructions must be <= 10000 characters", ErrInvalidInput)
	}
	var payload map[string]any
	body := map[string]any{"instructions": instructions}
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodPatch, c.cfg.FlowMusicBaseURL+"/__api/users/settings/custom-instructions", &account, body, &payload, nil); err != nil {
		return nil, err
	}
	if payload == nil {
		payload = body
	}
	return payload, nil
}
