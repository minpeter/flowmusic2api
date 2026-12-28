package service

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"
	"unsafe"

	"flowmusic2api/internal/config"
	"flowmusic2api/internal/domain"
)

type httpClientKey struct {
	accountID int64
	proxyURL  string
}

type FlowMusicClient struct {
	cfg           config.Config
	mu            sync.RWMutex
	httpClients   map[httpClientKey]*http.Client
	streamClients map[httpClientKey]*http.Client
}

type CreditInfo struct {
	CreditsRemaining float64 `json:"credits_remaining"`
	TokensRemaining  float64 `json:"tokens_remaining"`
	SubscriptionTier string  `json:"subscription_tier"`
}

type ConversationResult struct {
	JobID        string
	RawEvents    []string
	ClipIDs      []string
	OperationIDs []string
	HasTextReply bool
	TextReply    string
	StreamError  *UpstreamStreamError
}

type ConversationStreamEvent struct {
	Event        string
	Data         string
	Status       string
	PartKind     string
	ToolName     string
	TextDelta    string
	TextContent  string
	ToolTitle    string
	SoundPrompt  string
	OperationIDs []string
	ClipIDs      []string
}

type ClipPollStatus struct {
	OperationID string
	Status      string
	Progress    any
	ClipIDs     []string
	Error       string
}

type ClipResult struct {
	ID              string  `json:"id"`
	Title           string  `json:"title"`
	AudioURL        string  `json:"audio_url"`
	WavURL          string  `json:"wav_url"`
	ImageURL        string  `json:"image_url"`
	VideoURL        string  `json:"video_url"`
	Lyrics          string  `json:"lyrics,omitempty"`
	LyricsID        string  `json:"lyrics_id,omitempty"`
	SoundPrompt     string  `json:"sound_prompt,omitempty"`
	OperationID     string  `json:"operation_id,omitempty"`
	OperationType   string  `json:"operation_type,omitempty"`
	DurationSeconds float64 `json:"duration_seconds,omitempty"`
	CreatedAt       string  `json:"created_at,omitempty"`
}

// Typed domain/service errors so HTTP handlers preserve accurate 4xx status codes
// instead of collapsing client/upstream validation errors into 502 Bad Gateway.
var (
	ErrInvalidInput         = errors.New("invalid input")
	ErrCreditBudgetExceeded = errors.New("credit budget exceeded")
)

// UpstreamStreamError represents a structured `event: error` frame emitted on a
// FlowMusic SSE stream (e.g. `{"type":"tool_call_failure","message":"Error while streaming parts"}`).
type UpstreamStreamError struct {
	Type    string
	Code    string
	Message string
	Raw     string
}

func (e *UpstreamStreamError) Error() string {
	if e == nil {
		return ""
	}
	msg := strings.TrimSpace(e.Message)
	if msg == "" {
		msg = strings.TrimSpace(e.Raw)
	}
	if msg == "" {
		msg = "unknown stream error"
	}
	kind := strings.TrimSpace(e.Type)
	if kind == "" {
		kind = strings.TrimSpace(e.Code)
	}
	if kind != "" {
		return fmt.Sprintf("upstream stream error (%s): %s", kind, msg)
	}
	return fmt.Sprintf("upstream stream error: %s", msg)
}

func (e *UpstreamStreamError) IsToolCallFailure() bool {
	if e == nil {
		return false
	}
	return strings.EqualFold(strings.TrimSpace(e.Type), "tool_call_failure") ||
		strings.EqualFold(strings.TrimSpace(e.Code), "tool_call_failure")
}

func (e *UpstreamStreamError) IsModeration() bool {
	if e == nil {
		return false
	}
	return containsModerationMarker(e.Type + " " + e.Code + " " + e.Message + " " + e.Raw)
}

// IsUpstreamStreamError extracts a structured UpstreamStreamError from err.
func IsUpstreamStreamError(err error) (*UpstreamStreamError, bool) {
	var serr *UpstreamStreamError
	if errors.As(err, &serr) && serr != nil {
		return serr, true
	}
	return nil, false
}

func parseUpstreamStreamError(payload map[string]any, raw string) *UpstreamStreamError {
	serr := &UpstreamStreamError{
		Raw: truncate(strings.TrimSpace(raw), 300),
	}
	if payload != nil {
		serr.Type = strings.TrimSpace(firstNonEmpty(getString(payload, "type"), findString(payload, "type")))
		serr.Code = strings.TrimSpace(firstNonEmpty(getString(payload, "code"), getString(payload, "error_code")))
		serr.Message = truncate(strings.TrimSpace(firstNonEmpty(
			getString(payload, "message"),
			getString(payload, "detail"),
			getString(payload, "error"),
			getString(payload, "reason"),
			findString(payload, "message"),
			findString(payload, "detail"),
		)), 300)
	}
	if serr.Message == "" {
		serr.Message = serr.Raw
	}
	return serr
}

// UpstreamStatusCode extracts the HTTP status code from a wrapped upstreamHTTPError.
func UpstreamStatusCode(err error) (int, bool) {
	var uerr *upstreamHTTPError
	if errors.As(err, &uerr) && uerr != nil && uerr.StatusCode > 0 {
		return uerr.StatusCode, true
	}
	return 0, false
}

type upstreamHTTPError struct {
	Operation  string
	StatusCode int
	Body       string
	RetryAfter time.Duration
}

func (e *upstreamHTTPError) Error() string {
	body := strings.TrimSpace(e.Body)
	if body == "" {
		return fmt.Sprintf("%s: HTTP %d", e.Operation, e.StatusCode)
	}
	return fmt.Sprintf("%s: HTTP %d %s", e.Operation, e.StatusCode, body)
}

func parseRateLimitRetryAfter(h http.Header) time.Duration {
	if h == nil {
		return 30 * time.Second
	}
	for _, key := range []string{"X-RateLimit-Retry-After", "Retry-After"} {
		if raw := strings.TrimSpace(h.Get(key)); raw != "" {
			if secs, err := strconv.ParseFloat(raw, 64); err == nil && secs > 0 {
				return clampCooldown(time.Duration(secs * float64(time.Second)))
			}
			if t, err := http.ParseTime(raw); err == nil {
				if d := time.Until(t); d > 0 {
					return clampCooldown(d)
				}
			}
		}
	}
	for _, key := range []string{"X-RateLimit-Reset", "X-Rate-Limit-Reset"} {
		if raw := strings.TrimSpace(h.Get(key)); raw != "" {
			if unixSec, err := strconv.ParseInt(raw, 10, 64); err == nil && unixSec > 0 {
				if unixSec > 1_000_000_000_000 {
					unixSec /= 1000
				}
				if d := time.Until(time.Unix(unixSec, 0)); d > 0 {
					return clampCooldown(d)
				}
			}
		}
	}
	return 30 * time.Second
}

func clampCooldown(d time.Duration) time.Duration {
	if d < time.Second {
		return time.Second
	}
	if d > 15*time.Minute {
		return 15 * time.Minute
	}
	return d
}

type ConversationPart struct {
	Content  string `json:"content"`
	PartKind string `json:"part_kind"`
}

type ClarifyingQuestionsConfig struct {
	SupportsQuestionOptions      bool `json:"supports_question_options"`
	SupportsMultiQuestionOptions bool `json:"supports_multi_question_options"`
}

func defaultClarifyingQuestionsOff() *ClarifyingQuestionsConfig {
	return &ClarifyingQuestionsConfig{
		SupportsQuestionOptions:      false,
		SupportsMultiQuestionOptions: false,
	}
}

type ConversationClientContext struct {
	CurrentSongID       string                     `json:"current_song_id,omitempty"`
	SongQueue           []any                      `json:"song_queue"`
	SelectedModel       any                        `json:"selected_model"`
	LyricsIDMap         map[string]any             `json:"lyrics_id_map"`
	GhostwriterVersion  string                     `json:"ghostwriter_version"`
	ClarifyingQuestions *ClarifyingQuestionsConfig `json:"clarifying_questions,omitempty"`
}

type ConversationRequest struct {
	Parts         []ConversationPart        `json:"parts"`
	ClientContext ConversationClientContext `json:"client_context"`
	ModelName     string                    `json:"model_name"`
	Mode          string                    `json:"mode"`
}

// DirectToolCallPart is one tool call as the web Compose panel sends it to /producer/tool-call.
type DirectToolCallPart struct {
	ToolName   string         `json:"tool_name"`
	Args       map[string]any `json:"args"`
	PartKind   string         `json:"part_kind"`
	ToolCallID string         `json:"tool_call_id"`
}

// DirectToolCallRequest invokes a FlowMusic tool directly without Producer chat rewriting.
type DirectToolCallRequest struct {
	ConversationID *string                   `json:"conversation_id"`
	Part           DirectToolCallPart        `json:"part"`
	ClientContext  ConversationClientContext `json:"client_context"`
}

func NewFlowMusicClient(cfg config.Config) *FlowMusicClient {
	return &FlowMusicClient{
		cfg:           cfg,
		httpClients:   make(map[httpClientKey]*http.Client),
		streamClients: make(map[httpClientKey]*http.Client),
	}
}

// RefreshSupabaseSession rotates a single-use Supabase refresh_token via
// POST /auth/v1/token?grant_type=refresh_token ONLY, with zero intervening
// network calls (no RefreshGoogleProviderToken, no SaveGoogle) so callers can
// immediately persist the rotated token before doing anything else.
func (c *FlowMusicClient) RefreshSupabaseSession(ctx context.Context, account domain.Account) (domain.Account, error) {
	refreshToken := strings.TrimSpace(firstNonEmpty(account.RefreshToken, account.ST))
	if refreshToken == "" {
		return account, fmt.Errorf("refresh_token is empty")
	}
	if strings.TrimSpace(c.cfg.SupabaseAnonKey) == "" {
		return account, fmt.Errorf("FLOWMUSIC_SUPABASE_ANON_KEY 未配置，无法刷新 Supabase token。请在 .env 文件中设置(可从 HAR 文件提取)")
	}
	body := map[string]string{"refresh_token": refreshToken}
	var payload map[string]any
	if err := c.doJSONForAccountOptions(ctx, account.ID, account.ProxyURL, http.MethodPost, c.cfg.SupabaseBaseURL+"/auth/v1/token?grant_type=refresh_token", nil, body, &payload, true, func(req *http.Request) {
		req.Header.Set("apikey", c.cfg.SupabaseAnonKey)
		req.Header.Set("Authorization", "Bearer "+c.cfg.SupabaseAnonKey)
		req.Header.Set("User-Agent", defaultChromeUserAgent)
		req.Header.Set("X-Client-Info", "supabase-ssr/0.5.2")
		req.Header.Set("X-Supabase-Api-Version", "2024-01-01")
	}); err != nil {
		return account, err
	}
	if rt := getString(payload, "refresh_token"); rt != "" {
		account.RefreshToken = rt
		account.ST = rt
	}
	if supabasePT := getString(payload, "provider_token"); supabasePT != "" {
		account.ProviderToken = supabasePT
	}
	if c.cfg.PersistProviderRefreshToken {
		if supabasePRT := getString(payload, "provider_refresh_token"); supabasePRT != "" {
			account.ProviderRefreshToken = supabasePRT
		}
	} else {
		account.ProviderRefreshToken = ""
	}
	now := time.Now().UTC()
	account.LastRefreshAt = &now
	supabaseJWT := getString(payload, "access_token")
	if jwtExp := extractJWTExpiry(supabaseJWT); jwtExp != nil {
		account.ExpiresAt = jwtExp
		account.ATExpires = jwtExp
	} else if expiresAt := parseExpires(payload); expiresAt != nil {
		account.ExpiresAt = expiresAt
		account.ATExpires = expiresAt
	}
	if user, ok := payload["user"].(map[string]any); ok {
		if email := getString(user, "email"); email != "" {
			account.Email = email
		}
		if metadata, ok := user["user_metadata"].(map[string]any); ok {
			if name := getString(metadata, "name"); name != "" {
				account.Name = name
			}
		}
	}
	// Build a sanitized Supabase auth cookie (NEVER containing refresh_token or
	// provider_refresh_token) while FlowMusic business APIs authenticate via Bearer JWT.
	if cookieValue := buildSupabaseAuthCookie(payload, &account); cookieValue != "" {
		account.Cookies = cookieValue
	}
	if supabaseJWT == "" {
		return account, fmt.Errorf("supabase refresh succeeded but access_token is missing")
	}
	account.FlowBearer = supabaseJWT
	account.AT = supabaseJWT
	account.AccessToken = supabaseJWT
	account.LastRefreshResult = "supabase_jwt_refresh_success"
	return account, nil
}

// RefreshSupabase delegates to RefreshSupabaseSession so no caller can incur
// intervening network calls between Supabase single-use token rotation and persistence.
func (c *FlowMusicClient) RefreshSupabase(ctx context.Context, account domain.Account) (domain.Account, error) {
	return c.RefreshSupabaseSession(ctx, account)
}

func buildSupabaseAuthCookie(payload map[string]any, account *domain.Account) string {
	sessionToken := getString(payload, "access_token")
	if sessionToken == "" {
		return ""
	}
	user, _ := payload["user"].(map[string]any)
	if user == nil {
		user = map[string]any{}
	}
	// Never embed refresh_token or provider_refresh_token in outbound cookies.
	session := map[string]any{
		"access_token": sessionToken,
		"token_type":   "bearer",
		"expires_in":   payload["expires_in"],
		"expires_at":   payload["expires_at"],
		"user":         user,
	}
	data, err := json.Marshal(session)
	if err != nil {
		return ""
	}
	const chunkSize = 4096
	bare := base64.StdEncoding.EncodeToString(data)
	fullValue := "base64-" + bare
	var parts []string
	for i := 0; i < len(fullValue); i += chunkSize {
		end := i + chunkSize
		if end > len(fullValue) {
			end = len(fullValue)
		}
		parts = append(parts, fullValue[i:end])
	}
	var cookieParts []string
	for i, part := range parts {
		cookieParts = append(cookieParts, fmt.Sprintf("sb-sb-auth-token.%d=%s", i, part))
	}
	return strings.Join(cookieParts, "; ")
}

func (c *FlowMusicClient) SaveGoogle(ctx context.Context, account domain.Account) (string, error) {
	providerToken := strings.TrimSpace(account.ProviderToken)
	if providerToken == "" {
		return "", fmt.Errorf("provider_token is empty")
	}
	body := map[string]string{
		"access_token":  providerToken,
		"platform":      "web",
		"refresh_token": strings.TrimSpace(account.ProviderRefreshToken),
	}
	var payload map[string]any
	headerAccount := withoutFlowBearer(account)
	headerAccount.Cookies = "" // SaveGoogle needs no auth headers at all
	err := c.doJSON(ctx, account.ProxyURL, http.MethodPost, c.cfg.FlowMusicBaseURL+"/__api/auth/google/save", &headerAccount, body, &payload, nil)
	if err != nil {
		return "", err
	}
	if data, ok := payload["data"].(map[string]any); ok {
		return firstNonEmpty(
			getString(data, "access_token"),
			getString(data, "flow_bearer"),
			getString(data, "flow_access_token"),
			getString(data, "token"),
		), nil
	}
	return firstNonEmpty(
		getString(payload, "access_token"),
		getString(payload, "flow_bearer"),
		getString(payload, "flow_access_token"),
		getString(payload, "token"),
	), nil
}

func (c *FlowMusicClient) RefreshGoogleProviderToken(ctx context.Context, account domain.Account) (domain.Account, error) {
	refreshToken := strings.TrimSpace(account.ProviderRefreshToken)
	if refreshToken == "" {
		return account, fmt.Errorf("provider_refresh_token is empty")
	}
	clientID := strings.TrimSpace(c.cfg.GoogleOAuthClientID)
	if clientID == "" {
		return account, fmt.Errorf("FLOWMUSIC_GOOGLE_OAUTH_CLIENT_ID is required for provider_refresh_token")
	}
	tokenURL := strings.TrimSpace(c.cfg.GoogleOAuthTokenURL)
	if tokenURL == "" {
		tokenURL = "https://oauth2.googleapis.com/token"
	}
	form := url.Values{}
	form.Set("grant_type", "refresh_token")
	form.Set("refresh_token", refreshToken)
	form.Set("client_id", clientID)
	if secret := strings.TrimSpace(c.cfg.GoogleOAuthClientSecret); secret != "" {
		form.Set("client_secret", secret)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, tokenURL, strings.NewReader(form.Encode()))
	if err != nil {
		return account, err
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("User-Agent", defaultChromeUserAgent)
	httpClient, err := c.getHTTPClientForAccount(account.ID, account.ProxyURL)
	if err != nil {
		return account, err
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return account, err
	}
	defer resp.Body.Close()
	respBody, err := io.ReadAll(io.LimitReader(resp.Body, 1024*1024))
	if err != nil {
		return account, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return account, &upstreamHTTPError{
			Operation:  http.MethodPost + " " + tokenURL,
			StatusCode: resp.StatusCode,
			Body:       string(respBody),
		}
	}
	var payload map[string]any
	if len(respBody) > 0 {
		if err := json.Unmarshal(respBody, &payload); err != nil {
			return account, err
		}
	}
	providerToken := firstNonEmpty(getString(payload, "access_token"), getString(payload, "provider_token"))
	if providerToken == "" {
		return account, fmt.Errorf("Google OAuth refresh returned empty access_token")
	}
	account.ProviderToken = providerToken
	if nextRefreshToken := getString(payload, "refresh_token"); nextRefreshToken != "" {
		account.ProviderRefreshToken = nextRefreshToken
	}
	now := time.Now().UTC()
	account.LastRefreshAt = &now
	account.LastRefreshResult = "provider_refresh_token_google_refresh_success"
	return account, nil
}

func (c *FlowMusicClient) ExchangePKCEToken(ctx context.Context, authCode, codeVerifier string) (map[string]any, error) {
	return c.ExchangePKCETokenWithProxy(ctx, c.cfg.DefaultProxyURL, authCode, codeVerifier)
}

func (c *FlowMusicClient) ExchangePKCETokenWithProxy(ctx context.Context, proxyURL, authCode, codeVerifier string) (map[string]any, error) {
	if strings.TrimSpace(c.cfg.SupabaseAnonKey) == "" {
		return nil, fmt.Errorf("FLOWMUSIC_SUPABASE_ANON_KEY is required for PKCE token exchange (set it in .env)")
	}
	body := map[string]string{
		"auth_code":     authCode,
		"code_verifier": codeVerifier,
	}
	var payload map[string]any
	if err := c.doJSON(ctx, proxyURL, http.MethodPost, c.cfg.SupabaseBaseURL+"/auth/v1/token?grant_type=pkce", nil, body, &payload, func(req *http.Request) {
		req.Header.Set("apikey", c.cfg.SupabaseAnonKey)
		req.Header.Set("Authorization", "Bearer "+c.cfg.SupabaseAnonKey)
		req.Header.Set("User-Agent", defaultChromeUserAgent)
		req.Header.Set("X-Client-Info", "supabase-ssr/0.5.2")
		req.Header.Set("X-Supabase-Api-Version", "2024-01-01")
	}); err != nil {
		return nil, err
	}
	return payload, nil
}

func (c *FlowMusicClient) RefreshFromCookies(ctx context.Context, account domain.Account) (domain.Account, error) {
	if strings.TrimSpace(account.Cookies) == "" {
		return account, fmt.Errorf("google_cookies is empty")
	}
	var payload map[string]any
	headerAccount := withoutFlowBearer(account)
	err := c.doJSON(ctx, account.ProxyURL, http.MethodGet, c.cfg.FlowMusicBaseURL+"/__api/auth/session", &headerAccount, nil, &payload, nil)
	if err != nil {
		// upstream session endpoint may be removed; fallback chain
		if supabaseJWT := extractSupabaseJWT(account.Cookies); supabaseJWT != "" {
			account.FlowBearer = supabaseJWT
			account.AT = supabaseJWT
			account.AccessToken = supabaseJWT
			if _, testErr := c.GetCredits(ctx, account); testErr == nil {
				now := time.Now().UTC()
				account.LastRefreshAt = &now
				account.LastRefreshResult = "cookie_supabase_jwt_success"
				if exp := extractJWTExpiry(supabaseJWT); exp != nil {
					account.ExpiresAt = exp
					account.ATExpires = exp
				}
				return account, nil
			}
			// JWT expired; try extracting refresh_token from cookie session JSON for RefreshSupabase fallback
			if rt := firstNonEmpty(extractRefreshTokenFromCookie(account.Cookies), extractRefreshTokenFromJWT(supabaseJWT)); rt != "" {
				account.RefreshToken = rt
				account.ST = rt
				refreshed, fallbackErr := c.RefreshSupabaseSession(ctx, account)
				if fallbackErr == nil {
					return refreshed, nil
				}
			}
		}
		return account, err
	}
	account.RefreshToken = firstNonEmpty(findString(payload, "refresh_token"), account.RefreshToken, account.ST)
	account.ST = account.RefreshToken
	sessionProviderToken := findString(payload, "provider_token")
	account.ProviderToken = firstNonEmpty(sessionProviderToken, account.ProviderToken)
	if c.cfg.PersistProviderRefreshToken {
		account.ProviderRefreshToken = firstNonEmpty(findString(payload, "provider_refresh_token"), account.ProviderRefreshToken)
	} else {
		account.ProviderRefreshToken = ""
	}
	refreshedFlowBearer := firstNonEmpty(findString(payload, "flow_bearer"), findString(payload, "flow_access_token"))
	if refreshedFlowBearer != "" {
		account.FlowBearer = refreshedFlowBearer
		account.AT = refreshedFlowBearer
	} else if strings.TrimSpace(sessionProviderToken) != "" {
		flowBearer, err := c.SaveGoogle(ctx, account)
		if err != nil {
			return account, fmt.Errorf("cookie protocol session found provider_token but FlowMusic bearer update failed: %w", err)
		}
		refreshedFlowBearer = flowBearer
		account.FlowBearer = refreshedFlowBearer
		account.AT = refreshedFlowBearer
	}
	if strings.TrimSpace(refreshedFlowBearer) == "" {
		return account, fmt.Errorf("cookie protocol session did not contain a FlowMusic bearer token")
	}
	account.AccessToken = refreshedFlowBearer
	now := time.Now().UTC()
	account.LastRefreshAt = &now
	account.LastRefreshResult = "cookie_protocol_flow_bearer_success"
	if expires := parseExpires(payload); expires != nil {
		account.ExpiresAt = expires
		account.ATExpires = expires
	} else if rawExpires := firstNonEmpty(findString(payload, "expires_at"), findString(payload, "expires")); rawExpires != "" {
		account.ATExpires = parseTime(rawExpires)
	}
	if email := findString(payload, "email"); email != "" {
		account.Email = email
	}
	if name := findString(payload, "name"); name != "" {
		account.Name = name
	}
	return account, nil
}

func withoutFlowBearer(account domain.Account) domain.Account {
	account.FlowBearer = ""
	account.AT = ""
	account.AccessToken = ""
	return account
}

func (c *FlowMusicClient) GetCredits(ctx context.Context, account domain.Account) (CreditInfo, error) {
	var (
		info       CreditInfo
		credits    map[string]any
		sub        map[string]any
		creditsErr error
		subErr     error
		wg         sync.WaitGroup
	)
	wg.Add(2)
	go func() {
		defer wg.Done()
		creditsErr = c.doJSON(ctx, account.ProxyURL, http.MethodGet, c.cfg.FlowMusicBaseURL+"/__api/billing/credits", &account, nil, &credits, nil)
	}()
	go func() {
		defer wg.Done()
		subErr = c.doJSON(ctx, account.ProxyURL, http.MethodGet, c.cfg.FlowMusicBaseURL+"/__api/billing/subscription", &account, nil, &sub, nil)
	}()
	wg.Wait()
	if creditsErr != nil {
		return info, creditsErr
	}
	if data, ok := credits["data"].(map[string]any); ok {
		info.CreditsRemaining = getFloat(data, "credits_remaining")
		info.TokensRemaining = getFloat(data, "tokens_remaining")
	}
	if subErr == nil {
		if data, ok := sub["data"].(map[string]any); ok {
			info.SubscriptionTier = getString(data, "subscription_tier")
		}
	}
	return info, nil
}

// UpstreamModelInfo mirrors GET /__api/models items returned by FlowMusic.
type UpstreamModelInfo struct {
	PublicName              string  `json:"public_name"`
	Label                   string  `json:"label"`
	Description             string  `json:"description"`
	Version                 string  `json:"version"`
	PaidTiersOnly           bool    `json:"paid_tiers_only"`
	IsDefault               bool    `json:"is_default"`
	MaxAudioUploadDurationS float64 `json:"max_audio_upload_duration_s"`
	MaxAudioUploadBytes     int64   `json:"max_audio_upload_bytes"`
}

func (c *FlowMusicClient) GetUpstreamModels(ctx context.Context, account domain.Account) ([]UpstreamModelInfo, error) {
	var resp struct {
		Models []UpstreamModelInfo `json:"models"`
	}
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodGet, c.cfg.FlowMusicBaseURL+"/__api/models", &account, nil, &resp, nil); err != nil {
		return nil, err
	}
	return resp.Models, nil
}

// GetClipStems fetches separated base64-encoded M4A stems via GET /__api/stems/clip/{clipID}.
// Uses streaming JSON decoding with a 256MB cap because 5-minute Lyria 4 tracks with
// multiple Base64 M4A stems easily exceed doJSON's 32MB limit.
func (c *FlowMusicClient) GetClipStems(ctx context.Context, account domain.Account, clipID string) (map[string]string, error) {
	clipID = strings.TrimSpace(clipID)
	if clipID == "" {
		return nil, fmt.Errorf("clip_id is required")
	}
	endpoint := c.cfg.FlowMusicBaseURL + "/__api/stems/clip/" + url.PathEscape(clipID)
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
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		uerr := &upstreamHTTPError{
			Operation:  "GET " + endpoint,
			StatusCode: resp.StatusCode,
			Body:       string(body),
		}
		if resp.StatusCode == http.StatusTooManyRequests {
			uerr.RetryAfter = parseRateLimitRetryAfter(resp.Header)
		}
		return nil, uerr
	}
	var payload struct {
		Stems map[string]string `json:"stems"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 256*1024*1024)).Decode(&payload); err != nil {
		return nil, err
	}
	return payload.Stems, nil
}

func (c *FlowMusicClient) StartConversation(ctx context.Context, account domain.Account, prompt, model string) (ConversationResult, error) {
	var body any = BuildConversationRequest(prompt, model)
	endpoint := "/__api/conversation"
	if flowModelSpec(model).Direct {
		body = BuildDirectToolCallRequest(prompt, model, newToolCallUUID())
		endpoint = "/__api/producer/tool-call"
	}
	var payload map[string]any
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodPost, c.cfg.FlowMusicBaseURL+endpoint, &account, body, &payload, nil); err != nil {
		return ConversationResult{}, err
	}
	result := ConversationResult{}
	jobID := conversationJobID(payload)
	if jobID == "" {
		return ConversationResult{}, fmt.Errorf("upstream response missing job_id")
	}
	result.JobID = jobID
	result.OperationIDs = findOperationIDs(payload)
	result.ClipIDs = findClipIDs(payload)
	return result, nil
}

func conversationJobID(payload map[string]any) string {
	return firstNonEmpty(
		findString(payload, "job_id"),
		findString(payload, "jobId"),
		findString(payload, "conversation_id"),
		getString(payload, "id"),
		getNestedString(payload, "data", "id"),
	)
}

func BuildConversationRequest(prompt, model string) ConversationRequest {
	modelSpec := flowModelSpec(model)
	selectedModel := strings.TrimSpace(modelSpec.SelectedModel)
	var selected any
	if selectedModel != "" {
		selected = selectedModel
	}
	return ConversationRequest{
		Parts: []ConversationPart{
			{Content: buildMusicGenerationPrompt(prompt), PartKind: "user-prompt"},
		},
		ClientContext: ConversationClientContext{
			SongQueue:           []any{},
			SelectedModel:       selected,
			LyricsIDMap:         map[string]any{},
			GhostwriterVersion:  modelSpec.GhostwriterVersion,
			ClarifyingQuestions: defaultClarifyingQuestionsOff(),
		},
		ModelName: modelSpec.FlowMusicModelName,
		Mode:      modelSpec.FlowMusicMode,
	}
}

// BuildDirectToolCallRequest invokes audio__create_song directly with the prompt
// verbatim except for newline/whitespace collapse (a sound_prompt containing line
// breaks fails upstream with "Error while streaming parts").
func BuildDirectToolCallRequest(prompt, model, toolCallID string) DirectToolCallRequest {
	spec := flowModelSpec(model)
	return DirectToolCallRequest{
		Part: DirectToolCallPart{
			ToolName: "audio__create_song",
			Args: map[string]any{
				"sound_prompt": collapsePromptWhitespace(prompt),
				"lyrics_id":    "",
				"title":        "",
				"seed":         nil,
				"image_id":     nil,
			},
			PartKind:   "tool-call",
			ToolCallID: toolCallID,
		},
		ClientContext: ConversationClientContext{
			SongQueue:           []any{},
			SelectedModel:       spec.SelectedModel,
			LyricsIDMap:         map[string]any{},
			GhostwriterVersion:  spec.GhostwriterVersion,
			ClarifyingQuestions: defaultClarifyingQuestionsOff(),
		},
	}
}

func collapsePromptWhitespace(prompt string) string {
	prompt = strings.TrimSpace(prompt)
	if prompt == "" {
		return ""
	}
	prevSpace := false
	for _, r := range prompt {
		if r == ' ' {
			if prevSpace {
				return strings.Join(strings.Fields(prompt), " ")
			}
			prevSpace = true
		} else if r == '\t' || r == '\n' || r == '\r' || (r >= 0x80 && unicode.IsSpace(r)) {
			return strings.Join(strings.Fields(prompt), " ")
		} else {
			prevSpace = false
		}
	}
	return prompt
}

func buildMusicGenerationPrompt(prompt string) string {
	prompt = compactMusicPrompt(prompt)
	if prompt == "" {
		return "instrumental music"
	}
	runes := []rune(prompt)
	const limit = 4000
	if len(runes) > limit {
		prompt = string(runes[:limit])
	}
	return prompt
}

func compactMusicPrompt(prompt string) string {
	prompt = strings.TrimSpace(prompt)
	if prompt == "" {
		return ""
	}
	if promptContainsExplicitLyrics(prompt) {
		prompt = strings.ReplaceAll(prompt, "\r\n", "\n")
		prompt = strings.ReplaceAll(prompt, "\r", "\n")
		lines := strings.Split(prompt, "\n")
		out := make([]string, 0, len(lines))
		blank := false
		for _, line := range lines {
			line = strings.Join(strings.Fields(strings.TrimSpace(line)), " ")
			if line == "" {
				if !blank && len(out) > 0 {
					out = append(out, "")
				}
				blank = true
				continue
			}
			out = append(out, line)
			blank = false
		}
		return strings.TrimSpace(strings.Join(out, "\n"))
	}
	return collapsePromptWhitespace(prompt)
}

func promptContainsExplicitLyrics(prompt string) bool {
	// Fast path: skip allocating strings.ToLower if none of the marker prefixes exist.
	hasBracket := strings.IndexByte(prompt, '[') >= 0
	hasLyricsWord := strings.Contains(prompt, "歌词") ||
		strings.Contains(prompt, "lyrics") ||
		strings.Contains(prompt, "Lyrics") ||
		strings.Contains(prompt, "LYRICS")
	if hasLyricsWord {
		return true
	}
	if !hasBracket {
		return false
	}
	lower := strings.ToLower(prompt)
	for _, marker := range [...]string{
		"[verse]", "[chorus]", "[bridge]", "[intro]", "[outro]", "[pre-chorus]",
		"[主歌]", "[副歌]", "[导歌]", "[桥段]", "[前奏]", "[尾奏]",
	} {
		if strings.Contains(lower, marker) {
			return true
		}
	}
	return false
}

var sseScannerBufPool = sync.Pool{
	New: func() any {
		buf := make([]byte, 0, 64*1024)
		return &buf
	},
}

func (c *FlowMusicClient) StreamMessages(ctx context.Context, account domain.Account, jobID string) (ConversationResult, error) {
	return c.streamMessages(ctx, account, jobID, nil, false)
}

func (c *FlowMusicClient) StreamMessagesWithEvents(ctx context.Context, account domain.Account, jobID string, onEvent func(ConversationStreamEvent)) (ConversationResult, error) {
	return c.streamMessages(ctx, account, jobID, onEvent, onEvent != nil)
}

func (c *FlowMusicClient) streamMessages(ctx context.Context, account domain.Account, jobID string, onEvent func(ConversationStreamEvent), emitTextDeltas bool) (ConversationResult, error) {
	result := ConversationResult{JobID: jobID}
	var cancel context.CancelFunc
	var idleTimedOut atomic.Bool
	idleTimeout := c.cfg.StreamIdleTimeout
	if idleTimeout > 0 {
		ctx, cancel = context.WithCancel(ctx)
		defer cancel()
	}
	streamURL := c.cfg.FlowMusicBaseURL + "/__api/messages/" + jobID + "/stream?last_id=0&tool_progress=true"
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
			Operation:  "stream messages",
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
	resetIdleTimer := func() {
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
	bufPtr := sseScannerBufPool.Get().(*[]byte)
	buf := (*bufPtr)[:0]
	defer func() {
		if cap(buf) <= 128*1024 {
			*bufPtr = buf[:0]
			sseScannerBufPool.Put(bufPtr)
		}
	}()
	scanner.Buffer(buf, 8*1024*1024)
	var currentEvent string
	var singleData string
	var multiData []string
	var hasData bool
	var firstLine = true
	var textBuf strings.Builder
	var finalParts []string
	var finalPartsLen int
	var sawToolReturn bool
	var sawTerminal bool
	const maxTextReplyBytes = 32 * 1024
	appendReplyText := func(chunk string) {
		if chunk == "" || textBuf.Len() >= maxTextReplyBytes {
			return
		}
		remaining := maxTextReplyBytes - textBuf.Len()
		if len(chunk) > remaining {
			chunk = chunk[:remaining]
		}
		_, _ = textBuf.WriteString(chunk)
	}
	recordFinalPartText := func(content string) {
		trimmed := strings.TrimSpace(content)
		if trimmed == "" || strings.Contains(trimmed, "<ui-hidden>") {
			return
		}
		if len(finalParts) > 0 {
			prev := finalParts[len(finalParts)-1]
			if prev == trimmed {
				return
			}
			// Upstream emits progressive part.content snapshots for the same text part;
			// replace the previous snapshot in-place when the newer one extends it.
			if strings.HasPrefix(trimmed, prev) {
				baseLen := finalPartsLen - len(prev)
				remaining := maxTextReplyBytes - baseLen
				if remaining <= 0 {
					return
				}
				if len(trimmed) > remaining {
					trimmed = trimmed[:remaining]
				}
				finalParts[len(finalParts)-1] = trimmed
				finalPartsLen = baseLen + len(trimmed)
				return
			}
		}
		if finalPartsLen >= maxTextReplyBytes {
			return
		}
		remaining := maxTextReplyBytes - finalPartsLen
		if len(trimmed) > remaining {
			trimmed = trimmed[:remaining]
		}
		finalParts = append(finalParts, trimmed)
		finalPartsLen += len(trimmed)
	}
	dispatchEvent := func(eventName, data string) (stop bool) {
		trimmed := strings.TrimSpace(data)
		if trimmed == "[DONE]" {
			sawTerminal = true
			return true
		}
		if trimmed == "" {
			if eventName == "final" {
				sawTerminal = true
				return true
			}
			return false
		}
		// Fast-path: streaming text delta frames dominate SSE traffic (100-400 per job)
		// and carry no clip/operation IDs or tool returns. Skip generic map unmarshaling,
		// deep tree walks, and RawEvents bloat while preserving the text reply cheaply.
		if isFastTextDeltaFrame(eventName, trimmed) {
			ev, rawDelta, rawContent, partKind := parseFastTextDeltaRaw(eventName, trimmed)
			isUserEcho := partKind == "user-prompt" || strings.Contains(rawDelta, "<ui-hidden>") || strings.Contains(rawContent, "<ui-hidden>")
			if !isUserEcho {
				if rawDelta != "" {
					result.HasTextReply = true
					appendReplyText(rawDelta)
				} else if rawContent != "" && (partKind == "" || partKind == "text") {
					result.HasTextReply = true
					recordFinalPartText(rawContent)
				}
			}
			if emitTextDeltas && onEvent != nil && !isUserEcho {
				onEvent(ev)
			}
			return false
		}
		result.RawEvents = append(result.RawEvents, trimmed)
		beforeOps := len(result.OperationIDs)
		beforeClips := len(result.ClipIDs)
		var parsed any
		if json.Unmarshal([]byte(trimmed), &parsed) == nil {
			collectIDsFromValue(parsed, &result)
			if payloadMap, ok := parsed.(map[string]any); ok {
				if eventName == "error" {
					result.StreamError = parseUpstreamStreamError(payloadMap, trimmed)
					if onEvent != nil {
						onEvent(ConversationStreamEvent{
							Event:       eventName,
							Data:        trimmed,
							TextContent: result.StreamError.Message,
						})
					}
					return false
				}
				event := parseConversationStreamEventFromMap(eventName, trimmed, payloadMap)
				if event.PartKind == "tool-return" {
					sawToolReturn = true
				} else if parts, ok := payloadMap["parts"].([]any); ok {
					for _, item := range parts {
						if pm, ok := item.(map[string]any); ok && getString(pm, "part_kind") == "tool-return" {
							sawToolReturn = true
							break
						}
					}
				}
				if event.PartKind == "text" {
					if rawDelta, _ := payloadMap["delta"].(string); rawDelta != "" && !strings.Contains(rawDelta, "<ui-hidden>") {
						result.HasTextReply = true
						appendReplyText(rawDelta)
					} else if event.TextContent != "" {
						recordFinalPartText(event.TextContent)
					}
				}
				for _, id := range event.OperationIDs {
					result.OperationIDs = appendUnique(result.OperationIDs, id)
				}
				for _, id := range event.ClipIDs {
					result.ClipIDs = appendUnique(result.ClipIDs, id)
				}
				if onEvent != nil {
					event.OperationIDs = append([]string(nil), result.OperationIDs[beforeOps:]...)
					event.ClipIDs = append([]string(nil), result.ClipIDs[beforeClips:]...)
					onEvent(event)
				}
			} else {
				if eventName == "error" {
					result.StreamError = parseUpstreamStreamError(nil, trimmed)
				}
				if onEvent != nil {
					onEvent(ConversationStreamEvent{
						Event:        eventName,
						Data:         trimmed,
						OperationIDs: append([]string(nil), result.OperationIDs[beforeOps:]...),
						ClipIDs:      append([]string(nil), result.ClipIDs[beforeClips:]...),
					})
				}
			}
		} else {
			if eventName == "error" {
				result.StreamError = parseUpstreamStreamError(nil, trimmed)
			}
			if onEvent != nil {
				onEvent(ConversationStreamEvent{Event: eventName, Data: trimmed})
			}
		}
		if eventName == "final" {
			sawTerminal = true
			return true
		}
		return false
	}
	for scanner.Scan() {
		line := scanner.Text()
		if firstLine {
			line = strings.TrimPrefix(line, "\uFEFF")
			firstLine = false
		}
		resetIdleTimer()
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
				if dispatchEvent(evName, data) {
					break
				}
			} else {
				if currentEvent == "final" {
					sawTerminal = true
					break
				}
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
	// If the stream ended immediately after a single-line [DONE] sentinel without
	// a trailing blank line, treat it as cleanly terminated.
	if scanner.Err() == nil && hasData && len(multiData) == 0 && strings.TrimSpace(singleData) == "[DONE]" {
		sawTerminal = true
	}
	// Prefer finalized assistant part.content (authoritative full message even when
	// SSE connects slightly after generation begins) over raw streaming deltas.
	if len(finalParts) > 0 {
		result.TextReply = strings.TrimSpace(strings.Join(finalParts, "\n\n"))
	} else if reply := strings.TrimSpace(textBuf.String()); reply != "" {
		result.TextReply = reply
	}
	if err := scanner.Err(); err != nil {
		if idleTimedOut.Load() {
			return result, fmt.Errorf("stream messages idle timeout after %s", idleTimeout)
		}
		return result, err
	}
	if result.StreamError != nil {
		return result, result.StreamError
	}
	if !sawTerminal && !sawToolReturn {
		return result, fmt.Errorf("upstream SSE stream ended before terminal event")
	}
	return result, nil
}

// scanSSELines implements WHATWG Server-Sent Events line splitting for CRLF, LF, and bare CR.
func scanSSELines(data []byte, atEOF bool) (advance int, token []byte, err error) {
	if atEOF && len(data) == 0 {
		return 0, nil, nil
	}
	for i := 0; i < len(data); i++ {
		if data[i] == '\n' {
			return i + 1, data[:i], nil
		}
		if data[i] == '\r' {
			if i+1 < len(data) {
				if data[i+1] == '\n' {
					return i + 2, data[:i], nil
				}
				return i + 1, data[:i], nil
			}
			if atEOF {
				return i + 1, data[:i], nil
			}
			// Wait for one more byte to see whether LF follows CR.
			return 0, nil, nil
		}
	}
	if atEOF {
		return len(data), data, nil
	}
	return 0, nil, nil
}

func isFastTextDeltaFrame(eventName, data string) bool {
	if eventName != "part" {
		return false
	}
	if !strings.Contains(data, `"delta"`) {
		return false
	}
	for _, needle := range [...]string{"clip", "operation", "op_id", "opId", "tool-", "clarifying", "song_plan", "lyrics_id", "conversation_id"} {
		if strings.Contains(data, needle) {
			return false
		}
	}
	return true
}

func parseFastTextDeltaRaw(eventName, data string) (ConversationStreamEvent, string, string, string) {
	var env struct {
		Status string `json:"status"`
		Delta  string `json:"delta"`
		Part   struct {
			PartKind string `json:"part_kind"`
			Content  string `json:"content"`
		} `json:"part"`
	}
	rawBytes := unsafe.Slice(unsafe.StringData(data), len(data))
	_ = json.Unmarshal(rawBytes, &env)
	partKind := strings.TrimSpace(env.Part.PartKind)
	if partKind == "" {
		partKind = "text"
	}
	return ConversationStreamEvent{
		Event:       eventName,
		Data:        data,
		Status:      strings.TrimSpace(env.Status),
		PartKind:    partKind,
		TextDelta:   strings.TrimSpace(env.Delta),
		TextContent: strings.TrimSpace(env.Part.Content),
	}, env.Delta, env.Part.Content, strings.TrimSpace(env.Part.PartKind)
}

func parseFastTextDeltaEvent(eventName, data string) ConversationStreamEvent {
	ev, _, _, _ := parseFastTextDeltaRaw(eventName, data)
	return ev
}

func (c *FlowMusicClient) PollClips(ctx context.Context, account domain.Account, ids []string, deadline time.Time) ([]string, error) {
	return c.PollClipsWithProgress(ctx, account, ids, deadline, nil)
}

func (c *FlowMusicClient) PollClipsWithProgress(ctx context.Context, account domain.Account, ids []string, deadline time.Time, onStatus func(ClipPollStatus)) ([]string, error) {
	cleanIDs := make([]string, 0, len(ids))
	for _, id := range ids {
		if id = strings.TrimSpace(id); id != "" {
			cleanIDs = appendUnique(cleanIDs, id)
		}
	}
	seen := map[string]struct{}{}
	var lastErr error
	reportedErrors := map[string]struct{}{}
	lastHeartbeat := time.Time{}

	type pollItemResult struct {
		id      string
		payload map[string]any
		err     error
	}

	pollInterval := 500 * time.Millisecond
	timer := time.NewTimer(pollInterval)
	timer.Stop()
	defer timer.Stop()

	for time.Now().Before(deadline) {
		results := make([]pollItemResult, len(cleanIDs))
		if len(cleanIDs) == 1 {
			var payload map[string]any
			err := c.doJSON(ctx, account.ProxyURL, http.MethodGet, c.cfg.FlowMusicBaseURL+"/__api/audio-create-song-status/"+cleanIDs[0], &account, nil, &payload, nil)
			results[0] = pollItemResult{id: cleanIDs[0], payload: payload, err: err}
		} else if len(cleanIDs) > 1 {
			var wg sync.WaitGroup
			for i, id := range cleanIDs {
				wg.Add(1)
				go func(idx int, opID string) {
					defer wg.Done()
					var payload map[string]any
					err := c.doJSON(ctx, account.ProxyURL, http.MethodGet, c.cfg.FlowMusicBaseURL+"/__api/audio-create-song-status/"+opID, &account, nil, &payload, nil)
					results[idx] = pollItemResult{id: opID, payload: payload, err: err}
				}(i, id)
			}
			wg.Wait()
		}

		for _, item := range results {
			if item.err != nil {
				if isAuthFailure(item.err) {
					return mapKeys(seen), item.err
				}
				_, reported := reportedErrors[item.id]
				if onStatus != nil && !reported {
					onStatus(ClipPollStatus{OperationID: item.id, Error: item.err.Error(), ClipIDs: mapKeys(seen)})
				}
				reportedErrors[item.id] = struct{}{}
				lastErr = item.err
				continue
			}
			status := ClipPollStatus{
				OperationID: item.id,
				Status:      firstNonEmpty(findString(item.payload, "status"), findString(item.payload, "state")),
				Progress:    findValue(item.payload, "progress"),
			}
			for _, clipID := range findClipIDs(item.payload) {
				seen[clipID] = struct{}{}
			}
			status.ClipIDs = mapKeys(seen)
			if onStatus != nil {
				onStatus(status)
			}
		}
		if len(seen) > 0 {
			return mapKeys(seen), nil
		}
		if onStatus != nil && time.Since(lastHeartbeat) >= 15*time.Second {
			onStatus(ClipPollStatus{Status: "waiting", ClipIDs: mapKeys(seen)})
			lastHeartbeat = time.Now()
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			break
		}
		wait := pollInterval
		if wait > remaining {
			wait = remaining
		}
		if pollInterval < time.Second {
			pollInterval = time.Second
		} else if pollInterval < 3*time.Second {
			pollInterval += time.Second
		}
		timer.Reset(wait)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
	if lastErr != nil {
		return mapKeys(seen), fmt.Errorf("poll clips timed out while waiting for upstream song status")
	}
	return mapKeys(seen), fmt.Errorf("poll clips timed out without clip ids")
}

func (c *FlowMusicClient) GetClips(ctx context.Context, account domain.Account, clipIDs []string) ([]ClipResult, error) {
	if len(clipIDs) == 0 {
		return nil, nil
	}
	body := map[string]any{"clip_ids": clipIDs}
	var payload map[string]any
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodPost, c.cfg.FlowMusicBaseURL+"/__api/clips", &account, body, &payload, nil); err != nil {
		return nil, err
	}
	out := clipsFromPayload(payload)
	return orderClipsByIDs(out, clipIDs), nil
}

func clipHasReadyAudio(clip ClipResult) bool {
	return strings.TrimSpace(clip.AudioURL) != "" || strings.TrimSpace(clip.WavURL) != ""
}

func readyClipsOnly(clips []ClipResult) []ClipResult {
	out := make([]ClipResult, 0, len(clips))
	for _, c := range clips {
		if clipHasReadyAudio(c) {
			out = append(out, c)
		}
	}
	return out
}

// WaitForClipsReady polls POST /__api/clips until every requested clip has a ready
// audio URL (or until deadline). If clips are already ready on the first fetch, it
// returns immediately with zero delay. This handles Mono/async flows where FlowMusic
// emits clip_id_a before audio rendering completes.
func (c *FlowMusicClient) WaitForClipsReady(
	ctx context.Context,
	account domain.Account,
	clipIDs []string,
	deadline time.Time,
	onProgress func(stage, message string),
) ([]ClipResult, error) {
	cleanIDs := uniqueStrings(clipIDs)
	if len(cleanIDs) == 0 {
		return nil, nil
	}
	pollInterval := 500 * time.Millisecond
	timer := time.NewTimer(pollInterval)
	timer.Stop()
	defer timer.Stop()

	var firstPartialAt time.Time
	var lastReady []ClipResult
	var lastErr error
	attempt := 0

	for {
		attempt++
		clips, err := c.GetClips(ctx, account, cleanIDs)
		if err != nil {
			if isAuthFailure(err) || isNonRetryableAccountFailure(err) {
				return lastReady, err
			}
			lastErr = err
		} else {
			ready := readyClipsOnly(clips)
			if len(ready) >= len(cleanIDs) {
				return ready, nil
			}
			if len(ready) > 0 {
				lastReady = ready
				if firstPartialAt.IsZero() {
					firstPartialAt = time.Now()
				}
				// If one of multiple clips (e.g. A/B track) is ready and the other does not
				// materialize within 15s, return the ready clip(s) cleanly.
				if time.Since(firstPartialAt) >= 15*time.Second {
					return lastReady, nil
				}
			}
			if onProgress != nil && (attempt == 1 || attempt%5 == 0) {
				onProgress("polling", fmt.Sprintf("等待音频渲染完成 (%d/%d)...", len(ready), len(cleanIDs)))
			}
		}

		remaining := time.Until(deadline)
		if remaining <= 0 {
			break
		}
		wait := pollInterval
		if wait > remaining {
			wait = remaining
		}
		if pollInterval < time.Second {
			pollInterval = time.Second
		} else if pollInterval < 3*time.Second {
			pollInterval += time.Second
		}
		timer.Reset(wait)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			return lastReady, ctx.Err()
		case <-timer.C:
		}
	}
	if len(lastReady) > 0 {
		return lastReady, nil
	}
	if lastErr != nil {
		return nil, lastErr
	}
	return nil, fmt.Errorf("clips %v did not become ready with audio before timeout", cleanIDs)
}

func clipsFromPayload(payload map[string]any) []ClipResult {
	raw := findValue(payload, "clips")
	if raw == nil {
		raw = findValue(payload, "data")
	}
	switch typed := raw.(type) {
	case map[string]any:
		out := make([]ClipResult, 0, len(typed))
		for id, item := range typed {
			if m, ok := item.(map[string]any); ok {
				out = append(out, clipFromMap(m, id))
			}
		}
		return out
	case []any:
		out := make([]ClipResult, 0, len(typed))
		for _, item := range typed {
			if m, ok := item.(map[string]any); ok {
				out = append(out, clipFromMap(m, ""))
			}
		}
		return out
	default:
		return nil
	}
}

func orderClipsByIDs(clips []ClipResult, ids []string) []ClipResult {
	if len(clips) < 2 || len(ids) == 0 {
		return clips
	}
	byID := make(map[string][]ClipResult, len(clips))
	for _, clip := range clips {
		byID[clip.ID] = append(byID[clip.ID], clip)
	}
	out := make([]ClipResult, 0, len(clips))
	used := make(map[string]int, len(clips))
	for _, id := range ids {
		id = strings.TrimSpace(id)
		if id == "" {
			continue
		}
		items := byID[id]
		index := used[id]
		if index >= len(items) {
			continue
		}
		out = append(out, items[index])
		used[id] = index + 1
	}
	for _, clip := range clips {
		if used[clip.ID] > 0 {
			used[clip.ID]--
			continue
		}
		out = append(out, clip)
	}
	if len(out) == len(clips) {
		return out
	}
	return clips
}

func clipFromMap(item map[string]any, fallbackID string) ClipResult {
	lyrics, lyricsID := clipLyrics(item)
	return ClipResult{
		ID:              firstNonEmpty(getString(item, "id"), getString(item, "clip_id"), getString(item, "clipId"), fallbackID),
		Title:           findString(item, "title"),
		AudioURL:        mediaURL(item, "audio", "audio_url", "audioUrl", "mp3_url", "mp3Url", "m4a_url", "m4aUrl"),
		WavURL:          mediaURL(item, "wav", "wav_url", "wavUrl", "wave_url", "waveUrl"),
		ImageURL:        mediaURL(item, "image", "image_url", "imageUrl", "cover_url", "coverUrl"),
		VideoURL:        mediaURL(item, "video", "video_url", "videoUrl", "avi_url", "aviUrl", "mp4_url", "mp4Url"),
		Lyrics:          lyrics,
		LyricsID:        lyricsID,
		SoundPrompt:     firstNonEmpty(getNestedString(item, "operation", "sound_prompt"), getString(item, "sound_prompt"), findString(item, "sound_prompt")),
		OperationID:     firstNonEmpty(getString(item, "op_id"), getString(item, "operation_id"), getString(item, "operationId"), getNestedString(item, "operation", "id")),
		OperationType:   firstNonEmpty(getString(item, "op_type"), getString(item, "operation_type"), getNestedString(item, "operation", "op_type")),
		DurationSeconds: clipDurationSeconds(item),
		CreatedAt:       getString(item, "created_at"),
	}
}

func clipLyrics(item map[string]any) (string, string) {
	raw, ok := directValue(item, "lyrics")
	if !ok || raw == nil {
		return firstNonEmpty(getString(item, "lyrics_text"), getString(item, "lyricsText")), getString(item, "lyrics_id")
	}
	switch typed := raw.(type) {
	case string:
		return strings.TrimSpace(typed), getString(item, "lyrics_id")
	case map[string]any:
		if value, ok := directValue(typed, "value"); ok {
			if valueMap, ok := value.(map[string]any); ok {
				return firstNonEmpty(getString(valueMap, "text"), getString(valueMap, "lyrics")), firstNonEmpty(getString(valueMap, "id"), getString(item, "lyrics_id"))
			}
			if text := scalarString(value); text != "" {
				return text, firstNonEmpty(getString(typed, "id"), getString(item, "lyrics_id"))
			}
		}
		return firstNonEmpty(getString(typed, "text"), getString(typed, "lyrics")), firstNonEmpty(getString(typed, "id"), getString(item, "lyrics_id"))
	default:
		return scalarString(typed), getString(item, "lyrics_id")
	}
}

func clipDurationSeconds(item map[string]any) float64 {
	raw, ok := directValue(item, "duration")
	if !ok || raw == nil {
		if n, ok := findNumeric(item, "duration_seconds"); ok {
			return n
		}
		return 0
	}
	if n, ok := numericValue(raw); ok {
		return n
	}
	if m, ok := raw.(map[string]any); ok {
		if value, ok := directValue(m, "value"); ok {
			if n, ok := numericValue(value); ok {
				return n
			}
		}
	}
	return 0
}

func mediaURL(item map[string]any, objectKey string, aliases ...string) string {
	for _, key := range aliases {
		if url := findString(item, key); url != "" {
			return url
		}
	}
	if raw, ok := directValue(item, objectKey); ok {
		if url := mediaValueURL(raw, aliases...); url != "" {
			return url
		}
	}
	if url := findString(item, objectKey); url != "" {
		return url
	}
	return ""
}

func mediaValueURL(value any, aliases ...string) string {
	if s := scalarString(value); s != "" {
		return s
	}
	switch typed := value.(type) {
	case map[string]any:
		keys := append([]string{"url", "src", "href", "download_url", "downloadUrl"}, aliases...)
		for _, key := range keys {
			if s := getString(typed, key); s != "" {
				return s
			}
		}
		for _, key := range keys {
			if s := findString(typed, key); s != "" {
				return s
			}
		}
	case []any:
		for _, child := range typed {
			if s := mediaValueURL(child, aliases...); s != "" {
				return s
			}
		}
	}
	return ""
}

func (c *FlowMusicClient) getHTTPClient(proxyURL string) *http.Client {
	client, err := c.getHTTPClientForAccount(0, proxyURL)
	if err != nil {
		return &http.Client{Timeout: c.cfg.UpstreamTimeout, Transport: errorRoundTripper{err: err}}
	}
	return client
}

func (c *FlowMusicClient) getHTTPClientForAccount(accountID int64, proxyURL string) (*http.Client, error) {
	proxyURL = strings.TrimSpace(proxyURL)
	key := httpClientKey{accountID: accountID, proxyURL: proxyURL}
	c.mu.RLock()
	if client, ok := c.httpClients[key]; ok {
		c.mu.RUnlock()
		return client, nil
	}
	c.mu.RUnlock()

	if _, err := ParseAndValidateProxyURL(proxyURL, c.cfg.StrictProxy); err != nil {
		return nil, err
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.httpClients == nil {
		c.httpClients = make(map[httpClientKey]*http.Client)
	}
	if client, ok := c.httpClients[key]; ok {
		return client, nil
	}
	transport, err := newPooledTransport(c.cfg, proxyURL)
	if err != nil {
		return nil, err
	}
	client := &http.Client{
		Timeout:   c.cfg.UpstreamTimeout,
		Transport: transport,
	}
	c.httpClients[key] = client
	if c.streamClients == nil {
		c.streamClients = make(map[httpClientKey]*http.Client)
	}
	c.streamClients[key] = &http.Client{
		Timeout:   0,
		Transport: transport,
	}
	return client, nil
}

func (c *FlowMusicClient) getStreamHTTPClientForAccount(accountID int64, proxyURL string) (*http.Client, error) {
	proxyURL = strings.TrimSpace(proxyURL)
	key := httpClientKey{accountID: accountID, proxyURL: proxyURL}
	c.mu.RLock()
	if client, ok := c.streamClients[key]; ok {
		c.mu.RUnlock()
		return client, nil
	}
	c.mu.RUnlock()
	if _, err := c.getHTTPClientForAccount(accountID, proxyURL); err != nil {
		return nil, err
	}
	c.mu.RLock()
	client := c.streamClients[key]
	c.mu.RUnlock()
	return client, nil
}

func (c *FlowMusicClient) doJSON(ctx context.Context, proxyURL, method, url string, account *domain.Account, body any, out any, mutate func(*http.Request)) error {
	var accountID int64
	if account != nil {
		accountID = account.ID
	}
	return c.doJSONForAccount(ctx, accountID, proxyURL, method, url, account, body, out, mutate)
}

func (c *FlowMusicClient) doJSONForAccount(ctx context.Context, accountID int64, proxyURL, method, url string, account *domain.Account, body any, out any, mutate func(*http.Request)) error {
	return c.doJSONForAccountOptions(ctx, accountID, proxyURL, method, url, account, body, out, false, mutate)
}

func (c *FlowMusicClient) doJSONForAccountOptions(ctx context.Context, accountID int64, proxyURL, method, url string, account *domain.Account, body any, out any, noRedirect bool, mutate func(*http.Request)) error {
	var reader io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return err
		}
		reader = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, url, reader)
	if err != nil {
		return err
	}
	if account != nil {
		c.applyFlowHeaders(req, account)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if mutate != nil {
		mutate(req)
	}
	httpClient, err := c.getHTTPClientForAccount(accountID, proxyURL)
	if err != nil {
		return err
	}
	if noRedirect {
		cloned := *httpClient
		cloned.CheckRedirect = func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		}
		httpClient = &cloned
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	respBody, err := io.ReadAll(io.LimitReader(resp.Body, 32*1024*1024))
	if err != nil {
		return err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		uerr := &upstreamHTTPError{
			Operation:  method + " " + url,
			StatusCode: resp.StatusCode,
			Body:       string(respBody),
		}
		if resp.StatusCode == http.StatusTooManyRequests {
			uerr.RetryAfter = parseRateLimitRetryAfter(resp.Header)
		}
		return uerr
	}
	if out == nil || len(respBody) == 0 {
		return nil
	}
	return json.Unmarshal(respBody, out)
}

func (c *FlowMusicClient) applyFlowHeaders(req *http.Request, account *domain.Account) {
	req.Header.Set("Accept", "*/*")
	req.Header.Set("Origin", c.cfg.FlowMusicBaseURL)
	req.Header.Set("Referer", c.cfg.FlowMusicBaseURL+"/")
	req.Header.Set("User-Agent", defaultChromeUserAgent)
	if account == nil {
		return
	}
	// Prefer explicit AT / FlowBearer over stale Cookies JWT.
	bearer := normalizeBearerToken(firstNonEmpty(account.AT, account.FlowBearer))
	if bearer == "" {
		bearer = extractSupabaseJWT(account.Cookies)
	}
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	// Never embed refresh_token or provider_refresh_token in outbound Cookie headers.
	if cookie := sanitizeOutboundCookie(account.Cookies); cookie != "" {
		req.Header.Set("Cookie", cookie)
	}
}

var (
	supabaseJWTCache     sync.Map
	supabaseJWTCacheSize atomic.Int64
)

const maxSupabaseJWTCacheEntries = 4096

func extractSupabaseJWT(cookieValue string) string {
	if cookieValue == "" || !strings.Contains(cookieValue, "sb-sb-auth-token.") {
		return ""
	}
	if cached, ok := supabaseJWTCache.Load(cookieValue); ok {
		return cached.(string)
	}
	token := parseSupabaseJWTFromCookie(cookieValue)
	if supabaseJWTCacheSize.Load() < maxSupabaseJWTCacheEntries {
		if _, loaded := supabaseJWTCache.LoadOrStore(cookieValue, token); !loaded {
			supabaseJWTCacheSize.Add(1)
		}
	}
	return token
}

func parseSupabaseSessionFromCookie(cookieValue string) map[string]any {
	const prefix = "sb-sb-auth-token."
	var chunks [8]string
	maxIdx := -1
	var extra map[int]string

	rest := cookieValue
	for len(rest) > 0 {
		var part string
		if sep := strings.IndexByte(rest, ';'); sep >= 0 {
			part = strings.TrimSpace(rest[:sep])
			rest = rest[sep+1:]
		} else {
			part = strings.TrimSpace(rest)
			rest = ""
		}
		if !strings.HasPrefix(part, prefix) {
			continue
		}
		eq := strings.IndexByte(part, '=')
		if eq <= len(prefix) {
			continue
		}
		idx, err := strconv.Atoi(part[len(prefix):eq])
		if err != nil || idx < 0 {
			continue
		}
		val := part[eq+1:]
		if idx < len(chunks) {
			chunks[idx] = val
		} else {
			if extra == nil {
				extra = make(map[int]string)
			}
			extra[idx] = val
		}
		if idx > maxIdx {
			maxIdx = idx
		}
	}
	if maxIdx < 0 {
		return nil
	}
	var b strings.Builder
	for i := 0; i <= maxIdx; i++ {
		var chunk string
		if i < len(chunks) {
			chunk = chunks[i]
		} else if extra != nil {
			chunk = extra[i]
		}
		if chunk == "" {
			break
		}
		b.WriteString(chunk)
	}
	full := strings.TrimPrefix(b.String(), "base64-")
	if full == "" {
		return nil
	}
	if pad := (4 - len(full)%4) % 4; pad > 0 {
		full += strings.Repeat("=", pad)
	}
	data, err := base64.StdEncoding.DecodeString(full)
	if err != nil {
		return nil
	}
	var session map[string]any
	if err := json.Unmarshal(data, &session); err != nil {
		return nil
	}
	return session
}

func parseSupabaseJWTFromCookie(cookieValue string) string {
	session := parseSupabaseSessionFromCookie(cookieValue)
	if session == nil {
		return ""
	}
	return getString(session, "access_token")
}

func extractRefreshTokenFromCookie(cookieValue string) string {
	session := parseSupabaseSessionFromCookie(cookieValue)
	if session == nil {
		return ""
	}
	return getString(session, "refresh_token")
}

var (
	sanitizedCookieCache     sync.Map
	sanitizedCookieCacheSize atomic.Int64
)

// sanitizeOutboundCookie removes refresh_token and provider_refresh_token from
// sb-sb-auth-token.* cookies so single-use refresh tokens are never transmitted
// on outbound FlowMusic API requests. Results are cached by raw cookie value.
func sanitizeOutboundCookie(cookieValue string) string {
	if cookieValue == "" {
		return ""
	}
	if cached, ok := sanitizedCookieCache.Load(cookieValue); ok {
		return cached.(string)
	}
	trimmed := strings.TrimSpace(cookieValue)
	if trimmed == "" {
		return ""
	}
	result := trimmed
	if strings.Contains(trimmed, "sb-sb-auth-token.") {
		session := parseSupabaseSessionFromCookie(trimmed)
		otherParts := make([]string, 0, 8)
		for _, rawPart := range strings.Split(trimmed, ";") {
			part := strings.TrimSpace(rawPart)
			if part == "" || strings.HasPrefix(part, "sb-sb-auth-token.") {
				continue
			}
			otherParts = append(otherParts, part)
		}
		if session != nil {
			delete(session, "refresh_token")
			delete(session, "provider_refresh_token")
			if sanitized := buildSupabaseAuthCookie(session, nil); sanitized != "" {
				otherParts = append(otherParts, sanitized)
			}
		}
		result = strings.Join(otherParts, "; ")
	}
	if sanitizedCookieCacheSize.Load() < maxSupabaseJWTCacheEntries {
		if _, loaded := sanitizedCookieCache.LoadOrStore(cookieValue, result); !loaded {
			sanitizedCookieCacheSize.Add(1)
		}
	}
	return result
}

var (
	jwtExpiryCache     sync.Map // string (jwt) -> int64 (unix seconds, 0 = none/invalid)
	jwtExpiryCacheSize atomic.Int64
)

func extractJWTExpiry(jwt string) *time.Time {
	jwt = strings.TrimSpace(jwt)
	dot1 := strings.IndexByte(jwt, '.')
	if dot1 < 0 {
		return nil
	}
	if cached, ok := jwtExpiryCache.Load(jwt); ok {
		sec := cached.(int64)
		if sec <= 0 {
			return nil
		}
		t := time.Unix(sec, 0).UTC()
		return &t
	}
	rest := jwt[dot1+1:]
	dot2 := strings.IndexByte(rest, '.')
	raw := rest
	if dot2 >= 0 {
		raw = rest[:dot2]
	}
	if raw == "" {
		return nil
	}
	data, err := base64.RawURLEncoding.DecodeString(strings.TrimRight(raw, "="))
	if err != nil {
		pad := (4 - len(raw)%4) % 4
		data, err = base64.StdEncoding.DecodeString(raw + strings.Repeat("=", pad))
		if err != nil {
			storeJWTExpiryCache(jwt, 0)
			return nil
		}
	}
	var claims struct {
		Exp int64 `json:"exp"`
	}
	if err := json.Unmarshal(data, &claims); err != nil || claims.Exp <= 0 {
		storeJWTExpiryCache(jwt, 0)
		return nil
	}
	storeJWTExpiryCache(jwt, claims.Exp)
	t := time.Unix(claims.Exp, 0).UTC()
	return &t
}

func storeJWTExpiryCache(jwt string, exp int64) {
	if jwtExpiryCacheSize.Load() >= maxSupabaseJWTCacheEntries {
		return
	}
	if _, loaded := jwtExpiryCache.LoadOrStore(jwt, exp); !loaded {
		jwtExpiryCacheSize.Add(1)
	}
}

// isAuthRejection returns true ONLY when Supabase returns a permanent refresh-token
// rejection (HTTP 400 or 401 with JSON containing invalid_grant, refresh_token_not_found,
// or refresh_token_already_used). Cloudflare HTML 403, 408, 429, and 5xx MUST return false.
func isAuthRejection(statusCode int, body string) bool {
	if statusCode != http.StatusBadRequest && statusCode != http.StatusUnauthorized {
		return false
	}
	trimmed := strings.TrimSpace(body)
	if trimmed == "" || !strings.HasPrefix(trimmed, "{") {
		return false
	}
	var payload map[string]any
	if err := json.Unmarshal([]byte(trimmed), &payload); err != nil {
		return false
	}
	fields := []string{
		getString(payload, "error"),
		getString(payload, "error_code"),
		getString(payload, "error_description"),
		getString(payload, "msg"),
		getString(payload, "message"),
	}
	joined := strings.ToLower(strings.Join(fields, " "))
	return strings.Contains(joined, "invalid_grant") ||
		strings.Contains(joined, "refresh_token_not_found") ||
		strings.Contains(joined, "refresh_token_already_used")
}


func extractRefreshTokenFromJWT(jwt string) string {
	parts := strings.SplitN(jwt, ".", 3)
	if len(parts) < 2 {
		return ""
	}
	pad := (4 - len(parts[1])%4) % 4
	raw := parts[1] + strings.Repeat("=", pad)
	data, err := base64.StdEncoding.DecodeString(raw)
	if err != nil {
		return ""
	}
	var payload struct {
		RefreshToken string `json:"refresh_token"`
	}
	if err := json.Unmarshal(data, &payload); err != nil {
		return ""
	}
	return strings.TrimSpace(payload.RefreshToken)
}

func normalizeBearerToken(value string) string {
	value = strings.TrimSpace(value)
	if len(value) >= 7 && strings.EqualFold(value[:6], "bearer") && (value[6] == ' ' || value[6] == '\t') {
		return strings.TrimSpace(value[7:])
	}
	return value
}

func flowModelSpec(model string) domain.GenerationModel {
	spec, ok := domain.ResolveGenerationModel(model)
	if ok {
		return spec
	}
	spec, _ = domain.ResolveGenerationModel(domain.DefaultGenerationModelID)
	return spec
}

func isSongGenerationTool(toolName string) bool {
	switch toolName {
	case "audio__create_song", "audio__create_song_async", "lyria__generate_song", "lyria__generate_song_async":
		return true
	default:
		return false
	}
}

func isSongPlanTool(toolName string) bool {
	return toolName == "lyria__write_song_plan" || toolName == "lyrics__create"
}

func collectIDs(data string, result *ConversationResult) {
	var payload any
	if json.Unmarshal([]byte(data), &payload) == nil {
		collectIDsFromValue(payload, result)
	}
}

func collectIDsFromValue(payload any, result *ConversationResult) {
	for _, id := range findOperationIDs(payload) {
		result.OperationIDs = appendUnique(result.OperationIDs, id)
	}
	for _, id := range findClipIDs(payload) {
		result.ClipIDs = appendUnique(result.ClipIDs, id)
	}
}

type ssePartFastEnvelope struct {
	Status string              `json:"status"`
	Delta  string              `json:"delta"`
	Part   *ssePartFastPayload `json:"part"`
}

type ssePartFastPayload struct {
	PartKind string          `json:"part_kind"`
	ToolName string          `json:"tool_name"`
	Args     json.RawMessage `json:"args"`
	Content  json.RawMessage `json:"content"`
}

type sseToolArgsFast struct {
	Title       string `json:"title"`
	SoundPrompt string `json:"sound_prompt"`
	UserIntent  string `json:"user_intent"`
}

type sseToolContentFast struct {
	OperationID       string   `json:"operation_id"`
	OperationIDA      string   `json:"operation_id_a"`
	OperationIDB      string   `json:"operation_id_b"`
	OperationIDs      []string `json:"operation_ids"`
	OperationIDCamel  string   `json:"operationId"`
	OperationIDACamel string   `json:"operationIdA"`
	OperationIDBCamel string   `json:"operationIdB"`
	OperationIDsCamel []string `json:"operationIds"`
	OpID              string   `json:"op_id"`
	OpIDs             []string `json:"op_ids"`
	OpIDCamel         string   `json:"opId"`
	OpIDsCamel        []string `json:"opIds"`
	ClipID            string   `json:"clip_id"`
	ClipIDA           string   `json:"clip_id_a"`
	ClipIDB           string   `json:"clip_id_b"`
	ResultClipID      string   `json:"result_clip_id"`
	OutputClipID      string   `json:"output_clip_id"`
	ClipIDs           []string `json:"clip_ids"`
	ClipIDCamel       string   `json:"clipId"`
	ClipIDACamel      string   `json:"clipIdA"`
	ClipIDBCamel      string   `json:"clipIdB"`
	ResultClipIDCamel string   `json:"resultClipId"`
	OutputClipIDCamel string   `json:"outputClipId"`
	ClipIDsCamel      []string `json:"clipIds"`
}

type ssePartFlatObjectEnvelope struct {
	Status string `json:"status"`
	Delta  string `json:"delta"`
	Part   struct {
		PartKind string             `json:"part_kind"`
		ToolName string             `json:"tool_name"`
		Args     sseToolArgsFast    `json:"args"`
		Content  sseToolContentFast `json:"content"`
	} `json:"part"`
}

func appendNonEmptyUnique(dst []string, val string) []string {
	if val == "" {
		return dst
	}
	return appendUnique(dst, val)
}

func applyToolContentFast(event *ConversationStreamEvent, c *sseToolContentFast) {
	event.OperationIDs = appendNonEmptyUnique(event.OperationIDs, c.OperationID)
	event.OperationIDs = appendNonEmptyUnique(event.OperationIDs, c.OperationIDA)
	event.OperationIDs = appendNonEmptyUnique(event.OperationIDs, c.OperationIDB)
	event.OperationIDs = appendNonEmptyUnique(event.OperationIDs, c.OperationIDCamel)
	event.OperationIDs = appendNonEmptyUnique(event.OperationIDs, c.OperationIDACamel)
	event.OperationIDs = appendNonEmptyUnique(event.OperationIDs, c.OperationIDBCamel)
	event.OperationIDs = appendNonEmptyUnique(event.OperationIDs, c.OpID)
	event.OperationIDs = appendNonEmptyUnique(event.OperationIDs, c.OpIDCamel)
	for _, id := range c.OperationIDs {
		event.OperationIDs = appendUnique(event.OperationIDs, id)
	}
	for _, id := range c.OperationIDsCamel {
		event.OperationIDs = appendUnique(event.OperationIDs, id)
	}
	for _, id := range c.OpIDs {
		event.OperationIDs = appendUnique(event.OperationIDs, id)
	}
	for _, id := range c.OpIDsCamel {
		event.OperationIDs = appendUnique(event.OperationIDs, id)
	}
	event.ClipIDs = appendNonEmptyUnique(event.ClipIDs, c.ClipID)
	event.ClipIDs = appendNonEmptyUnique(event.ClipIDs, c.ClipIDA)
	event.ClipIDs = appendNonEmptyUnique(event.ClipIDs, c.ClipIDB)
	event.ClipIDs = appendNonEmptyUnique(event.ClipIDs, c.ResultClipID)
	event.ClipIDs = appendNonEmptyUnique(event.ClipIDs, c.OutputClipID)
	event.ClipIDs = appendNonEmptyUnique(event.ClipIDs, c.ClipIDCamel)
	event.ClipIDs = appendNonEmptyUnique(event.ClipIDs, c.ClipIDACamel)
	event.ClipIDs = appendNonEmptyUnique(event.ClipIDs, c.ClipIDBCamel)
	event.ClipIDs = appendNonEmptyUnique(event.ClipIDs, c.ResultClipIDCamel)
	event.ClipIDs = appendNonEmptyUnique(event.ClipIDs, c.OutputClipIDCamel)
	for _, id := range c.ClipIDs {
		event.ClipIDs = appendUnique(event.ClipIDs, id)
	}
	for _, id := range c.ClipIDsCamel {
		event.ClipIDs = appendUnique(event.ClipIDs, id)
	}
}

func parseConversationStreamEvent(eventName, data string) ConversationStreamEvent {
	event := ConversationStreamEvent{Event: eventName, Data: data}
	if len(data) == 0 {
		return event
	}
	// Read-only zero-copy byte view for json.Unmarshal.
	rawBytes := unsafe.Slice(unsafe.StringData(data), len(data))

	// Single-pass fast path: flat tool-call / tool-return frame whose content is a flat JSON object.
	if idx := bytes.Index(rawBytes, []byte(`"content":{`)); idx > 0 {
		afterContent := rawBytes[idx+len(`"content":{`):]
		// Ensure content itself has no nested object '{' (nested objects need deep walk).
		closeIdx := bytes.IndexByte(afterContent, '}')
		openIdx := bytes.IndexByte(afterContent, '{')
		if openIdx < 0 || (closeIdx >= 0 && closeIdx < openIdx) {
			var flat ssePartFlatObjectEnvelope
			if err := json.Unmarshal(rawBytes, &flat); err == nil {
				event.Status = strings.TrimSpace(flat.Status)
				event.TextDelta = strings.TrimSpace(flat.Delta)
				event.PartKind = strings.TrimSpace(flat.Part.PartKind)
				event.ToolName = strings.TrimSpace(flat.Part.ToolName)
				if event.PartKind == "" && event.ToolName != "" {
					if event.Status == "start" {
						event.PartKind = "tool-call"
					} else if event.Status == "end" {
						event.PartKind = "tool-return"
					}
				}
				event.ToolTitle = strings.TrimSpace(flat.Part.Args.Title)
				event.SoundPrompt = firstNonEmpty(flat.Part.Args.SoundPrompt, flat.Part.Args.UserIntent)
				applyToolContentFast(&event, &flat.Part.Content)
				return event
			}
		}
	}

	var env ssePartFastEnvelope
	if err := json.Unmarshal(rawBytes, &env); err != nil {
		return event
	}
	event.Status = strings.TrimSpace(env.Status)
	event.TextDelta = strings.TrimSpace(env.Delta)
	if env.Part == nil {
		return event
	}
	event.PartKind = strings.TrimSpace(env.Part.PartKind)
	event.ToolName = strings.TrimSpace(env.Part.ToolName)
	if event.PartKind == "" && event.ToolName != "" {
		if event.Status == "start" {
			event.PartKind = "tool-call"
		} else if event.Status == "end" {
			event.PartKind = "tool-return"
		}
	}
	if argsRaw := bytes.TrimSpace(env.Part.Args); len(argsRaw) > 0 && argsRaw[0] == '{' {
		if bytes.Contains(argsRaw, []byte("title")) || bytes.Contains(argsRaw, []byte("sound_prompt")) || bytes.Contains(argsRaw, []byte("user_intent")) {
			var args sseToolArgsFast
			if json.Unmarshal(argsRaw, &args) == nil {
				event.ToolTitle = strings.TrimSpace(args.Title)
				event.SoundPrompt = firstNonEmpty(args.SoundPrompt, args.UserIntent)
			}
			if (event.ToolTitle == "" || event.SoundPrompt == "") && bytes.IndexByte(argsRaw[1:], '{') >= 0 {
				var argsMap map[string]any
				if json.Unmarshal(argsRaw, &argsMap) == nil {
					if event.ToolTitle == "" {
						event.ToolTitle = findString(argsMap, "title")
					}
					if event.SoundPrompt == "" {
						event.SoundPrompt = findString(argsMap, "sound_prompt")
					}
				}
			}
		}
	}
	if contentRaw := bytes.TrimSpace(env.Part.Content); len(contentRaw) > 0 && !bytes.Equal(contentRaw, []byte("null")) {
		switch contentRaw[0] {
		case '"':
			var text string
			if json.Unmarshal(contentRaw, &text) == nil {
				event.TextContent = strings.TrimSpace(text)
				if strings.HasPrefix(event.TextContent, "{") || strings.HasPrefix(event.TextContent, "[") {
					var nested any
					if json.Unmarshal([]byte(event.TextContent), &nested) == nil {
						for _, id := range findOperationIDs(nested) {
							event.OperationIDs = appendUnique(event.OperationIDs, id)
						}
						for _, id := range findClipIDs(nested) {
							event.ClipIDs = appendUnique(event.ClipIDs, id)
						}
					}
				}
			}
		case '{':
			if bytes.IndexByte(contentRaw[1:], '{') < 0 {
				var c sseToolContentFast
				if json.Unmarshal(contentRaw, &c) == nil {
					applyToolContentFast(&event, &c)
					return event
				}
			}
			var content any
			if json.Unmarshal(contentRaw, &content) == nil {
				for _, id := range findOperationIDs(content) {
					event.OperationIDs = appendUnique(event.OperationIDs, id)
				}
				for _, id := range findClipIDs(content) {
					event.ClipIDs = appendUnique(event.ClipIDs, id)
				}
			}
		default:
			var content any
			if json.Unmarshal(contentRaw, &content) == nil {
				for _, id := range findOperationIDs(content) {
					event.OperationIDs = appendUnique(event.OperationIDs, id)
				}
				for _, id := range findClipIDs(content) {
					event.ClipIDs = appendUnique(event.ClipIDs, id)
				}
				event.TextContent = scalarString(content)
			}
		}
	}
	return event
}

func parseConversationStreamEventFromMap(eventName, data string, payload map[string]any) ConversationStreamEvent {
	event := ConversationStreamEvent{Event: eventName, Data: data}
	event.Status = getString(payload, "status")
	event.TextDelta = getString(payload, "delta")
	if part, ok := directValue(payload, "part"); ok {
		if partMap, ok := part.(map[string]any); ok {
			event.PartKind = getString(partMap, "part_kind")
			event.ToolName = getString(partMap, "tool_name")
			if event.PartKind == "" && event.ToolName != "" {
				if event.Status == "start" {
					event.PartKind = "tool-call"
				} else if event.Status == "end" {
					event.PartKind = "tool-return"
				}
			}
			if args, ok := directValueOrNil(partMap, "args").(map[string]any); ok {
				event.ToolTitle = firstNonEmpty(getString(args, "title"), findString(args, "title"))
				event.SoundPrompt = firstNonEmpty(getString(args, "sound_prompt"), getString(args, "user_intent"), findString(args, "sound_prompt"))
			}
			if content := directValueOrNil(partMap, "content"); content != nil {
				if cm, ok := content.(map[string]any); ok && isSongGenerationTool(event.ToolName) && event.PartKind == "tool-return" {
					if id := firstNonEmpty(getString(cm, "operation_id"), getString(cm, "op_id")); id != "" {
						event.OperationIDs = appendUnique(event.OperationIDs, id)
					}
					if op, ok := cm["operation"].(map[string]any); ok {
						if id := firstNonEmpty(getString(op, "id"), getString(op, "operation_id")); id != "" {
							event.OperationIDs = appendUnique(event.OperationIDs, id)
						}
					}
					for _, key := range []string{"clip_ids", "clip_id", "clip_id_a", "clip_id_b", "clipIds", "clipId", "clipIdA", "clipIdB", "clips"} {
						if val, ok := cm[key]; ok {
							switch v := val.(type) {
							case []any:
								for _, item := range v {
									if s, ok := item.(string); ok {
										event.ClipIDs = appendUnique(event.ClipIDs, s)
									}
								}
							case string:
								event.ClipIDs = appendUnique(event.ClipIDs, v)
							}
						}
					}
				}
				// search recursively for IDs in nested content
				for _, id := range findOperationIDs(content) {
					event.OperationIDs = appendUnique(event.OperationIDs, id)
				}
				for _, id := range findClipIDs(content) {
					event.ClipIDs = appendUnique(event.ClipIDs, id)
				}
				event.TextContent = scalarString(content)
			}
		}
	}
	return event
}

func extractToolLyricsIDs(events []string) []string {
	var lyricsIDs []string
	for _, raw := range events {
		var payload map[string]any
		if json.Unmarshal([]byte(raw), &payload) != nil {
			continue
		}
		part, ok := directValue(payload, "part")
		if !ok {
			continue
		}
		partMap, ok := part.(map[string]any)
		if !ok {
			continue
		}
		if !isSongGenerationTool(getString(partMap, "tool_name")) {
			continue
		}
		args, ok := partMap["args"].(map[string]any)
		if !ok {
			continue
		}
		if id := firstNonEmpty(getString(args, "lyrics_id"), getString(args, "song_plan_id")); id != "" {
			lyricsIDs = appendUnique(lyricsIDs, id)
		}
	}
	return lyricsIDs
}

func directValueOrNil(m map[string]any, key string) any {
	value, ok := directValue(m, key)
	if !ok {
		return nil
	}
	return value
}

func (e ConversationStreamEvent) ProgressMessages() []string {
	var messages []string
	if e.Event == "conversation_id" {
		var payload map[string]any
		_ = json.Unmarshal([]byte(e.Data), &payload)
		if id := findString(payload, "id"); id != "" {
			messages = append(messages, "FlowMusic 会话已创建: "+id)
		}
	}
	if e.Event == "generated-title" {
		var payload map[string]any
		_ = json.Unmarshal([]byte(e.Data), &payload)
		if title := findString(payload, "title"); title != "" {
			messages = append(messages, "已生成歌曲标题: "+truncate(title, 120))
		}
	}
	if e.Event != "part" {
		return messages
	}
	switch e.PartKind {
	case "tool-call":
		if isSongGenerationTool(e.ToolName) && e.Status == "start" {
			detail := firstNonEmpty(e.ToolTitle, e.SoundPrompt)
			if detail != "" {
				messages = append(messages, "上游已触发音乐生成工具: "+truncate(detail, 180))
			} else {
				messages = append(messages, "上游已触发音乐生成工具")
			}
		} else if isSongPlanTool(e.ToolName) && e.Status == "start" {
			detail := firstNonEmpty(e.ToolTitle, e.SoundPrompt)
			if detail != "" {
				messages = append(messages, "上游正在规划歌曲方案: "+truncate(detail, 180))
			} else {
				messages = append(messages, "上游正在规划歌曲方案")
			}
		}
	case "tool-return":
		if isSongGenerationTool(e.ToolName) {
			if len(e.ClipIDs) > 0 {
				messages = append(messages, "上游已返回歌曲 clip: "+strings.Join(e.ClipIDs, ", "))
			} else if len(e.OperationIDs) > 0 {
				messages = append(messages, "上游已返回生成任务: "+strings.Join(e.OperationIDs, ", "))
			} else {
				messages = append(messages, "上游音乐生成工具已返回")
			}
		}
	case "retry-prompt":
		messages = append(messages, "上游音乐生成工具要求重试，继续等待生成结果...")
	case "text":
		return messages
	}
	return messages
}

func (s ClipPollStatus) ProgressMessage() string {
	if strings.TrimSpace(s.Error) != "" {
		return "歌曲状态暂未就绪，继续等待上游生成结果..."
	}
	if len(s.ClipIDs) > 0 {
		return "已获取歌曲 clip: " + strings.Join(s.ClipIDs, ", ")
	}
	progress := scalarString(s.Progress)
	status := strings.TrimSpace(s.Status)
	switch {
	case status != "" && progress != "":
		return fmt.Sprintf("歌曲生成状态: %s (%s)", status, progress)
	case status != "":
		return "歌曲生成状态: " + status
	case s.OperationID != "":
		return "轮询歌曲生成任务: " + s.OperationID
	default:
		return "轮询歌曲生成状态..."
	}
}

func findClipIDs(value any) []string {
	var out []string
	var walk func(any, string, []string)
	walk = func(v any, key string, ancestors []string) {
		switch x := v.(type) {
		case map[string]any:
			for _, k := range sortedMapKeys(x) {
				child := x[k]
				normalized := normalizeFieldName(k)
				if isClipIDKey(normalized) {
					out = appendClipIDValues(out, child)
					continue
				}
				if normalized == "id" && hasClipAncestor(ancestors) {
					out = appendClipIDValues(out, child)
					continue
				}
				walk(child, normalized, append(ancestors, normalized))
			}
		case []any:
			for _, child := range x {
				walk(child, key, ancestors)
			}
		case string:
			if isClipIDKey(key) {
				out = appendUnique(out, x)
			}
		}
	}
	walk(value, "", nil)
	return out
}

func findOperationIDs(value any) []string {
	var out []string
	var walk func(any, string, []string)
	walk = func(v any, key string, ancestors []string) {
		switch x := v.(type) {
		case map[string]any:
			for _, k := range sortedMapKeys(x) {
				child := x[k]
				normalized := normalizeFieldName(k)
				if isOperationIDKey(normalized) {
					out = appendOperationIDValues(out, child)
					continue
				}
				if normalized == "id" && hasOperationAncestor(ancestors) {
					out = appendOperationIDValues(out, child)
					continue
				}
				walk(child, normalized, append(ancestors, normalized))
			}
		case []any:
			for _, child := range x {
				walk(child, key, ancestors)
			}
		case string:
			if isOperationIDKey(key) {
				out = appendUnique(out, x)
			}
		}
	}
	walk(value, "", nil)
	return out
}

func isOperationIDKey(key string) bool {
	key = normalizeFieldName(key)
	return key == "operationid" || key == "operationids" || key == "operationida" || key == "operationidb" || key == "opid" || key == "opids"
}

func appendOperationIDValues(values []string, value any) []string {
	switch typed := value.(type) {
	case []any:
		for _, child := range typed {
			values = appendOperationIDValues(values, child)
		}
	case map[string]any:
		values = appendOperationIDValues(values, firstNonEmpty(getString(typed, "operation_id"), getString(typed, "operationId"), getString(typed, "id")))
	default:
		values = appendUnique(values, scalarString(typed))
	}
	return values
}

func hasOperationAncestor(ancestors []string) bool {
	for _, ancestor := range ancestors {
		switch normalizeFieldName(ancestor) {
		case "operation", "operations", "audiooperation", "songoperation", "generationoperation":
			return true
		}
	}
	return false
}

func isClipIDKey(key string) bool {
	key = normalizeFieldName(key)
	return key == "clipid" || key == "clipids" || key == "clipida" || key == "clipidb" ||
		key == "resultclipid" || key == "outputclipid" || key == "clip_id"
}

func appendClipIDValues(values []string, value any) []string {
	switch typed := value.(type) {
	case []any:
		for _, child := range typed {
			values = appendClipIDValues(values, child)
		}
	case map[string]any:
		values = appendClipIDValues(values, firstNonEmpty(getString(typed, "id"), getString(typed, "clip_id"), getString(typed, "clipId")))
	default:
		values = appendUnique(values, scalarString(typed))
	}
	return values
}

func hasClipAncestor(ancestors []string) bool {
	for _, ancestor := range ancestors {
		switch normalizeFieldName(ancestor) {
		case "clip", "clips", "cliplist", "clipdata", "generatedclips", "clipoutputs":
			return true
		}
	}
	return false
}

func normalizeFieldName(key string) string {
	key = strings.ToLower(strings.TrimSpace(key))
	key = strings.ReplaceAll(key, "_", "")
	key = strings.ReplaceAll(key, "-", "")
	return key
}

func sortedMapKeys(m map[string]any) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func appendUnique(values []string, value string) []string {
	value = strings.TrimSpace(value)
	if value == "" {
		return values
	}
	for _, existing := range values {
		if existing == value {
			return values
		}
	}
	return append(values, value)
}

func mapKeys(m map[string]struct{}) []string {
	out := make([]string, 0, len(m))
	for key := range m {
		out = append(out, key)
	}
	sort.Strings(out)
	return out
}

func parseExpires(payload map[string]any) *time.Time {
	if seconds, ok := findNumeric(payload, "expires_in"); ok && seconds > 0 {
		t := time.Now().UTC().Add(time.Duration(seconds) * time.Second)
		return &t
	}
	if unix, ok := findNumeric(payload, "expires_at"); ok && unix > 0 {
		t := time.Unix(int64(unix), 0).UTC()
		return &t
	}
	if raw := firstNonEmpty(findString(payload, "expires_at"), findString(payload, "expires")); raw != "" {
		return parseTime(raw)
	}
	return nil
}

func getString(m map[string]any, key string) string {
	if m == nil {
		return ""
	}
	if value, ok := directValue(m, key); ok && value != nil {
		return scalarString(value)
	}
	return ""
}

func getNestedString(m map[string]any, keys ...string) string {
	var value any = m
	for _, key := range keys {
		current, ok := value.(map[string]any)
		if !ok {
			return ""
		}
		next, ok := directValue(current, key)
		if !ok {
			return ""
		}
		value = next
	}
	return scalarString(value)
}

func directValue(m map[string]any, key string) (any, bool) {
	if m == nil {
		return nil, false
	}
	if value, ok := m[key]; ok {
		return value, true
	}
	target := strings.TrimSpace(key)
	if target != key {
		if value, ok := m[target]; ok {
			return value, true
		}
	}
	for k, value := range m {
		if strings.EqualFold(strings.TrimSpace(k), target) {
			return value, true
		}
	}
	normalizedTarget := normalizeFieldName(target)
	if normalizedTarget == "" {
		return nil, false
	}
	var bestKey string
	var bestVal any
	found := false
	for k, v := range m {
		if normalizeFieldName(k) == normalizedTarget {
			if !found || k < bestKey {
				bestKey = k
				bestVal = v
				found = true
			}
		}
	}
	return bestVal, found
}

func scalarString(value any) string {
	switch typed := value.(type) {
	case nil:
		return ""
	case string:
		return strings.TrimSpace(typed)
	case json.Number:
		return strings.TrimSpace(typed.String())
	case int:
		return strconv.Itoa(typed)
	case int64:
		return strconv.FormatInt(typed, 10)
	case float64:
		return strings.TrimSpace(strconv.FormatFloat(typed, 'f', -1, 64))
	case float32:
		return strings.TrimSpace(strconv.FormatFloat(float64(typed), 'f', -1, 32))
	default:
		return ""
	}
}

func getFloat(m map[string]any, key string) float64 {
	if m == nil {
		return 0
	}
	value, ok := directValue(m, key)
	if !ok {
		return 0
	}
	number, ok := numericValue(value)
	if !ok {
		return 0
	}
	return number
}

func numericValue(value any) (float64, bool) {
	switch value := value.(type) {
	case float64:
		return value, true
	case float32:
		return float64(value), true
	case int:
		return float64(value), true
	case int64:
		return float64(value), true
	case int32:
		return float64(value), true
	case json.Number:
		f, err := value.Float64()
		return f, err == nil
	case string:
		value = strings.TrimSpace(value)
		if value == "" {
			return 0, false
		}
		f, err := strconv.ParseFloat(value, 64)
		return f, err == nil
	default:
		return 0, false
	}
}

func findString(value any, key string) string {
	key = normalizeFieldName(key)
	if key == "" {
		return ""
	}
	var walk func(any) string
	walk = func(v any) string {
		switch typed := v.(type) {
		case map[string]any:
			for k, child := range typed {
				if normalizeFieldName(k) == key {
					if s := scalarString(child); s != "" && s != "<nil>" {
						return s
					}
				}
			}
			for _, child := range typed {
				if s := walk(child); s != "" {
					return s
				}
			}
		case []any:
			for _, child := range typed {
				if s := walk(child); s != "" {
					return s
				}
			}
		}
		return ""
	}
	return walk(value)
}

func findNumeric(value any, key string) (float64, bool) {
	key = normalizeFieldName(key)
	if key == "" {
		return 0, false
	}
	var walk func(any) (float64, bool)
	walk = func(v any) (float64, bool) {
		switch typed := v.(type) {
		case map[string]any:
			for k, child := range typed {
				if normalizeFieldName(k) == key {
					if number, ok := numericValue(child); ok {
						return number, true
					}
				}
			}
			for _, child := range typed {
				if number, ok := walk(child); ok {
					return number, true
				}
			}
		case []any:
			for _, child := range typed {
				if number, ok := walk(child); ok {
					return number, true
				}
			}
		}
		return 0, false
	}
	return walk(value)
}

func findValue(value any, key string) any {
	key = strings.ToLower(strings.TrimSpace(key))
	if key == "" {
		return nil
	}
	var walk func(any) any
	walk = func(v any) any {
		switch typed := v.(type) {
		case map[string]any:
			for k, child := range typed {
				if strings.ToLower(strings.TrimSpace(k)) == key {
					return child
				}
			}
			for _, child := range typed {
				if found := walk(child); found != nil {
					return found
				}
			}
		case []any:
			for _, child := range typed {
				if found := walk(child); found != nil {
					return found
				}
			}
		}
		return nil
	}
	return walk(value)
}

func parseTime(raw string) *time.Time {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	layouts := []string{
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02 15:04:05.999999999-07:00",
		"2006-01-02 15:04:05.999999999Z07:00",
		"2006-01-02 15:04:05",
	}
	for _, layout := range layouts {
		if parsed, err := time.Parse(layout, raw); err == nil {
			utc := parsed.UTC()
			return &utc
		}
	}
	return nil
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value != "" {
			return value
		}
	}
	return ""
}
