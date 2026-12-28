package httpapi

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"flowmusic2api/internal/config"
	"flowmusic2api/internal/domain"
	"flowmusic2api/internal/service"
	"flowmusic2api/internal/store"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/gorilla/websocket"
)

type adminContextKey struct{}

type Server struct {
	cfg                 config.Config
	db                  *store.Store
	flow                *service.FlowMusicClient
	accounts            *service.AccountService
	generation          *service.GenerationService
	studio              *service.StudioService
	adminJWTSecretBytes []byte
	lastStaleFinalizeNS atomic.Int64
	adminAuthEpoch      atomic.Int64
	revokedTokensMu     sync.RWMutex
	revokedTokens       map[string]int64
	guestMu             sync.Mutex
	guestBusy           map[string]int
	trustedProxyCIDRs   []netip.Prefix
	publicBaseURLHost   string
	wsMu                sync.Mutex
	activeWS            map[*websocket.Conn]struct{}
	healthOKJSON        []byte
	healthOKLen         string
	discoveryOnce       sync.Once
	llmsTxt             string
	llmsTxtBytes        []byte
	llmsTxtLen          string
	agentJSONBytes      []byte
	agentJSONLen        string
	agentJSONPretty     string
}

func New(cfg config.Config, db *store.Store, flow *service.FlowMusicClient, accounts *service.AccountService, generation *service.GenerationService) *Server {
	var cacheRef = generation.Cache()
	healthOKJSON, _ := json.Marshal(map[string]any{"status": "ok", "app": cfg.AppName})
	if len(healthOKJSON) > 0 {
		healthOKJSON = append(healthOKJSON, '\n')
	}
	return &Server{
		cfg:                 cfg,
		db:                  db,
		flow:                flow,
		accounts:            accounts,
		generation:          generation,
		studio:              service.NewStudioService(cfg, db, accounts, flow, cacheRef, generation),
		adminJWTSecretBytes: []byte(cfg.AdminJWTSecret),
		revokedTokens:       make(map[string]int64),
		guestBusy:           make(map[string]int),
		trustedProxyCIDRs:   parseTrustedProxyCIDRs(cfg.TrustedProxyCIDRs),
		publicBaseURLHost:   extractURLHost(cfg.PublicBaseURL),
		activeWS:            make(map[*websocket.Conn]struct{}),
		healthOKJSON:        healthOKJSON,
		healthOKLen:         strconv.Itoa(len(healthOKJSON)),
	}
}

func securityHeadersMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Frame-Options", "SAMEORIGIN")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Referrer-Policy", "no-referrer")
		next.ServeHTTP(w, r)
	})
}

func (s *Server) requireFeatureFlag(enabled bool, message string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if !enabled {
				writeOpenAIError(w, http.StatusForbidden, fmt.Errorf("%s", message))
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

func (s *Server) Handler() http.Handler {
	r := chi.NewRouter()
	r.Use(middleware.Recoverer)
	r.Use(securityHeadersMiddleware)

	r.Get("/", s.handleRoot)
	r.Get("/login", s.handleLoginPage)
	r.Get("/manage", s.servePage("manage.html"))
	r.Get("/test", s.servePage("test.html"))
	r.Get("/i18n.js", s.servePage("i18n.js"))
	r.Get("/favicon.ico", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusNoContent) })
	r.Get("/health", s.handleHealth)
	r.Head("/health", s.handleHealth)
	r.Get("/healthz", s.handleHealth)
	r.Head("/healthz", s.handleHealth)
	r.Get("/healthz-v2", s.handleHealth)
	r.Head("/healthz-v2", s.handleHealth)
	r.Get("/llms.txt", s.handleLlmsTxt)
	r.Head("/llms.txt", s.handleLlmsTxt)
	r.Get("/.well-known/agent.json", s.handleAgentJSON)
	r.Head("/.well-known/agent.json", s.handleAgentJSON)
	r.Get("/mcp", s.handleMCPMethodNotAllowed)
	r.Head("/mcp", s.handleMCPMethodNotAllowed)
	r.Delete("/mcp", s.handleMCPMethodNotAllowed)
	r.Get("/v1/models", s.handleListModels)
	r.Head("/v1/models", s.handleListModels)
	r.Get("/tmp/*", s.handleServeTmpFile)
	r.Head("/tmp/*", s.handleServeTmpFile)

	r.Post("/api/login", s.handleLogin)
	r.Post("/api/admin/login", s.handleLogin)
	r.Get("/api/guest/config", s.handleGuestConfig)
	r.Post("/api/guest/chat/completions", s.handleGuestChatCompletions)
	r.Post("/api/guest/audio/generations", s.handleGuestAudioGenerations)
	r.Post("/api/guest/music/generations", s.handleGuestAudioGenerations)

	r.Group(func(ar chi.Router) {
		ar.Use(s.adminAuthMiddleware)
		ar.Post("/api/logout", s.handleLogout)
		ar.Post("/api/admin/logout", s.handleLogout)
		ar.Get("/api/stats", s.handleStats)
		ar.Get("/api/system/info", s.handleSystemInfo)
		ar.Get("/api/tokens", s.handleListTokens)
		ar.Post("/api/tokens", s.handleCreateToken)
		ar.Get("/api/tokens/export", s.handleExportTokens)
		ar.Post("/api/tokens/import", s.handleImportTokens)
		ar.Post("/api/tokens/st2at", s.handleSTToAT)
		ar.Get("/api/tokens/{tokenID}", s.handleGetToken)
		ar.Post("/api/tokens/{tokenID}/test", s.handleTestToken)
		ar.Post("/api/tokens/{tokenID}/refresh-credits", s.handleRefreshCredits)
		ar.Post("/api/tokens/{tokenID}/refresh-subscription", s.handleAdminRefreshSubscription)
		ar.Get("/api/tokens/{tokenID}/billing-summary", s.handleAdminBillingSummary)
		ar.Post("/api/tokens/{tokenID}/refresh-at", s.handleRefreshAT)
		ar.Get("/api/models/upstream", s.handleStudioUpstreamModels)
		ar.Post("/api/tokens/{tokenID}/enable", s.handleEnableToken)
		ar.Post("/api/tokens/{tokenID}/disable", s.handleDisableToken)
		ar.Put("/api/tokens/{tokenID}/status", s.handleUpdateTokenStatus)
		ar.Put("/api/tokens/{tokenID}", s.handleUpdateToken)
		ar.Delete("/api/tokens/{tokenID}", s.handleDeleteToken)
		ar.Post("/api/tokens/{tokenID}/sora2/activate", s.handleSora2Activate)

		ar.Get("/api/cache/config", s.handleGetCacheConfig)
		ar.Post("/api/cache/config", s.handleUpdateCacheConfig)
		ar.Post("/api/cache/test", s.handleTestCacheConfig)
		ar.Post("/api/cache/enabled", s.handleUpdateCacheConfig)
		ar.Post("/api/cache/base-url", s.handleUpdateCacheConfig)
		ar.Post("/api/cache/yun139/test", s.handleYun139Unsupported)
		ar.Get("/api/cache/yun139/files", s.handleYun139Unsupported)
		ar.Get("/api/cache/yun139/download", s.handleYun139Unsupported)
		ar.Post("/api/cache/yun139/delete", s.handleYun139Unsupported)
		ar.Get("/api/generation/timeout", s.handleGetGenerationConfig)
		ar.Post("/api/generation/timeout", s.handleUpdateGenerationConfig)
		ar.Get("/api/token-refresh/config", s.handleGetTokenRefreshConfig)
		ar.Post("/api/token-refresh/config", s.handleUpdateTokenRefreshConfig)
		ar.Post("/api/token-refresh/enabled", s.handleUpdateTokenRefreshEnabled)
		ar.Get("/api/admin/config", s.handleGetAdminConfig)
		ar.Post("/api/admin/config", s.handleUpdateAdminConfig)
		ar.Post("/api/admin/password", s.handleAdminPassword)
		ar.Post("/api/admin/apikey", s.handleUpdateAPIKey)
		ar.Post("/api/admin/debug", s.handleUpdateDebug)
		ar.Get("/api/logs", s.handleListLogs)
		ar.Get("/api/logs/active", s.handleActiveLogs)
		ar.Get("/api/logs/{logID}", s.handleLogDetail)
		ar.Delete("/api/logs", s.handleClearLogs)
		ar.Get("/api/proxy/config", s.handleProxyConfig)
		ar.Post("/api/proxy/config", s.handleProxyConfig)
		ar.Post("/api/proxy/test", s.handleProxyTest)
		ar.Get("/api/call-logic/config", s.handleGetCallLogicConfig)
		ar.Post("/api/call-logic/config", s.handleUpdateCallLogicConfig)
		ar.Post("/api/tokens/pkce", s.handlePKCEToken)
		ar.Get("/api/captcha/config", func(w http.ResponseWriter, r *http.Request) { writeJSON(w, http.StatusOK, map[string]any{}) })
		ar.Post("/api/captcha/config", func(w http.ResponseWriter, r *http.Request) {
			writeJSON(w, http.StatusOK, map[string]any{"success": true})
		})
	})

	r.Group(func(pr chi.Router) {
		pr.Use(s.apiKeyAuthMiddleware)
		pr.Post("/mcp", s.handleMCP)
		pr.Get("/v1/models/aliases", s.handleListModelAliases)
		pr.Get("/v1/models/upstream", s.handleStudioUpstreamModels)
		pr.Get("/v1/models/{modelID}", s.handleGetModel)
		pr.Post("/v1/chat/completions", s.handleChatCompletions)
		pr.Post("/v1/audio/generations", s.handleAudioGenerations)
		pr.Post("/v1/audio/results", s.handleMusicResults)
		pr.Post("/v1/music/generations", s.handleAudioGenerations)
		pr.Post("/v1/audio/speech", s.handleAudioGenerations)
		pr.Post("/v1/music/results", s.handleMusicResults)

		// Direct Google Vertex AI / Gemini Lyria :predict compatibility
		pr.Post("/v1beta/models/{modelAction}", s.handleVertexPredict)
		pr.Post("/v1/models/{modelAction}", s.handleVertexPredict)
		pr.Post("/v1/projects/{project}/locations/{location}/publishers/{publisher}/models/{modelAction}", s.handleVertexPredict)
		pr.Post("/v1beta1/projects/{project}/locations/{location}/publishers/{publisher}/models/{modelAction}", s.handleVertexPredict)

		// Studio capabilities: Direct Tool-Call / Song Plan / Mono / Edit / DSP / Recipes / Tools / Upload / Stems / Library / Playlists / Projects / Discover / Conversations / Lyrics / Search / Cover / Veo Video / Settings / RealTime WS
		pr.Post("/v1/music/generate", s.handleStudioGenerate)
		pr.Post("/v1/music/song-plan", s.handleStudioWriteSongPlan)
		pr.Post("/v1/music/edit", s.handleStudioEdit)
		pr.Post("/v1/music/effect", s.handleStudioApplyDSPEffect)
		pr.Post("/v1/music/recipes/render", s.handleStudioRenderRecipe)
		pr.Get("/v1/music/tools", s.handleStudioListTools)
		pr.Post("/v1/music/tools/{toolName}", s.handleStudioRunTool)
		pr.Post("/v1/music/upload", s.handleStudioUploadAudio)
		pr.Post("/v1/music/images/upload", s.handleStudioUploadImage)
		pr.Post("/v1/music/stems", s.handleStudioSplitStems)
		pr.Post("/v1/music/lyrics", s.handleStudioGenerateLyrics)
		pr.Post("/v1/music/lyrics/edit", s.handleStudioEditLyrics)
		pr.Post("/v1/music/search", s.handleStudioSearchLibrary)
		pr.Get("/v1/music/conversations", s.handleStudioListConversations)
		pr.Get("/v1/music/conversations/{conversationID}", s.handleStudioGetConversation)
		pr.Delete("/v1/music/conversations/{conversationID}", s.handleStudioDeleteConversation)
		pr.Get("/v1/music/conversations/{conversationID}/running-job", s.handleStudioConversationRunningJob)
		pr.Get("/v1/music/conversations/{conversationID}/usage", s.handleStudioConversationUsage)
		pr.Get("/v1/music/conversations/{conversationID}/clip-count", s.handleStudioConversationClipCount)
		pr.Get("/v1/music/clips", s.handleStudioListClips)
		pr.Get("/v1/music/clips/favorites", s.handleStudioListFavoriteClips)
		pr.Post("/v1/music/clips/batch-download", s.handleStudioBatchDownload)
		pr.Post("/v1/music/clips/delete", s.handleStudioBatchDeleteClips)
		pr.Get("/v1/music/clips/{clipID}", s.handleStudioGetClip)
		pr.Patch("/v1/music/clips/{clipID}", s.handleStudioUpdateClip)
		pr.Delete("/v1/music/clips/{clipID}", s.handleStudioDeleteClip)
		pr.Post("/v1/music/clips/{clipID}/trim", s.handleStudioTrimClip)
		pr.Post("/v1/music/clips/{clipID}/tempo", s.handleStudioTempoShiftClip)
		pr.Post("/v1/music/clips/{clipID}/convert", s.handleStudioConvertClipFormat)
		pr.Post("/v1/music/clips/{clipID}/effect", s.handleStudioClipDSPEffect)
		pr.Post("/v1/music/clips/{clipID}/modify", s.handleStudioModifyClip)
		pr.Post("/v1/music/clips/{clipID}/favorite", s.handleStudioFavoriteClip)
		pr.Post("/v1/music/clips/{clipID}/preference", s.handleStudioClipPreference)
		pr.Get("/v1/music/clips/{clipID}/lineage", s.handleStudioClipLineage)
		pr.Get("/v1/music/clips/{clipID}/versions", s.handleStudioClipVersions)
		pr.Post("/v1/music/clips/{clipID}/caption", s.handleStudioCaptionClip)
		pr.Post("/v1/music/clips/{clipID}/transcribe", s.handleStudioTranscribeClip)
		pr.Get("/v1/music/clips/{clipID}/stems", s.handleStudioSplitStems)
		pr.Get("/v1/music/clips/{clipID}/download", s.handleStudioDownloadAudio)
		pr.Post("/v1/music/clips/{clipID}/remove-vocals", s.handleStudioRemoveVocals)
		pr.Get("/v1/music/clips/{clipID}/transcription", s.handleStudioClipTranscription)
		pr.Get("/v1/music/clips/{clipID}/lyrics-timestamps", s.handleStudioClipLyricsTimestamps)

		// Playlists, Projects, Discovery & Mono Library
		pr.Get("/v1/music/playlists", s.handleStudioListPlaylists)
		pr.Post("/v1/music/playlists", s.handleStudioCreatePlaylist)
		pr.Get("/v1/music/playlists/{playlistID}", s.handleStudioGetPlaylist)
		pr.Patch("/v1/music/playlists/{playlistID}", s.handleStudioUpdatePlaylist)
		pr.Delete("/v1/music/playlists/{playlistID}", s.handleStudioDeletePlaylist)
		pr.Post("/v1/music/playlists/{playlistID}/clips", s.handleStudioAddPlaylistClips)
		pr.Delete("/v1/music/playlists/{playlistID}/clips", s.handleStudioRemovePlaylistClips)
		pr.Post("/v1/music/playlists/{playlistID}/reorder", s.handleStudioReorderPlaylistClips)
		pr.Post("/v1/music/playlists/{playlistID}/favorite", s.handleStudioFavoritePlaylist)

		pr.Get("/v1/music/projects", s.handleStudioListProjects)
		pr.Post("/v1/music/projects", s.handleStudioCreateProject)
		pr.Get("/v1/music/projects/{projectID}", s.handleStudioGetProject)
		pr.Patch("/v1/music/projects/{projectID}", s.handleStudioUpdateProject)
		pr.Delete("/v1/music/projects/{projectID}", s.handleStudioDeleteProject)
		pr.Get("/v1/music/projects/{projectID}/clips", s.handleStudioProjectClips)
		pr.Get("/v1/music/projects/{projectID}/conversations", s.handleStudioProjectConversations)

		pr.Get("/v1/music/discover/trending", s.handleStudioTrendingPlaylists)
		pr.Get("/v1/music/discover/trending/{period}", s.handleStudioTrendingPlaylists)
		pr.Get("/v1/music/discover/featured/playlists", s.handleStudioFeaturedPlaylists)
		pr.Get("/v1/music/discover/featured/clips", s.handleStudioFeaturedClips)
		pr.Get("/v1/music/discover/suggestions", s.handleStudioSuggestions)

		pr.Get("/v1/music/library/audio", s.handleStudioMonoAudioLibrary)
		pr.Get("/v1/music/library/text", s.handleStudioMonoTextLibrary)
		pr.Get("/v1/music/persona", s.handleStudioGetMonoPersona)

		pr.Post("/v1/images/generations", s.handleStudioGenerateCover)
		pr.Post("/v1/music/cover", s.handleStudioGenerateCover)
		pr.Group(func(vr chi.Router) {
			vr.Use(s.requireFeatureFlag(s.cfg.EnableVideo, "video generation is disabled (set FLOWMUSIC_ENABLE_VIDEO=true to enable)"))
			vr.Post("/v1/video/generate", s.handleStudioGenerateVideo)
			vr.Post("/v1/video/clip", s.handleStudioGenerateClipVideo)
			vr.Get("/v1/video/status/{jobID}", s.handleStudioVideoStatus)
			vr.Get("/v1/music-video/{videoID}/status", s.handleStudioMusicVideoStatus)
			vr.Get("/v1/music-video/quota", s.handleStudioSocialVideoQuota)
		})
		pr.Group(func(sr chi.Router) {
			sr.Use(s.requireFeatureFlag(s.cfg.EnableAccountSettingsAPI, "account settings API is disabled (set FLOWMUSIC_ENABLE_ACCOUNT_SETTINGS_API=true to enable)"))
			sr.Get("/v1/account/settings", s.handleStudioGetAccountSettings)
			sr.Patch("/v1/account/settings", s.handleStudioUpdateAccountSettings)
			sr.Patch("/v1/account/persona", s.handleStudioUpdateMonoPersona)
			sr.Get("/v1/account/custom-instructions", s.handleStudioGetCustomInstructions)
			sr.Patch("/v1/account/custom-instructions", s.handleStudioUpdateCustomInstructions)
		})
		pr.Group(func(wr chi.Router) {
			wr.Use(s.requireFeatureFlag(s.cfg.EnableRealtimeWS, "realtime websocket proxy is disabled (set FLOWMUSIC_ENABLE_REALTIME_WS=true to enable)"))
			wr.Get("/v1/realtime/music", s.handleRealtimeMusicWS)
			wr.Get("/v1/realtime/voice", s.handleRealtimeVoiceWS)
		})
	})
	return r
}

func (s *Server) handleServeTmpFile(w http.ResponseWriter, r *http.Request) {
	if !s.hasValidAPIKey(r) && !s.hasValidAdminToken(r) {
		writeOpenAIError(w, http.StatusUnauthorized, fmt.Errorf("authentication required to access cached media"))
		return
	}
	rawPath := strings.TrimPrefix(r.URL.Path, "/tmp/")
	cleaned := path.Clean("/" + rawPath)
	rel := strings.TrimPrefix(cleaned, "/")
	if rel == "" || rel == "." || strings.Contains(rel, "..") || strings.HasSuffix(r.URL.Path, "/") {
		http.NotFound(w, r)
		return
	}
	baseDir, err := filepath.Abs(s.cfg.CacheDir)
	if err != nil {
		http.NotFound(w, r)
		return
	}
	fullPath := filepath.Join(baseDir, filepath.FromSlash(rel))
	if !strings.HasPrefix(fullPath, baseDir+string(os.PathSeparator)) {
		http.NotFound(w, r)
		return
	}
	info, err := os.Stat(fullPath)
	if err != nil || info.IsDir() {
		http.NotFound(w, r)
		return
	}
	if !strings.HasPrefix(filepath.Base(fullPath), ".flowmusic2api-healthcheck-") {
		cacheCfg, err := s.db.GetCacheConfig(r.Context())
		if err != nil || cacheCfg == nil || !cacheCfg.Enabled {
			http.NotFound(w, r)
			return
		}
	}
	w.Header().Set("Content-Security-Policy", "sandbox")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	http.ServeFile(w, r, fullPath)
}

func (s *Server) hasValidAdminToken(r *http.Request) bool {
	token := bearerToken(r)
	return token != "" && s.verifyAdminToken(token)
}

func (s *Server) hasValidAPIKey(r *http.Request) bool {
	cfg, err := s.db.GetAdminConfigSnapshot(r.Context())
	if err != nil || cfg == nil || strings.TrimSpace(cfg.APIKey) == "" {
		return false
	}
	key := apiKeyFromRequest(r)
	return len(key) == len(cfg.APIKey) && subtle.ConstantTimeCompare([]byte(key), []byte(cfg.APIKey)) == 1
}

func (s *Server) handleRoot(w http.ResponseWriter, r *http.Request) {
	if s.cfg.AdminPWLESS {
		http.Redirect(w, r, "/manage", http.StatusFound)
		return
	}
	if !s.cfg.EnableGuest {
		http.Redirect(w, r, "/login", http.StatusFound)
		return
	}
	cfg, err := s.db.GetAdminConfigSnapshot(r.Context())
	if err != nil || cfg == nil || !cfg.GuestTrialEnabled {
		http.Redirect(w, r, "/login", http.StatusFound)
		return
	}
	s.servePage("guest.html")(w, r)
}

func (s *Server) handleLoginPage(w http.ResponseWriter, r *http.Request) {
	if s.cfg.AdminPWLESS {
		http.Redirect(w, r, "/manage", http.StatusFound)
		return
	}
	s.servePage("login.html")(w, r)
}

func (s *Server) guestTrialEnabled(r *http.Request) bool {
	if !s.cfg.EnableGuest {
		return false
	}
	cfg, err := s.db.GetAdminConfigSnapshot(r.Context())
	return err == nil && cfg != nil && cfg.GuestTrialEnabled
}

func (s *Server) guestDailyLimitReachedWithCfg(r *http.Request, cfg *domain.AdminConfig) bool {
	if cfg == nil {
		return false
	}
	if cfg.MaxDailyGuestUses > 0 {
		used, err := s.db.GetTodayGuestUsage(r.Context(), s.guestClientKey(r))
		if err == nil && used >= cfg.MaxDailyGuestUses {
			return true
		}
	}
	if cfg.GuestGlobalDailyLimit > 0 {
		globalUsed, err := s.db.GetTodayGlobalGuestUsage(r.Context())
		if err == nil && globalUsed >= cfg.GuestGlobalDailyLimit {
			return true
		}
	}
	return false
}

func (s *Server) guestDailyLimitReached(r *http.Request) bool {
	cfg, err := s.db.GetAdminConfigSnapshot(r.Context())
	if err != nil {
		return false
	}
	return s.guestDailyLimitReachedWithCfg(r, cfg)
}

func (s *Server) incrementGuestUsage(r *http.Request) {
	_ = s.db.IncrementGuestUsage(r.Context(), s.guestClientKey(r))
}

func (s *Server) acquireGuestSlot(r *http.Request) (func(), bool) {
	key := s.guestClientKey(r)
	s.guestMu.Lock()
	defer s.guestMu.Unlock()
	if s.guestBusy[key] > 0 {
		return func() {}, false
	}
	s.guestBusy[key] = 1
	return func() {
		s.guestMu.Lock()
		defer s.guestMu.Unlock()
		delete(s.guestBusy, key)
	}, true
}

func parseTrustedProxyCIDRs(raw string) []netip.Prefix {
	if strings.TrimSpace(raw) == "" {
		raw = config.DefaultTrustedProxyCIDRs
	}
	parts := strings.Split(raw, ",")
	out := make([]netip.Prefix, 0, len(parts))
	for _, part := range parts {
		entry := strings.TrimSpace(part)
		if entry == "" {
			continue
		}
		if prefix, err := netip.ParsePrefix(entry); err == nil {
			out = append(out, prefix)
			continue
		}
		if addr, err := netip.ParseAddr(entry); err == nil {
			addr = addr.Unmap()
			out = append(out, netip.PrefixFrom(addr, addr.BitLen()))
		}
	}
	return out
}

func extractURLHost(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	u, err := url.Parse(raw)
	if err != nil {
		return ""
	}
	return normalizeHostForScheme(u.Host, u.Scheme)
}

func normalizeHostForScheme(host, scheme string) string {
	host = strings.ToLower(strings.TrimSpace(host))
	if host == "" {
		return ""
	}
	h, port, err := net.SplitHostPort(host)
	if err != nil {
		return host
	}
	if (strings.EqualFold(scheme, "https") && port == "443") || (strings.EqualFold(scheme, "http") && port == "80") {
		return h
	}
	return host
}

func parseRemoteAddrIP(remoteAddr string) (netip.Addr, bool) {
	raw := strings.TrimSpace(remoteAddr)
	if raw == "" {
		return netip.Addr{}, false
	}
	host := raw
	if h, _, err := net.SplitHostPort(raw); err == nil && h != "" {
		host = h
	}
	host = strings.Trim(host, "[]")
	if zoneIdx := strings.IndexByte(host, '%'); zoneIdx >= 0 {
		host = host[:zoneIdx]
	}
	addr, err := netip.ParseAddr(host)
	if err != nil {
		return netip.Addr{}, false
	}
	return addr.Unmap(), true
}

func (s *Server) isTrustedRemoteAddr(remoteAddr string) bool {
	addr, ok := parseRemoteAddrIP(remoteAddr)
	if !ok {
		return false
	}
	if addr.IsLoopback() {
		return true
	}
	for _, prefix := range s.trustedProxyCIDRs {
		if prefix.Contains(addr) {
			return true
		}
	}
	return false
}

func (s *Server) isAllowedOrigin(r *http.Request) bool {
	origin := strings.TrimSpace(r.Header.Get("Origin"))
	if origin == "" {
		return true
	}
	u, err := url.Parse(origin)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || strings.TrimSpace(u.Host) == "" {
		return false
	}
	originHost := normalizeHostForScheme(u.Host, u.Scheme)
	reqHost := normalizeHostForScheme(r.Host, u.Scheme)
	if reqHost != "" && strings.EqualFold(originHost, reqHost) {
		return true
	}
	if s.publicBaseURLHost != "" && strings.EqualFold(originHost, s.publicBaseURLHost) {
		return true
	}
	return false
}

func (s *Server) guestClientKey(r *http.Request) string {
	if s.isTrustedRemoteAddr(r.RemoteAddr) {
		for _, header := range []string{"CF-Connecting-IP", "X-Real-IP"} {
			if value := strings.TrimSpace(r.Header.Get(header)); value != "" {
				return value
			}
		}
		if forwarded := strings.TrimSpace(r.Header.Get("X-Forwarded-For")); forwarded != "" {
			if first := strings.TrimSpace(strings.Split(forwarded, ",")[0]); first != "" {
				return first
			}
		}
	}
	if host, _, err := net.SplitHostPort(r.RemoteAddr); err == nil && host != "" {
		return host
	}
	return strings.TrimSpace(r.RemoteAddr)
}

func (s *Server) handleLogout(w http.ResponseWriter, r *http.Request) {
	if token := bearerToken(r); token != "" {
		s.revokeAdminToken(token)
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true})
}

func (s *Server) servePage(name string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-cache")
		http.ServeFile(w, r, filepath.Join(s.cfg.StaticDir, name))
	}
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	if err := s.db.Ping(r.Context()); err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"status": "error", "error": err.Error()})
		return
	}
	if len(s.healthOKJSON) > 0 {
		writePrecomputedJSON(w, r, http.StatusOK, s.healthOKJSON, s.healthOKLen)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "app": s.cfg.AppName})
}

func (s *Server) handleLogin(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Username string `json:"username"`
		Password string `json:"password"`
	}
	if err := readJSON(r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "message": err.Error()})
		return
	}
	cfg, err := s.db.GetAdminConfig(r.Context())
	if err != nil || cfg == nil || cfg.Username != strings.TrimSpace(req.Username) || comparePassword(cfg.PasswordHash, req.Password) != nil {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"success": false, "message": "用户名或密码错误"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "token": s.signAdminToken(cfg.Username, time.Now().Add(24*time.Hour))})
}

func (s *Server) adminAuthMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.cfg.AdminPWLESS {
			if !s.isTrustedRemoteAddr(r.RemoteAddr) {
				writeJSON(w, http.StatusForbidden, map[string]any{"error": "forbidden: untrusted admin source address"})
				return
			}
			if strings.EqualFold(strings.TrimSpace(r.Header.Get("Sec-Fetch-Site")), "cross-site") || !s.isAllowedOrigin(r) {
				writeJSON(w, http.StatusForbidden, map[string]any{"error": "forbidden: cross-origin admin request rejected"})
				return
			}
			ctx := context.WithValue(r.Context(), adminContextKey{}, "pwless-admin")
			next.ServeHTTP(w, r.WithContext(ctx))
			return
		}
		token := bearerToken(r)
		if token == "" || !s.verifyAdminToken(token) {
			writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "unauthorized"})
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) apiKeyAuthMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cfg, err := s.db.GetAdminConfigSnapshot(r.Context())
		if err != nil || cfg == nil || strings.TrimSpace(cfg.APIKey) == "" {
			writeOpenAIError(w, http.StatusUnauthorized, fmt.Errorf("api key unavailable"))
			return
		}
		key := apiKeyFromRequest(r)
		if len(key) != len(cfg.APIKey) || subtle.ConstantTimeCompare([]byte(key), []byte(cfg.APIKey)) != 1 {
			writeOpenAIError(w, http.StatusUnauthorized, fmt.Errorf("invalid api key"))
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) handleStats(w http.ResponseWriter, r *http.Request) {
	stats, err := s.db.GetDashboardStats(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, stats)
}

func (s *Server) handleSystemInfo(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"app":             s.cfg.AppName,
		"database_driver": s.cfg.DatabaseDriver,
		"storage_dir":     s.cfg.CacheDir,
		"admin_pwless":    s.cfg.AdminPWLESS,
	})
}

func (s *Server) handleListTokens(w http.ResponseWriter, r *http.Request) {
	tokens, err := s.db.ListAccounts(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	out := make([]domain.Account, 0, len(tokens))
	for _, token := range tokens {
		out = append(out, publicAccount(token, false))
	}
	writeJSON(w, http.StatusOK, out)
}

func wantsSecretExport(r *http.Request, requireQuery bool) bool {
	if strings.TrimSpace(r.Header.Get("X-Confirm-Secret-Export")) != "1" {
		return false
	}
	if requireQuery && !strings.EqualFold(strings.TrimSpace(r.URL.Query().Get("include_secrets")), "true") {
		return false
	}
	return true
}

func (s *Server) handleExportTokens(w http.ResponseWriter, r *http.Request) {
	tokens, err := s.db.ListAccounts(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	includeSecrets := wantsSecretExport(r, true)
	out := make([]domain.Account, 0, len(tokens))
	for _, token := range tokens {
		out = append(out, publicAccount(token, includeSecrets))
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "tokens": out})
}

func (s *Server) handleGetToken(w http.ResponseWriter, r *http.Request) {
	id, err := routeID(r, "tokenID")
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	token, err := s.db.GetAccount(r.Context(), id)
	if err != nil {
		writeError(w, http.StatusNotFound, err)
		return
	}
	includeSecrets := wantsSecretExport(r, false)
	out := publicAccount(*token, includeSecrets)
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "token": &out})
}

func (s *Server) handleCreateToken(w http.ResponseWriter, r *http.Request) {
	account, err := readAccountRequest(r, true, defaultAccountCapabilityDefaults())
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	// 检查邮箱是否已存在
	if email := strings.TrimSpace(firstNonEmpty(account.Email, account.LoginAccount)); email != "" {
		if existing, _ := s.db.GetAccountByEmail(r.Context(), email); existing != nil {
			writeError(w, http.StatusConflict, fmt.Errorf("邮箱 %s 已存在", email))
			return
		}
	}
	// 纯 Cookie 模式自动检测
	if account.ProtocolMode == "" {
		if strings.TrimSpace(account.Cookies) != "" &&
			strings.TrimSpace(firstNonEmpty(account.FlowBearer, account.AT, account.AccessToken)) == "" &&
			strings.TrimSpace(firstNonEmpty(account.RefreshToken, account.ST)) == "" {
			account.ProtocolMode = "protocol"
		}
	}
	if !s.cfg.PersistProviderRefreshToken {
		account.ProviderRefreshToken = ""
	}
	id, err := s.db.CreateAccount(r.Context(), account)
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	created, _ := s.db.GetAccount(r.Context(), id)
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "token": created})
}

func (s *Server) handleUpdateToken(w http.ResponseWriter, r *http.Request) {
	id, err := routeID(r, "tokenID")
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	existing, err := s.db.GetAccount(r.Context(), id)
	if err != nil {
		writeError(w, http.StatusNotFound, err)
		return
	}
	account, err := readAccountRequest(r, existing.AutoRefreshEnabled, accountCapabilityDefaultsFromAccount(*existing))
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	if !s.cfg.PersistProviderRefreshToken {
		account.ProviderRefreshToken = ""
	}
	if account.Revision == 0 {
		account.Revision = existing.Revision
	}
	if err := s.db.UpdateAccount(r.Context(), id, account); err != nil {
		if errors.Is(err, store.ErrAccountRevisionConflict) {
			writeError(w, http.StatusConflict, err)
			return
		}
		writeError(w, http.StatusBadRequest, err)
		return
	}
	updated, _ := s.db.GetAccount(r.Context(), id)
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "token": updated})
}

func (s *Server) handleImportTokens(w http.ResponseWriter, r *http.Request) {
	var raw json.RawMessage
	if err := readJSON(r, &raw); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	tokens, err := parseImportTokenItems(raw)
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	added := 0
	updated := 0
	for idx, item := range tokens {
		raw, _ := json.Marshal(item)
		var account domain.Account
		if err := json.Unmarshal(raw, &account); err != nil {
			writeError(w, http.StatusBadRequest, fmt.Errorf("invalid token at index %d: %w", idx, err))
			return
		}
		if account.Email == "" {
			account.Email = stringFromMap(item, "email")
		}
		if account.RefreshToken == "" {
			account.RefreshToken = firstNonEmpty(stringFromMap(item, "refresh_token"), stringFromMap(item, "st"), stringFromMap(item, "session_token"))
			account.ST = account.RefreshToken
		}
		if isSupabaseAccessToken(account.AccessToken) {
			account.AccessToken = ""
		}
		if account.FlowBearer == "" {
			flowBearer := firstNonEmpty(stringFromMap(item, "flow_bearer"), stringFromMap(item, "at"), stringFromMap(item, "access_token"), stringFromMap(item, "token"))
			if isSupabaseAccessToken(flowBearer) {
				flowBearer = ""
			}
			account.FlowBearer = flowBearer
			account.AT = account.FlowBearer
		}
		account.ClearFields = clearFieldsFromMap(item)
		account.ExplicitFields = account.ClearFields
		applyClearFields(&account, account.ClearFields)
		account = autoParseCookieJSON(account)
		if !s.cfg.PersistProviderRefreshToken {
			account.ProviderRefreshToken = ""
		}
		var existing *domain.Account
		if account.ProtocolMode == "" || account.ProtocolMode == "session" {
			if account.Email != "" {
				existing, err = s.db.GetAccountByEmail(r.Context(), strings.TrimSpace(account.Email))
				if err != nil && err != store.ErrNotFound {
					writeError(w, http.StatusInternalServerError, err)
					return
				}
			}
			hasNewCredential := account.FlowBearer != "" || account.RefreshToken != "" || account.ProviderToken != "" || account.ProviderRefreshToken != "" || account.Cookies != ""
			if existing != nil && !hasNewCredential {
				account.ProtocolMode = ""
			} else if account.FlowBearer != "" && account.RefreshToken == "" {
				account.ProtocolMode = "bearer"
			} else {
				account.ProtocolMode = "refresh_token"
			}
		}
		capabilityDefaults := defaultAccountCapabilityDefaults()
		if account.Email != "" {
			if existing == nil {
				existing, err = s.db.GetAccountByEmail(r.Context(), strings.TrimSpace(account.Email))
				if err != nil && err != store.ErrNotFound {
					writeError(w, http.StatusInternalServerError, err)
					return
				}
			}
			if existing != nil {
				capabilityDefaults = accountCapabilityDefaultsFromAccount(*existing)
			}
		}
		applyAccountCapabilityMap(&account, item, capabilityDefaults)
		account.AutoRefreshEnabled = boolWithDefault(item, "auto_refresh_enabled", true)
		id, didUpdate, err := s.db.UpsertAccount(r.Context(), account)
		if err != nil {
			writeError(w, http.StatusBadRequest, fmt.Errorf("import token at index %d: %w", idx, err))
			return
		}
		if id <= 0 {
			writeError(w, http.StatusBadRequest, fmt.Errorf("import token at index %d returned empty account id", idx))
			return
		}
		if active, ok := boolFromMap(item, "is_active"); ok {
			if err := s.db.SetAccountActive(r.Context(), id, active); err != nil {
				writeError(w, http.StatusInternalServerError, err)
				return
			}
		}
		if didUpdate {
			updated++
			continue
		}
		added++
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "added": added, "updated": updated})
}

func parseImportTokenItems(raw json.RawMessage) ([]map[string]any, error) {
	var wrapped struct {
		Tokens []map[string]any `json:"tokens"`
	}
	if err := json.Unmarshal(raw, &wrapped); err == nil && wrapped.Tokens != nil {
		if items, ok, err := importItemsFromFlowMusicCookieExport(wrapped.Tokens); ok || err != nil {
			return items, err
		}
		return wrapped.Tokens, nil
	}
	var tokens []map[string]any
	if err := json.Unmarshal(raw, &tokens); err != nil {
		return nil, fmt.Errorf("import payload must be an array or object with tokens array")
	}
	if items, ok, err := importItemsFromFlowMusicCookieExport(tokens); ok || err != nil {
		return items, err
	}
	return tokens, nil
}

func publicAccount(account domain.Account, includeSensitive bool) domain.Account {
	out := account
	if includeSensitive {
		return out
	}
	out.RefreshToken = ""
	out.AccessToken = ""
	out.ProviderToken = ""
	out.ProviderRefreshToken = ""
	out.FlowBearer = ""
	out.Cookies = ""
	out.LoginPassword = ""
	out.ST = ""
	out.AT = ""
	return out
}

func (s *Server) handleSTToAT(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ST string `json:"st"`
	}
	if err := readJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	st := strings.TrimSpace(req.ST)
	if st == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "message": "st is required"})
		return
	}
	if existing, err := s.db.GetAccountByRefreshToken(r.Context(), st); err == nil && existing != nil && existing.IsActive {
		writeJSON(w, http.StatusConflict, map[string]any{
			"success":    false,
			"account_id": existing.ID,
			"message":    "refresh_token belongs to an active account; use /api/tokens/{id}/refresh-at to rotate and persist safely",
		})
		return
	}
	accountReq := domain.Account{RefreshToken: st, ST: st}
	if cfg, err := s.db.GetProxyConfig(r.Context()); err == nil && cfg != nil && cfg.ProxyEnabled {
		accountReq.ProxyURL = strings.TrimSpace(cfg.ProxyURL)
	} else {
		accountReq.ProxyURL = strings.TrimSpace(s.cfg.DefaultProxyURL)
	}
	account, err := s.flow.RefreshSupabaseSession(r.Context(), accountReq)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "message": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "access_token": account.FlowBearer, "token": account})
}

func (s *Server) handlePKCEToken(w http.ResponseWriter, r *http.Request) {
	var req struct {
		AuthCode     string `json:"auth_code"`
		CodeVerifier string `json:"code_verifier"`
		AccountID    int64  `json:"account_id,omitempty"`
	}
	if err := readJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	if strings.TrimSpace(req.AuthCode) == "" || strings.TrimSpace(req.CodeVerifier) == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "detail": "auth_code 和 code_verifier 都是必填项"})
		return
	}
	proxyURL := strings.TrimSpace(s.cfg.DefaultProxyURL)
	if req.AccountID > 0 {
		if existing, err := s.db.GetAccount(r.Context(), req.AccountID); err == nil && existing != nil && strings.TrimSpace(existing.ProxyURL) != "" {
			proxyURL = strings.TrimSpace(existing.ProxyURL)
		}
	}
	if proxyURL == "" {
		if cfg, err := s.db.GetProxyConfig(r.Context()); err == nil && cfg != nil && cfg.ProxyEnabled {
			proxyURL = strings.TrimSpace(cfg.ProxyURL)
		}
	}
	payload, err := s.flow.ExchangePKCETokenWithProxy(r.Context(), proxyURL, strings.TrimSpace(req.AuthCode), strings.TrimSpace(req.CodeVerifier))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "detail": err.Error()})
		return
	}
	supabaseAccessToken := stringFromMap(payload, "access_token")
	refreshToken := stringFromMap(payload, "refresh_token")
	providerToken := stringFromMap(payload, "provider_token")
	providerRefreshToken := ""
	if s.cfg.PersistProviderRefreshToken {
		providerRefreshToken = stringFromMap(payload, "provider_refresh_token")
	}
	flowBearer := firstNonEmpty(supabaseAccessToken, providerToken)
	result := map[string]any{
		"success":        true,
		"access_token":   supabaseAccessToken,
		"refresh_token":  refreshToken,
		"provider_token": providerToken,
		"flow_bearer":    flowBearer,
	}
	if s.cfg.PersistProviderRefreshToken {
		result["provider_refresh_token"] = providerRefreshToken
	}
	if req.AccountID > 0 {
		fields := map[string]any{
			"refresh_token":       refreshToken,
			"provider_token":      providerToken,
			"flow_bearer":         flowBearer,
			"access_token":        flowBearer,
			"last_refresh_result": "pkce_token_exchange_success",
			"last_refresh_at":     time.Now().UTC(),
		}
		if s.cfg.PersistProviderRefreshToken {
			fields["provider_refresh_token"] = providerRefreshToken
		} else {
			fields["provider_refresh_token"] = ""
		}
		_ = s.db.UpdateAccountFields(r.Context(), req.AccountID, fields)
		if account, err := s.db.GetAccount(r.Context(), req.AccountID); err == nil && account != nil {
			result["account"] = publicAccount(*account, false)
		}
	}
	writeJSON(w, http.StatusOK, result)
}

func (s *Server) handleRefreshAT(w http.ResponseWriter, r *http.Request) {
	id, err := routeID(r, "tokenID")
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	account, err := s.accounts.RefreshAccount(r.Context(), id)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "detail": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "token": publicAccount(*account, false)})
}

func (s *Server) handleRefreshCredits(w http.ResponseWriter, r *http.Request) {
	id, err := routeID(r, "tokenID")
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	account, err := s.accounts.RefreshCredits(r.Context(), id)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "detail": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "credits": account.Credits, "token": publicAccount(*account, false)})
}

func (s *Server) handleTestToken(w http.ResponseWriter, r *http.Request) {
	id, err := routeID(r, "tokenID")
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	account, err := s.accounts.RefreshCredits(r.Context(), id)
	if err != nil {
		writeJSON(w, http.StatusOK, map[string]any{"success": false, "status": "failed", "message": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "status": "success", "email": account.Email, "credits": account.Credits})
}

func (s *Server) handleEnableToken(w http.ResponseWriter, r *http.Request) {
	s.setTokenActive(w, r, true)
}
func (s *Server) handleDisableToken(w http.ResponseWriter, r *http.Request) {
	s.setTokenActive(w, r, false)
}

func (s *Server) handleUpdateTokenStatus(w http.ResponseWriter, r *http.Request) {
	var req struct {
		IsActive bool `json:"is_active"`
	}
	if err := readJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	s.setTokenActiveValue(w, r, req.IsActive)
}

func (s *Server) setTokenActive(w http.ResponseWriter, r *http.Request, active bool) {
	s.setTokenActiveValue(w, r, active)
}

func (s *Server) setTokenActiveValue(w http.ResponseWriter, r *http.Request, active bool) {
	id, err := routeID(r, "tokenID")
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	if err := s.db.SetAccountActive(r.Context(), id, active); err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true})
}

func (s *Server) handleDeleteToken(w http.ResponseWriter, r *http.Request) {
	id, err := routeID(r, "tokenID")
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	if err := s.db.DeleteAccount(r.Context(), id); err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true})
}
